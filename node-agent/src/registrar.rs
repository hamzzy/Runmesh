/// NodeRegistrar registers this node with the etcd cluster and keeps the
/// registration alive via periodic lease keep-alives.
///
/// The scheduler reads from the same /fabric/nodes/ prefix to discover nodes
/// and their capacity.  If the keep-alive loop stops, etcd automatically
/// expires the key and the scheduler stops routing to this node.
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use etcd_client::{Client, PutOptions};
use serde_json::json;
use tracing::{error, info, warn};

pub struct NodeRegistrar {
    node_id: String,
    node_address: String, // "host:50051"
    etcd_endpoints: Vec<String>,
    cpu_millis: i64,
    memory_mib: i64,
    runtime_classes: Vec<String>,
}

impl NodeRegistrar {
    /// Build from environment variables with sensible defaults.
    ///
    /// | Env var              | Default                   |
    /// |----------------------|---------------------------|
    /// | NODE_ID              | $HOSTNAME or "node-0"     |
    /// | NODE_ADDRESS         | "$NODE_ID:50051"          |
    /// | ETCD_ENDPOINTS       | "http://localhost:2379"   |
    /// | NODE_CPU_MILLIS      | auto-detect /proc/cpuinfo |
    /// | NODE_MEMORY_MIB      | auto-detect /proc/meminfo |
    /// | NODE_RUNTIME_CLASSES | "standard"                |
    pub fn from_env() -> Self {
        let node_id = std::env::var("NODE_ID")
            .or_else(|_| std::env::var("HOSTNAME"))
            .unwrap_or_else(|_| "node-0".to_string());

        let node_address =
            std::env::var("NODE_ADDRESS").unwrap_or_else(|_| format!("{}:50051", node_id));

        let etcd_endpoints = std::env::var("ETCD_ENDPOINTS")
            .unwrap_or_else(|_| "http://localhost:2379".to_string())
            .split(',')
            .map(|s| s.trim().to_string())
            .collect();

        let cpu_millis = std::env::var("NODE_CPU_MILLIS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(detect_cpu_millis);

        let memory_mib = std::env::var("NODE_MEMORY_MIB")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(detect_memory_mib);

        let runtime_classes = std::env::var("NODE_RUNTIME_CLASSES")
            .unwrap_or_else(|_| "standard".to_string())
            .split(',')
            .map(|s| s.trim().to_string())
            .collect();

        info!(
            node_id = node_id,
            address = node_address,
            cpu_millis = cpu_millis,
            memory_mib = memory_mib,
            "Node registrar configured"
        );

        Self {
            node_id,
            node_address,
            etcd_endpoints,
            cpu_millis,
            memory_mib,
            runtime_classes,
        }
    }

    /// Run forever: connect, register, heartbeat.  On any error, wait 5 s and retry.
    pub async fn run(self) {
        loop {
            match self.register_and_heartbeat().await {
                Ok(()) => {
                    info!("Node registrar: clean exit");
                    return;
                }
                Err(e) => {
                    warn!("Node registration error: {} — retrying in 5 s", e);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    }

    async fn register_and_heartbeat(&self) -> anyhow::Result<()> {
        let mut client = Client::connect(&self.etcd_endpoints, None).await?;

        // Lease TTL 30 s — must heartbeat every 10 s to keep it alive.
        let lease = client.lease_grant(30, None).await?;
        let lease_id = lease.id();

        self.put_node_info(&mut client, lease_id).await?;
        info!(
            node_id = self.node_id,
            lease_id = lease_id,
            "Registered with etcd"
        );

        let (mut keeper, _stream) = client.lease_keep_alive(lease_id).await?;
        let mut ticker = tokio::time::interval(Duration::from_secs(10));
        ticker.tick().await; // consume the immediate first tick

        loop {
            ticker.tick().await;

            if let Err(e) = keeper.keep_alive().await {
                return Err(anyhow::anyhow!("keep-alive failed: {}", e));
            }

            // Refresh node info so the scheduler sees up-to-date usage stats.
            if let Err(e) = self.put_node_info(&mut client, lease_id).await {
                error!("Failed to refresh node info: {}", e);
            }
        }
    }

    async fn put_node_info(&self, client: &mut Client, lease_id: i64) -> anyhow::Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;

        // used_* values would come from a local counter in a full implementation;
        // for V1 we report 0 and rely on the scheduler's soft-accounting.
        let info = json!({
            "id":               self.node_id,
            "address":          self.node_address,
            "total_cpu_millis": self.cpu_millis,
            "total_memory_mib": self.memory_mib,
            "used_cpu_millis":  0,
            "used_memory_mib":  0,
            "runtime_classes":  self.runtime_classes,
            "warm_pool_counts": {},
            "last_heartbeat":   now,
        });

        let key = format!("/fabric/nodes/{}", self.node_id);
        let value = serde_json::to_string(&info)?;

        client
            .put(key, value, Some(PutOptions::new().with_lease(lease_id)))
            .await?;

        Ok(())
    }
}

// ─── system resource detection ───────────────────────────────────────────────

fn detect_cpu_millis() -> i64 {
    std::fs::read_to_string("/proc/cpuinfo")
        .map(|s| {
            let n = s.lines().filter(|l| l.starts_with("processor")).count() as i64;
            if n > 0 {
                n * 1000
            } else {
                2000
            }
        })
        .unwrap_or(2000)
}

fn detect_memory_mib() -> i64 {
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("MemTotal:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|n| n.parse::<i64>().ok())
                .map(|kb| kb / 1024)
        })
        .unwrap_or(4096)
}

// ─── tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_detect_cpu_millis_positive() {
        // On any Linux system this should return > 0.
        let millis = detect_cpu_millis();
        assert!(millis > 0, "CPU millis should be positive, got {}", millis);
    }

    #[test]
    fn test_detect_memory_mib_positive() {
        let mib = detect_memory_mib();
        assert!(mib > 0, "Memory MiB should be positive, got {}", mib);
    }

    #[test]
    fn test_from_env_defaults() {
        // Ensure from_env() doesn't panic when no vars are set.
        let r = NodeRegistrar::from_env();
        assert!(!r.node_address.is_empty());
        assert!(r.cpu_millis > 0);
        assert!(r.memory_mib > 0);
        assert!(!r.runtime_classes.is_empty());
    }
}
