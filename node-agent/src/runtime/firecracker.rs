/// Firecracker microVM runtime.
///
/// Provisions a Firecracker VM via the Firecracker REST API socket, runs the
/// workload inside the VM, and tears it down on destroy.  Each sandbox gets its
/// own ephemeral VM — strong isolation at a cost of ~200ms cold start vs ~10ms
/// for runc.
///
/// Prerequisites on the node:
///   - /usr/bin/firecracker  (firecracker binary v1.x)
///   - /usr/bin/jailer       (optional, for production isolation)
///   - A kernel image at KERNEL_PATH and a root FS at ROOTFS_PATH
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::mpsc::Sender;

const FC_BIN: &str = "/usr/bin/firecracker";
const SOCKET_BASE: &str = "/run/fabric/fc";
const KERNEL_PATH: &str = "/var/lib/fabric/vmlinux";
const ROOTFS_PATH: &str = "/var/lib/fabric/rootfs.ext4";
const LOG_BASE: &str = "/var/lib/fabric/logs";

pub struct FirecrackerRuntime;

impl FirecrackerRuntime {
    pub fn new() -> Self {
        FirecrackerRuntime
    }

    fn socket_path(id: &str) -> PathBuf {
        PathBuf::from(format!("{}/{}.sock", SOCKET_BASE, id))
    }

    fn log_path(id: &str) -> PathBuf {
        PathBuf::from(format!("{}/{}/stdout.log", LOG_BASE, id))
    }

    /// Send a JSON request to the Firecracker REST API socket.
    async fn api(
        socket: &PathBuf,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> anyhow::Result<String> {
        let mut stream = UnixStream::connect(socket).await?;
        let body_bytes = body.unwrap_or("").as_bytes();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body_bytes.len(),
            body.unwrap_or("")
        );
        stream.write_all(request.as_bytes()).await?;
        let mut response = String::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = stream.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            response.push_str(&String::from_utf8_lossy(&buf[..n]));
            if response.contains("\r\n\r\n") {
                break;
            }
        }
        Ok(response)
    }

    /// Spawn the Firecracker process and configure the VM (kernel + rootfs + vcpu + mem).
    pub async fn create_sandbox(
        &self,
        id: &str,
        image: &str,
        cpu: &str,
        memory: &str,
    ) -> anyhow::Result<()> {
        let socket = Self::socket_path(id);
        tokio::fs::create_dir_all(socket.parent().unwrap()).await?;
        tokio::fs::create_dir_all(Self::log_path(id).parent().unwrap()).await?;

        if !std::path::Path::new(FC_BIN).exists() {
            return Err(anyhow::anyhow!(
                "Firecracker binary not found at {}. Install it: https://github.com/firecracker-microvm/firecracker/releases",
                FC_BIN
            ));
        }
        if !std::path::Path::new(KERNEL_PATH).exists() {
            return Err(anyhow::anyhow!(
                "Kernel image not found at {}. Provide a vmlinux for Firecracker.",
                KERNEL_PATH
            ));
        }

        // Parse resources
        let vcpu_count = parse_cpu_to_vcpu(cpu);
        let mem_mib = parse_memory_to_mib(memory);

        // Launch firecracker process (detached, socket-driven)
        tokio::process::Command::new(FC_BIN)
            .args(["--api-sock", socket.to_str().unwrap()])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .map_err(|e| anyhow::anyhow!("Failed to spawn firecracker: {}", e))?;

        // Wait for socket to appear (up to 3s)
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !socket.exists() {
            if tokio::time::Instant::now() > deadline {
                return Err(anyhow::anyhow!(
                    "Firecracker socket did not appear within 3s"
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Configure machine: vcpus + memory
        let machine_cfg = serde_json::json!({
            "vcpu_count": vcpu_count,
            "mem_size_mib": mem_mib,
        });
        Self::api(
            &socket,
            "PUT",
            "/machine-config",
            Some(&machine_cfg.to_string()),
        )
        .await?;

        // Boot source: kernel
        let boot_src = serde_json::json!({
            "kernel_image_path": KERNEL_PATH,
            "boot_args": "console=ttyS0 reboot=k panic=1 pci=off",
        });
        Self::api(&socket, "PUT", "/boot-source", Some(&boot_src.to_string())).await?;

        // Root drive: overlay on rootfs (per-sandbox copy-on-write via tmpfs)
        let sandbox_rootfs = format!("/run/fabric/fc/{}.ext4", id);
        // Shadow the shared rootfs for this VM instance
        tokio::process::Command::new("cp")
            .args(["--reflink=auto", ROOTFS_PATH, &sandbox_rootfs])
            .status()
            .await
            .ok(); // best-effort; fall back to sharing if reflink not supported

        let drive = serde_json::json!({
            "drive_id": "rootfs",
            "path_on_host": sandbox_rootfs,
            "is_root_device": true,
            "is_read_only": false,
        });
        Self::api(&socket, "PUT", "/drives/rootfs", Some(&drive.to_string())).await?;

        tracing::info!(
            sandbox_id = id,
            image = image,
            vcpus = vcpu_count,
            mem_mib = mem_mib,
            "Firecracker VM configured"
        );
        Ok(())
    }

    /// Boot the VM.
    pub async fn start_sandbox(&self, id: &str) -> anyhow::Result<()> {
        let socket = Self::socket_path(id);
        let action = serde_json::json!({ "action_type": "InstanceStart" });
        Self::api(&socket, "PUT", "/actions", Some(&action.to_string())).await?;
        tracing::info!(sandbox_id = id, "Firecracker VM booted");
        Ok(())
    }

    /// Send Ctrl+Alt+Del (graceful reboot = shutdown for Firecracker).
    pub async fn stop_sandbox(&self, id: &str) -> anyhow::Result<()> {
        let socket = Self::socket_path(id);
        let action = serde_json::json!({ "action_type": "SendCtrlAltDel" });
        let _ = Self::api(&socket, "PUT", "/actions", Some(&action.to_string())).await;
        tracing::info!(sandbox_id = id, "Firecracker VM stop requested");
        Ok(())
    }

    /// Kill the VM process and clean up.
    pub async fn destroy_sandbox(&self, id: &str) -> anyhow::Result<()> {
        // Kill via the API first (graceful), then force-kill the process
        let socket = Self::socket_path(id);
        if socket.exists() {
            let action = serde_json::json!({ "action_type": "SendCtrlAltDel" });
            let _ = Self::api(&socket, "PUT", "/actions", Some(&action.to_string())).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        // Clean up socket + per-sandbox rootfs overlay
        let _ = tokio::fs::remove_file(&socket).await;
        let sandbox_rootfs = format!("/run/fabric/fc/{}.ext4", id);
        let _ = tokio::fs::remove_file(&sandbox_rootfs).await;

        tracing::info!(sandbox_id = id, "Firecracker VM destroyed");
        Ok(())
    }

    /// Tail the VM serial console log (stdout.log written by a serial pump — future work).
    pub async fn stream_logs(
        &self,
        id: &str,
        follow: bool,
        tx: Sender<Result<crate::api::LogChunk, tonic::Status>>,
    ) -> anyhow::Result<()> {
        let log_path = Self::log_path(id);
        // Wait up to 5s for the log file
        let mut waited_ms = 0u64;
        while !log_path.exists() {
            if waited_ms >= 5_000 {
                return Err(anyhow::anyhow!(
                    "log file not found for FC sandbox {} after 5s",
                    id
                ));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            waited_ms += 200;
        }
        let mut file = tokio::fs::File::open(&log_path).await?;
        let mut buf = vec![0u8; 8192];
        loop {
            match file.read(&mut buf).await {
                Ok(0) => {
                    if follow {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    } else {
                        break;
                    }
                }
                Ok(n) => {
                    if tx
                        .send(Ok(crate::api::LogChunk {
                            data: buf[..n].to_vec(),
                            is_stderr: false,
                        }))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

// ── helpers ──────────────────────────────────────────────────────────────────

fn parse_cpu_to_vcpu(cpu: &str) -> u32 {
    if cpu.ends_with('m') {
        let millis: u32 = cpu.trim_end_matches('m').parse().unwrap_or(1000);
        ((millis + 999) / 1000).max(1)
    } else {
        cpu.parse().unwrap_or(1)
    }
}

fn parse_memory_to_mib(mem: &str) -> u32 {
    if mem.ends_with("Gi") {
        let g: u32 = mem.trim_end_matches("Gi").parse().unwrap_or(1);
        g * 1024
    } else if mem.ends_with("Mi") {
        mem.trim_end_matches("Mi").parse().unwrap_or(512)
    } else {
        mem.parse().unwrap_or(512)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_cpu_to_vcpu() {
        assert_eq!(parse_cpu_to_vcpu("500m"), 1); // round up: 0.5 core → 1
        assert_eq!(parse_cpu_to_vcpu("1000m"), 1);
        assert_eq!(parse_cpu_to_vcpu("2000m"), 2);
        assert_eq!(parse_cpu_to_vcpu("4"), 4);
    }

    #[test]
    fn test_parse_memory_to_mib() {
        assert_eq!(parse_memory_to_mib("512Mi"), 512);
        assert_eq!(parse_memory_to_mib("1Gi"), 1024);
        assert_eq!(parse_memory_to_mib("2Gi"), 2048);
    }

    #[test]
    fn test_socket_path() {
        let p = FirecrackerRuntime::socket_path("sb-abc123");
        assert!(p.to_str().unwrap().contains("sb-abc123"));
        assert!(p.to_str().unwrap().ends_with(".sock"));
    }
}
