use anyhow::{Context, Result};
use serde_json::json;
use std::fs;
use std::path::PathBuf;

/// CNIManager orchestrates network setup for sandboxes using standard CNI plugins.
pub struct CNIManager {
    conf_dir: PathBuf,
    bin_dir: PathBuf,
}

impl CNIManager {
    pub fn new(conf_dir: PathBuf, bin_dir: PathBuf) -> Self {
        CNIManager { conf_dir, bin_dir }
    }

    /// Setup sandbox network: generates CNI config and prepares environment.
    pub fn setup_sandbox_network(
        &self,
        sandbox_id: &str,
        tenant_id: &str,
        subnet: &str,
    ) -> Result<()> {
        fs::create_dir_all(&self.conf_dir).context("failed to create CNI config directory")?;
        let conf_path = self.conf_dir.join(format!("10-fabric-{}.conf", tenant_id));

        println!(
            "Networking: Preparing CNI config for tenant {} at {:?}",
            tenant_id, conf_path
        );

        // Generate a Tenant Bridge configuration
        let cni_config = json!({
            "cniVersion": "1.0.0",
            "name": format!("fabric-{}", tenant_id),
            "plugins": [
                {
                    "type": "bridge",
                    "bridge": format!("br-{}", tenant_id),
                    "isGateway": true,
                    "ipMasq": true,
                    "ipam": {
                        "type": "host-local",
                        "subnet": subnet,
                        "routes": [
                            { "dst": "0.0.0.0/0" }
                        ]
                    }
                },
                {
                    "type": "portmap",
                    "capabilities": {"portMappings": true}
                }
            ]
        });

        if !conf_path.exists() {
            fs::write(&conf_path, serde_json::to_string_pretty(&cni_config)?)
                .context("failed to write CNI config")?;
        }

        println!("Networking: CNI setup completed for sandbox {}", sandbox_id);

        Ok(())
    }

    /// Teardown sandbox network components if necessary.
    pub fn teardown_sandbox_network(&self, sandbox_id: &str) -> Result<()> {
        println!(
            "Networking: Cleaning up CNI state for sandbox {}",
            sandbox_id
        );
        // In real libcni, we'd call the DEL command here.
        Ok(())
    }
}
