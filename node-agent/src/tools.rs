use anyhow::{anyhow, Result};
use std::path::PathBuf;

/// ToolMounter manages the injection of specialized binaries/scripts into sandboxes.
/// In production, this would mount read-only host directories into the container's rootfs.
pub struct ToolMounter {
    tool_repository: PathBuf,
}

impl ToolMounter {
    pub fn new(repo_path: PathBuf) -> Self {
        Self {
            tool_repository: repo_path,
        }
    }

    /// Prepare tools for a specific sandbox. This maps logical tool names
    /// (e.g., "python-debug") to host paths that should be mounted.
    pub fn mount_tools(
        &self,
        sandbox_id: &str,
        tools: &[String],
    ) -> Result<Vec<(PathBuf, String)>> {
        let mut mounts = Vec::new();

        for tool in tools {
            let tool_path = self.tool_repository.join(tool);
            if !tool_path.exists() {
                // In production, we might attempt to lazy-pull the tool package here.
                return Err(anyhow!("Tool {} not found in repository", tool));
            }

            // Target mount point inside the sandbox
            let target = format!("/usr/local/bin/{}", tool);
            println!(
                "ToolMounter: Preparing mount for tool {} [id={}] -> {}",
                tool, sandbox_id, target
            );

            mounts.push((tool_path, target));
        }

        Ok(mounts)
    }
}
