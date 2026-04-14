use anyhow::Context;
use std::fs;
use std::path::{Path, PathBuf};

/// StorageManager handles ephemeral volume generation and cleanup for sandboxes.
/// In production, this would manage tmpfs mounts or OverlayFS layers.
pub struct StorageManager {
    base_path: PathBuf,
}

impl StorageManager {
    pub fn new<P: AsRef<Path>>(base_path: P) -> Self {
        StorageManager {
            base_path: base_path.as_ref().to_path_buf(),
        }
    }

    /// create_ephemeral_volume prepares a scratch directory for a sandbox.
    pub fn create_ephemeral_volume(&self, sandbox_id: &str) -> anyhow::Result<PathBuf> {
        let volume_path = self.base_path.join(sandbox_id).join("scratch");

        println!(
            "Storage: Creating ephemeral volume for {} at {:?}",
            sandbox_id, volume_path
        );

        fs::create_dir_all(&volume_path)
            .with_context(|| format!("failed to create volume path: {:?}", volume_path))?;

        // In production: perform a tmpfs mount here:
        // mount -t tmpfs -o size=100M tmpfs /path/to/volume

        Ok(volume_path)
    }

    /// destroy_ephemeral_volume cleans up the scratch directory.
    pub fn destroy_ephemeral_volume(&self, sandbox_id: &str) -> anyhow::Result<()> {
        let volume_root = self.base_path.join(sandbox_id);

        println!("Storage: Destroying ephemeral volume for {}", sandbox_id);

        if volume_root.exists() {
            // In production: perform umount here first
            fs::remove_dir_all(&volume_root)
                .with_context(|| format!("failed to remove volume root: {:?}", volume_root))?;
        }

        Ok(())
    }
}
