pub mod containerd;
pub mod firecracker;
pub mod microsandbox;

use crate::api::{ExecOutput, LogChunk};
use tokio::sync::mpsc::Sender;

/// Channel sender used by streaming RPCs to push log chunks back to the caller.
pub type LogTx = Sender<Result<LogChunk, tonic::Status>>;
/// Channel sender used by `exec_command` to stream command output back.
pub type ExecTx = Sender<Result<ExecOutput, tonic::Status>>;

/// Everything a backend needs to bring a sandbox into existence.
///
/// Backends pick the fields they understand and ignore the rest — Firecracker
/// has no notion of a snapshotter, microsandbox manages its own image pull, etc.
#[derive(Clone, Debug)]
pub struct CreateParams {
    pub id: String,
    pub image: String,
    pub runtime_class: String,
    pub checkpoint_id: String,
    pub snapshotter: String,
    pub cpu: String,
    pub memory: String,
}

/// Error surfaced by a runtime backend.
///
/// `Unsupported` is distinguished from `Failed` so the gRPC layer can return
/// `UNIMPLEMENTED` (a capability gap) rather than `INTERNAL` (a real failure).
#[derive(Debug)]
pub enum RuntimeError {
    Unsupported {
        runtime: &'static str,
        op: &'static str,
    },
    Failed(anyhow::Error),
}

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RuntimeError::Unsupported { runtime, op } => {
                write!(f, "{runtime} runtime does not support {op} yet")
            }
            RuntimeError::Failed(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for RuntimeError {}

impl From<anyhow::Error> for RuntimeError {
    fn from(err: anyhow::Error) -> Self {
        RuntimeError::Failed(err)
    }
}

impl From<RuntimeError> for tonic::Status {
    fn from(err: RuntimeError) -> Self {
        match err {
            RuntimeError::Unsupported { .. } => tonic::Status::unimplemented(err.to_string()),
            RuntimeError::Failed(_) => tonic::Status::internal(err.to_string()),
        }
    }
}

/// The single execution-backend interface.
///
/// Adding a new backend (E2B, Cloudflare Sandboxes, GKE Agent Sandbox, bare
/// Docker, …) means writing one `impl SandboxRuntime` plus a branch in
/// [`runtime_for`] — not touching any RPC handler. Operations a backend can't
/// perform fall through to the default methods, which report `Unsupported`.
#[tonic::async_trait]
pub trait SandboxRuntime: Send + Sync {
    /// Stable identifier used in logs, metrics, and error messages.
    fn name(&self) -> &'static str;

    /// Host directory where this sandbox's logs live. Defaults to the
    /// containerd layout, which the node-agent treats as canonical.
    fn log_dir(&self, id: &str) -> String {
        containerd::ContainerdRuntime::log_dir(id)
    }

    /// Whether this backend can be live-migrated to another node via
    /// checkpoint + transfer. Only checkpoint-capable backends should opt in.
    fn supports_migration(&self) -> bool {
        false
    }

    async fn create_sandbox(&self, params: &CreateParams) -> Result<(), RuntimeError>;
    async fn start_sandbox(&self, id: &str) -> Result<(), RuntimeError>;
    async fn stop_sandbox(&self, id: &str) -> Result<(), RuntimeError>;
    async fn destroy_sandbox(&self, id: &str) -> Result<(), RuntimeError>;
    async fn stream_logs(&self, id: &str, follow: bool, tx: LogTx) -> Result<(), RuntimeError>;

    async fn exec_command(
        &self,
        id: &str,
        command: Vec<String>,
        exec_id: &str,
        tx: ExecTx,
    ) -> Result<(), RuntimeError> {
        let _ = (id, command, exec_id, tx);
        Err(RuntimeError::Unsupported {
            runtime: self.name(),
            op: "exec",
        })
    }

    async fn checkpoint_sandbox(&self, id: &str) -> Result<String, RuntimeError> {
        let _ = id;
        Err(RuntimeError::Unsupported {
            runtime: self.name(),
            op: "checkpointing",
        })
    }

    async fn pause_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        let _ = id;
        Err(RuntimeError::Unsupported {
            runtime: self.name(),
            op: "pause",
        })
    }

    async fn resume_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        let _ = id;
        Err(RuntimeError::Unsupported {
            runtime: self.name(),
            op: "resume",
        })
    }
}

/// Resolve a `runtime_class` string to a backend instance.
///
/// This is the *only* place that maps a class name to a concrete backend; every
/// RPC handler goes through the returned trait object.
pub fn runtime_for(runtime_class: &str) -> Box<dyn SandboxRuntime> {
    if is_microsandbox_runtime(runtime_class) {
        Box::new(microsandbox::MicrosandboxRuntime::new())
    } else if is_firecracker_runtime(runtime_class) {
        Box::new(firecracker::FirecrackerRuntime::new())
    } else {
        Box::new(containerd::ContainerdRuntime::new())
    }
}

pub fn is_microsandbox_runtime(runtime_class: &str) -> bool {
    runtime_class.eq_ignore_ascii_case("microsandbox")
}

pub fn is_firecracker_runtime(runtime_class: &str) -> bool {
    runtime_class.eq_ignore_ascii_case("firecracker")
        || runtime_class.eq_ignore_ascii_case("microvm")
}

// ─── containerd / gVisor / kata / wasm (OCI shims) ───────────────────────────

#[tonic::async_trait]
impl SandboxRuntime for containerd::ContainerdRuntime {
    fn name(&self) -> &'static str {
        "containerd"
    }

    fn supports_migration(&self) -> bool {
        true
    }

    async fn create_sandbox(&self, p: &CreateParams) -> Result<(), RuntimeError> {
        // Pull first, then create. A non-empty checkpoint_id means restore.
        containerd::ContainerdRuntime::pull_image(self, &p.image).await?;
        containerd::ContainerdRuntime::create_sandbox(
            self,
            &p.id,
            &p.image,
            &p.runtime_class,
            &p.checkpoint_id,
            &p.snapshotter,
            &p.cpu,
            &p.memory,
        )
        .await?;
        Ok(())
    }

    async fn start_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        containerd::ContainerdRuntime::start_sandbox(self, id).await?;
        Ok(())
    }

    async fn stop_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        containerd::ContainerdRuntime::stop_sandbox(self, id).await?;
        Ok(())
    }

    async fn destroy_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        containerd::ContainerdRuntime::destroy_sandbox(self, id).await?;
        Ok(())
    }

    async fn stream_logs(&self, id: &str, follow: bool, tx: LogTx) -> Result<(), RuntimeError> {
        containerd::ContainerdRuntime::stream_logs(self, id, follow, tx).await?;
        Ok(())
    }

    async fn exec_command(
        &self,
        id: &str,
        command: Vec<String>,
        exec_id: &str,
        tx: ExecTx,
    ) -> Result<(), RuntimeError> {
        containerd::ContainerdRuntime::exec_command(self, id, command, exec_id, tx).await?;
        Ok(())
    }

    async fn checkpoint_sandbox(&self, id: &str) -> Result<String, RuntimeError> {
        let checkpoint_id = containerd::ContainerdRuntime::checkpoint_sandbox(self, id).await?;
        Ok(checkpoint_id)
    }

    async fn pause_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        containerd::ContainerdRuntime::pause_sandbox(self, id).await?;
        Ok(())
    }

    async fn resume_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        containerd::ContainerdRuntime::resume_sandbox(self, id).await?;
        Ok(())
    }
}

// ─── Firecracker microVM ─────────────────────────────────────────────────────

#[tonic::async_trait]
impl SandboxRuntime for firecracker::FirecrackerRuntime {
    fn name(&self) -> &'static str {
        "firecracker"
    }

    async fn create_sandbox(&self, p: &CreateParams) -> Result<(), RuntimeError> {
        firecracker::FirecrackerRuntime::create_sandbox(self, &p.id, &p.image, &p.cpu, &p.memory)
            .await?;
        Ok(())
    }

    async fn start_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        firecracker::FirecrackerRuntime::start_sandbox(self, id).await?;
        Ok(())
    }

    async fn stop_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        firecracker::FirecrackerRuntime::stop_sandbox(self, id).await?;
        Ok(())
    }

    async fn destroy_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        firecracker::FirecrackerRuntime::destroy_sandbox(self, id).await?;
        Ok(())
    }

    async fn stream_logs(&self, id: &str, follow: bool, tx: LogTx) -> Result<(), RuntimeError> {
        firecracker::FirecrackerRuntime::stream_logs(self, id, follow, tx).await?;
        Ok(())
    }

    // exec / checkpoint / pause / resume / migration: not yet supported — the
    // default trait methods report `Unsupported`.
}

// ─── microsandbox (msb CLI, local VM isolation) ──────────────────────────────

#[tonic::async_trait]
impl SandboxRuntime for microsandbox::MicrosandboxRuntime {
    fn name(&self) -> &'static str {
        "microsandbox"
    }

    async fn create_sandbox(&self, p: &CreateParams) -> Result<(), RuntimeError> {
        microsandbox::MicrosandboxRuntime::create_sandbox(
            self,
            &p.id,
            &p.image,
            &p.checkpoint_id,
            &p.cpu,
            &p.memory,
        )
        .await?;
        Ok(())
    }

    async fn start_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        microsandbox::MicrosandboxRuntime::start_sandbox(self, id).await?;
        Ok(())
    }

    async fn stop_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        microsandbox::MicrosandboxRuntime::stop_sandbox(self, id).await?;
        Ok(())
    }

    async fn destroy_sandbox(&self, id: &str) -> Result<(), RuntimeError> {
        microsandbox::MicrosandboxRuntime::destroy_sandbox(self, id).await?;
        Ok(())
    }

    async fn stream_logs(&self, id: &str, follow: bool, tx: LogTx) -> Result<(), RuntimeError> {
        microsandbox::MicrosandboxRuntime::stream_logs(self, id, follow, tx).await?;
        Ok(())
    }

    async fn exec_command(
        &self,
        id: &str,
        command: Vec<String>,
        exec_id: &str,
        tx: ExecTx,
    ) -> Result<(), RuntimeError> {
        let _ = exec_id; // msb tracks its own exec session
        microsandbox::MicrosandboxRuntime::exec_command(self, id, command, tx).await?;
        Ok(())
    }

    // checkpoint / pause / resume / migration: not yet supported — the default
    // trait methods report `Unsupported`.
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_for_dispatches_by_class() {
        assert_eq!(runtime_for("microsandbox").name(), "microsandbox");
        assert_eq!(runtime_for("firecracker").name(), "firecracker");
        assert_eq!(runtime_for("microvm").name(), "firecracker");
        // Everything else — "standard", "gvisor", "secure", "wasm", "" — is an
        // OCI runtime class handled by the containerd backend.
        assert_eq!(runtime_for("standard").name(), "containerd");
        assert_eq!(runtime_for("gvisor").name(), "containerd");
        assert_eq!(runtime_for("").name(), "containerd");
    }

    #[test]
    fn only_checkpoint_capable_backends_migrate() {
        assert!(runtime_for("standard").supports_migration());
        assert!(!runtime_for("firecracker").supports_migration());
        assert!(!runtime_for("microsandbox").supports_migration());
    }

    #[tokio::test]
    async fn unsupported_ops_report_unimplemented_not_internal() {
        // Firecracker has no exec yet; the default trait method must classify
        // it as a capability gap so the gRPC layer returns UNIMPLEMENTED.
        let fc = runtime_for("firecracker");
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let err = fc
            .exec_command("sb-x", vec!["echo".into()], "exec-x", tx)
            .await
            .expect_err("firecracker exec should be unsupported");
        assert!(matches!(err, RuntimeError::Unsupported { .. }));
        assert_eq!(tonic::Status::from(err).code(), tonic::Code::Unimplemented);
    }
}
