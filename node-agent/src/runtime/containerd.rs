use containerd_client::services::v1::{
    containers_client::ContainersClient, images_client::ImagesClient, tasks_client::TasksClient,
    CheckpointTaskRequest, CreateContainerRequest, CreateTaskRequest, DeleteContainerRequest,
    DeleteTaskRequest, ExecProcessRequest, GetImageRequest, KillRequest, PauseTaskRequest,
    ResumeTaskRequest, StartRequest, WaitRequest,
};
use containerd_client::{connect, tonic::Request, with_namespace};
use containerd_prost_types::Any;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::network::cni::CNIManager;

const SOCKET: &str = "/run/containerd/containerd.sock";
const NAMESPACE: &str = "runtime-fabric";
const LOG_BASE: &str = "/var/lib/fabric/logs";
const FIFO_BASE: &str = "/run/fabric/fifo";
const CHECKPOINT_BASE: &str = "/var/lib/fabric/checkpoints";

pub struct ContainerdRuntime {}

impl ContainerdRuntime {
    pub fn new() -> Self {
        ContainerdRuntime {}
    }

    fn resolve_runtime_shim(runtime_class: &str) -> &'static str {
        match runtime_class {
            "sandboxed" | "gvisor" => "io.containerd.runsc.v1",
            "secure" => "io.containerd.kata.v2",
            "wasm" => "io.containerd.wasmtime.v1",
            _ => "io.containerd.runc.v2",
        }
    }

    pub fn log_dir(id: &str) -> String {
        format!("{}/{}", LOG_BASE, id)
    }

    fn fifo_dir(id: &str) -> String {
        format!("{}/{}", FIFO_BASE, id)
    }

    fn normalize_image_ref(image: &str) -> String {
        let first = image.split('/').next().unwrap_or_default();
        let has_registry = first.contains('.') || first.contains(':') || first == "localhost";
        if has_registry {
            return image.to_string();
        }
        if image.contains('/') {
            format!("docker.io/{}", image)
        } else {
            format!("docker.io/library/{}", image)
        }
    }

    /// Returns true if the image is already present in the containerd image store.
    pub async fn image_exists(&self, image: &str) -> bool {
        let image = Self::normalize_image_ref(image);
        let channel = match connect(SOCKET).await {
            Ok(c) => c,
            Err(_) => return false,
        };
        let mut images_client = ImagesClient::new(channel);
        let req = GetImageRequest { name: image };
        images_client
            .get(with_namespace!(req, NAMESPACE))
            .await
            .is_ok()
    }

    /// Pull an image into the containerd cache via `ctr`.
    pub async fn pull_image(&self, image: &str) -> anyhow::Result<()> {
        let image = Self::normalize_image_ref(image);
        let start = std::time::Instant::now();
        tracing::info!(image = image, "Pulling image");
        let status = tokio::process::Command::new("ctr")
            .args(["--namespace", NAMESPACE, "images", "pull", &image])
            .status()
            .await?;
        if !status.success() {
            return Err(anyhow::anyhow!("ctr images pull failed for {}", image));
        }
        crate::metrics::IMAGE_PULL_SECONDS
            .with_label_values(&[&image])
            .observe(start.elapsed().as_secs_f64());
        Ok(())
    }

    /// Create a container record in containerd (does not start the process).
    /// If checkpoint_id is non-empty, the OCI spec is annotated for CRIU restore.
    pub async fn create_sandbox(
        &self,
        id: &str,
        image: &str,
        runtime_class: &str,
        checkpoint_id: &str,
        snapshotter: &str,
        cpu: &str,
        memory: &str,
    ) -> anyhow::Result<()> {
        let image = Self::normalize_image_ref(image);
        let shim = Self::resolve_runtime_shim(runtime_class);
        let sn = if snapshotter.is_empty() {
            "overlayfs"
        } else {
            snapshotter
        };

        tracing::info!(
            sandbox_id = id,
            image = image,
            shim = shim,
            snapshotter = sn,
            cpu = cpu,
            memory = memory,
            "Creating sandbox container"
        );

        // Ensure the image is present before trying to create the container.
        if !self.image_exists(&image).await {
            tracing::info!(image = image, "Image not in cache — pulling");
            self.pull_image(&image).await?;
        }

        // Set up log directory so stream_logs has a target immediately.
        tokio::fs::create_dir_all(Self::log_dir(id)).await?;

        let cpu_quota = parse_cpu_to_quota(cpu);
        let mem_bytes = parse_memory_to_bytes(memory);
        let oci_spec = build_oci_spec(cpu_quota, mem_bytes, checkpoint_id);

        let spec_any = Any {
            type_url: "types.containerd.io/opencontainers/runtime-spec/1/Spec".to_string(),
            value: serde_json::to_vec(&oci_spec)?,
        };

        let channel = connect(SOCKET).await?;
        let mut containers_client = ContainersClient::new(channel);

        let req = CreateContainerRequest {
            container: Some(containerd_client::services::v1::Container {
                id: id.to_string(),
                image,
                runtime: Some(containerd_client::services::v1::container::Runtime {
                    name: shim.to_string(),
                    ..Default::default()
                }),
                snapshotter: sn.to_string(),
                spec: Some(spec_any),
                ..Default::default()
            }),
        };

        containers_client
            .create(with_namespace!(req, NAMESPACE))
            .await
            .map_err(|e| anyhow::anyhow!("containerd Create failed: {}", e))?;

        // Per-tenant CNI bridge.
        let cni = CNIManager::new("/etc/cni/net.d".into(), "/opt/cni/bin".into());
        let subnet = if runtime_class == "standard" {
            "10.101.1.0/24"
        } else {
            "10.101.2.0/24"
        };
        cni.setup_sandbox_network(id, "tenant-1", subnet)?;

        Ok(())
    }

    /// Create FIFOs, spawn readers (FIFO → log file), then create+start the containerd task.
    pub async fn start_sandbox(&self, id: &str) -> anyhow::Result<()> {
        tracing::info!(sandbox_id = id, "Starting sandbox task");

        let fifo_dir = Self::fifo_dir(id);
        let log_dir = Self::log_dir(id);
        tokio::fs::create_dir_all(&fifo_dir).await?;
        tokio::fs::create_dir_all(&log_dir).await?;

        let stdout_fifo = format!("{}/stdout", fifo_dir);
        let stderr_fifo = format!("{}/stderr", fifo_dir);
        let stdout_log = format!("{}/stdout.log", log_dir);
        let stderr_log = format!("{}/stderr.log", log_dir);

        mkfifo(&stdout_fifo)?;
        mkfifo(&stderr_fifo)?;

        // Background readers forward bytes from the containerd-written FIFOs to log files.
        spawn_fifo_reader(stdout_fifo.clone(), stdout_log);
        spawn_fifo_reader(stderr_fifo.clone(), stderr_log);

        let channel = connect(SOCKET).await?;
        let mut tasks_client = TasksClient::new(channel);

        let create_req = CreateTaskRequest {
            container_id: id.to_string(),
            stdout: stdout_fifo,
            stderr: stderr_fifo,
            ..Default::default()
        };
        tasks_client
            .create(with_namespace!(create_req, NAMESPACE))
            .await
            .map_err(|e| anyhow::anyhow!("CreateTask failed: {}", e))?;

        let start_req = StartRequest {
            container_id: id.to_string(),
            ..Default::default()
        };
        tasks_client
            .start(with_namespace!(start_req, NAMESPACE))
            .await
            .map_err(|e| anyhow::anyhow!("StartTask failed: {}", e))?;

        Ok(())
    }

    /// Send SIGTERM to the running task.
    pub async fn stop_sandbox(&self, id: &str) -> anyhow::Result<()> {
        tracing::info!(sandbox_id = id, "Stopping sandbox (SIGTERM)");

        let channel = connect(SOCKET).await?;
        let mut tasks_client = TasksClient::new(channel);

        let req = KillRequest {
            container_id: id.to_string(),
            signal: 15, // SIGTERM
            ..Default::default()
        };
        tasks_client
            .kill(with_namespace!(req, NAMESPACE))
            .await
            .map_err(|e| anyhow::anyhow!("kill(SIGTERM) failed: {}", e))?;

        Ok(())
    }

    /// Freeze the task via cgroups (warm pool / snapshot use-case).
    pub async fn pause_sandbox(&self, id: &str) -> anyhow::Result<()> {
        tracing::info!(sandbox_id = id, "Pausing sandbox");

        let channel = connect(SOCKET).await?;
        let mut tasks_client = TasksClient::new(channel);

        let req = PauseTaskRequest {
            container_id: id.to_string(),
        };
        tasks_client
            .pause(with_namespace!(req, NAMESPACE))
            .await
            .map_err(|e| anyhow::anyhow!("pause failed: {}", e))?;

        Ok(())
    }

    /// Unfreeze a previously paused task (warm pool claim).
    pub async fn resume_sandbox(&self, id: &str) -> anyhow::Result<()> {
        tracing::info!(sandbox_id = id, "Resuming sandbox");

        let channel = connect(SOCKET).await?;
        let mut tasks_client = TasksClient::new(channel);

        let req = ResumeTaskRequest {
            container_id: id.to_string(),
        };
        tasks_client
            .resume(with_namespace!(req, NAMESPACE))
            .await
            .map_err(|e| anyhow::anyhow!("resume failed: {}", e))?;

        Ok(())
    }

    /// Execute a command inside a running sandbox, streaming stdout/stderr to `tx`.
    /// The final ExecOutput carries the real exit_code.
    pub async fn exec_command(
        &self,
        id: &str,
        command: Vec<String>,
        exec_id: &str,
        tx: tokio::sync::mpsc::Sender<Result<crate::api::ExecOutput, tonic::Status>>,
    ) -> anyhow::Result<()> {
        let fifo_dir = format!("/tmp/fabric-exec-{}", exec_id);
        let stdout_fifo = format!("{}/stdout", fifo_dir);
        let stderr_fifo = format!("{}/stderr", fifo_dir);

        tokio::fs::create_dir_all(&fifo_dir).await?;
        mkfifo(&stdout_fifo)?;
        mkfifo(&stderr_fifo)?;

        // Spawn stdout reader → tx
        {
            let path = stdout_fifo.clone();
            let tx2 = tx.clone();
            tokio::spawn(async move {
                if let Ok(mut f) = open_fifo_rdwr(&path).await {
                    pipe_to_channel(&mut f, false, tx2).await;
                }
            });
        }

        // Spawn stderr reader → tx
        {
            let path = stderr_fifo.clone();
            let tx2 = tx.clone();
            tokio::spawn(async move {
                if let Ok(mut f) = open_fifo_rdwr(&path).await {
                    pipe_to_channel(&mut f, true, tx2).await;
                }
            });
        }

        let channel = connect(SOCKET).await?;
        let mut tasks_client = TasksClient::new(channel);

        let process_json = serde_json::json!({
            "args":  command,
            "env":   ["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"],
            "cwd":   "/",
            "user":  { "uid": 0, "gid": 0 },
            "noNewPrivileges": true,
        });
        let spec = Any {
            type_url: "types.containerd.io/opencontainers/runtime-spec/1/Spec".to_string(),
            value: serde_json::to_vec(&serde_json::json!({ "process": process_json }))?,
        };

        let exec_req = ExecProcessRequest {
            container_id: id.to_string(),
            stdin: String::new(),
            stdout: stdout_fifo,
            stderr: stderr_fifo,
            terminal: false,
            spec: Some(spec),
            exec_id: exec_id.to_string(),
        };
        tasks_client
            .exec(with_namespace!(exec_req, NAMESPACE))
            .await
            .map_err(|e| anyhow::anyhow!("exec failed: {}", e))?;

        let start_req = StartRequest {
            container_id: id.to_string(),
            exec_id: exec_id.to_string(),
        };
        tasks_client
            .start(with_namespace!(start_req, NAMESPACE))
            .await
            .map_err(|e| anyhow::anyhow!("start exec failed: {}", e))?;

        // Wait for the exec process to exit, then emit a final chunk with the real exit_code.
        let wait_req = WaitRequest {
            container_id: id.to_string(),
            exec_id: exec_id.to_string(),
        };
        let wait_resp = tasks_client
            .wait(with_namespace!(wait_req, NAMESPACE))
            .await
            .map_err(|e| anyhow::anyhow!("wait failed: {}", e))?;

        let exit_code = wait_resp.into_inner().exit_status as i32;
        let _ = tx
            .send(Ok(crate::api::ExecOutput {
                data: vec![],
                is_stderr: false,
                exit_code,
            }))
            .await;

        // Clean up temp FIFOs.
        let _ = tokio::fs::remove_dir_all(&fifo_dir).await;

        Ok(())
    }

    /// Tail the sandbox stdout log file, optionally following new writes.
    pub async fn stream_logs(
        &self,
        id: &str,
        follow: bool,
        tx: tokio::sync::mpsc::Sender<Result<crate::api::LogChunk, tonic::Status>>,
    ) -> anyhow::Result<()> {
        let log_path = format!("{}/stdout.log", Self::log_dir(id));

        // Wait up to 5 s for the log file to appear (sandbox may still be starting).
        let mut waited_ms = 0u64;
        while !tokio::fs::try_exists(&log_path).await.unwrap_or(false) {
            if waited_ms >= 5_000 {
                return Err(anyhow::anyhow!(
                    "log file not found for sandbox {} after 5s",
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
                    let chunk = crate::api::LogChunk {
                        data: buf[..n].to_vec(),
                        is_stderr: false,
                    };
                    if tx.send(Ok(chunk)).await.is_err() {
                        break;
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// Checkpoint the running task with CRIU via containerd.
    pub async fn checkpoint_sandbox(&self, id: &str) -> anyhow::Result<String> {
        let checkpoint_id = format!("ckpt-{}", uuid::Uuid::new_v4());
        let path = format!("{}/{}", CHECKPOINT_BASE, checkpoint_id);
        tokio::fs::create_dir_all(&path).await?;

        tracing::info!(
            sandbox_id = id,
            checkpoint_id = checkpoint_id,
            "Checkpointing sandbox"
        );

        let channel = connect(SOCKET).await?;
        let mut tasks_client = TasksClient::new(channel);

        let req = CheckpointTaskRequest {
            container_id: id.to_string(),
            parent_checkpoint: String::new(),
            options: None,
        };
        tasks_client
            .checkpoint(with_namespace!(req, NAMESPACE))
            .await
            .map_err(|e| anyhow::anyhow!("checkpoint failed: {}", e))?;

        Ok(checkpoint_id)
    }

    /// Destroy: SIGKILL → delete task → delete container → teardown network.
    pub async fn destroy_sandbox(&self, id: &str) -> anyhow::Result<()> {
        tracing::info!(sandbox_id = id, "Destroying sandbox");

        let cni = CNIManager::new("/etc/cni/net.d".into(), "/opt/cni/bin".into());
        let _ = cni.teardown_sandbox_network(id);

        let channel = connect(SOCKET).await?;
        let mut tasks_client = TasksClient::new(channel.clone());
        let mut containers_client = ContainersClient::new(channel);

        // SIGKILL – ignore error if task already exited.
        let kill_req = KillRequest {
            container_id: id.to_string(),
            signal: 9,
            ..Default::default()
        };
        let _ = tasks_client
            .kill(with_namespace!(kill_req, NAMESPACE))
            .await;

        tokio::time::sleep(Duration::from_millis(300)).await;

        let del_task = DeleteTaskRequest {
            container_id: id.to_string(),
            ..Default::default()
        };
        let _ = tasks_client
            .delete(with_namespace!(del_task, NAMESPACE))
            .await;

        let del_cont = DeleteContainerRequest { id: id.to_string() };
        let _ = containers_client
            .delete(with_namespace!(del_cont, NAMESPACE))
            .await;

        // Remove FIFOs; keep log files for post-mortem inspection.
        let _ = tokio::fs::remove_dir_all(Self::fifo_dir(id)).await;

        Ok(())
    }
}

// ─── helpers ────────────────────────────────────────────────────────────────

/// Create a named pipe, ignoring EEXIST.
fn mkfifo(path: &str) -> anyhow::Result<()> {
    use std::ffi::CString;
    let c_path = CString::new(path)?;
    let ret = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
    if ret != 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(err.into());
        }
    }
    Ok(())
}

/// Open a FIFO with O_RDWR so the open doesn't block waiting for a writer.
async fn open_fifo_rdwr(path: &str) -> std::io::Result<tokio::fs::File> {
    tokio::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_RDWR)
        .open(path)
        .await
}

/// Read all bytes from `reader` and forward them as ExecOutput chunks to `tx`.
async fn pipe_to_channel(
    reader: &mut tokio::fs::File,
    is_stderr: bool,
    tx: tokio::sync::mpsc::Sender<Result<crate::api::ExecOutput, tonic::Status>>,
) {
    let mut buf = vec![0u8; 4096];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => tokio::time::sleep(Duration::from_millis(10)).await,
            Ok(n) => {
                let out = crate::api::ExecOutput {
                    data: buf[..n].to_vec(),
                    is_stderr,
                    exit_code: 0,
                };
                if tx.send(Ok(out)).await.is_err() {
                    break;
                }
            }
            Err(_) => break,
        }
    }
}

/// Continuously read from a FIFO and append to a log file.
/// Uses O_RDWR on the FIFO so the open is non-blocking.
fn spawn_fifo_reader(fifo_path: String, log_path: String) {
    tokio::spawn(async move {
        let mut fifo = match open_fifo_rdwr(&fifo_path).await {
            Ok(f) => f,
            Err(e) => {
                tracing::error!("Failed to open FIFO {}: {}", fifo_path, e);
                return;
            }
        };

        let mut log = match tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .await
        {
            Ok(f) => f,
            Err(e) => {
                tracing::error!("Failed to open log file {}: {}", log_path, e);
                return;
            }
        };

        let mut buf = vec![0u8; 8192];
        loop {
            match fifo.read(&mut buf).await {
                Ok(0) => tokio::time::sleep(Duration::from_millis(10)).await,
                Ok(n) => {
                    if log.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
}

// ─── OCI spec builders ──────────────────────────────────────────────────────

fn parse_cpu_to_quota(cpu: &str) -> i64 {
    // cgroup CPU quota values are expressed in microseconds for a 100 ms period.
    if cpu.ends_with('m') {
        let millis: i64 = cpu.trim_end_matches('m').parse().unwrap_or(500);
        millis * 100
    } else {
        let cores: i64 = cpu.parse().unwrap_or(1);
        cores * 100_000
    }
}

fn parse_memory_to_bytes(mem: &str) -> i64 {
    if mem.ends_with("Gi") {
        mem.trim_end_matches("Gi").parse::<i64>().unwrap_or(1) * 1024 * 1024 * 1024
    } else if mem.ends_with("Mi") {
        mem.trim_end_matches("Mi").parse::<i64>().unwrap_or(512) * 1024 * 1024
    } else {
        512 * 1024 * 1024
    }
}

pub fn build_oci_spec(cpu_quota: i64, mem_bytes: i64, checkpoint_id: &str) -> serde_json::Value {
    let mut spec = serde_json::json!({
        "ociVersion": "1.0.2",
        "process": {
            "user": { "uid": 0, "gid": 0 },
            "args": ["/bin/sh"],
            "env":  ["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"],
            "cwd":  "/",
            "noNewPrivileges": true,
        },
        "root": { "path": "rootfs", "readonly": false },
        "linux": {
            "resources": {
                "cpu":    { "quota": cpu_quota, "period": 100_000_u64 },
                "memory": { "limit": mem_bytes },
            },
            "namespaces": [
                { "type": "pid"     },
                { "type": "ipc"     },
                { "type": "uts"     },
                { "type": "mount"   },
                { "type": "network" },
            ],
        },
    });

    if !checkpoint_id.is_empty() {
        spec["annotations"] = serde_json::json!({
            "io.containerd.checkpoint.path":
                format!("{}/{}", CHECKPOINT_BASE, checkpoint_id)
        });
    }

    spec
}

// ─── unit tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_cpu_millis() {
        assert_eq!(parse_cpu_to_quota("500m"), 50_000);
        assert_eq!(parse_cpu_to_quota("1000m"), 100_000);
        assert_eq!(parse_cpu_to_quota("2"), 200_000);
        assert_eq!(parse_cpu_to_quota("4"), 400_000);
    }

    #[test]
    fn test_parse_memory_bytes() {
        assert_eq!(parse_memory_to_bytes("512Mi"), 512 * 1024 * 1024);
        assert_eq!(parse_memory_to_bytes("1024Mi"), 1024 * 1024 * 1024);
        assert_eq!(parse_memory_to_bytes("2Gi"), 2 * 1024 * 1024 * 1024);
    }

    #[test]
    fn test_build_oci_spec_basic() {
        let spec = build_oci_spec(50_000, 512 * 1024 * 1024, "");
        assert_eq!(spec["ociVersion"], "1.0.2");
        assert_eq!(spec["linux"]["resources"]["cpu"]["quota"], 50_000);
        assert_eq!(spec["linux"]["resources"]["cpu"]["period"], 100_000);
        assert_eq!(
            spec["linux"]["resources"]["memory"]["limit"],
            512 * 1024 * 1024
        );
        // No checkpoint annotation when checkpoint_id is empty.
        assert!(spec.get("annotations").is_none());
    }

    #[test]
    fn test_build_oci_spec_with_checkpoint() {
        let spec = build_oci_spec(50_000, 512 * 1024 * 1024, "ckpt-abc");
        let annotation = spec["annotations"]["io.containerd.checkpoint.path"]
            .as_str()
            .unwrap_or("");
        assert!(
            annotation.contains("ckpt-abc"),
            "annotation should reference checkpoint id"
        );
    }

    #[test]
    fn test_resolve_runtime_shim() {
        assert_eq!(
            ContainerdRuntime::resolve_runtime_shim("standard"),
            "io.containerd.runc.v2"
        );
        assert_eq!(
            ContainerdRuntime::resolve_runtime_shim("sandboxed"),
            "io.containerd.runsc.v1"
        );
        assert_eq!(
            ContainerdRuntime::resolve_runtime_shim("gvisor"),
            "io.containerd.runsc.v1"
        );
        assert_eq!(
            ContainerdRuntime::resolve_runtime_shim("secure"),
            "io.containerd.kata.v2"
        );
        assert_eq!(
            ContainerdRuntime::resolve_runtime_shim("wasm"),
            "io.containerd.wasmtime.v1"
        );
        assert_eq!(
            ContainerdRuntime::resolve_runtime_shim("unknown"),
            "io.containerd.runc.v2"
        );
    }

    #[test]
    fn test_mkfifo_idempotent() {
        let path = format!("/tmp/test-fifo-{}", uuid::Uuid::new_v4());
        // First call creates it.
        mkfifo(&path).expect("first mkfifo should succeed");
        // Second call on same path must not error (EEXIST is ignored).
        mkfifo(&path).expect("second mkfifo should be idempotent");
        let _ = std::fs::remove_file(&path);
    }
}
