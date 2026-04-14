use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::signal;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{transport::Server, Request, Response, Status};

pub mod metrics;
pub mod network;
pub mod registrar;
pub mod runtime;
pub mod security;
pub mod storage;
pub mod tools;

pub mod api {
    tonic::include_proto!("runtime_fabric.api.v1");
}

use api::sandbox_service_server::{SandboxService, SandboxServiceServer};
use api::{
    CheckpointChunk, CheckpointRequest, CheckpointResponse, CreateSandboxRequest,
    CreateSandboxResponse, DestroySandboxRequest, DestroySandboxResponse, ExecOutput, ExecRequest,
    LogChunk, MigrateRequest, MigrateResponse, PauseSandboxRequest, PauseSandboxResponse,
    ResumeSandboxRequest, ResumeSandboxResponse, Sandbox, SandboxStatus, StartSandboxRequest,
    StartSandboxResponse, StopSandboxRequest, StopSandboxResponse, StreamLogsRequest,
    TransferResponse,
};

// ─── per-sandbox metadata stored in the service ────────────────────────────

#[derive(Clone)]
struct SandboxMeta {
    image: String,
    runtime_class: String,
    tenant_id: String,
    log_dir: String,
    created_at: Instant,
    running: bool,
    paused: bool,
}

// ─── service ────────────────────────────────────────────────────────────────

pub struct NodeAgentService {
    sandboxes: Arc<RwLock<HashMap<String, SandboxMeta>>>,
}

impl NodeAgentService {
    pub fn new() -> Self {
        Self {
            sandboxes: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn insert_meta(&self, id: &str, meta: SandboxMeta) {
        self.sandboxes.write().unwrap().insert(id.to_string(), meta);
    }

    fn get_meta(&self, id: &str) -> Option<SandboxMeta> {
        self.sandboxes.read().unwrap().get(id).cloned()
    }

    fn mark_running(&self, id: &str) -> Option<SandboxMeta> {
        let mut sandboxes = self.sandboxes.write().unwrap();
        let meta = sandboxes.get_mut(id)?;
        meta.running = true;
        meta.paused = false;
        Some(meta.clone())
    }

    fn mark_paused(&self, id: &str) -> Option<SandboxMeta> {
        let mut sandboxes = self.sandboxes.write().unwrap();
        let meta = sandboxes.get_mut(id)?;
        meta.paused = true;
        Some(meta.clone())
    }

    fn mark_resumed(&self, id: &str) -> Option<SandboxMeta> {
        let mut sandboxes = self.sandboxes.write().unwrap();
        let meta = sandboxes.get_mut(id)?;
        meta.running = true;
        meta.paused = false;
        Some(meta.clone())
    }

    fn remove_meta(&self, id: &str) -> Option<SandboxMeta> {
        self.sandboxes.write().unwrap().remove(id)
    }
}

#[tonic::async_trait]
impl SandboxService for NodeAgentService {
    // ── create ──────────────────────────────────────────────────────────────

    async fn create_sandbox(
        &self,
        request: Request<CreateSandboxRequest>,
    ) -> Result<Response<CreateSandboxResponse>, Status> {
        let req = request.into_inner();

        // Use caller-assigned ID when provided; otherwise generate one.
        let sandbox_id = if req.sandbox_id.is_empty() {
            format!("sb-{}", &uuid::Uuid::new_v4().to_string()[..8])
        } else {
            req.sandbox_id.clone()
        };

        let spec = req
            .spec
            .ok_or_else(|| Status::invalid_argument("spec is required"))?;

        tracing::info!(
            sandbox_id = sandbox_id,
            image = spec.image,
            runtime_class = spec.runtime_class,
            tenant_id = spec.tenant_id,
            "CreateSandbox"
        );
        let runtime_class = spec.runtime_class.clone();
        if is_microsandbox_runtime(&runtime_class) {
            runtime::microsandbox::MicrosandboxRuntime::new()
                .create_sandbox(
                    &sandbox_id,
                    &spec.image,
                    &spec.checkpoint_id,
                    &spec.cpu,
                    &spec.memory,
                )
                .await
                .map_err(|e| Status::internal(format!("microsandbox create failed: {}", e)))?;
        } else if is_firecracker_runtime(&runtime_class) {
            runtime::firecracker::FirecrackerRuntime::new()
                .create_sandbox(&sandbox_id, &spec.image, &spec.cpu, &spec.memory)
                .await
                .map_err(|e| Status::internal(format!("firecracker create failed: {}", e)))?;
        } else {
            let crt = runtime::containerd::ContainerdRuntime::new();
            crt.pull_image(&spec.image)
                .await
                .map_err(|e| Status::internal(format!("pull_image failed: {}", e)))?;

            // If a checkpoint_id is provided, we're restoring — the OCI spec will carry
            // the CRIU image path annotation; otherwise this is a cold create.
            crt.create_sandbox(
                &sandbox_id,
                &spec.image,
                &spec.runtime_class,
                &spec.checkpoint_id,
                &spec.snapshotter,
                &spec.cpu,
                &spec.memory,
            )
            .await
            .map_err(|e| Status::internal(format!("create_sandbox failed: {}", e)))?;
        }

        // Tool injection
        if !spec.tools.is_empty() {
            let mounter = tools::ToolMounter::new("/opt/fabric/tools".into());
            mounter
                .mount_tools(&sandbox_id, &spec.tools)
                .map_err(|e| Status::internal(format!("tool mount failed: {}", e)))?;
        }

        // Persist metadata for use by stream_logs / exec_command
        metrics::SANDBOX_CREATE_TOTAL
            .with_label_values(&[&spec.runtime_class, &spec.tenant_id])
            .inc();
        self.insert_meta(
            &sandbox_id,
            SandboxMeta {
                image: spec.image.clone(),
                runtime_class: spec.runtime_class.clone(),
                tenant_id: spec.tenant_id.clone(),
                log_dir: runtime::containerd::ContainerdRuntime::log_dir(&sandbox_id),
                created_at: Instant::now(),
                running: false,
                paused: false,
            },
        );

        Ok(Response::new(CreateSandboxResponse {
            sandbox: Some(Sandbox {
                id: sandbox_id,
                spec: Some(spec),
                status: SandboxStatus::Pending as i32,
                node_id: std::env::var("NODE_ID").unwrap_or_else(|_| "local-node".into()),
                created_at: String::new(),
            }),
        }))
    }

    // ── start ───────────────────────────────────────────────────────────────

    async fn start_sandbox(
        &self,
        request: Request<StartSandboxRequest>,
    ) -> Result<Response<StartSandboxResponse>, Status> {
        let req = request.into_inner();
        tracing::info!(sandbox_id = req.id, "StartSandbox");

        let runtime_class = self
            .get_meta(&req.id)
            .map(|meta| meta.runtime_class)
            .unwrap_or_else(|| "standard".into());
        if is_microsandbox_runtime(&runtime_class) {
            runtime::microsandbox::MicrosandboxRuntime::new()
                .start_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("microsandbox start failed: {}", e)))?;
        } else if is_firecracker_runtime(&runtime_class) {
            runtime::firecracker::FirecrackerRuntime::new()
                .start_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("firecracker start failed: {}", e)))?;
        } else {
            runtime::containerd::ContainerdRuntime::new()
                .start_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("start_sandbox failed: {}", e)))?;
        }

        if let Some(meta) = self.mark_running(&req.id) {
            metrics::SANDBOX_STARTUP_SECONDS
                .with_label_values(&[meta.runtime_class.as_str()])
                .observe(meta.created_at.elapsed().as_secs_f64());
            metrics::SANDBOX_ACTIVE.inc();
        }

        Ok(Response::new(StartSandboxResponse { sandbox: None }))
    }

    // ── stop ────────────────────────────────────────────────────────────────

    async fn stop_sandbox(
        &self,
        request: Request<StopSandboxRequest>,
    ) -> Result<Response<StopSandboxResponse>, Status> {
        let req = request.into_inner();
        tracing::info!(sandbox_id = req.id, "StopSandbox");

        let runtime_class = self
            .get_meta(&req.id)
            .map(|meta| meta.runtime_class)
            .unwrap_or_else(|| "standard".into());
        if is_microsandbox_runtime(&runtime_class) {
            runtime::microsandbox::MicrosandboxRuntime::new()
                .stop_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("microsandbox stop failed: {}", e)))?;
        } else if is_firecracker_runtime(&runtime_class) {
            runtime::firecracker::FirecrackerRuntime::new()
                .stop_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("firecracker stop failed: {}", e)))?;
        } else {
            runtime::containerd::ContainerdRuntime::new()
                .stop_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("stop_sandbox failed: {}", e)))?;
        }

        Ok(Response::new(StopSandboxResponse { sandbox: None }))
    }

    // ── destroy ─────────────────────────────────────────────────────────────

    async fn destroy_sandbox(
        &self,
        request: Request<DestroySandboxRequest>,
    ) -> Result<Response<DestroySandboxResponse>, Status> {
        let req = request.into_inner();
        tracing::info!(sandbox_id = req.id, "DestroySandbox");
        let runtime_class = self
            .get_meta(&req.id)
            .map(|meta| meta.runtime_class)
            .unwrap_or_else(|| "standard".into());

        // Offload any artefacts before the container is torn down.
        let artifact_src = format!("/var/lib/fabric/artifacts/{}/workspace", req.id);
        let artifact_dst = format!("/var/lib/fabric/artifacts/{}/saved", req.id);
        let _ = tokio::fs::create_dir_all(&artifact_dst).await;
        if let Ok(mut entries) = tokio::fs::read_dir(&artifact_src).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                let dest = format!("{}/{}", artifact_dst, entry.file_name().to_string_lossy());
                let _ = tokio::fs::rename(entry.path(), dest).await;
            }
        }

        if is_microsandbox_runtime(&runtime_class) {
            runtime::microsandbox::MicrosandboxRuntime::new()
                .destroy_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("microsandbox destroy failed: {}", e)))?;
        } else if is_firecracker_runtime(&runtime_class) {
            runtime::firecracker::FirecrackerRuntime::new()
                .destroy_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("firecracker destroy failed: {}", e)))?;
        } else {
            runtime::containerd::ContainerdRuntime::new()
                .destroy_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("destroy_sandbox failed: {}", e)))?;
        }

        if let Some(meta) = self.remove_meta(&req.id) {
            metrics::SANDBOX_DESTROY_TOTAL
                .with_label_values(&[meta.runtime_class.as_str()])
                .inc();
            if meta.paused {
                metrics::WARM_POOL_SIZE.dec();
            } else if meta.running {
                metrics::SANDBOX_ACTIVE.dec();
            }
        }

        Ok(Response::new(DestroySandboxResponse { sandbox: None }))
    }

    // ── stream logs ─────────────────────────────────────────────────────────

    type StreamLogsStream = ReceiverStream<Result<LogChunk, Status>>;

    async fn stream_logs(
        &self,
        request: Request<StreamLogsRequest>,
    ) -> Result<Response<Self::StreamLogsStream>, Status> {
        let req = request.into_inner();
        let follow = req.follow;
        let id = req.id.clone();

        tracing::info!(sandbox_id = id, follow = follow, "StreamLogs");

        let (tx, rx) = mpsc::channel(32);

        let runtime_class = self
            .get_meta(&id)
            .map(|meta| meta.runtime_class)
            .unwrap_or_else(|| "standard".into());
        tokio::spawn(async move {
            let result = if is_microsandbox_runtime(&runtime_class) {
                runtime::microsandbox::MicrosandboxRuntime::new()
                    .stream_logs(&id, follow, tx.clone())
                    .await
            } else if is_firecracker_runtime(&runtime_class) {
                runtime::firecracker::FirecrackerRuntime::new()
                    .stream_logs(&id, follow, tx.clone())
                    .await
            } else {
                runtime::containerd::ContainerdRuntime::new()
                    .stream_logs(&id, follow, tx.clone())
                    .await
            };
            if let Err(e) = result {
                let _ = tx.send(Err(Status::internal(e.to_string()))).await;
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    // ── exec ────────────────────────────────────────────────────────────────

    type ExecCommandStream = ReceiverStream<Result<ExecOutput, Status>>;

    async fn exec_command(
        &self,
        request: Request<ExecRequest>,
    ) -> Result<Response<Self::ExecCommandStream>, Status> {
        let req = request.into_inner();
        let id = req.id.clone();
        let command = req.command.clone();
        let exec_id = format!("exec-{}", &uuid::Uuid::new_v4().to_string()[..8]);

        tracing::info!(sandbox_id = id, command = ?command, "ExecCommand");

        let (tx, rx) = mpsc::channel(32);

        let runtime_class = self
            .get_meta(&id)
            .map(|meta| meta.runtime_class)
            .unwrap_or_else(|| "standard".into());
        tokio::spawn(async move {
            let result = if is_microsandbox_runtime(&runtime_class) {
                runtime::microsandbox::MicrosandboxRuntime::new()
                    .exec_command(&id, command, tx.clone())
                    .await
            } else if is_firecracker_runtime(&runtime_class) {
                Err(anyhow::anyhow!(
                    "firecracker runtime does not support exec yet"
                ))
            } else {
                runtime::containerd::ContainerdRuntime::new()
                    .exec_command(&id, command, &exec_id, tx.clone())
                    .await
            };
            if let Err(e) = result {
                let _ = tx.send(Err(Status::internal(e.to_string()))).await;
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    // ── checkpoint ──────────────────────────────────────────────────────────

    async fn checkpoint_sandbox(
        &self,
        request: Request<CheckpointRequest>,
    ) -> Result<Response<CheckpointResponse>, Status> {
        let req = request.into_inner();
        tracing::info!(sandbox_id = req.id, "CheckpointSandbox");
        if self
            .get_meta(&req.id)
            .map(|meta| is_microsandbox_runtime(&meta.runtime_class))
            .unwrap_or(false)
        {
            let checkpoint_id = runtime::microsandbox::MicrosandboxRuntime::new()
                .checkpoint_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("checkpoint failed: {}", e)))?;
            return Ok(Response::new(CheckpointResponse { checkpoint_id }));
        }
        if self
            .get_meta(&req.id)
            .map(|meta| is_firecracker_runtime(&meta.runtime_class))
            .unwrap_or(false)
        {
            return Err(Status::unimplemented(
                "firecracker runtime does not support checkpointing yet",
            ));
        }

        let checkpoint_id = runtime::containerd::ContainerdRuntime::new()
            .checkpoint_sandbox(&req.id)
            .await
            .map_err(|e| Status::internal(format!("checkpoint failed: {}", e)))?;

        Ok(Response::new(CheckpointResponse { checkpoint_id }))
    }

    // ── migrate ─────────────────────────────────────────────────────────────

    async fn migrate_sandbox(
        &self,
        request: Request<MigrateRequest>,
    ) -> Result<Response<MigrateResponse>, Status> {
        let req = request.into_inner();
        if self
            .get_meta(&req.id)
            .map(|meta| is_microsandbox_runtime(&meta.runtime_class))
            .unwrap_or(false)
        {
            return Err(Status::unimplemented(
                "microsandbox runtime does not support live migration yet",
            ));
        }
        if self
            .get_meta(&req.id)
            .map(|meta| is_firecracker_runtime(&meta.runtime_class))
            .unwrap_or(false)
        {
            return Err(Status::unimplemented(
                "firecracker runtime does not support live migration yet",
            ));
        }
        tracing::info!(
            sandbox_id = req.id,
            target = req.target_node_id,
            "MigrateSandbox: checkpointing and streaming to target"
        );

        // 1. Checkpoint locally.
        let checkpoint_id = runtime::containerd::ContainerdRuntime::new()
            .checkpoint_sandbox(&req.id)
            .await
            .map_err(|e| Status::internal(format!("checkpoint failed: {}", e)))?;

        let checkpoint_path = format!(
            "/var/lib/fabric/checkpoints/{}/checkpoint.bin",
            checkpoint_id
        );

        // 2. Stream checkpoint bytes to target node.
        let mut client = api::sandbox_service_client::SandboxServiceClient::connect(format!(
            "http://{}",
            req.target_node_id
        ))
        .await
        .map_err(|e| Status::internal(format!("failed to connect to target: {}", e)))?;

        let (chunk_tx, chunk_rx) = mpsc::channel::<CheckpointChunk>(16);

        // Read checkpoint file and stream chunks.
        tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            if let Ok(mut file) = tokio::fs::File::open(&checkpoint_path).await {
                let mut buf = vec![0u8; 1024 * 1024]; // 1 MiB chunks
                let mut seq = 0usize;
                loop {
                    match file.read(&mut buf).await {
                        Ok(0) => {
                            // Send a final empty chunk to signal end.
                            let _ = chunk_tx
                                .send(CheckpointChunk {
                                    id: format!("{}-{}", checkpoint_id, seq),
                                    data: vec![],
                                    is_last: true,
                                })
                                .await;
                            break;
                        }
                        Ok(n) => {
                            seq += 1;
                            if chunk_tx
                                .send(CheckpointChunk {
                                    id: format!("{}-{}", checkpoint_id, seq),
                                    data: buf[..n].to_vec(),
                                    is_last: false,
                                })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(_) => break,
                    }
                }
            }
        });

        client
            .transfer_checkpoint(ReceiverStream::new(chunk_rx))
            .await
            .map_err(|e| Status::internal(format!("transfer failed: {}", e)))?;

        Ok(Response::new(MigrateResponse { success: true }))
    }

    // ── pause ────────────────────────────────────────────────────────────────

    async fn pause_sandbox(
        &self,
        request: Request<PauseSandboxRequest>,
    ) -> Result<Response<PauseSandboxResponse>, Status> {
        let req = request.into_inner();
        let previous = self.get_meta(&req.id);
        tracing::info!(sandbox_id = req.id, "PauseSandbox");

        if previous
            .as_ref()
            .map(|meta| is_microsandbox_runtime(&meta.runtime_class))
            .unwrap_or(false)
        {
            runtime::microsandbox::MicrosandboxRuntime::new()
                .pause_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("pause failed: {}", e)))?;
        } else if previous
            .as_ref()
            .map(|meta| is_firecracker_runtime(&meta.runtime_class))
            .unwrap_or(false)
        {
            return Err(Status::unimplemented(
                "firecracker runtime does not support pause yet",
            ));
        } else {
            runtime::containerd::ContainerdRuntime::new()
                .pause_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("pause failed: {}", e)))?;
        }

        if self.mark_paused(&req.id).is_some() {
            if let Some(meta) = previous {
                if meta.running && !meta.paused {
                    metrics::SANDBOX_ACTIVE.dec();
                    metrics::WARM_POOL_SIZE.inc();
                }
            }
        }

        Ok(Response::new(PauseSandboxResponse {}))
    }

    // ── resume ───────────────────────────────────────────────────────────────

    async fn resume_sandbox(
        &self,
        request: Request<ResumeSandboxRequest>,
    ) -> Result<Response<ResumeSandboxResponse>, Status> {
        let req = request.into_inner();
        let previous = self.get_meta(&req.id);
        tracing::info!(sandbox_id = req.id, "ResumeSandbox");

        if previous
            .as_ref()
            .map(|meta| is_microsandbox_runtime(&meta.runtime_class))
            .unwrap_or(false)
        {
            runtime::microsandbox::MicrosandboxRuntime::new()
                .resume_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("resume failed: {}", e)))?;
        } else if previous
            .as_ref()
            .map(|meta| is_firecracker_runtime(&meta.runtime_class))
            .unwrap_or(false)
        {
            return Err(Status::unimplemented(
                "firecracker runtime does not support resume yet",
            ));
        } else {
            runtime::containerd::ContainerdRuntime::new()
                .resume_sandbox(&req.id)
                .await
                .map_err(|e| Status::internal(format!("resume failed: {}", e)))?;
        }

        if self.mark_resumed(&req.id).is_some() {
            if let Some(meta) = previous {
                if meta.paused {
                    metrics::WARM_POOL_SIZE.dec();
                    metrics::SANDBOX_ACTIVE.inc();
                }
            }
        }

        Ok(Response::new(ResumeSandboxResponse {}))
    }

    // ── transfer checkpoint (receiver side) ─────────────────────────────────

    async fn transfer_checkpoint(
        &self,
        request: Request<tonic::Streaming<CheckpointChunk>>,
    ) -> Result<Response<TransferResponse>, Status> {
        let mut stream = request.into_inner();
        let checkpoint_id = format!("recv-{}", uuid::Uuid::new_v4());
        let dir = format!("/var/lib/fabric/checkpoints/{}", checkpoint_id);

        tokio::fs::create_dir_all(&dir)
            .await
            .map_err(|e| Status::internal(format!("mkdir failed: {}", e)))?;

        let file_path = format!("{}/checkpoint.bin", dir);
        let mut file = tokio::fs::File::create(&file_path)
            .await
            .map_err(|e| Status::internal(format!("create file failed: {}", e)))?;

        use tokio::io::AsyncWriteExt;
        let mut total_bytes = 0usize;

        while let Some(chunk) = stream.message().await? {
            if !chunk.data.is_empty() {
                file.write_all(&chunk.data)
                    .await
                    .map_err(|e| Status::internal(format!("write failed: {}", e)))?;
                total_bytes += chunk.data.len();
            }
            if chunk.is_last {
                tracing::info!(
                    checkpoint_id = checkpoint_id,
                    bytes = total_bytes,
                    "Checkpoint transfer complete"
                );
                break;
            }
        }

        Ok(Response::new(TransferResponse { success: true }))
    }
}

// ─── main ───────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "node_agent=info,warn".into()),
        )
        .init();

    tracing::info!("Starting Node Agent");

    // Initialise eBPF security engine (best-effort).
    if let Err(err) = security::init_security_engine() {
        tracing::warn!("SecurityGuard initialization failed: {}", err);
    }

    tokio::spawn(async {
        if let Err(err) = serve_metrics().await {
            tracing::warn!("metrics server exited: {}", err);
        }
    });

    // Register this node with etcd so the scheduler can discover it.
    tokio::spawn(registrar::NodeRegistrar::from_env().run());

    // Eager image warm-up in the background.
    tokio::spawn(async {
        let crt = runtime::containerd::ContainerdRuntime::new();
        if let Err(e) = crt.pull_image("python:3.11").await {
            tracing::warn!("Eager image pull failed: {}", e);
        } else {
            tracing::info!("Eager image pull complete: python:3.11");
        }
    });

    let addr = "[::]:50051".parse()?;
    let service = NodeAgentService::new();

    tracing::info!("Node Agent gRPC listening on {}", addr);

    Server::builder()
        .add_service(SandboxServiceServer::new(service))
        .serve_with_shutdown(addr, async {
            signal::ctrl_c().await.expect("failed to listen for ctrl-c");
            tracing::info!("Shutting down Node Agent gracefully");
        })
        .await?;

    Ok(())
}

async fn serve_metrics() -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind("0.0.0.0:9091").await?;
    tracing::info!("Node Agent metrics listening on 0.0.0.0:9091");

    loop {
        let (mut socket, _) = listener.accept().await?;
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            let read = match socket.read(&mut buf).await {
                Ok(read) => read,
                Err(err) => {
                    tracing::warn!("metrics read failed: {}", err);
                    return;
                }
            };
            if read == 0 {
                return;
            }

            let request = String::from_utf8_lossy(&buf[..read]);
            let (status, body) = if request.starts_with("GET /metrics ") {
                match metrics::render_metrics() {
                    Ok(body) => ("200 OK", body),
                    Err(err) => {
                        tracing::warn!("metrics render failed: {}", err);
                        (
                            "500 Internal Server Error",
                            "failed to render metrics".into(),
                        )
                    }
                }
            } else {
                ("404 Not Found", "not found".into())
            };

            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body,
            );
            if let Err(err) = socket.write_all(response.as_bytes()).await {
                tracing::warn!("metrics write failed: {}", err);
            }
        });
    }
}

fn is_microsandbox_runtime(runtime_class: &str) -> bool {
    runtime_class.eq_ignore_ascii_case("microsandbox")
}

fn is_firecracker_runtime(runtime_class: &str) -> bool {
    runtime_class.eq_ignore_ascii_case("firecracker")
        || runtime_class.eq_ignore_ascii_case("microvm")
}
