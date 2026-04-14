use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Instant;

use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::mpsc::Sender;

const BASE: &str = "/var/lib/fabric/microsandbox";

pub struct MicrosandboxRuntime {
    bin: String,
}

impl MicrosandboxRuntime {
    pub fn new() -> Self {
        Self {
            bin: std::env::var("MICROSANDBOX_BIN").unwrap_or_else(|_| "msb".into()),
        }
    }

    pub fn project_dir(id: &str) -> PathBuf {
        Path::new(BASE).join(id)
    }

    pub async fn pull_image(&self, image: &str) -> anyhow::Result<()> {
        let start = Instant::now();
        self.run_status(["pull", image]).await?;
        crate::metrics::IMAGE_PULL_SECONDS
            .with_label_values(&[image])
            .observe(start.elapsed().as_secs_f64());
        Ok(())
    }

    pub async fn create_sandbox(
        &self,
        id: &str,
        image: &str,
        checkpoint_id: &str,
        cpu: &str,
        memory: &str,
    ) -> anyhow::Result<()> {
        if !checkpoint_id.is_empty() {
            return Err(anyhow::anyhow!(
                "microsandbox runtime does not support checkpoint restore yet"
            ));
        }

        let project_dir = Self::project_dir(id);
        tokio::fs::create_dir_all(&project_dir).await?;

        self.run_status(["init", "--file", project_dir_str(&project_dir)?])
            .await?;
        self.pull_image(image).await?;

        let cpus = parse_cpu_count(cpu).to_string();
        let memory_mib = parse_memory_mib(memory).to_string();
        self.run_status([
            "add",
            id,
            "--image",
            image,
            "--memory",
            &memory_mib,
            "--cpus",
            &cpus,
            "--file",
            project_dir_str(&project_dir)?,
        ])
        .await?;

        Ok(())
    }

    pub async fn start_sandbox(&self, id: &str) -> anyhow::Result<()> {
        let project_dir = Self::project_dir(id);
        self.run_status([
            "up",
            id,
            "--detach",
            "--file",
            project_dir_str(&project_dir)?,
        ])
        .await
    }

    pub async fn stop_sandbox(&self, id: &str) -> anyhow::Result<()> {
        let project_dir = Self::project_dir(id);
        self.run_status(["down", id, "--file", project_dir_str(&project_dir)?])
            .await
    }

    pub async fn destroy_sandbox(&self, id: &str) -> anyhow::Result<()> {
        let project_dir = Self::project_dir(id);
        let project = project_dir_str(&project_dir)?;

        let _ = self.run_status(["down", id, "--file", project]).await;
        let _ = self.run_status(["remove", id, "--file", project]).await;
        let _ = self
            .run_status(["clean", id, "--file", project, "--force"])
            .await;
        let _ = tokio::fs::remove_dir_all(&project_dir).await;
        Ok(())
    }

    pub async fn exec_command(
        &self,
        id: &str,
        command: Vec<String>,
        tx: Sender<Result<crate::api::ExecOutput, tonic::Status>>,
    ) -> anyhow::Result<()> {
        if command.is_empty() {
            return Err(anyhow::anyhow!("no command provided"));
        }

        let project_dir = Self::project_dir(id);
        let mut child = Command::new(&self.bin)
            .args([
                "run",
                id,
                "--file",
                project_dir_str(&project_dir)?,
                "--exec",
                &command[0],
            ])
            .arg("--")
            .args(&command[1..])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        if let Some(stdout) = stdout {
            let tx2 = tx.clone();
            tokio::spawn(async move {
                pipe_exec(stdout, false, tx2).await;
            });
        }
        if let Some(stderr) = stderr {
            let tx2 = tx.clone();
            tokio::spawn(async move {
                pipe_exec(stderr, true, tx2).await;
            });
        }

        let status = child.wait().await?;
        let exit_code = status.code().unwrap_or_default();
        let _ = tx
            .send(Ok(crate::api::ExecOutput {
                data: vec![],
                is_stderr: false,
                exit_code,
            }))
            .await;

        Ok(())
    }

    pub async fn stream_logs(
        &self,
        id: &str,
        follow: bool,
        tx: Sender<Result<crate::api::LogChunk, tonic::Status>>,
    ) -> anyhow::Result<()> {
        let project_dir = Self::project_dir(id);
        let mut cmd = Command::new(&self.bin);
        cmd.args(["log", id, "--file", project_dir_str(&project_dir)?]);
        if follow {
            cmd.arg("--follow");
        }
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

        let mut child = cmd.spawn()?;
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        if let Some(stdout) = stdout {
            let tx2 = tx.clone();
            tokio::spawn(async move {
                pipe_logs(stdout, false, tx2).await;
            });
        }
        if let Some(stderr) = stderr {
            let tx2 = tx.clone();
            tokio::spawn(async move {
                pipe_logs(stderr, true, tx2).await;
            });
        }

        let _ = child.wait().await?;
        Ok(())
    }

    pub async fn checkpoint_sandbox(&self, _id: &str) -> anyhow::Result<String> {
        Err(anyhow::anyhow!(
            "microsandbox runtime does not support checkpointing yet"
        ))
    }

    pub async fn pause_sandbox(&self, _id: &str) -> anyhow::Result<()> {
        Err(anyhow::anyhow!(
            "microsandbox runtime does not support pause/resume yet"
        ))
    }

    pub async fn resume_sandbox(&self, _id: &str) -> anyhow::Result<()> {
        Err(anyhow::anyhow!(
            "microsandbox runtime does not support pause/resume yet"
        ))
    }

    async fn run_status<I, S>(&self, args: I) -> anyhow::Result<()>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let rendered: Vec<String> = args
            .into_iter()
            .map(|arg| arg.as_ref().to_string())
            .collect();
        let output = Command::new(&self.bin).args(&rendered).output().await?;
        if output.status.success() {
            return Ok(());
        }

        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        Err(anyhow::anyhow!(
            "msb {} failed (status={}): {}{}",
            rendered.join(" "),
            output.status,
            stderr,
            if stdout.is_empty() {
                String::new()
            } else {
                format!(" | stdout: {stdout}")
            }
        ))
    }
}

async fn pipe_exec<R>(
    mut reader: R,
    is_stderr: bool,
    tx: Sender<Result<crate::api::ExecOutput, tonic::Status>>,
) where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut buf = vec![0u8; 4096];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => {
                let _ = tx
                    .send(Ok(crate::api::ExecOutput {
                        data: buf[..n].to_vec(),
                        is_stderr,
                        exit_code: 0,
                    }))
                    .await;
            }
            Err(_) => break,
        }
    }
}

async fn pipe_logs<R>(
    mut reader: R,
    is_stderr: bool,
    tx: Sender<Result<crate::api::LogChunk, tonic::Status>>,
) where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut buf = vec![0u8; 4096];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => {
                let _ = tx
                    .send(Ok(crate::api::LogChunk {
                        data: buf[..n].to_vec(),
                        is_stderr,
                    }))
                    .await;
            }
            Err(_) => break,
        }
    }
}

fn parse_cpu_count(cpu: &str) -> u32 {
    if let Some(millis) = cpu
        .strip_suffix('m')
        .and_then(|raw| raw.parse::<u32>().ok())
    {
        return (millis.max(1)).div_ceil(1000).max(1);
    }
    cpu.parse::<u32>().unwrap_or(1).max(1)
}

fn parse_memory_mib(memory: &str) -> u32 {
    if let Some(gi) = memory
        .strip_suffix("Gi")
        .and_then(|raw| raw.parse::<u32>().ok())
    {
        return gi.saturating_mul(1024).max(128);
    }
    memory
        .strip_suffix("Mi")
        .and_then(|raw| raw.parse::<u32>().ok())
        .unwrap_or(512)
        .max(128)
}

fn project_dir_str(project_dir: &Path) -> anyhow::Result<&str> {
    project_dir
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("invalid microsandbox project path"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_cpu_count() {
        assert_eq!(parse_cpu_count("500m"), 1);
        assert_eq!(parse_cpu_count("1000m"), 1);
        assert_eq!(parse_cpu_count("1500m"), 2);
        assert_eq!(parse_cpu_count("2"), 2);
    }

    #[test]
    fn test_parse_memory_mib() {
        assert_eq!(parse_memory_mib("512Mi"), 512);
        assert_eq!(parse_memory_mib("2Gi"), 2048);
        assert_eq!(parse_memory_mib("64Mi"), 128);
    }
}
