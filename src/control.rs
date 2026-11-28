mod location;
use crate::scheduler::waits::{Control, ControlOutcome, apply_control};
use crate::store::Store;
use anyhow::{Context, Result, bail, ensure};
pub(crate) use location::{last_database, remember};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Control { issue: Uuid, action: Control },
    Reload,
    Cleanup { issue: Uuid },
}

pub(crate) enum Admin {
    Reload,
    Cleanup(Uuid),
}
pub(crate) type Commands = mpsc::Sender<(Admin, oneshot::Sender<Result<Value, String>>)>;

#[derive(Serialize, Deserialize)]
enum Response {
    Applied(ControlOutcome),
    Report(Value),
    Error(String),
}

pub struct Socket {
    listener: UnixListener,
    path: PathBuf,
    inode: u64,
    _lock: fs::File,
}

impl Socket {
    pub fn bind(config: &Path) -> Result<Self> {
        let path = location::socket(config)?;
        let lock = location::lock(&path)?;
        if let Ok(metadata) = path.symlink_metadata() {
            ensure!(
                metadata.file_type().is_socket(),
                "control path {} is occupied",
                path.display()
            );
            fs::remove_file(&path)?;
        }
        let listener = UnixListener::bind(&path).context("bind local control socket")?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let inode = path.symlink_metadata()?.ino();
        Ok(Self {
            listener,
            path,
            inode,
            _lock: lock,
        })
    }

    pub async fn accept(&self) -> Result<UnixStream> {
        Ok(self.listener.accept().await?.0)
    }

    pub(crate) async fn serve(
        mut stream: UnixStream,
        store: &Store,
        admin: &Commands,
    ) -> Result<()> {
        ensure!(
            stream.peer_cred()?.uid() == fs::metadata("/proc/self")?.uid(),
            "local control caller UID differs from supervisor"
        );
        let response =
            match tokio::time::timeout(Duration::from_secs(5), read_line(&mut stream)).await {
                Ok(Ok(bytes)) => match serde_json::from_slice::<Request>(&bytes) {
                    Ok(Request::Control { issue, action }) => match apply_control(
                        store,
                        &issue.to_string(),
                        action,
                        chrono::Utc::now().timestamp_millis(),
                    )
                    .await
                    {
                        Ok(outcome) => Response::Applied(outcome),
                        Err(e) => Response::Error(e.to_string()),
                    },
                    Ok(cmd) => {
                        let command = match cmd {
                            Request::Reload => Admin::Reload,
                            Request::Cleanup { issue } => Admin::Cleanup(issue),
                            Request::Control { .. } => unreachable!(),
                        };
                        let (tx, rx) = oneshot::channel();
                        admin
                            .send((command, tx))
                            .await
                            .context("supervisor is stopping")?;
                        match rx.await.context("supervisor stopped")? {
                            Ok(value) => Response::Report(value),
                            Err(detail) => Response::Error(detail),
                        }
                    }
                    Err(_) => Response::Error("invalid local control request".into()),
                },
                _ => Response::Error("unable to read local control request".into()),
            };
        stream.write_all(&serde_json::to_vec(&response)?).await?;
        stream.shutdown().await?;
        Ok(())
    }
}

impl Drop for Socket {
    fn drop(&mut self) {
        if self
            .path
            .symlink_metadata()
            .is_ok_and(|m| m.ino() == self.inode && m.file_type().is_socket())
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

async fn read_line(reader: impl AsyncRead + Unpin) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    BufReader::new(reader.take(65537))
        .read_until(b'\n', &mut data)
        .await?;
    ensure!(data.len() <= 65536, "control message exceeds 64 KiB");
    Ok(data)
}

async fn exchange(config: &Path, request: Request) -> Result<Response> {
    let mut stream = UnixStream::connect(location::socket(config)?)
        .await
        .context("connect to running Verkstad supervisor")?;
    let mut bytes = serde_json::to_vec(&request)?;
    bytes.push(b'\n');
    stream.write_all(&bytes).await?;
    stream.shutdown().await?;
    let response: Response = serde_json::from_slice(&read_line(stream).await?)?;
    if let Response::Error(detail) = response {
        bail!("{detail}")
    }
    Ok(response)
}

pub async fn send(config: &Path, issue: Uuid, action: Control) -> Result<ControlOutcome> {
    match exchange(config, Request::Control { issue, action }).await? {
        Response::Applied(value) => Ok(value),
        _ => bail!("unexpected control response"),
    }
}
pub async fn reload(config: &Path) -> Result<Value> {
    match exchange(config, Request::Reload).await? {
        Response::Report(value) => Ok(value),
        _ => bail!("unexpected reload response"),
    }
}
pub async fn cleanup(config: &Path, issue: Uuid) -> Result<Value> {
    match exchange(config, Request::Cleanup { issue }).await? {
        Response::Report(value) => Ok(value),
        _ => bail!("unexpected cleanup response"),
    }
}
