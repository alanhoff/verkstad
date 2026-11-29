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
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::Semaphore;
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Control {
        issue: Uuid,
        action: Control,
    },
    Reload,
    Cleanup {
        issue: Uuid,
    },
    Follow {
        attempt: Uuid,
        tail: usize,
    },
    Import {
        issue: Uuid,
        destination: String,
        size: u64,
    },
}

pub(crate) enum Admin {
    Reload,
    Cleanup(Uuid),
    Import {
        issue: Uuid,
        destination: String,
        staged: tempfile::NamedTempFile,
    },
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
        env: &crate::config::Environment,
        live_slots: &Arc<Semaphore>,
    ) -> Result<()> {
        ensure!(
            stream.peer_cred()?.uid() == fs::metadata("/proc/self")?.uid(),
            "local control caller UID differs from supervisor"
        );
        let response = match tokio::time::timeout(Duration::from_secs(5), read_line(&mut stream))
            .await
        {
            Ok(Ok(bytes)) => {
                match serde_json::from_slice::<Request>(&bytes) {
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
                    Ok(Request::Follow { attempt, tail }) => {
                        let permit = live_slots.try_acquire();
                        if let Ok(_permit) = permit {
                            let result = crate::runtime::live_logs::serve(
                                &mut stream,
                                store,
                                env,
                                attempt,
                                tail,
                            )
                            .await;
                            if let Err(error) = result {
                                let event = serde_json::json!({"event":"error","message":env.redact(&format!("{error:#}"))});
                                let _ = stream.write_all(format!("{event}\n").as_bytes()).await;
                            }
                        } else {
                            stream.write_all(b"{\"event\":\"error\",\"message\":\"too many live sessions\"}\n").await?;
                        }
                        return Ok(());
                    }
                    Ok(Request::Import {
                        issue,
                        destination,
                        size,
                    }) => {
                        let _permit = live_slots
                            .try_acquire()
                            .context("too many transfer sessions")?;
                        let response = match stage_import(&mut stream, store, size).await {
                            Ok(staged) => {
                                let (tx, rx) = oneshot::channel();
                                admin
                                    .send((
                                        Admin::Import {
                                            issue,
                                            destination,
                                            staged,
                                        },
                                        tx,
                                    ))
                                    .await
                                    .context("supervisor is stopping")?;
                                match rx.await.context("supervisor stopped")? {
                                    Ok(value) => Response::Report(value),
                                    Err(detail) => Response::Error(detail),
                                }
                            }
                            Err(error) => Response::Error(env.redact(&format!("{error:#}"))),
                        };
                        stream.write_all(&serde_json::to_vec(&response)?).await?;
                        stream.shutdown().await?;
                        return Ok(());
                    }
                    Ok(cmd) => {
                        let command = match cmd {
                            Request::Reload => Admin::Reload,
                            Request::Cleanup { issue } => Admin::Cleanup(issue),
                            Request::Control { .. } => unreachable!(),
                            Request::Follow { .. } => unreachable!(),
                            Request::Import { .. } => unreachable!(),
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
                }
            }
            _ => Response::Error("unable to read local control request".into()),
        };
        stream.write_all(&serde_json::to_vec(&response)?).await?;
        stream.shutdown().await?;
        Ok(())
    }
}

const IMPORT_LIMIT: u64 = 16 * 1024 * 1024;

async fn stage_import(
    stream: &mut UnixStream,
    store: &Store,
    size: u64,
) -> Result<tempfile::NamedTempFile> {
    stage_import_at(stream, &store.evidence_root, size).await
}

async fn stage_import_at(
    stream: &mut UnixStream,
    directory: &Path,
    size: u64,
) -> Result<tempfile::NamedTempFile> {
    ensure!(size <= IMPORT_LIMIT, "import exceeds 16 MiB staging limit");
    stream.write_all(b"{\"ready\":true}\n").await?;
    let mut bytes = vec![0u8; usize::try_from(size)?];
    tokio::time::timeout(Duration::from_secs(30), stream.read_exact(&mut bytes))
        .await
        .context("import upload timed out")??;
    crate::runtime::maintenance::stage(&bytes[..], directory, IMPORT_LIMIT)
}

pub(crate) async fn follow(config: &Path, attempt: Uuid, tail: usize, json: bool) -> Result<()> {
    use std::io::Write;
    let mut stream = UnixStream::connect(location::socket(config)?)
        .await
        .context("supervisor is offline; use retained logs after the turn ends")?;
    let mut request = serde_json::to_vec(&Request::Follow { attempt, tail })?;
    request.push(b'\n');
    stream.write_all(&request).await?;
    let mut reader = BufReader::new(stream);
    let mut outcome = false;
    loop {
        let mut bytes = Vec::new();
        (&mut reader)
            .take(65_537)
            .read_until(b'\n', &mut bytes)
            .await?;
        if bytes.is_empty() {
            break;
        }
        ensure!(
            bytes.len() <= 65_536 && bytes.last() == Some(&b'\n'),
            "live event exceeds limit or is truncated"
        );
        let line = std::str::from_utf8(&bytes)?.trim_end_matches('\n');
        let event: Value = serde_json::from_str(line)?;
        match event["event"].as_str() {
            Some("error") => bail!(
                "{}",
                event["message"].as_str().unwrap_or("live stream failed")
            ),
            Some("output") => {
                if json {
                    println!("{line}");
                } else {
                    print!(
                        "[{}] {}",
                        event["stream"].as_str().unwrap_or(""),
                        event["data"].as_str().unwrap_or("")
                    );
                    std::io::stdout().flush()?;
                }
            }
            Some("outcome") => {
                if json {
                    println!("{line}");
                } else {
                    println!(
                        "\nTurn {}: {}",
                        event["turn"].as_str().unwrap_or(""),
                        event["state"].as_str().unwrap_or("")
                    );
                }
                outcome = true;
                break;
            }
            _ => bail!("invalid live event"),
        }
    }
    ensure!(
        outcome,
        "live stream disconnected before outcome; use retained logs"
    );
    Ok(())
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

#[cfg(test)]
mod stream_tests {
    use super::*;

    #[tokio::test]
    async fn import_transfer_stages_binary_and_discards_short_upload() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir()?;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))?;
        let (mut server, mut client) = UnixStream::pair()?;
        let root = dir.path().to_owned();
        let task = tokio::spawn(async move { stage_import_at(&mut server, &root, 4).await });
        let mut ack = [0u8; 15];
        client.read_exact(&mut ack).await?;
        assert_eq!(&ack, b"{\"ready\":true}\n");
        client.write_all(&[0, 255, 1, 2]).await?;
        let staged = task.await??;
        assert_eq!(std::fs::read(staged.path())?, [0, 255, 1, 2]);
        drop(staged);
        let (mut server, mut client) = UnixStream::pair()?;
        let root = dir.path().to_owned();
        let task = tokio::spawn(async move { stage_import_at(&mut server, &root, 4).await });
        client.read_exact(&mut ack).await?;
        client.write_all(&[1, 2]).await?;
        drop(client);
        assert!(task.await?.is_err());
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn follow_client_negotiates_and_reads_fake_supervisor_events() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = dir.path().join("config.yaml");
        let socket = Socket::bind(&config)?;
        let attempt = Uuid::new_v4();
        let server = tokio::spawn(async move {
            let mut stream = socket.accept().await?;
            let request = read_line(&mut stream).await?;
            let request: Request = serde_json::from_slice(&request)?;
            match request {
                Request::Follow {
                    attempt: received,
                    tail,
                } => {
                    assert_eq!(received, attempt);
                    assert_eq!(tail, 20);
                }
                _ => panic!("unexpected request"),
            }
            stream.write_all(b"{\"event\":\"output\",\"stream\":\"stdout\",\"data\":\"hello\\n\"}\n{\"event\":\"outcome\",\"turn\":\"test\",\"state\":\"succeeded\"}\n").await?;
            Ok::<_, anyhow::Error>(())
        });
        follow(&config, attempt, 20, true).await?;
        server.await??;
        Ok(())
    }
}
