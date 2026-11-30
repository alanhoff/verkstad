mod location;
mod shell;
mod terminal_watcher;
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
pub(crate) use terminal_watcher::run as run_terminal_watcher;
fn diagnostic(message: &str) {
    if let Some(width) = crate::status::error_terminal_width() {
        eprintln!("{}", crate::status::wrap(message, width));
    } else {
        eprintln!("{message}");
    }
}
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
    Shell {
        attempt: Uuid,
        #[serde(default = "default_rows")]
        rows: u16,
        #[serde(default = "default_columns")]
        columns: u16,
    },
    CopyPreflight {
        attempt: Uuid,
    },
    Import {
        issue: Uuid,
        operation: Uuid,
        destination: String,
        size: u64,
        #[serde(default)]
        overwrite: bool,
        #[serde(default)]
        recursive: bool,
    },
    ExportTree {
        issue: Uuid,
        source: String,
    },
    ImportReceipt {
        operation: Uuid,
    },
    ShellReceipt {
        session: Uuid,
    },
    RecoverImport {
        operation: Uuid,
    },
}

fn default_rows() -> u16 {
    24
}
fn default_columns() -> u16 {
    80
}

pub(crate) enum Admin {
    Reload,
    Cleanup(Uuid),
    RecoverImport(Uuid),
    Import {
        issue: Uuid,
        operation: Uuid,
        destination: String,
        staged: tempfile::NamedTempFile,
        overwrite: bool,
        recursive: bool,
    },
    ExportTree {
        issue: Uuid,
        source: String,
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
                    Ok(Request::Shell {
                        attempt,
                        rows,
                        columns,
                    }) => {
                        let _permit = live_slots.try_acquire().context("too many live sessions")?;
                        if let Err(error) = crate::runtime::shell_access::serve(
                            &mut stream,
                            store,
                            attempt,
                            rows,
                            columns,
                        )
                        .await
                        {
                            let event = serde_json::json!({"event":"error", "message":env.redact(&format!("{error:#}"))});
                            let _ = stream.write_all(format!("{event}\n").as_bytes()).await;
                        }
                        return Ok(());
                    }
                    Ok(Request::CopyPreflight { attempt }) => {
                        let response = match tokio::time::timeout(
                            Duration::from_secs(10),
                            crate::runtime::copy_target::preflight(store, attempt),
                        )
                        .await
                        {
                            Ok(Ok(report)) => Response::Report(report),
                            Ok(Err(error)) => Response::Error(env.redact(&format!("{error:#}"))),
                            Err(_) => Response::Error("copy target preflight timed out".into()),
                        };
                        stream.write_all(&serde_json::to_vec(&response)?).await?;
                        stream.shutdown().await?;
                        return Ok(());
                    }
                    Ok(Request::Import {
                        issue,
                        operation,
                        destination,
                        size,
                        overwrite,
                        recursive,
                    }) => {
                        let _permit = live_slots
                            .try_acquire()
                            .context("too many transfer sessions")?;
                        let response = match stage_import(&mut stream, store, size).await {
                            Ok(staged) => {
                                stream
                                    .write_all(
                                        format!(
                                            "{{\"staged\":true,\"operation_id\":\"{operation}\"}}\n"
                                        )
                                        .as_bytes(),
                                    )
                                    .await?;
                                let commit = tokio::time::timeout(
                                    Duration::from_secs(30),
                                    read_line(&mut stream),
                                )
                                .await
                                .context("commit request timed out")??;
                                ensure!(commit == b"commit\n", "import cancelled before commit");
                                let (tx, rx) = oneshot::channel();
                                admin
                                    .send((
                                        Admin::Import {
                                            issue,
                                            operation,
                                            destination,
                                            staged,
                                            overwrite,
                                            recursive,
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
                    Ok(Request::ExportTree { issue, source }) => {
                        use base64::{Engine as _, engine::general_purpose::STANDARD};
                        let _permit = live_slots
                            .try_acquire()
                            .context("too many transfer sessions")?;
                        let (tx, rx) = oneshot::channel();
                        admin
                            .send((Admin::ExportTree { issue, source }, tx))
                            .await
                            .context("supervisor is stopping")?;
                        let response = rx.await.context("supervisor stopped")?;
                        match response {
                            Ok(value) => {
                                let bytes = STANDARD.decode(
                                    value["archive"]
                                        .as_str()
                                        .context("missing export archive")?,
                                )?;
                                ensure!(
                                    bytes.len() as u64 <= IMPORT_LIMIT,
                                    "export exceeds transfer limit"
                                );
                                let header = serde_json::to_vec(&Response::Report(
                                    serde_json::json!({"bytes":bytes.len()}),
                                ))?;
                                tokio::time::timeout(Duration::from_secs(30), async {
                                    stream.write_all(&header).await?;
                                    stream.write_all(b"\n").await?;
                                    stream.write_all(&bytes).await?;
                                    stream.shutdown().await
                                })
                                .await
                                .context("export delivery timed out")??;
                            }
                            Err(error) => {
                                stream
                                    .write_all(&serde_json::to_vec(&Response::Error(error))?)
                                    .await?;
                                stream.write_all(b"\n").await?;
                                stream.shutdown().await?;
                            }
                        }
                        return Ok(());
                    }
                    Ok(Request::ShellReceipt { session }) => {
                        let id = session.to_string();
                        let report=store.call(move |db| {
                            use rusqlite::OptionalExtension;
                            let row:Option<(Option<String>,Option<i64>)>=db.query_row("SELECT s.completion_evidence,k.verified_at_ms FROM shell_sessions s LEFT JOIN shell_receipt_keys k ON k.session_id=s.id WHERE s.id=?",[id.clone()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                            let (engine,receipt)=row.context("unknown shell session")?;
                            Ok(serde_json::json!({"session":id,"cleanup":if engine.is_some() || receipt.is_some() {"confirmed"} else {"unconfirmed"}}))
                        }).await;
                        let response = match report {
                            Ok(value) => Response::Report(value),
                            Err(error) => Response::Error(env.redact(&format!("{error:#}"))),
                        };
                        stream.write_all(&serde_json::to_vec(&response)?).await?;
                        stream.shutdown().await?;
                        return Ok(());
                    }
                    Ok(Request::ImportReceipt { operation }) => {
                        let report = import_receipt(store, operation).await?;
                        stream
                            .write_all(&serde_json::to_vec(&Response::Report(report))?)
                            .await?;
                        stream.shutdown().await?;
                        return Ok(());
                    }
                    Ok(cmd) => {
                        let command = match cmd {
                            Request::Reload => Admin::Reload,
                            Request::Cleanup { issue } => Admin::Cleanup(issue),
                            Request::RecoverImport { operation } => Admin::RecoverImport(operation),
                            Request::Control { .. } => unreachable!(),
                            Request::Follow { .. } => unreachable!(),
                            Request::Shell { .. } => unreachable!(),
                            Request::CopyPreflight { .. } => unreachable!(),
                            Request::Import { .. } => unreachable!(),
                            Request::ExportTree { .. } => unreachable!(),
                            Request::ImportReceipt { .. } => unreachable!(),
                            Request::ShellReceipt { .. } => unreachable!(),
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

pub(crate) async fn import_receipt(store: &Store, operation: Uuid) -> Result<Value> {
    use rusqlite::OptionalExtension;
    store.call(move |db| {
        let row = db.query_row("SELECT w.issue_id,w.destination,w.phase,w.bytes,w.digest,i.workspace_path FROM workspace_imports w JOIN issues i ON i.id=w.issue_id WHERE w.operation_id=?", [operation.to_string()], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,Option<i64>>(3)?,r.get::<_,Option<String>>(4)?,r.get::<_,String>(5)?))).optional()?;
        Ok(match row {
            Some((issue, destination, phase, bytes, digest, workspace)) => {
                let relative = destination.strip_prefix("remote:/workspace/").map(Path::new);
                let temporary = relative.and_then(Path::parent).map(|parent| Path::new(&workspace).join(parent).join(format!(".verkstad-copy-{operation}")));
                let recovery = match phase.as_str() {
                    "preparing" => format!("If still preparing after a restart, inspect {} after confirming no writers. If it is this operation's incomplete temporary file or directory, remove it, then run verkstad cp-recover {operation}. Keep the reservation until recovery succeeds.", temporary.as_ref().map(|p|p.display().to_string()).unwrap_or_else(|| "the journalled temporary path".into())),
                    "prepared" => format!("Run verkstad cp-recover {operation} to retry reconciliation while the supervisor verifies the workspace is idle. Keep the reservation until recovery succeeds."),
                    "committed" => "The import was committed; the receipt records its destination and digest.".to_owned(),
                    "aborted" => "The operation was aborted without replacing a destination.".to_owned(),
                    _ => "Unknown journal state; keep the reservation and inspect the supervisor logs.".to_owned(),
                };
                serde_json::json!({"operation_id":operation,"issue_id":issue,"destination":destination,"phase":phase,"bytes":bytes,"sha256":digest,"temporary_path":temporary,"recovery":recovery})
            },
            None => serde_json::json!({"operation_id":operation,"phase":"not_recorded","recovery":"The operation may still be queued; retry receipt lookup before starting another import."}),
        })
    }).await
}

pub(crate) async fn receipt(config: &Path, operation: Uuid) -> Result<Value> {
    match exchange(config, Request::ImportReceipt { operation }).await? {
        Response::Report(value) => Ok(value),
        _ => bail!("unexpected receipt response"),
    }
}

pub(crate) async fn recover_import(config: &Path, operation: Uuid) -> Result<Value> {
    match exchange(config, Request::RecoverImport { operation }).await? {
        Response::Report(value) => Ok(value),
        _ => bail!("unexpected recovery response"),
    }
}

pub(crate) async fn import(
    config: &Path,
    issue: Uuid,
    source: &Path,
    destination: &str,
    overwrite: bool,
    recursive: bool,
) -> Result<Value> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;
    ensure!(
        destination.starts_with("remote:"),
        "destination must start with remote:"
    );
    let bytes = if recursive {
        ensure!(!overwrite, "recursive overwrite is not supported");
        crate::operator::tree::scan_source(source)?
    } else {
        let mut file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(
                (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
            )
            .open(source)
            .context("open local source")?;
        let meta = file.metadata()?;
        ensure!(
            meta.is_file() && meta.nlink() == 1,
            "source must be a regular file without links"
        );
        let mut bytes = Vec::new();
        std::io::Read::by_ref(&mut file)
            .take(IMPORT_LIMIT + 1)
            .read_to_end(&mut bytes)?;
        bytes
    };
    ensure!(
        bytes.len() as u64 <= IMPORT_LIMIT,
        "import exceeds 16 MiB staging limit"
    );
    let operation = Uuid::new_v4();
    diagnostic(&format!(
        "Import operation {operation}; check with verkstad cp-receipt {operation} if the connection is lost."
    ));
    let mut stream = UnixStream::connect(location::socket(config)?)
        .await
        .context("connect to running Verkstad supervisor")?;
    let mut request = serde_json::to_vec(&Request::Import {
        issue,
        operation,
        destination: destination.to_owned(),
        size: bytes.len() as u64,
        overwrite,
        recursive,
    })?;
    request.push(b'\n');
    stream.write_all(&request).await?;
    let ready: Value = serde_json::from_slice(&read_line(&mut stream).await?)?;
    ensure!(ready["ready"] == true, "supervisor refused import: {ready}");
    stream.write_all(&bytes).await?;
    let staged: Value = serde_json::from_slice(&read_line(&mut stream).await?)?;
    ensure!(
        staged["staged"] == true && staged["operation_id"].as_str() == Some(&operation.to_string()),
        "supervisor did not acknowledge staging: {staged}"
    );
    // This message is the explicit commit boundary. After it, query the ID if the connection fails.
    stream
        .write_all(b"commit\n")
        .await
        .context("commit delivery uncertain; check the operation receipt")?;
    stream.shutdown().await?;
    match serde_json::from_slice::<Response>(&read_line(&mut stream).await?)? {
        Response::Report(value) => Ok(value),
        Response::Error(detail) => bail!("{detail}"),
        _ => bail!("unexpected import response; check the operation receipt"),
    }
}

pub(crate) async fn export_tree(
    config: &Path,
    issue: Uuid,
    source: &str,
    destination: &Path,
) -> Result<Value> {
    let mut stream = UnixStream::connect(location::socket(config)?)
        .await
        .context("connect to running Verkstad supervisor")?;
    let mut request = serde_json::to_vec(&Request::ExportTree {
        issue,
        source: source.to_owned(),
    })?;
    request.push(b'\n');
    stream.write_all(&request).await?;
    let response: Response = serde_json::from_slice(
        &tokio::time::timeout(Duration::from_secs(60), read_line(&mut stream))
            .await
            .context("export snapshot timed out")??,
    )?;
    let size = match response {
        Response::Report(value) => value["bytes"].as_u64().context("missing export length")?,
        Response::Error(error) => bail!("{error}"),
        _ => bail!("unexpected export response"),
    };
    ensure!(size <= IMPORT_LIMIT, "export exceeds transfer limit");
    let mut bytes = vec![0; usize::try_from(size)?];
    tokio::time::timeout(Duration::from_secs(30), stream.read_exact(&mut bytes))
        .await
        .context("export delivery timed out")??;
    crate::operator::exports::publish_local(&bytes, destination)?;
    Ok(serde_json::json!({"source":source,"destination":destination,"bytes":size}))
}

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

pub(crate) async fn shell_receipt(config: &Path, session: Uuid) -> Result<Value> {
    match exchange(config, Request::ShellReceipt { session }).await? {
        Response::Report(value) => Ok(value),
        _ => bail!("unexpected shell receipt response"),
    }
}

pub(crate) async fn shell(config: &Path, attempt: Uuid) -> Result<()> {
    shell::run(config, attempt).await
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
                    let line = format!(
                        "Turn {}: {}",
                        event["turn"].as_str().unwrap_or(""),
                        event["state"].as_str().unwrap_or("")
                    );
                    println!(
                        "\n{}",
                        crate::status::terminal_width()
                            .map_or(line.clone(), |width| crate::status::wrap(&line, width))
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

async fn read_line(mut reader: impl AsyncRead + Unpin) -> Result<Vec<u8>> {
    // Do not buffer past the newline: streaming commands reuse this connection.
    let mut data = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = reader.read(&mut byte).await?;
        if n == 0 {
            break;
        }
        data.push(byte[0]);
        ensure!(data.len() <= 65536, "control message exceeds 64 KiB");
        if byte[0] == b'\n' {
            break;
        }
    }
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

    fn find_built_binary(executable: &Path, name: &str) -> Result<PathBuf> {
        executable
            .ancestors()
            .map(|dir| dir.join(name))
            .find(|path| path.is_file())
            .with_context(|| format!("Cargo did not build {name}"))
    }
    fn built_binary(name: &str) -> Result<PathBuf> {
        find_built_binary(&std::env::current_exe()?, name)
    }
    #[test]
    fn binary_lookup_supports_custom_target_and_profile_paths() -> Result<()> {
        let root = tempfile::tempdir()?;
        let profile = root.path().join("different-target").join("custom-profile");
        let test = profile.join("deps/test-binary");
        fs::create_dir_all(test.parent().unwrap())?;
        fs::write(profile.join("verkstad"), b"fixture")?;
        assert_eq!(
            find_built_binary(&test, "verkstad")?,
            profile.join("verkstad")
        );
        assert!(find_built_binary(&test, "missing").is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_shell_runs_through_socket_and_fake_engine_to_real_helper() -> Result<()> {
        shell_vertical(false, false, false).await
    }
    #[tokio::test]
    async fn public_cli_shell_runs_through_supervisor_and_fake_engine() -> Result<()> {
        shell_vertical(true, false, false).await
    }
    #[tokio::test]
    async fn shell_turn_end_disconnects_and_reaps_helper() -> Result<()> {
        shell_vertical(false, true, false).await
    }
    #[tokio::test]
    #[cfg(debug_assertions)]
    async fn missing_shell_reports_error_through_supervisor_before_raw_mode() -> Result<()> {
        shell_vertical(true, false, true).await
    }
    async fn shell_vertical(use_cli: bool, end_turn: bool, missing_shell: bool) -> Result<()> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let temp = tempfile::tempdir()?;
        let config = temp.path().join("config.yaml");
        crate::config::write_defaults(&config, crate::config::SourceType::Csv, None, None)?;
        let socket_path = temp.path().join("engine.sock");
        let text = fs::read_to_string(&config)?.replace(
            "unix:///var/run/docker.sock",
            &format!("unix://{}", socket_path.display()),
        );
        fs::write(&config, text)?;
        let cfg = crate::config::LoadedConfig::load(&config)?;
        ensure!(
            cfg.main.runtime.docker_host == format!("unix://{}", socket_path.display()),
            "fixture Docker socket not configured"
        );
        let root = cfg.main.storage.workspace_root.clone();
        let store = Store::open(&cfg.main.storage.database, &root).await?;
        crate::config::snapshots::save(&store, &cfg).await?;
        let issue = Uuid::new_v4();
        let attempt = Uuid::new_v4();
        let ws = crate::runtime::workspace::Workspace::seed(&cfg, issue)?;
        let workspace = ws.root.to_string_lossy().to_string();
        let receipt_source = root
            .join(".verkstad-private")
            .join(issue.to_string())
            .join("shell-receipts")
            .join(attempt.to_string());
        fs::create_dir_all(&receipt_source)?;
        let metadata = fs::metadata(&ws.root)?;
        let user = format!("{}:{}", metadata.uid(), metadata.gid());
        let docker_id = "a".repeat(64);
        let container_name = format!("verkstad-job-{}", attempt.simple());
        let revision = cfg.hash.clone();
        let docker_for_db = docker_id.clone();
        let name_for_db = container_name.clone();
        store.transaction(move |db| {
            db.execute("INSERT INTO installation(singleton,id) VALUES(1,?)", [Uuid::new_v4().to_string()])?;
            db.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'fixture','url','wf','agent',?,'running','{}',?,0,0)", rusqlite::params![issue.to_string(),revision,workspace])?;
            db.execute("INSERT INTO attempts(id,issue_id,agent_id,profile_id,config_revision,state,container_name,docker_id,image_digest,created_at_ms) VALUES(?,?,'agent','profile',?,'running',?,?,'sha256:fixture',0)", rusqlite::params![attempt.to_string(),issue.to_string(),revision,name_for_db,docker_for_db])?;
            Ok(())
        }).await?;
        let installation: String = store
            .call(|db| {
                Ok(
                    db.query_row("SELECT id FROM installation WHERE singleton=1", [], |r| {
                        r.get(0)
                    })?,
                )
            })
            .await?;
        let inspect = serde_json::json!({"Id":docker_id,"Name":format!("/{container_name}"),"Image":"sha256:fixture","Config":{"User":user,"Labels":{"verkstad.installation":installation,"verkstad.issue":issue.to_string(),"verkstad.attempt":attempt.to_string()}},"State":{"Status":"running","Running":true,"Paused":false,"StartedAt":"2026-01-01T00:00:00Z"},"Mounts":[{"Type":"bind","Source":receipt_source,"Destination":"/run/verkstad/shell-receipts","RW":true}]}).to_string();
        let listener = UnixListener::bind(&socket_path)?;
        let (finished, completed) = oneshot::channel();
        let server = tokio::spawn(async move {
            let mut finished = Some(finished);
            loop {
                let (mut connection, _) = listener.accept().await?;
                let mut bytes = Vec::new();
                let mut buffer = [0; 4096];
                let headers_end = loop {
                    let n = connection.read(&mut buffer).await?;
                    ensure!(n > 0, "fake Engine request EOF");
                    bytes.extend_from_slice(&buffer[..n]);
                    if let Some(at) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                        break at + 4;
                    }
                    ensure!(bytes.len() < 65536, "fake Engine request too large");
                };
                let headers = String::from_utf8_lossy(&bytes[..headers_end]).to_string();
                let size = headers
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .and_then(|v| v.trim().parse::<usize>().ok())
                    })
                    .unwrap_or(0);
                while bytes.len() < headers_end + size {
                    let n = connection.read(&mut buffer).await?;
                    ensure!(n > 0, "fake Engine body EOF");
                    bytes.extend_from_slice(&buffer[..n]);
                }
                let first = headers.lines().next().context("request line")?;
                let body = if first.contains("/version") {
                    serde_json::json!({"ApiVersion":"1.53","MinAPIVersion":"1.24"}).to_string()
                } else if first.contains("/containers/") && first.contains("/json") {
                    inspect.clone()
                } else if first.contains("/containers/") && first.contains("/exec") {
                    let request: serde_json::Value =
                        serde_json::from_slice(&bytes[headers_end..headers_end + size])?;
                    ensure!(
                        request["User"] == user
                            && request["WorkingDir"] == "/workspace"
                            && request["Tty"] == false
                            && request["Cmd"][0] == "/usr/local/bin/verkstad-shell-helper",
                        "unexpected exec config: {request}"
                    );
                    serde_json::json!({"Id":"fake-exec"}).to_string()
                } else if first.contains("/exec/fake-exec/start") {
                    connection
                        .write_all(
                            b"HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n",
                        )
                        .await?;
                    let destination = receipt_source.clone();
                    let done = finished.take().context("duplicate exec start")?;
                    tokio::spawn(async move {
                        let result = async {
                            let helper_path = built_binary("verkstad-shell-helper")?;
                            let mut helper_command = tokio::process::Command::new(helper_path);
                            if missing_shell {
                                helper_command.env("VERKSTAD_TEST_MISSING_SHELL", "1");
                            }
                            let mut helper = helper_command
                                .stdin(std::process::Stdio::piped())
                                .stdout(std::process::Stdio::piped())
                                .stderr(std::process::Stdio::null())
                                .kill_on_drop(true)
                                .spawn()?;
                            let mut helper_in = helper.stdin.take().context("helper stdin")?;
                            let mut helper_out = helper.stdout.take().context("helper stdout")?;
                            let (mut read, mut write) = connection.into_split();
                            let incoming = tokio::spawn(async move {
                                let mut reader = BufReader::new(&mut read);
                                loop {
                                    let mut line = Vec::new();
                                    match reader.read_until(b'\n', &mut line).await {
                                        Ok(0) | Err(_) => break,
                                        Ok(_) => {
                                            if let Ok(mut frame) =
                                                serde_json::from_slice::<Value>(&line)
                                                && frame["type"] == "arm"
                                            {
                                                frame["receipt"]["directory"] =
                                                    serde_json::json!(destination);
                                                line = format!("{frame}\n").into_bytes();
                                            }
                                            if helper_in.write_all(&line).await.is_err() {
                                                break;
                                            }
                                        }
                                    }
                                }
                                let _ = helper_in.shutdown().await;
                            });
                            let outgoing = tokio::spawn(async move {
                                let mut data = [0u8; 8192];
                                loop {
                                    let n = helper_out.read(&mut data).await?;
                                    if n == 0 {
                                        break;
                                    }
                                    let mut header = [0u8; 8];
                                    header[0] = 1;
                                    header[4..].copy_from_slice(&(n as u32).to_be_bytes());
                                    if write.write_all(&header[..3]).await.is_err()
                                        || write.write_all(&header[3..]).await.is_err()
                                        || write.write_all(&data[..n / 2]).await.is_err()
                                        || write.write_all(&data[n / 2..n]).await.is_err()
                                    {
                                        break;
                                    }
                                }
                                Ok::<_, std::io::Error>(())
                            });
                            let status =
                                tokio::time::timeout(Duration::from_secs(15), helper.wait())
                                    .await??;
                            incoming.abort();
                            outgoing.abort();
                            Ok::<_, anyhow::Error>(status.code())
                        }
                        .await;
                        let _ = done.send(result.ok().flatten());
                    });
                    continue;
                } else {
                    bail!("unexpected Engine request {first}")
                };
                connection.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await?;
            }
            #[allow(unreachable_code)]
            Ok::<_, anyhow::Error>(())
        });
        let mut sentinel = std::process::Command::new("sleep").arg("30").spawn()?;
        let socket = Socket::bind(&config)?;
        let (admin, _receiver): (Commands, _) = mpsc::channel(1);
        let server_store = store.clone();
        let control = tokio::spawn(async move {
            let server_socket = socket.accept().await?;
            Socket::serve(
                server_socket,
                &server_store,
                &admin,
                &crate::config::Environment::process(),
                &Arc::new(Semaphore::new(1)),
            )
            .await
        });
        if use_cli {
            use std::io::{Read as _, Write as _};
            let master = rustix::pty::openpt(
                rustix::pty::OpenptFlags::RDWR
                    | rustix::pty::OpenptFlags::NOCTTY
                    | rustix::pty::OpenptFlags::CLOEXEC,
            )?;
            rustix::pty::grantpt(&master)?;
            rustix::pty::unlockpt(&master)?;
            let name = rustix::pty::ptsname(&master, Vec::new())?;
            let slave = std::fs::File::from(rustix::fs::open(
                name.as_c_str(),
                rustix::fs::OFlags::RDWR | rustix::fs::OFlags::NOCTTY | rustix::fs::OFlags::CLOEXEC,
                rustix::fs::Mode::empty(),
            )?);
            rustix::termios::tcsetwinsize(
                &slave,
                rustix::termios::Winsize {
                    ws_row: 12,
                    ws_col: 40,
                    ws_xpixel: 0,
                    ws_ypixel: 0,
                },
            )?;
            let original = rustix::termios::tcgetattr(&slave)?;
            let binary = built_binary("verkstad")?;
            let mut cli = tokio::process::Command::new("setsid")
                .arg("--ctty")
                .arg(binary)
                .arg("--config")
                .arg(&config)
                .arg("shell")
                .arg(&attempt.to_string()[..8])
                .stdin(std::process::Stdio::from(slave.try_clone()?))
                .stdout(std::process::Stdio::from(slave.try_clone()?))
                .stderr(std::process::Stdio::from(slave.try_clone()?))
                .kill_on_drop(true)
                .spawn()?;
            if missing_shell {
                let status = tokio::time::timeout(Duration::from_secs(10), cli.wait()).await??;
                ensure!(!status.success(), "CLI accepted missing shell");
                ensure!(
                    rustix::termios::tcgetattr(&slave)?.local_modes == original.local_modes,
                    "terminal entered raw mode"
                );
                let mut master = std::fs::File::from(master);
                let mut text = [0u8; 4096];
                let n = master.read(&mut text)?;
                ensure!(
                    String::from_utf8_lossy(&text[..n]).contains("Could not start /bin/sh"),
                    "startup diagnostic missing: {}",
                    String::from_utf8_lossy(&text[..n])
                );
            } else {
                tokio::time::timeout(Duration::from_secs(8), async {
                    loop {
                        if rustix::termios::tcgetattr(&slave)?.local_modes != original.local_modes {
                            break;
                        }
                        if let Some(status) = cli.try_wait()? {
                            bail!("CLI exited before readiness: {status}");
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await??;
                let mut master = std::fs::File::from(master);
                master.write_all(b"printf ROUNDTRIP_%s OK\nexit\n")?;
                let status = tokio::time::timeout(Duration::from_secs(10), cli.wait()).await??;
                ensure!(status.success(), "shell CLI failed: {status}");
                let restored = rustix::termios::tcgetattr(&slave)?;
                ensure!(
                    restored.local_modes == original.local_modes,
                    "terminal not restored"
                );
                let mut text = [0u8; 4096];
                let n = master.read(&mut text)?;
                ensure!(
                    String::from_utf8_lossy(&text[..n]).contains("ROUNDTRIP_OK"),
                    "CLI output missing"
                );
            }
        } else {
            let mut viewer = UnixStream::connect(location::socket(&config)?).await?;
            let data = STANDARD.encode(b"printf ROUNDTRIP_%s OK\n");
            let frame = format!("{}\n", serde_json::json!({"type":"input","data":data}));
            let mut first = serde_json::to_vec(&Request::Shell {
                attempt,
                rows: 12,
                columns: 40,
            })?;
            first.push(b'\n');
            first.extend_from_slice(&frame.as_bytes()[..frame.len() / 2]);
            // The first viewer frame is coalesced with the request, then fragmented.
            viewer.write_all(&first).await?;
            tokio::task::yield_now().await;
            viewer
                .write_all(&frame.as_bytes()[frame.len() / 2..])
                .await?;
            let mut viewer = BufReader::new(viewer);
            tokio::time::timeout(Duration::from_secs(8), async {
                loop {
                    let mut line = String::new();
                    ensure!(
                        viewer.read_line(&mut line).await? > 0,
                        "viewer EOF before ready"
                    );
                    let event: Value = serde_json::from_str(&line)?;
                    if event["event"] == "error" {
                        bail!("{}", event);
                    }
                    if event["event"] == "started" {
                        break;
                    }
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            let mut text = Vec::new();
            tokio::time::timeout(Duration::from_secs(8), async {
                loop {
                    let mut line = String::new();
                    ensure!(viewer.read_line(&mut line).await? > 0, "viewer EOF");
                    let event: Value = serde_json::from_str(&line)?;
                    if event["event"] == "error" {
                        bail!("{}", event);
                    }
                    if event["event"] == "output" {
                        text.extend(STANDARD.decode(event["data"].as_str().context("data")?)?);
                        if String::from_utf8_lossy(&text).contains("ROUNDTRIP_OK") {
                            break;
                        }
                    }
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            if end_turn {
                store
                    .transaction(move |db| {
                        db.execute(
                            "UPDATE attempts SET state='stopping' WHERE id=?",
                            [attempt.to_string()],
                        )?;
                        Ok(())
                    })
                    .await?;
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let mut line = String::new();
                        ensure!(
                            viewer.read_line(&mut line).await? > 0,
                            "missing turn-end diagnostic"
                        );
                        let event: Value = serde_json::from_str(&line)?;
                        if event["event"] == "error" {
                            ensure!(
                                event["message"]
                                    .as_str()
                                    .unwrap_or("")
                                    .contains("turn ended"),
                                "unexpected diagnostic"
                            );
                            break;
                        }
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await??;
            }
            drop(viewer);
        }
        let armed: bool = store.call(move |db| Ok(db.query_row("SELECT arm_intent=1 AND exec_id='fake-exec' AND phase='started_unarmed' FROM shell_sessions WHERE attempt_id=?", [attempt.to_string()], |r| r.get(0))?)).await?;
        ensure!(armed, "session was not journaled before ARM");
        control.await??;
        ensure!(
            tokio::time::timeout(Duration::from_secs(15), completed).await?? == Some(42),
            "helper drain not confirmed by fake Engine"
        );
        ensure!(sentinel.try_wait()?.is_none(), "provider sentinel exited");
        let _ = sentinel.kill();
        let _ = sentinel.wait();
        server.abort();
        let _ = server.await;
        store.close().await?;
        let reopened = Store::open(&cfg.main.storage.database, &root).await?;
        let session: String = reopened
            .call(move |db| {
                Ok(db.query_row(
                    "SELECT id FROM shell_sessions WHERE attempt_id=?",
                    [attempt.to_string()],
                    |r| r.get(0),
                )?)
            })
            .await?;
        let session_id: Uuid = session.parse()?;
        async fn receipt_status(store: &Store, session: Uuid) -> Result<Value> {
            let (server, mut client) = UnixStream::pair()?;
            let (admin, _receiver): (Commands, _) = mpsc::channel(1);
            let store = store.clone();
            let task = tokio::spawn(async move {
                Socket::serve(
                    server,
                    &store,
                    &admin,
                    &crate::config::Environment::process(),
                    &Arc::new(Semaphore::new(1)),
                )
                .await
            });
            client
                .write_all(&serde_json::to_vec(&Request::ShellReceipt { session })?)
                .await?;
            client.write_all(b"\n").await?;
            let mut data = Vec::new();
            client.read_to_end(&mut data).await?;
            task.await??;
            match serde_json::from_slice::<Response>(&data)? {
                Response::Report(value) => Ok(value),
                _ => bail!("receipt response missing"),
            }
        }
        assert_eq!(
            receipt_status(&reopened, session_id).await?["cleanup"],
            "unconfirmed"
        );
        crate::runtime::shell_recovery::reconcile_receipts(&reopened, &root).await?;
        assert_eq!(
            receipt_status(&reopened, session_id).await?["cleanup"],
            "confirmed"
        );
        let verified: bool = reopened.call(move |db| Ok(db.query_row("SELECT k.verified_at_ms IS NOT NULL FROM shell_receipt_keys k JOIN shell_sessions s ON s.id=k.session_id WHERE s.attempt_id=?", [attempt.to_string()], |r| r.get(0))?)).await?;
        ensure!(
            verified,
            "real helper receipt was not recovered from the journal"
        );
        reopened.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn public_shell_client_uses_pty_and_restores_terminal() -> Result<()> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        use serde_json::json;
        use std::io::Write as _;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let temp = tempfile::tempdir()?;
        let config = temp.path().join("config.yaml");
        crate::config::write_defaults(&config, crate::config::SourceType::Csv, None, None)?;
        let cfg = crate::config::LoadedConfig::load(&config)?;
        let store =
            Store::open(&cfg.main.storage.database, &cfg.main.storage.workspace_root).await?;
        store.record_config("test", "{}").await?;
        let issue = Uuid::new_v4();
        let attempt = Uuid::new_v4();
        store.transaction(move |db| {
            db.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'i','u','wf','agent','test','running','{}','/unused',0,0)",[issue.to_string()])?;
            db.execute("INSERT INTO attempts(id,issue_id,agent_id,profile_id,config_revision,state,container_name,created_at_ms) VALUES(?,?,'a','p','test','running','container',0)",rusqlite::params![attempt.to_string(),issue.to_string()])?; Ok(())
        }).await?;
        let socket = Socket::bind(&config)?;
        let (ready_tx, ready_rx) = oneshot::channel();
        let mock = tokio::spawn(async move {
            let mut stream = socket.accept().await?;
            let request: Request = serde_json::from_slice(&read_line(&mut stream).await?)?;
            ensure!(
                matches!(request,Request::Shell { attempt:id,rows:12,columns:40 } if id==attempt),
                "incorrect shell request"
            );
            stream.write_all(b"{\"event\":\"started\"}\n").await?;
            let _ = ready_tx.send(());
            let mut reader = BufReader::new(stream);
            let mut saw_key = false;
            let mut saw_resize = false;
            while !(saw_key && saw_resize) {
                let mut line = String::new();
                ensure!(
                    reader.read_line(&mut line).await? > 0,
                    "client disconnected"
                );
                let event: Value = serde_json::from_str(&line)?;
                if event["type"] == "input" {
                    saw_key = STANDARD
                        .decode(event["data"].as_str().context("data")?)?
                        .contains(&3);
                }
                if event["type"] == "resize" {
                    saw_resize = event["rows"] == 24 && event["columns"] == 80;
                }
            }
            reader
                .get_mut()
                .write_all(
                    format!(
                        "{}\n{}\n",
                        json!({"event":"output","data":STANDARD.encode(b"CLIENT_OK")}),
                        json!({"event":"completed","drained":true})
                    )
                    .as_bytes(),
                )
                .await?;
            Ok::<_, anyhow::Error>(())
        });
        let master = rustix::pty::openpt(
            rustix::pty::OpenptFlags::RDWR
                | rustix::pty::OpenptFlags::NOCTTY
                | rustix::pty::OpenptFlags::CLOEXEC,
        )?;
        rustix::pty::grantpt(&master)?;
        rustix::pty::unlockpt(&master)?;
        let name = rustix::pty::ptsname(&master, Vec::new())?;
        let slave = std::fs::File::from(rustix::fs::open(
            name.as_c_str(),
            rustix::fs::OFlags::RDWR | rustix::fs::OFlags::NOCTTY | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )?);
        rustix::termios::tcsetwinsize(
            &slave,
            rustix::termios::Winsize {
                ws_row: 12,
                ws_col: 40,
                ws_xpixel: 0,
                ws_ypixel: 0,
            },
        )?;
        let original = rustix::termios::tcgetattr(&slave)?;
        let binary = built_binary("verkstad")?;
        let mut cli = tokio::process::Command::new("setsid")
            .arg("--ctty")
            .arg(&binary)
            .arg("--config")
            .arg(&config)
            .arg("shell")
            .arg(&attempt.to_string()[..8])
            .stdin(std::process::Stdio::from(slave.try_clone()?))
            .stdout(std::process::Stdio::from(slave.try_clone()?))
            .stderr(std::process::Stdio::from(slave.try_clone()?))
            .kill_on_drop(true)
            .spawn()?;
        tokio::time::timeout(Duration::from_secs(8), ready_rx).await??;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if rustix::termios::tcgetattr(&slave)?.local_modes != original.local_modes {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        let mut master = std::fs::File::from(master);
        master.write_all(&[3])?;
        rustix::termios::tcsetwinsize(
            &slave,
            rustix::termios::Winsize {
                ws_row: 24,
                ws_col: 80,
                ws_xpixel: 0,
                ws_ypixel: 0,
            },
        )?;
        let pid = rustix::process::Pid::from_raw(i32::try_from(cli.id().context("CLI PID")?)?)
            .context("invalid CLI PID")?;
        rustix::process::kill_process(pid, rustix::process::Signal::WINCH)?;
        tokio::time::timeout(Duration::from_secs(8), mock).await???;
        let status = tokio::time::timeout(Duration::from_secs(8), cli.wait()).await??;
        ensure!(status.success(), "CLI failed: {status}");
        let restored = rustix::termios::tcgetattr(&slave)?;
        assert_eq!(restored.local_modes, original.local_modes);
        assert_eq!(restored.input_modes, original.input_modes);
        use std::io::Read as _;
        let mut output = [0u8; 4096];
        let n = master.read(&mut output)?;
        ensure!(
            String::from_utf8_lossy(&output[..n]).contains("CLIENT_OK"),
            "shell output missing"
        );
        let socket = Socket::bind(&config)?;
        let (ready_tx, ready_rx) = oneshot::channel();
        let mock = tokio::spawn(async move {
            let mut stream = socket.accept().await?;
            let _ = read_line(&mut stream).await?;
            stream.write_all(b"{\"event\":\"started\"}\n").await?;
            let _ = ready_tx.send(());
            let mut byte = [0u8; 64];
            while stream.read(&mut byte).await? > 0 {}
            Ok::<_, anyhow::Error>(())
        });
        let mut cli = tokio::process::Command::new("setsid")
            .arg("--ctty")
            .arg(&binary)
            .arg("--config")
            .arg(&config)
            .arg("shell")
            .arg(&attempt.to_string()[..8])
            .stdin(std::process::Stdio::from(slave.try_clone()?))
            .stdout(std::process::Stdio::from(slave.try_clone()?))
            .stderr(std::process::Stdio::from(slave.try_clone()?))
            .kill_on_drop(true)
            .spawn()?;
        tokio::time::timeout(Duration::from_secs(8), ready_rx).await??;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if rustix::termios::tcgetattr(&slave)?.local_modes != original.local_modes {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        let pid = rustix::process::Pid::from_raw(i32::try_from(cli.id().context("CLI PID")?)?)
            .context("invalid CLI PID")?;
        rustix::process::kill_process(pid, rustix::process::Signal::TERM)?;
        ensure!(
            !tokio::time::timeout(Duration::from_secs(8), cli.wait())
                .await??
                .success(),
            "signal exit should report uncertainty"
        );
        tokio::time::timeout(Duration::from_secs(5), mock).await???;
        let restored = rustix::termios::tcgetattr(&slave)?;
        assert_eq!(restored.local_modes, original.local_modes);
        assert_eq!(restored.input_modes, original.input_modes);
        for suspend_first in [true, false] {
            let socket = Socket::bind(&config)?;
            let (ready_tx, ready_rx) = oneshot::channel();
            let mock = tokio::spawn(async move {
                let mut stream = socket.accept().await?;
                let _ = read_line(&mut stream).await?;
                stream.write_all(b"{\"event\":\"started\"}\n").await?;
                let _ = ready_tx.send(());
                let mut data = [0u8; 64];
                while stream.read(&mut data).await? > 0 {}
                Ok::<_, anyhow::Error>(())
            });
            let mut cli = tokio::process::Command::new("setsid")
                .arg("--ctty")
                .arg(&binary)
                .arg("--config")
                .arg(&config)
                .arg("shell")
                .arg(&attempt.to_string()[..8])
                .stdin(std::process::Stdio::from(slave.try_clone()?))
                .stdout(std::process::Stdio::from(slave.try_clone()?))
                .stderr(std::process::Stdio::from(slave.try_clone()?))
                .kill_on_drop(true)
                .spawn()?;
            tokio::time::timeout(Duration::from_secs(8), ready_rx).await??;
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if rustix::termios::tcgetattr(&slave)?.local_modes != original.local_modes {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            let raw_pid = cli.id().context("CLI PID")?;
            let pid = rustix::process::Pid::from_raw(i32::try_from(raw_pid)?)
                .context("invalid CLI PID")?;
            if suspend_first {
                rustix::process::kill_process_group(pid, rustix::process::Signal::TSTP)?;
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let status = fs::read_to_string(format!("/proc/{raw_pid}/status"))?;
                        if status
                            .lines()
                            .any(|line| line.starts_with("State:") && line.contains("stopped"))
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await??;
                assert_eq!(
                    rustix::termios::tcgetattr(&slave)?.local_modes,
                    original.local_modes
                );
                rustix::process::kill_process_group(pid, rustix::process::Signal::CONT)?;
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        if rustix::termios::tcgetattr(&slave)?.local_modes != original.local_modes {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await??;
                rustix::process::kill_process(pid, rustix::process::Signal::TERM)?;
            } else {
                rustix::process::kill_process(pid, rustix::process::Signal::KILL)?;
            }
            let _ = tokio::time::timeout(Duration::from_secs(8), cli.wait()).await??;
            tokio::time::timeout(Duration::from_secs(5), mock).await???;
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let current = rustix::termios::tcgetattr(&slave)?;
                    if current.local_modes == original.local_modes
                        && current.input_modes == original.input_modes
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            let current = rustix::termios::tcgetattr(&slave)?;
            assert_eq!(current.output_modes, original.output_modes);
            assert_eq!(current.control_modes, original.control_modes);
            assert_eq!(current.input_speed(), original.input_speed());
            assert_eq!(current.output_speed(), original.output_speed());
            assert_eq!(
                format!("{:?}", current.special_codes),
                format!("{:?}", original.special_codes)
            );
        }
        store.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn shell_request_refuses_unknown_turn_before_engine_access() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Store::open(&dir.path().join("db"), &dir.path().join("workspace")).await?;
        let (server, mut client) = UnixStream::pair()?;
        let (admin, _receiver): (Commands, _) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            Socket::serve(
                server,
                &store,
                &admin,
                &crate::config::Environment::process(),
                &Arc::new(Semaphore::new(1)),
            )
            .await
        });
        let request = serde_json::to_vec(&Request::Shell {
            attempt: Uuid::new_v4(),
            rows: 24,
            columns: 80,
        })?;
        client.write_all(&request).await?;
        client.write_all(b"\n").await?;
        let mut reply = String::new();
        BufReader::new(client).read_line(&mut reply).await?;
        let event: Value = serde_json::from_str(&reply)?;
        assert_eq!(event["event"], "error");
        assert!(event["message"].as_str().unwrap().contains("not running"));
        task.await??;
        Ok(())
    }

    #[tokio::test]
    async fn cli_import_and_receipt_use_supervisor_with_fake_idle_inventory() -> Result<()> {
        use clap::Parser;
        let dir = tempfile::tempdir()?;
        let config = dir.path().join("config.yaml");
        crate::config::write_defaults(&config, crate::config::SourceType::Csv, None, None)?;
        let cfg = crate::config::LoadedConfig::load(&config)?;
        let root = cfg.main.storage.workspace_root.clone();
        let store = Store::open(&cfg.main.storage.database, &root).await?;
        store.record_config("test", "{}").await?;
        let issue = Uuid::new_v4();
        let path = root.join(issue.to_string());
        fs::create_dir_all(path.join("artifacts"))?;
        let workspace = path.to_string_lossy().to_string();
        store.transaction(move |db| { db.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'fixture','url','wf','agent','test','waiting','{}',?,0,0)", rusqlite::params![issue.to_string(),workspace])?; Ok(()) }).await?;
        let socket = Socket::bind(&config)?;
        let (admin, mut commands): (Commands, _) = mpsc::channel(4);
        let store_task = store.clone();
        let root_task = root.clone();
        let (sent, mut received) = mpsc::channel(2);
        let worker = tokio::spawn(async move {
            for _ in 0..4 {
                let (command, reply) = commands.recv().await.context("missing admin request")?;
                if let Admin::ExportTree { issue, source } = command {
                    use base64::{Engine as _, engine::general_purpose::STANDARD};
                    let result = crate::operator::exports::snapshot(
                        &store_task,
                        &root_task,
                        issue,
                        &source,
                        true,
                    )
                    .await
                    .map(|bytes| serde_json::json!({"archive":STANDARD.encode(bytes)}))
                    .map_err(|e| format!("{e:#}"));
                    let _ = reply.send(result);
                    continue;
                }
                let Admin::Import {
                    issue,
                    operation,
                    destination,
                    staged,
                    overwrite,
                    recursive,
                } = command
                else {
                    anyhow::bail!("wrong admin request")
                };
                let result = crate::operator::imports::publish_with_options(
                    &store_task,
                    &root_task,
                    issue,
                    &destination,
                    staged,
                    true,
                    crate::operator::imports::PublishOptions {
                        operation,
                        overwrite,
                        recursive,
                    },
                )
                .await
                .map_err(|e| format!("{e:#}"));
                let _ = reply.send(result);
                sent.send(operation).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let store_task = store.clone();
        let server = tokio::spawn(async move {
            let env = crate::config::Environment::process();
            let slots = Arc::new(Semaphore::new(8));
            for _ in 0..5 {
                let stream = socket.accept().await?;
                Socket::serve(stream, &store_task, &admin, &env, &slots).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let input = dir.path().join("binary");
        fs::write(&input, [0, 255, 1, 2])?;
        let cli = crate::cli::Cli::try_parse_from([
            "verkstad",
            "--config",
            config.to_str().unwrap(),
            "cp",
            "--issue",
            &issue.to_string(),
            input.to_str().unwrap(),
            "remote:/workspace/artifacts/input",
        ])?;
        cli.execute().await?;
        let _first = received.recv().await.context("missing first operation")?;
        assert_eq!(fs::read(path.join("artifacts/input"))?, [0, 255, 1, 2]);
        fs::write(&input, [9, 0, 255])?;
        let cli = crate::cli::Cli::try_parse_from([
            "verkstad",
            "--config",
            config.to_str().unwrap(),
            "cp",
            "--issue",
            &issue.to_string(),
            "--overwrite",
            input.to_str().unwrap(),
            "remote:/workspace/artifacts/input",
        ])?;
        cli.execute().await?;
        let operation = received
            .recv()
            .await
            .context("missing overwrite operation")?;
        assert_eq!(fs::read(path.join("artifacts/input"))?, [9, 0, 255]);
        let receipt = receipt(&config, operation).await?;
        assert_eq!(receipt["phase"], "committed");
        let output = dir.path().join("export");
        fs::write(&output, b"previous")?;
        let cli = crate::cli::Cli::try_parse_from([
            "verkstad",
            "--config",
            config.to_str().unwrap(),
            "cp",
            "--issue",
            &issue.to_string(),
            "--overwrite",
            "remote:/workspace/artifacts/input",
            output.to_str().unwrap(),
        ])?;
        cli.execute().await?;
        assert_eq!(fs::read(&output)?, [9, 0, 255]);
        let tree = dir.path().join("tree");
        fs::create_dir_all(tree.join("nested/empty"))?;
        fs::write(tree.join("nested/data"), [0, 255, 4])?;
        let cli = crate::cli::Cli::try_parse_from([
            "verkstad",
            "--config",
            config.to_str().unwrap(),
            "cp",
            "--issue",
            &issue.to_string(),
            "-r",
            tree.to_str().unwrap(),
            "remote:/workspace/artifacts/tree",
        ])?;
        cli.execute().await?;
        received.recv().await.context("missing tree operation")?;
        assert_eq!(
            fs::read(path.join("artifacts/tree/nested/data"))?,
            [0, 255, 4]
        );
        assert!(path.join("artifacts/tree/nested/empty").is_dir());
        let export = dir.path().join("tree-export");
        let cli = crate::cli::Cli::try_parse_from([
            "verkstad",
            "--config",
            config.to_str().unwrap(),
            "cp",
            "--issue",
            &issue.to_string(),
            "-r",
            "remote:/workspace/artifacts/tree",
            export.to_str().unwrap(),
        ])?;
        cli.execute().await?;
        assert_eq!(fs::read(export.join("nested/data"))?, [0, 255, 4]);
        assert!(export.join("nested/empty").is_dir());
        worker.await??;
        server.await??;
        store.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_tree_export_does_not_publish() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = dir.path().join("config.yaml");
        crate::config::write_defaults(&config, crate::config::SourceType::Csv, None, None)?;
        let socket = Socket::bind(&config)?;
        let task = tokio::spawn(async move {
            let mut stream = socket.accept().await?;
            let _request = read_line(&mut stream).await?;
            stream
                .write_all(b"{\"Report\":{\"bytes\":100}}\npartial")
                .await?;
            stream.shutdown().await?;
            Ok::<_, anyhow::Error>(())
        });
        let destination = dir.path().join("output");
        assert!(
            export_tree(
                &config,
                Uuid::new_v4(),
                "remote:/workspace/artifacts/tree",
                &destination
            )
            .await
            .is_err()
        );
        assert!(!destination.exists());
        task.await??;
        Ok(())
    }

    #[tokio::test]
    async fn disconnect_before_commit_never_dispatches_but_after_commit_does() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("workspace");
        let store = Store::open(&dir.path().join("db"), &root).await?;
        store.record_config("test", "{}").await?;
        let issue = Uuid::new_v4();
        let path = root.join(issue.to_string());
        fs::create_dir_all(path.join("artifacts"))?;
        let workspace = path.to_string_lossy().to_string();
        store.transaction(move |tx| { tx.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'fixture','url','wf','agent','test','waiting','{}',?,0,0)", rusqlite::params![issue.to_string(),workspace])?; Ok(()) }).await?;
        fs::write(path.join("artifacts/x"), b"original")?;
        for (commit, recursive) in [(false, false), (false, true), (true, false)] {
            let (server, mut client) = UnixStream::pair()?;
            let (sender, mut receiver) = mpsc::channel(2);
            let store_task = store.clone();
            let task = tokio::spawn(async move {
                Socket::serve(
                    server,
                    &store_task,
                    &sender,
                    &crate::config::Environment::process(),
                    &Arc::new(Semaphore::new(8)),
                )
                .await
            });
            let operation = Uuid::new_v4();
            let request = Request::Import {
                issue,
                operation,
                destination: "remote:/workspace/artifacts/x".into(),
                size: 3,
                overwrite: !recursive,
                recursive,
            };
            client.write_all(&serde_json::to_vec(&request)?).await?;
            client.write_all(b"\n").await?;
            let ready: Value = serde_json::from_slice(&read_line(&mut client).await?)?;
            assert_eq!(ready["ready"], true);
            client.write_all(b"abc").await?;
            let staged: Value = serde_json::from_slice(&read_line(&mut client).await?)?;
            assert_eq!(staged["staged"], true);
            if commit {
                client.write_all(b"commit\n").await?;
            }
            drop(client);
            if commit {
                let (command, reply) =
                    tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                        .await?
                        .context("commit was not dispatched")?;
                let Admin::Import {
                    issue,
                    operation: received,
                    destination,
                    staged,
                    overwrite,
                    recursive,
                } = command
                else {
                    anyhow::bail!("wrong command")
                };
                assert_eq!(received, operation);
                let result = crate::operator::imports::publish_with_options(
                    &store,
                    &root,
                    issue,
                    &destination,
                    staged,
                    true,
                    crate::operator::imports::PublishOptions {
                        operation,
                        overwrite,
                        recursive,
                    },
                )
                .await
                .map_err(|e| format!("{e:#}"));
                let _ = reply.send(result);
                let (server, mut receipt_client) = UnixStream::pair()?;
                let (admin, _receiver) = mpsc::channel(1);
                let task_store = store.clone();
                let receipt_task = tokio::spawn(async move {
                    Socket::serve(
                        server,
                        &task_store,
                        &admin,
                        &crate::config::Environment::process(),
                        &Arc::new(Semaphore::new(8)),
                    )
                    .await
                });
                receipt_client
                    .write_all(&serde_json::to_vec(&Request::ImportReceipt { operation })?)
                    .await?;
                receipt_client.write_all(b"\n").await?;
                receipt_client.shutdown().await?;
                let response: Response = serde_json::from_slice(&read_line(receipt_client).await?)?;
                let Response::Report(receipt) = response else {
                    anyhow::bail!("expected receipt")
                };
                assert_eq!(receipt["phase"], "committed");
                receipt_task.await??;
                assert_eq!(fs::read(path.join("artifacts/x"))?, b"abc");
            } else {
                assert_eq!(fs::read(path.join("artifacts/x"))?, b"original");
            }
            let _ = task.await?;
            assert!(receiver.try_recv().is_err());
        }
        store.close().await?;
        Ok(())
    }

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
