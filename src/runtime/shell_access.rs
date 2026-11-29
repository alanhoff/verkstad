//! Same-user shell preflight. Arming remains disabled until session recovery exists.
use crate::{
    config,
    runtime::{
        engine::{Engine, Identity},
        workspace::Workspace,
    },
    store::Store,
};
use anyhow::{Context, Result, bail, ensure};
use bollard::{
    container::LogOutput,
    exec::{CreateExecOptions, StartExecOptions, StartExecResults},
};
use futures_util::TryStreamExt;
use std::{os::unix::fs::MetadataExt, path::Path, time::Duration};
use tokio::{io::AsyncWriteExt, net::UnixStream};
use uuid::Uuid;

const HELPER: &str = "/usr/local/bin/verkstad-shell-helper";

pub(crate) async fn serve(
    stream: &mut UnixStream,
    store: &Store,
    attempt: Uuid,
    rows: u16,
    columns: u16,
) -> Result<()> {
    ensure!(rows > 0 && columns > 0, "terminal size must be nonzero");
    let id = attempt.to_string();
    let (installation, issue, name, docker, revision, image): (String,String,String,String,String,String) = store.call(move |db| {
        Ok(db.query_row("SELECT (SELECT id FROM installation WHERE singleton=1), issue_id,container_name,docker_id,config_revision,image_digest FROM attempts WHERE id=? AND state='running'", [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)))?)
    }).await.context("turn is not running or lacks its recorded identity; use retained logs")?;
    let identity = Identity {
        installation: installation.parse()?,
        issue: issue.parse()?,
        attempt,
    };
    ensure!(
        name == identity.name(),
        "recorded container name conflicts with turn identity"
    );
    let cfg = config::snapshots::revision(store, &revision).await?;
    let workspace = Workspace::open(&cfg.main.storage.workspace_root, identity.issue)?;
    let metadata = std::fs::metadata(&workspace.root)?;
    ensure!(metadata.uid() != 0, "shell job user must be non-root");
    let expected_user = format!("{}:{}", metadata.uid(), metadata.gid());
    let receipt_source = workspace
        .private
        .join("shell-receipts")
        .join(attempt.to_string());
    let receipt_meta = std::fs::symlink_metadata(&receipt_source)
        .context("shell receipt directory missing; restart turn with an updated image")?;
    ensure!(
        receipt_meta.is_dir()
            && receipt_meta.uid() == metadata.uid()
            && receipt_meta.mode() & 0o700 == 0o700
            && receipt_source.canonicalize()? == receipt_source,
        "invalid shell receipt directory ownership or path"
    );
    let engine = Engine::connect(&cfg.main.runtime.docker_host).await?;
    let generation = inspect(
        &engine,
        &identity,
        &docker,
        &expected_user,
        &receipt_source,
        &image,
    )
    .await?;
    let session = Uuid::new_v4();
    record_intent(store, session, attempt, &docker, &generation).await?;
    let config = CreateExecOptions::<String> {
        attach_stdin: Some(true),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        tty: Some(false),
        privileged: Some(false),
        user: Some(expected_user.clone()),
        working_dir: Some("/workspace".into()),
        cmd: Some(vec![HELPER.into()]),
        ..Default::default()
    };
    let exec = engine
        .client()
        .create_exec(&docker, config)
        .await
        .context("create shell helper exec")?;
    ensure!(!exec.id.is_empty(), "Docker omitted shell exec id");
    record_created(store, session, &exec.id).await?;
    ensure!(
        inspect(
            &engine,
            &identity,
            &docker,
            &expected_user,
            &receipt_source,
            &image
        )
        .await?
            == generation,
        "container generation changed during shell setup"
    );
    let id = attempt.to_string();
    let expected = docker.clone();
    let active: bool = store.call(move |db| Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM attempts WHERE id=? AND state='running' AND docker_id=?)", [id, expected], |r| r.get(0))?)).await?;
    ensure!(active, "turn ended during shell setup");
    record_start_intent(store, session).await?;
    let started = engine
        .client()
        .start_exec(
            &exec.id,
            Some(StartExecOptions {
                detach: false,
                tty: false,
                output_capacity: Some(32768),
            }),
        )
        .await
        .context("start shell helper exec")?;
    let StartExecResults::Attached {
        mut output,
        mut input,
    } = started
    else {
        bail!("Docker detached shell helper")
    };
    let ctx = ArmContext {
        store,
        session,
        engine: &engine,
        identity: &identity,
        docker: &docker,
        user: &expected_user,
        source: &receipt_source,
        generation: &generation,
        image: &image,
        rows,
        columns,
    };
    armed_relay(stream, ctx, &mut output, &mut input).await
}

async fn record_intent(
    store: &Store,
    session: Uuid,
    attempt: Uuid,
    docker: &str,
    generation: &str,
) -> Result<()> {
    let docker = docker.to_owned();
    let generation = generation.to_owned();
    store.transaction(move |db| {
        let changed = db.execute("INSERT INTO shell_sessions(id,attempt_id,container_id,start_generation,phase,created_at_ms) SELECT ?,id,docker_id,?,'intent',? FROM attempts WHERE id=? AND state='running' AND docker_id=?", rusqlite::params![session.to_string(),generation,chrono::Utc::now().timestamp_millis(),attempt.to_string(),docker])?;
        ensure!(changed == 1, "turn ended before shell intent was recorded"); Ok(())
    }).await
}
async fn record_created(store: &Store, session: Uuid, exec: &str) -> Result<()> {
    let exec = exec.to_owned();
    store
        .transaction(move |db| {
            let changed = db.execute(
                "UPDATE shell_sessions SET phase='created',exec_id=? WHERE id=? AND phase='intent'",
                rusqlite::params![exec, session.to_string()],
            )?;
            ensure!(changed == 1, "shell intent changed");
            Ok(())
        })
        .await
}
async fn record_start_intent(store: &Store, session: Uuid) -> Result<()> {
    store
        .transaction(move |db| {
            let changed = db.execute(
                "UPDATE shell_sessions SET phase='started_unarmed' WHERE id=? AND phase='created'",
                [session.to_string()],
            )?;
            ensure!(changed == 1, "shell exec identity not recorded");
            Ok(())
        })
        .await
}

struct ArmContext<'a> {
    store: &'a Store,
    session: Uuid,
    engine: &'a Engine,
    identity: &'a Identity,
    docker: &'a str,
    user: &'a str,
    source: &'a Path,
    generation: &'a str,
    image: &'a str,
    rows: u16,
    columns: u16,
}
async fn armed_relay<S, W>(
    stream: &mut UnixStream,
    ctx: ArmContext<'_>,
    output: &mut S,
    input: &mut W,
) -> Result<()>
where
    S: futures_util::stream::Stream<Item = std::result::Result<LogOutput, bollard::errors::Error>>
        + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut pending = Vec::new();
    let hello = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = output
                .try_next()
                .await?
                .context("helper disconnected before hello")?;
            let LogOutput::StdOut { message } = frame else {
                bail!("helper hello error")
            };
            pending.extend_from_slice(&message);
            ensure!(pending.len() <= 32768, "helper frame too large");
            if let Some(n) = pending.iter().position(|b| *b == b'\n') {
                break Ok::<_, anyhow::Error>(pending.drain(..=n).collect::<Vec<_>>());
            }
        }
    })
    .await
    .context("helper hello timed out")??;
    let value: serde_json::Value = serde_json::from_slice(&hello)?;
    ensure!(
        value["event"] == "hello" && value["version"] == 1,
        "invalid helper version"
    );
    let mut secret = [0u8; 32];
    openssl::rand::rand_bytes(&mut secret)?;
    let session = ctx.session;
    ensure!(
        inspect(
            ctx.engine,
            ctx.identity,
            ctx.docker,
            ctx.user,
            ctx.source,
            ctx.image
        )
        .await?
            == ctx.generation,
        "container generation changed before ARM"
    );
    let spec = ctx.store.transaction(move |db| {
        let row: (String,String,String,String) = db.query_row("SELECT attempt_id,container_id,start_generation,exec_id FROM shell_sessions WHERE id=? AND phase='started_unarmed' AND exec_id IS NOT NULL AND EXISTS (SELECT 1 FROM attempts WHERE attempts.id=shell_sessions.attempt_id AND attempts.state='running' AND attempts.docker_id=shell_sessions.container_id AND NOT EXISTS(SELECT 1 FROM workspace_reservations w WHERE w.issue_id=attempts.issue_id))",[session.to_string()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
        db.execute("UPDATE shell_sessions SET arm_intent=1 WHERE id=? AND arm_intent=0", [session.to_string()])?;
        db.execute("INSERT INTO shell_receipt_keys(session_id,secret) VALUES(?,?)", rusqlite::params![session.to_string(),secret.as_slice()])?;
        Ok(crate::runtime::shell_receipt::Spec { identity:crate::runtime::shell_receipt::Identity { session,attempt:row.0.parse()?,container:row.1,generation:row.2,exec:row.3 }, key:hex::encode(secret), directory:crate::runtime::workspace::SHELL_RECEIPT_TARGET.into() })
    }).await?;
    let info = serde_json::json!({"event":"session","session":session});
    tokio::time::timeout(
        Duration::from_secs(5),
        stream.write_all(format!("{info}\n").as_bytes()),
    )
    .await
    .context("shell session notice timed out")??;
    let arm =
        serde_json::json!({"type":"arm","rows":ctx.rows,"columns":ctx.columns,"receipt":spec});
    tokio::time::timeout(
        Duration::from_secs(5),
        input.write_all(format!("{arm}\n").as_bytes()),
    )
    .await
    .context("helper ARM timed out")??;
    let attempt = ctx.identity.attempt.to_string();
    let relay = relay_frames(stream, output, input, pending);
    tokio::pin!(relay);
    let mut poll = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            result = &mut relay => return result,
            _ = poll.tick() => {
                let id=attempt.clone();
                let running: bool=ctx.store.call(move |db| Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM attempts WHERE id=? AND state='running')", [id], |r|r.get(0))?)).await?;
                if !running { bail!("turn ended; shell cleanup unconfirmed"); }
            }
        }
    }
}

/// Relay bounded line frames while the original viewer is connected. This does
/// not arm a helper or establish cleanup; callers must provide those guarantees.
#[doc(hidden)]
pub async fn relay_frames<S, W>(
    stream: &mut UnixStream,
    output: &mut S,
    input: &mut W,
    mut helper: Vec<u8>,
) -> Result<()>
where
    S: futures_util::stream::Stream<Item = std::result::Result<LogOutput, bollard::errors::Error>>
        + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    use base64::Engine as _;
    use tokio::io::AsyncReadExt;
    const LIMIT: usize = 32768;
    ensure!(helper.len() <= LIMIT, "initial helper frame too large");
    let (mut client, mut viewer) = stream.split();
    let mut viewer_pending = Vec::new();
    let mut read_buf = [0u8; 4096];
    loop {
        // Decoder state is owned outside select, so a cancelled read cannot
        // discard a partially received line.
        while let Some(n) = helper.iter().position(|b| *b == b'\n') {
            let frame: Vec<u8> = helper.drain(..=n).collect();
            let event: serde_json::Value = serde_json::from_slice(&frame)?;
            if event["event"] == "challenge" {
                let id = event["id"].as_u64().context("invalid lease challenge")?;
                let ack = serde_json::json!({"type":"ack", "id":id});
                tokio::time::timeout(
                    Duration::from_secs(5),
                    input.write_all(format!("{ack}\n").as_bytes()),
                )
                .await
                .context("helper write timed out")??;
            } else {
                tokio::time::timeout(Duration::from_secs(5), viewer.write_all(&frame))
                    .await
                    .context("viewer write timed out")??;
            }
        }
        tokio::select! {
            biased;
            result = client.read(&mut read_buf) => {
                let n = result?;
                if n == 0 { tokio::time::timeout(Duration::from_secs(5),input.shutdown()).await.context("helper shutdown timed out")??; return Ok(()); }
                for &byte in &read_buf[..n] {
                    viewer_pending.push(byte);
                    ensure!(viewer_pending.len() <= LIMIT, "viewer frame too large");
                    if byte == b'\n' {
                        let value: serde_json::Value = serde_json::from_slice(&viewer_pending)?;
                        match value["type"].as_str() {
                            Some("input") => { let data = value["data"].as_str().context("missing input data")?; let bytes = base64::engine::general_purpose::STANDARD.decode(data)?; ensure!(bytes.len() <= 16384, "shell input too large"); }
                            Some("resize") => { for name in ["rows", "columns"] { let n = value[name].as_u64().context("invalid terminal size")?; ensure!(n > 0 && n <= u16::MAX as u64, "invalid terminal size"); } }
                            Some("close") => (),
                            _ => bail!("unsupported viewer frame"),
                        }
                        tokio::time::timeout(Duration::from_secs(5), input.write_all(&viewer_pending)).await.context("helper write timed out")??;
                        viewer_pending.clear();
                    }
                }
            }
            frame = output.try_next() => {
                let Some(LogOutput::StdOut { message }) = frame? else { return Ok(()) };
                for &byte in message.iter() {
                    helper.push(byte);
                    ensure!(helper.len() <= LIMIT, "helper frame too large");
                    // Stop at each complete line so coalesced lines cannot
                    // inflate the bounded decoder buffer.
                    if byte == b'\n' {
                        let frame = std::mem::take(&mut helper);
                        let event: serde_json::Value = serde_json::from_slice(&frame)?;
                        if event["event"] == "challenge" {
                            let id = event["id"].as_u64().context("invalid lease challenge")?;
                            let ack = serde_json::json!({"type":"ack", "id":id});
                            tokio::time::timeout(Duration::from_secs(5),input.write_all(format!("{ack}\n").as_bytes())).await.context("helper write timed out")??;
                        } else {
                            tokio::time::timeout(Duration::from_secs(5),viewer.write_all(&frame)).await.context("viewer write timed out")??;
                        }
                    }
                }
            }
        }
    }
}

/// Checks an unarmed helper handshake and closes input without granting a lease.
#[doc(hidden)]
pub async fn probe<S, W>(output: &mut S, input: &mut W) -> Result<()>
where
    S: futures_util::stream::Stream<Item = std::result::Result<LogOutput, bollard::errors::Error>>
        + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut hello = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(frame) = output.try_next().await? {
            match frame {
                LogOutput::StdOut { message } => {
                    hello.extend_from_slice(&message);
                    ensure!(hello.len() <= 32768, "shell handshake too large");
                    if hello.contains(&b'\n') {
                        break;
                    }
                }
                _ => bail!("shell helper failed before handshake"),
            }
        }
        Ok::<(), anyhow::Error>(())
    })
    .await
    .context("shell helper handshake timed out")??;
    ensure!(hello.contains(&b'\n'), "incomplete helper hello");
    let line = hello
        .split(|&b| b == b'\n')
        .next()
        .context("missing helper hello")?;
    let value: serde_json::Value = serde_json::from_slice(line).context("invalid helper hello")?;
    ensure!(
        value["event"] == "hello" && value["version"] == 1,
        "incompatible shell helper"
    );
    tokio::time::timeout(Duration::from_secs(5), input.shutdown())
        .await
        .context("shell helper input shutdown timed out")??;
    Ok(())
}

async fn inspect(
    engine: &Engine,
    identity: &Identity,
    id: &str,
    user: &str,
    receipt_source: &Path,
    image: &str,
) -> Result<String> {
    engine.live_target(identity, id).await?;
    let raw = engine.client().inspect_container(id, None).await?;
    ensure!(
        raw.image.as_deref() == Some(image),
        "container image differs from recorded job image"
    );
    validate_inspection(raw, id, user, receipt_source)
}

fn validate_inspection(
    raw: bollard::models::ContainerInspectResponse,
    id: &str,
    user: &str,
    receipt_source: &Path,
) -> Result<String> {
    ensure!(
        raw.id.as_deref() == Some(id),
        "container ID changed during shell setup"
    );
    ensure!(
        raw.config.as_ref().and_then(|c| c.user.as_deref()) == Some(user),
        "container user differs from recorded job user"
    );
    let target = Path::new(crate::runtime::workspace::SHELL_RECEIPT_TARGET);
    let mut found = false;
    for mount in raw.mounts.context("container mounts missing")? {
        let destination = mount
            .destination
            .context("container mount destination missing")?;
        let path = Path::new(&destination);
        ensure!(
            path.is_absolute() && !Path::new(HELPER).starts_with(path),
            "mount shadows shell helper"
        );
        if path == target {
            ensure!(
                !found
                    && mount.typ.as_deref() == Some("bind")
                    && mount.source.as_deref().map(Path::new) == Some(receipt_source)
                    && mount.rw == Some(true),
                "invalid shell receipt bind mount"
            );
            found = true;
        } else {
            ensure!(
                !path.starts_with(target) && !target.starts_with(path),
                "mount overlaps shell receipt directory"
            );
        }
    }
    ensure!(found, "shell receipt bind mount missing");
    let state = raw.state.context("container state missing")?;
    ensure!(state.running == Some(true), "turn is no longer running");
    let started = state
        .started_at
        .context("container start generation missing")?;
    ensure!(
        !started.is_empty() && !started.starts_with("0001-"),
        "invalid container start generation"
    );
    Ok(started)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn stalled_viewer_stops_relay_with_bounded_write() -> Result<()> {
        let (mut server, _viewer) = UnixStream::pair()?;
        let payload = format!(
            "{}\n",
            serde_json::json!({"event":"output", "data":"x".repeat(24000)})
        );
        let frames = std::iter::repeat_with(|| {
            Ok(LogOutput::StdOut {
                message: payload.as_bytes().to_vec().into(),
            })
        })
        .take(100);
        let mut output = futures_util::stream::iter(frames);
        let mut input = tokio::io::sink();
        let error = tokio::time::timeout(
            Duration::from_secs(8),
            relay_frames(&mut server, &mut output, &mut input, Vec::new()),
        )
        .await?
        .unwrap_err();
        assert!(format!("{error:#}").contains("viewer write timed out"));
        Ok(())
    }

    #[tokio::test]
    async fn journal_persists_identity_before_exec_and_leaves_uncertain_start_unconfirmed()
    -> Result<()> {
        let temp = tempfile::tempdir()?;
        let dbpath = temp.path().join("db");
        let root = temp.path().join("workspace");
        let store = Store::open(&dbpath, &root).await?;
        store.record_config("test", "{}").await?;
        let issue = Uuid::new_v4();
        let attempt = Uuid::new_v4();
        let session = Uuid::new_v4();
        store.transaction(move |db| {
            db.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'i','u','wf','agent','test','running','{}','/unused',0,0)", [issue.to_string()])?;
            db.execute("INSERT INTO attempts(id,issue_id,agent_id,profile_id,config_revision,state,container_name,docker_id,created_at_ms) VALUES(?,?,'agent','profile','test','running','container','docker-full-id',0)", rusqlite::params![attempt.to_string(),issue.to_string()])?;
            Ok(())
        }).await?;
        assert!(
            record_intent(&store, session, attempt, "wrong", "generation")
                .await
                .is_err()
        );
        record_intent(&store, session, attempt, "docker-full-id", "generation").await?;
        assert!(record_start_intent(&store, session).await.is_err());
        record_created(&store, session, "exec-id").await?;
        assert!(record_created(&store, session, "other").await.is_err());
        record_start_intent(&store, session).await?;
        store.close().await?;
        let reopened = Store::open(&dbpath, &root).await?;
        let record: (String,String,String,String) = reopened.call(move |db| Ok(db.query_row("SELECT container_id,start_generation,exec_id,phase FROM shell_sessions WHERE id=?", [session.to_string()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?)).await?;
        assert_eq!(
            record,
            (
                "docker-full-id".into(),
                "generation".into(),
                "exec-id".into(),
                "started_unarmed".into()
            )
        );
        reopened.close().await?;
        Ok(())
    }

    #[test]
    fn inspection_requires_generation_exact_user_and_unshadowed_helper() -> Result<()> {
        let raw = json!({"Id":"full-id","Config":{"User":"1000:1000"},"State":{"Running":true,"StartedAt":"2026-01-01T00:00:00Z"},"Mounts":[{"Destination":"/run/verkstad/shell-receipts","Source":"/trusted","Type":"bind","RW":true}]});
        let parse = |value| serde_json::from_value(value).map_err(anyhow::Error::from);
        assert_eq!(
            validate_inspection(
                parse(raw.clone())?,
                "full-id",
                "1000:1000",
                Path::new("/trusted")
            )?,
            "2026-01-01T00:00:00Z"
        );
        assert!(
            validate_inspection(
                parse(raw.clone())?,
                "other",
                "1000:1000",
                Path::new("/trusted")
            )
            .is_err()
        );
        assert!(
            validate_inspection(
                parse(raw.clone())?,
                "full-id",
                "1001:1000",
                Path::new("/trusted")
            )
            .is_err()
        );
        for bad in [
            json!([]),
            json!([{"Destination":"/run/verkstad/shell-receipts","Source":"/wrong","Type":"bind","RW":true}]),
            json!([{"Destination":"/run/verkstad/shell-receipts","Source":"/trusted","Type":"bind","RW":false}]),
            json!([{"Destination":"/run/verkstad/shell-receipts","Source":"/trusted","Type":"volume","RW":true}]),
        ] {
            let mut invalid = raw.clone();
            invalid["Mounts"] = bad;
            assert!(
                validate_inspection(
                    parse(invalid)?,
                    "full-id",
                    "1000:1000",
                    Path::new("/trusted")
                )
                .is_err()
            );
        }
        let mut shadow = raw.clone();
        shadow["Mounts"][0]["Destination"] = json!("/usr/local");
        assert!(
            validate_inspection(
                parse(shadow)?,
                "full-id",
                "1000:1000",
                Path::new("/trusted")
            )
            .is_err()
        );
        let mut stopped = raw.clone();
        stopped["State"]["Running"] = json!(false);
        assert!(
            validate_inspection(
                parse(stopped)?,
                "full-id",
                "1000:1000",
                Path::new("/trusted")
            )
            .is_err()
        );
        let mut missing = raw;
        missing["State"]
            .as_object_mut()
            .unwrap()
            .remove("StartedAt");
        assert!(
            validate_inspection(
                parse(missing)?,
                "full-id",
                "1000:1000",
                Path::new("/trusted")
            )
            .is_err()
        );
        Ok(())
    }
}
