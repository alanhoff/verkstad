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

pub(crate) async fn serve(stream: &mut UnixStream, store: &Store, attempt: Uuid) -> Result<()> {
    serve_impl(stream, store, attempt, false).await
}
#[cfg(test)]
pub(crate) async fn serve_test(
    stream: &mut UnixStream,
    store: &Store,
    attempt: Uuid,
) -> Result<()> {
    serve_impl(stream, store, attempt, true).await
}
async fn serve_impl(
    stream: &mut UnixStream,
    store: &Store,
    attempt: Uuid,
    _test_arm: bool,
) -> Result<()> {
    let id = attempt.to_string();
    let (installation, issue, name, docker, revision): (String,String,String,String,String) = store.call(move |db| {
        Ok(db.query_row("SELECT (SELECT id FROM installation WHERE singleton=1), issue_id,container_name,docker_id,config_revision FROM attempts WHERE id=? AND state='running'", [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?)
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
    let engine = Engine::connect(&cfg.main.runtime.docker_host).await?;
    let generation = inspect(&engine, &identity, &docker, &expected_user).await?;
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
        inspect(&engine, &identity, &docker, &expected_user).await? == generation,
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
    #[cfg(test)]
    if _test_arm {
        return test_relay(stream, store, session, &mut output, &mut input).await;
    }
    // No ARM can be sent until authenticated restart receipts and relay exist.
    probe(&mut output, &mut input).await?;
    let report = serde_json::json!({"event":"unavailable", "session":session, "cleanup":"unconfirmed", "message":"shell session recovery is not implemented"});
    stream.write_all(format!("{report}\n").as_bytes()).await?;
    Ok(())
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

// This test-only route is intentionally inaccessible in production builds. It
// exercises the real supervisor and Engine attachment without asserting that
// the unfinished recovery protocol makes interactive sessions safe to expose.
#[cfg(test)]
async fn test_relay<S, W>(
    stream: &mut UnixStream,
    store: &Store,
    session: Uuid,
    output: &mut S,
    input: &mut W,
) -> Result<()>
where
    S: futures_util::stream::Stream<Item = std::result::Result<LogOutput, bollard::errors::Error>>
        + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
    let mut pending = Vec::new();
    let hello = loop {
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
            break pending.drain(..=n).collect::<Vec<_>>();
        }
    };
    let value: serde_json::Value = serde_json::from_slice(&hello)?;
    ensure!(
        value["event"] == "hello" && value["version"] == 1,
        "invalid helper version"
    );
    store.transaction(move |db| {
        let changed = db.execute("UPDATE shell_sessions SET arm_intent=1 WHERE id=? AND phase='started_unarmed' AND exec_id IS NOT NULL AND EXISTS (SELECT 1 FROM attempts WHERE attempts.id=shell_sessions.attempt_id AND attempts.state='running' AND attempts.docker_id=shell_sessions.container_id)", [session.to_string()])?;
        ensure!(changed == 1, "shell session no longer eligible for ARM"); Ok(())
    }).await?;
    input
        .write_all(b"{\"type\":\"arm\",\"rows\":12,\"columns\":40}\n")
        .await?;
    let (read, mut viewer) = stream.split();
    // Test frames are small and only the original viewer can send renewals.
    let mut client = BufReader::new(read);
    loop {
        tokio::select! {
            frame = output.try_next() => {
                let Some(LogOutput::StdOut { message }) = frame? else { break };
                pending.extend_from_slice(&message);
                ensure!(pending.len() <= 32768, "helper frame too large");
                while let Some(n) = pending.iter().position(|b| *b == b'\n') {
                    let frame: Vec<u8> = pending.drain(..=n).collect();
                    let event: serde_json::Value = serde_json::from_slice(&frame)?;
                    if event["event"] == "challenge" {
                        let ack = serde_json::json!({"type":"ack", "id":event["id"]});
                        input.write_all(format!("{ack}\n").as_bytes()).await?;
                    } else {
                        viewer.write_all(&frame).await?;
                    }
                }
            }
            frame = async { let mut frame = Vec::new(); let n = (&mut client).take(32769).read_until(b'\n', &mut frame).await?; Ok::<_,std::io::Error>((n,frame)) } => {
                let (n, frame) = frame?;
                if n == 0 { input.shutdown().await?; break; }
                ensure!(n <= 32768 && frame.last() == Some(&b'\n'), "invalid viewer frame");
                let value: serde_json::Value = serde_json::from_slice(&frame)?;
                ensure!(value["type"] == "input", "unsupported viewer frame");
                input.write_all(&frame).await?;
            }
        }
    }
    Ok(())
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

async fn inspect(engine: &Engine, identity: &Identity, id: &str, user: &str) -> Result<String> {
    engine.live_target(identity, id).await?;
    let raw = engine.client().inspect_container(id, None).await?;
    validate_inspection(raw, id, user)
}

fn validate_inspection(
    raw: bollard::models::ContainerInspectResponse,
    id: &str,
    user: &str,
) -> Result<String> {
    ensure!(
        raw.id.as_deref() == Some(id),
        "container ID changed during shell setup"
    );
    ensure!(
        raw.config.as_ref().and_then(|c| c.user.as_deref()) == Some(user),
        "container user differs from recorded job user"
    );
    for mount in raw.mounts.context("container mounts missing")? {
        let destination = mount
            .destination
            .context("container mount destination missing")?;
        let path = Path::new(&destination);
        ensure!(
            path.is_absolute() && !Path::new(HELPER).starts_with(path),
            "mount shadows shell helper"
        );
    }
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
        let raw = json!({"Id":"full-id","Config":{"User":"1000:1000"},"State":{"Running":true,"StartedAt":"2026-01-01T00:00:00Z"},"Mounts":[{"Destination":"/workspace"}]});
        let parse = |value| serde_json::from_value(value).map_err(anyhow::Error::from);
        assert_eq!(
            validate_inspection(parse(raw.clone())?, "full-id", "1000:1000")?,
            "2026-01-01T00:00:00Z"
        );
        assert!(validate_inspection(parse(raw.clone())?, "other", "1000:1000").is_err());
        assert!(validate_inspection(parse(raw.clone())?, "full-id", "1001:1000").is_err());
        let mut shadow = raw.clone();
        shadow["Mounts"][0]["Destination"] = json!("/usr/local");
        assert!(validate_inspection(parse(shadow)?, "full-id", "1000:1000").is_err());
        let mut stopped = raw.clone();
        stopped["State"]["Running"] = json!(false);
        assert!(validate_inspection(parse(stopped)?, "full-id", "1000:1000").is_err());
        let mut missing = raw;
        missing["State"]
            .as_object_mut()
            .unwrap()
            .remove("StartedAt");
        assert!(validate_inspection(parse(missing)?, "full-id", "1000:1000").is_err());
        Ok(())
    }
}
