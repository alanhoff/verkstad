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
    ensure!(
        inspect(&engine, &identity, &docker, &expected_user).await? == generation,
        "container generation changed during shell setup"
    );
    let id = attempt.to_string();
    let expected = docker.clone();
    let active: bool = store.call(move |db| Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM attempts WHERE id=? AND state='running' AND docker_id=?)", [id, expected], |r| r.get(0))?)).await?;
    ensure!(active, "turn ended during shell setup");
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
    // No ARM can be sent until a session journal and restart receipt exist.
    probe(&mut output, &mut input).await?;
    stream.write_all(b"{\"event\":\"unavailable\",\"message\":\"shell session recovery is not implemented\"}\n").await?;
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
