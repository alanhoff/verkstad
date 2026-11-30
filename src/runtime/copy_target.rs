//! Fail-closed inspection for a future job-namespace copy bootstrap.
//! No descriptor handoff or file access is authorized by this inspection.
use crate::{
    config,
    runtime::{
        engine::{Container, Engine, Identity, Phase},
        workspace::Workspace,
    },
    store::Store,
};
use anyhow::{Context, Result, ensure};
use bollard::models::ContainerInspectResponse;
use serde_json::{Value, json};
use std::{
    os::unix::fs::MetadataExt,
    path::{Component, Path},
    time::Duration,
};
use uuid::Uuid;

fn validate(
    raw: ContainerInspectResponse,
    identity: &Identity,
    id: &str,
    image: &str,
    user: &str,
    workspace: &Path,
) -> Result<String> {
    ensure!(
        raw.image.as_deref() == Some(image),
        "job image differs from recorded image"
    );
    ensure!(
        raw.config.as_ref().and_then(|c| c.user.as_deref()) == Some(user),
        "job user differs from workspace owner"
    );
    let state = raw.state.as_ref().context("container state missing")?;
    let generation = state
        .started_at
        .as_deref()
        .context("container start generation missing")?
        .to_owned();
    ensure!(
        !generation.is_empty() && !generation.starts_with("0001-"),
        "invalid container generation"
    );
    let mounts = raw.mounts.as_ref().context("container mounts missing")?;
    let mut workspace_found = false;
    for mount in mounts {
        let target = mount
            .destination
            .as_deref()
            .context("mount destination missing")?;
        let path = Path::new(target);
        let normalized: std::path::PathBuf = path.components().collect();
        ensure!(
            path.is_absolute()
                && normalized.to_str() == Some(target)
                && path
                    .components()
                    .all(|c| matches!(c, Component::RootDir | Component::Normal(_))),
            "invalid mount destination"
        );
        if path == Path::new("/workspace") {
            ensure!(
                !workspace_found
                    && mount.typ.as_deref() == Some("bind")
                    && mount.source.as_deref().map(Path::new) == Some(workspace)
                    && mount.rw == Some(true),
                "workspace bind differs from registered job"
            );
            workspace_found = true;
        } else {
            let tmp = Path::new("/tmp");
            let helper = Path::new("/usr/local/bin/verkstad-copy-helper");
            ensure!(
                !path.starts_with(tmp) && !tmp.starts_with(path),
                "mount overlaps live copy root /tmp"
            );
            ensure!(
                !path.starts_with(helper) && !helper.starts_with(path),
                "mount shadows copy helper"
            );
        }
    }
    ensure!(workspace_found, "registered workspace bind missing");
    let container = Container::try_from(raw)?;
    ensure!(
        container.id == id && identity.matches(&container),
        "container identity differs from recorded attempt"
    );
    ensure!(container.phase == Phase::Running, "turn is not running");
    Ok(generation)
}

/// Verify the exact running attempt twice. Even a successful inspection returns
/// unavailable: Docker's PID can belong to another kernel and the bootstrap,
/// mount allowlist and pause/publisher lifetime have not been established.
pub(crate) async fn preflight(store: &Store, attempt: Uuid) -> Result<Value> {
    type AttemptRecord = (String, String, String, String, String, String, String);
    let (installation,issue,name,docker,revision,image,registered): AttemptRecord = store.call(move |db| Ok(db.query_row("SELECT (SELECT id FROM installation WHERE singleton=1), a.issue_id,a.container_name,a.docker_id,a.config_revision,a.image_digest,i.workspace_path FROM attempts a JOIN issues i ON i.id=a.issue_id WHERE a.id=? AND a.state='running' AND NOT EXISTS (SELECT 1 FROM workspace_reservations w WHERE w.issue_id=a.issue_id)",[attempt.to_string()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?)))?)).await.context("turn is not running or its workspace is reserved")?;
    let identity = Identity {
        installation: installation.parse()?,
        issue: issue.parse()?,
        attempt,
    };
    ensure!(
        name == identity.name(),
        "recorded container name differs from attempt"
    );
    let cfg = config::snapshots::revision(store, &revision).await?;
    let workspace = Workspace::open(&cfg.main.storage.workspace_root, identity.issue)?;
    ensure!(
        workspace.root == Path::new(&registered),
        "workspace differs from registered attempt"
    );
    let meta = std::fs::metadata(&workspace.root)?;
    ensure!(
        meta.uid() != 0 && meta.gid() != 0,
        "copy requires a non-root job user"
    );
    let user = format!("{}:{}", meta.uid(), meta.gid());
    let engine = Engine::connect(&cfg.main.runtime.docker_host).await?;
    let mut generation = None;
    for _ in 0..2 {
        let raw = tokio::time::timeout(
            Duration::from_secs(3),
            engine.client().inspect_container(&docker, None),
        )
        .await
        .context("copy target inspection timed out")??;
        let current = validate(raw, &identity, &docker, &image, &user, &workspace.root)?;
        if let Some(previous) = &generation {
            ensure!(
                previous == &current,
                "container generation changed during copy preflight"
            );
        }
        generation = Some(current);
    }
    let id = docker.clone();
    let active: bool = store.call(move |db| Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM attempts a JOIN issues i ON i.id=a.issue_id WHERE a.id=? AND a.state='running' AND a.docker_id=? AND i.control_intent IS NULL AND NOT EXISTS(SELECT 1 FROM workspace_reservations w WHERE w.issue_id=a.issue_id))",rusqlite::params![attempt.to_string(),id],|r|r.get(0))?)).await?;
    ensure!(active, "turn ended, is reserved, or has a pending control");
    Ok(
        json!({"available":false,"reason":"job-namespace bootstrap and verified pause-bound publisher are not available"}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::Socket;
    use std::sync::{
        Arc,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{UnixListener, UnixStream},
        sync::{Semaphore, mpsc},
    };

    #[tokio::test]
    async fn supervisor_preflight_verifies_generation_mounts_and_stays_gated() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let config = temp.path().join("config.yaml");
        crate::config::write_defaults(&config, crate::config::SourceType::Csv, None, None)?;
        let socket = temp.path().join("engine.sock");
        let text = std::fs::read_to_string(&config)?.replace(
            "unix:///var/run/docker.sock",
            &format!("unix://{}", socket.display()),
        );
        std::fs::write(&config, text)?;
        let cfg = crate::config::LoadedConfig::load(&config)?;
        let store =
            Store::open(&cfg.main.storage.database, &cfg.main.storage.workspace_root).await?;
        crate::config::snapshots::save(&store, &cfg).await?;
        let issue = Uuid::new_v4();
        let attempt = Uuid::new_v4();
        let installation = Uuid::new_v4();
        let workspace = Workspace::seed(&cfg, issue)?.root;
        let metadata = std::fs::metadata(&workspace)?;
        let user = format!("{}:{}", metadata.uid(), metadata.gid());
        let id = "a".repeat(64);
        let identity = Identity {
            installation,
            issue,
            attempt,
        };
        let root = workspace.to_string_lossy().into_owned();
        let db_id = id.clone();
        let revision = cfg.hash.clone();
        store.transaction(move |db| {
            db.execute("INSERT INTO installation(singleton,id) VALUES(1,?)",[installation.to_string()])?;
            db.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'i','u','wf','agent',?,'running','{}',?,0,0)",rusqlite::params![issue.to_string(),revision,root])?;
            db.execute("INSERT INTO attempts(id,issue_id,agent_id,profile_id,config_revision,state,container_name,docker_id,image_digest,created_at_ms) VALUES(?,?,'a','p',?,'running',?,?,'sha256:fixture',0)",rusqlite::params![attempt.to_string(),issue.to_string(),revision,identity.name(),db_id])?;
            Ok(())
        }).await?;
        let mode = Arc::new(AtomicU8::new(0));
        let count = Arc::new(AtomicUsize::new(0));
        let listener = UnixListener::bind(socket)?;
        let server_mode = mode.clone();
        let server_count = count.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await?;
                let mut request = Vec::new();
                let mut buffer = [0; 4096];
                loop {
                    let n = stream.read(&mut buffer).await?;
                    if n == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..n]);
                    if request.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }
                let request = String::from_utf8_lossy(&request);
                let body=if request.contains("/version") { json!({"ApiVersion":"1.53","MinAPIVersion":"1.24"}) } else {
                    let mode=server_mode.load(Ordering::SeqCst); let sequence=server_count.fetch_add(1,Ordering::SeqCst);
                    let mut mounts=vec![json!({"Type":"bind","Source":if mode==6 {"/wrong"} else {workspace.to_str().unwrap()},"Destination":"/workspace","RW":true})];
                    if mode==2 { mounts.push(json!({"Type":"bind","Source":"/external","Destination":"/tmp/protected","RW":true})); }
                    if mode==3 { mounts.push(json!({"Type":"bind","Source":"/external","Destination":"/usr/local/bin/verkstad-copy-helper","RW":false})); }
                    json!({"Id":if mode==5 {"wrong"} else {&id},"Name":format!("/{}",identity.name()),"Image":if mode==7 {"sha256:wrong"} else {"sha256:fixture"},"Config":{"User":if mode==4 {"0:0"} else {&user},"Labels":{"verkstad.installation":installation.to_string(),"verkstad.issue":issue.to_string(),"verkstad.attempt":attempt.to_string()}},"State":{"Status":if mode==8 {"paused"} else {"running"},"Running":true,"Paused":mode==8,"StartedAt":if mode==1 && sequence>0 {"2026-02-01T00:00:00Z"} else {"2026-01-01T00:00:00Z"}},"Mounts":mounts})
                }.to_string();
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await?;
            }
            #[allow(unreachable_code)]
            Ok::<_, anyhow::Error>(())
        });
        for case in 0..=8 {
            mode.store(case, Ordering::SeqCst);
            count.store(0, Ordering::SeqCst);
            let (server_stream, mut client) = UnixStream::pair()?;
            let cloned = store.clone();
            let (admin, _) = mpsc::channel(1);
            let task = tokio::spawn(async move {
                Socket::serve(
                    server_stream,
                    &cloned,
                    &admin,
                    &crate::config::Environment::process(),
                    &Arc::new(Semaphore::new(1)),
                )
                .await
            });
            client
                .write_all(
                    format!(
                        "{}\n",
                        json!({"command":"copy_preflight","attempt":attempt})
                    )
                    .as_bytes(),
                )
                .await?;
            client.shutdown().await?;
            let mut bytes = Vec::new();
            client.read_to_end(&mut bytes).await?;
            task.await??;
            let value: Value = serde_json::from_slice(&bytes)?;
            if case == 0 {
                assert_eq!(value["Report"]["available"], false);
                assert!(
                    value["Report"]["reason"]
                        .as_str()
                        .unwrap()
                        .contains("bootstrap")
                );
            } else {
                assert!(value.get("Error").is_some(), "case {case}: {value}");
            }
        }
        server.abort();
        store.close().await?;
        Ok(())
    }
}
