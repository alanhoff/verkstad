//! Fail-closed reconciliation of exact Engine exit evidence.
//!
//! The local Engine socket, supervisor database, root-owned helper image and
//! job processes are trusted. The job user owns the helper and can potentially
//! inspect, trace, signal or alter same-UID processes; the helper is not a
//! security boundary against a hostile job. Simultaneous loss of both owners
//! is outside the lifecycle guarantee. The Engine-socket owner can manipulate
//! observations and is trusted too. Receipt keys are private to the supervisor
//! and helpers, under the same non-hostile job-user trust assumption.
use crate::{
    runtime::engine::{Container, Engine, Identity, Phase},
    store::Store,
};
use anyhow::{Context, Result, ensure};
use bollard::models::{ContainerInspectResponse, ExecInspectResponse};
use uuid::Uuid;

#[derive(Clone, Debug)]
struct Pending {
    session: String,
    attempt: String,
    issue: String,
    container: String,
    generation: String,
    exec: String,
}

/// Reconcile only records with an arm intent; all uncertainty remains NULL.
pub(crate) async fn reconcile(engine: &Engine, store: &Store, installation: Uuid) -> Result<()> {
    let rows: Vec<Pending> = store.call(|db| {
        let mut q = db.prepare("SELECT s.id,s.attempt_id,a.issue_id,s.container_id,s.start_generation,s.exec_id FROM shell_sessions s JOIN attempts a ON a.id=s.attempt_id WHERE s.arm_intent=1 AND s.phase='started_unarmed' AND s.exec_id IS NOT NULL AND s.completion_evidence IS NULL ORDER BY coalesce(s.last_recovery_attempt_ms,0),s.id LIMIT 64")?;
        Ok(q.query_map([], |r| Ok(Pending { session:r.get(0)?, attempt:r.get(1)?, issue:r.get(2)?, container:r.get(3)?, generation:r.get(4)?, exec:r.get(5)? }))?.collect::<rusqlite::Result<_>>()?)
    }).await?;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    for row in rows {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        let id = row.session.clone();
        store.transaction(move |db| {
            db.execute("UPDATE shell_sessions SET last_recovery_attempt_ms=? WHERE id=? AND completion_evidence IS NULL", rusqlite::params![chrono::Utc::now().timestamp_millis(),id])?;
            Ok(())
        }).await?;
        // Missing, stale, unsupported, or unavailable Engine records are not
        // evidence; later passes retry without claiming completion.
        if matches!(
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                engine_evidence(engine, installation, &row)
            )
            .await,
            Ok(Ok(true))
        ) {
            record_verified(store, row).await?;
        }
    }
    Ok(())
}

/// Verify authenticated receipts under the installation workspace root. The
/// directory and identity are derived from private journal rows, never from
/// the receipt itself. Missing or malformed evidence stays unconfirmed.
pub(crate) async fn reconcile_receipts(store: &Store, root: &std::path::Path) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let base = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::DIRECTORY | rustix::fs::OFlags::NOFOLLOW).bits() as i32)
        .open(root)?;
    let rows: Vec<(Pending, Vec<u8>)> = store.call(|db| {
        let mut q = db.prepare("SELECT s.id,s.attempt_id,a.issue_id,s.container_id,s.start_generation,s.exec_id,k.secret FROM shell_sessions s JOIN attempts a ON a.id=s.attempt_id JOIN shell_receipt_keys k ON k.session_id=s.id WHERE s.arm_intent=1 AND s.phase='started_unarmed' AND s.exec_id IS NOT NULL AND k.verified_at_ms IS NULL ORDER BY coalesce(k.last_attempt_ms,0),s.id LIMIT 64")?;
        Ok(q.query_map([], |r| Ok((Pending { session:r.get(0)?, attempt:r.get(1)?, issue:r.get(2)?, container:r.get(3)?, generation:r.get(4)?, exec:r.get(5)? }, r.get(6)?)))?.collect::<rusqlite::Result<_>>()?)
    }).await?;
    for (row, secret) in rows {
        let id = row.session.clone();
        store.transaction(move |db| { db.execute("UPDATE shell_receipt_keys SET last_attempt_ms=? WHERE session_id=? AND verified_at_ms IS NULL", rusqlite::params![chrono::Utc::now().timestamp_millis(),id])?; Ok(()) }).await?;
        let (Ok(session), Ok(attempt), Ok(issue)) = (
            row.session.parse::<Uuid>(),
            row.attempt.parse::<Uuid>(),
            row.issue.parse::<Uuid>(),
        ) else {
            continue;
        };
        let relative = std::path::PathBuf::from(".verkstad-private")
            .join(issue.to_string())
            .join("shell-receipts")
            .join(attempt.to_string())
            .join(format!("{session}.json"));
        let spec = crate::runtime::shell_receipt::Spec {
            identity: crate::runtime::shell_receipt::Identity {
                session,
                attempt,
                container: row.container.clone(),
                generation: row.generation.clone(),
                exec: row.exec.clone(),
            },
            key: hex::encode(&secret),
            directory: String::new(),
        };
        if !matches!(
            crate::runtime::shell_receipt::verify_beneath(&base, &relative, &spec),
            Ok(true)
        ) {
            continue;
        }
        store.transaction(move |db| {
            db.execute("UPDATE shell_receipt_keys SET verified_at_ms=? WHERE session_id=? AND secret=? AND verified_at_ms IS NULL AND EXISTS(SELECT 1 FROM shell_sessions s WHERE s.id=shell_receipt_keys.session_id AND s.attempt_id=? AND s.container_id=? AND s.start_generation=? AND s.exec_id=? AND s.arm_intent=1 AND s.phase='started_unarmed')", rusqlite::params![chrono::Utc::now().timestamp_millis(),row.session,secret,row.attempt,row.container,row.generation,row.exec])?; Ok(())
        }).await?;
    }
    Ok(())
}

async fn engine_evidence(engine: &Engine, installation: Uuid, row: &Pending) -> Result<bool> {
    let identity = Identity {
        installation,
        issue: row.issue.parse()?,
        attempt: row.attempt.parse()?,
    };
    let before = engine
        .client()
        .inspect_container(&row.container, None)
        .await?;
    validate_container(before, &identity, row)?;
    let exec = engine.client().inspect_exec(&row.exec).await?;
    if !valid_exec(&exec, row) {
        return Ok(false);
    }
    // Bind the observation to the same still-running container generation on
    // both sides of the exec inspection. Never interpret an inspect PID.
    let after = engine
        .client()
        .inspect_container(&row.container, None)
        .await?;
    validate_container(after, &identity, row)?;
    Ok(true)
}
fn validate_container(
    raw: ContainerInspectResponse,
    identity: &Identity,
    row: &Pending,
) -> Result<()> {
    let started = raw
        .state
        .as_ref()
        .and_then(|s| s.started_at.as_deref())
        .context("missing container generation")?;
    ensure!(started == row.generation, "container generation changed");
    let observed = Container::try_from(raw)?;
    ensure!(
        observed.id == row.container && identity.matches(&observed),
        "container identity mismatch"
    );
    ensure!(
        observed.phase == Phase::Running,
        "container no longer running"
    );
    Ok(())
}
fn valid_exec(exec: &ExecInspectResponse, row: &Pending) -> bool {
    exec.id.as_deref() == Some(row.exec.as_str())
        && exec.container_id.as_deref() == Some(row.container.as_str())
        && exec.running == Some(false)
        && exec.exit_code == Some(42)
}
async fn record_verified(store: &Store, row: Pending) -> Result<()> {
    store.transaction(move |db| {
        db.execute("UPDATE shell_sessions SET completion_evidence='engine_exit_42',completed_at_ms=? WHERE id=? AND attempt_id=? AND container_id=? AND start_generation=? AND exec_id=? AND arm_intent=1 AND phase='started_unarmed' AND completion_evidence IS NULL", rusqlite::params![chrono::Utc::now().timestamp_millis(),row.session,row.attempt,row.container,row.generation,row.exec])?;
        Ok(())
    }).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicU8, Ordering},
        },
        time::Duration,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::UnixListener,
    };

    #[tokio::test]
    async fn journal_receipt_recovery_rejects_missing_wrong_stale_and_linked_evidence() -> Result<()>
    {
        use crate::runtime::shell_receipt::{self, Identity as ReceiptIdentity, Spec};
        let temp = tempfile::tempdir()?;
        let dbpath = temp.path().join("db");
        let root = temp.path().join("root");
        let store = Store::open(&dbpath, &root).await?;
        store.record_config("test", "{}").await?;
        let issue = Uuid::new_v4();
        let attempt = Uuid::new_v4();
        let session = Uuid::new_v4();
        store.transaction(move |db| {
            db.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'i','u','wf','agent','test','running','{}','/unused',0,0)",[issue.to_string()])?;
            db.execute("INSERT INTO attempts(id,issue_id,agent_id,profile_id,config_revision,state,container_name,docker_id,created_at_ms) VALUES(?,?,'a','p','test','running','container','docker-id',0)",rusqlite::params![attempt.to_string(),issue.to_string()])?;
            db.execute("INSERT INTO shell_sessions(id,attempt_id,container_id,start_generation,exec_id,phase,arm_intent,created_at_ms) VALUES(?,?,'docker-id','generation','exec-id','started_unarmed',1,0)",rusqlite::params![session.to_string(),attempt.to_string()])?;
            db.execute("INSERT INTO shell_receipt_keys(session_id,secret) VALUES(?,?)",rusqlite::params![session.to_string(),[42u8;32].as_slice()])?; Ok(())
        }).await?;
        let dir = root
            .join(".verkstad-private")
            .join(issue.to_string())
            .join("shell-receipts")
            .join(attempt.to_string());
        std::fs::create_dir_all(&dir)?;
        let spec = Spec {
            identity: ReceiptIdentity {
                session,
                attempt,
                container: "docker-id".into(),
                generation: "generation".into(),
                exec: "exec-id".into(),
            },
            key: hex::encode([42u8; 32]),
            directory: dir.canonicalize()?.to_string_lossy().into_owned(),
        };
        store.close().await?;
        let store = Store::open(&dbpath, &root).await?;
        for which in 0..4 {
            if which == 1 {
                let mut wrong = spec.clone();
                wrong.key = hex::encode([43u8; 32]);
                shell_receipt::publish(&wrong)?;
            }
            if which == 2 {
                let mut stale = spec.clone();
                stale.identity.generation = "stale".into();
                shell_receipt::publish(&stale)?;
            }
            if which == 3 {
                std::os::unix::fs::symlink(
                    temp.path().join("outside"),
                    dir.join(format!("{session}.json")),
                )?;
            }
            reconcile_receipts(&store, &root).await?;
            let verified: Option<i64> = store
                .call(move |db| {
                    Ok(db.query_row(
                        "SELECT verified_at_ms FROM shell_receipt_keys WHERE session_id=?",
                        [session.to_string()],
                        |r| r.get(0),
                    )?)
                })
                .await?;
            assert!(verified.is_none(), "invalid receipt was accepted");
            let path = dir.join(format!("{session}.json"));
            if path.symlink_metadata().is_ok() {
                std::fs::remove_file(path)?;
            }
        }
        shell_receipt::publish(&spec)?;
        reconcile_receipts(&store, &root).await?;
        store.close().await?;
        let reopened = Store::open(&dbpath, &root).await?;
        let verified: Option<i64> = reopened
            .call(move |db| {
                Ok(db.query_row(
                    "SELECT verified_at_ms FROM shell_receipt_keys WHERE session_id=?",
                    [session.to_string()],
                    |r| r.get(0),
                )?)
            })
            .await?;
        assert!(verified.is_some());
        reopened.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn restart_recovery_rejects_missing_wrong_and_stale_engine_records() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let dbpath = temp.path().join("db");
        let root = temp.path().join("root");
        let store = Store::open(&dbpath, &root).await?;
        store.record_config("test", "{}").await?;
        let issue = Uuid::new_v4();
        let attempt = Uuid::new_v4();
        let session = Uuid::new_v4();
        let installation = Uuid::new_v4();
        let container = "a".repeat(64);
        let db_container = container.clone();
        store.transaction(move |db| {
            db.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'i','u','wf','agent','test','running','{}','/unused',0,0)", [issue.to_string()])?;
            db.execute("INSERT INTO attempts(id,issue_id,agent_id,profile_id,config_revision,state,container_name,docker_id,created_at_ms) VALUES(?,?,'a','p','test','running',?,?,0)", rusqlite::params![attempt.to_string(),issue.to_string(),format!("verkstad-job-{}",attempt.simple()),db_container])?;
            db.execute("INSERT INTO shell_sessions(id,attempt_id,container_id,start_generation,exec_id,phase,arm_intent,created_at_ms) VALUES(?,?,?,'2026-01-01T00:00:00Z','exec-id','started_unarmed',1,0)", rusqlite::params![session.to_string(),attempt.to_string(),db_container])?;
            Ok(())
        }).await?;
        // Simulate supervisor loss before any recovery attempt.
        store.close().await?;
        let store = Store::open(&dbpath, &root).await?;
        let socket = temp.path().join("engine.sock");
        let listener = UnixListener::bind(&socket)?;
        let mode = Arc::new(AtomicU8::new(0));
        let test_mode = mode.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await?;
                let mut data = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
                    let n = stream.read(&mut buf).await?;
                    if n == 0 {
                        break;
                    }
                    data.extend_from_slice(&buf[..n]);
                    if data.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }
                let request = String::from_utf8_lossy(&data);
                let mode = test_mode.load(Ordering::SeqCst);
                let body = if request.contains("/version") {
                    serde_json::json!({"ApiVersion":"1.53","MinAPIVersion":"1.24"})
                } else if request.contains("/containers/") {
                    serde_json::json!({"Id":container,"Name":format!("/verkstad-job-{}",attempt.simple()),"Image":"sha256:fixture","Config":{"Labels":{"verkstad.installation":installation.to_string(),"verkstad.issue":issue.to_string(),"verkstad.attempt":attempt.to_string()}},"State":{"Status":"running","Running":true,"StartedAt":if mode==2 {"2026-02-01T00:00:00Z"} else {"2026-01-01T00:00:00Z"}}})
                } else if request.contains("/exec/") && mode != 3 {
                    serde_json::json!({"ID":if mode==1 {"wrong"} else {"exec-id"},"ContainerID":container,"Running":false,"ExitCode":42})
                } else {
                    let body = "{\"message\":\"not found\"}";
                    stream.write_all(format!("HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await?;
                    continue;
                };
                let body = body.to_string();
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await?;
            }
            #[allow(unreachable_code)]
            Ok::<_, anyhow::Error>(())
        });
        let engine = Engine::connect(&format!("unix://{}", socket.display())).await?;
        for bad in [1, 2, 3] {
            mode.store(bad, Ordering::SeqCst);
            reconcile(&engine, &store, installation).await?;
            let evidence: Option<String> = store
                .call(move |db| {
                    Ok(db.query_row(
                        "SELECT completion_evidence FROM shell_sessions WHERE id=?",
                        [session.to_string()],
                        |r| r.get(0),
                    )?)
                })
                .await?;
            assert!(
                evidence.is_none(),
                "untrusted Engine data became completion evidence"
            );
        }
        mode.store(0, Ordering::SeqCst);
        reconcile(&engine, &store, installation).await?;
        store.close().await?;
        let reopened = Store::open(&dbpath, &root).await?;
        let evidence: (Option<String>, Option<i64>) = reopened
            .call(move |db| {
                Ok(db.query_row(
                    "SELECT completion_evidence,completed_at_ms FROM shell_sessions WHERE id=?",
                    [session.to_string()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?)
            })
            .await?;
        assert_eq!(evidence.0.as_deref(), Some("engine_exit_42"));
        assert!(evidence.1.is_some());
        reopened.close().await?;
        server.abort();
        tokio::time::timeout(Duration::from_secs(1), async {
            let _ = server.await;
        })
        .await?;
        Ok(())
    }
}
