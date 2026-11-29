//! Durable freezer ownership for a future live-copy publisher.
//!
//! The Engine socket and installation account are trusted, and managed
//! lifecycle mutations must go through the coordinator. Docker does not expose
//! pause ownership: a lost pause reply is not proof of ownership and remains
//! fenced for operator inspection, even if the container later appears paused.
use super::{
    coordinator::Coordinator,
    engine::{Container, Identity, Phase},
};
use anyhow::{Context, Result, bail, ensure};
use std::time::Duration;
use uuid::Uuid;

const API_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_LEASE_MS: i64 = 10_000;

#[derive(Clone, Debug)]
struct Record {
    operation: Uuid,
    identity: Identity,
    container: String,
    generation: String,
    phase: String,
}

async fn inspect(
    coord: &Coordinator,
    identity: &Identity,
    id: &str,
) -> Result<(Container, String)> {
    let raw = tokio::time::timeout(
        API_TIMEOUT,
        coord.engine.client().inspect_container(id, None),
    )
    .await
    .context("container inspection timed out")??;
    let started = raw
        .state
        .as_ref()
        .and_then(|state| state.started_at.as_deref())
        .context("container generation missing")?
        .to_owned();
    ensure!(
        !started.is_empty() && !started.starts_with("0001-"),
        "invalid container generation"
    );
    let container = Container::try_from(raw)?;
    ensure!(
        container.id == id && identity.matches(&container),
        "container identity differs from the recorded turn"
    );
    Ok((container, started))
}

/// Acquire a copy pause under the same Engine lifecycle lock as managed stops.
/// Kept internal until the outside-freezer publisher is available.
#[allow(dead_code)]
pub(crate) async fn begin(
    coord: &Coordinator,
    identity: Identity,
    id: &str,
    operation: Uuid,
    lease_ms: i64,
) -> Result<()> {
    ensure!(
        identity.installation == coord.installation,
        "installation differs from coordinator"
    );
    ensure!(
        lease_ms > 0 && lease_ms <= MAX_LEASE_MS,
        "invalid copy pause lease"
    );
    let _guard = coord.engine.lifecycle_guard().await;
    let (current, generation) = inspect(coord, &identity, id).await?;
    ensure!(
        current.phase == Phase::Running,
        "copy target is not running or is already paused"
    );
    let expires = chrono::Utc::now()
        .timestamp_millis()
        .checked_add(lease_ms)
        .context("copy pause deadline overflow")?;
    let container = id.to_owned();
    let generation_db = generation.clone();
    coord.store.transaction(move |tx| {
        let eligible: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM attempts a JOIN issues i ON i.id=a.issue_id WHERE a.id=? AND a.issue_id=? AND a.state='running' AND a.docker_id=? AND i.control_intent IS NULL)", rusqlite::params![identity.attempt.to_string(),identity.issue.to_string(),container], |r| r.get(0))?;
        ensure!(eligible, "turn ended or has a pending control");
        tx.execute("INSERT INTO workspace_reservations(issue_id,operation_id,created_at_ms) VALUES(?,?,?)", rusqlite::params![identity.issue.to_string(),operation.to_string(),chrono::Utc::now().timestamp_millis()])?;
        tx.execute("INSERT INTO copy_pauses(operation_id,issue_id,attempt_id,container_id,generation,phase,expires_at_ms) VALUES(?,?,?,?,?,'intent',?)", rusqlite::params![operation.to_string(),identity.issue.to_string(),identity.attempt.to_string(),container,generation_db,expires])?;
        Ok(())
    }).await?;
    // A timeout, cancellation, server error or lost reply may still have paused
    // the container. Keep the intent and reservation, never infer ownership.
    tokio::time::timeout(API_TIMEOUT, coord.engine.client().pause_container(id))
        .await
        .context("pause response lost; copy pause remains unconfirmed")?
        .context("pause failed or response was lost; copy pause remains unconfirmed")?;
    let (paused, observed_generation) = inspect(coord, &identity, id).await?;
    ensure!(
        observed_generation == generation && paused.phase == Phase::Paused,
        "pause outcome or generation is unconfirmed"
    );
    coord
        .store
        .transaction(move |tx| {
            let changed = tx.execute(
                "UPDATE copy_pauses SET phase='owned' WHERE operation_id=? AND phase='intent'",
                [operation.to_string()],
            )?;
            ensure!(changed == 1, "copy pause journal changed");
            Ok(())
        })
        .await?;
    ensure!(
        chrono::Utc::now().timestamp_millis() < expires,
        "copy pause expired before it was ready; recovery will thaw it"
    );
    Ok(())
}

async fn record(coord: &Coordinator, operation: Uuid) -> Result<Record> {
    let id = operation.to_string();
    let (issue, attempt, container, generation, phase): (String,String,String,String,String) = coord.store.call(move |db| Ok(db.query_row("SELECT issue_id,attempt_id,container_id,generation,phase FROM copy_pauses WHERE operation_id=?", [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?)).await?;
    Ok(Record {
        operation,
        identity: Identity {
            installation: coord.installation,
            issue: issue.parse()?,
            attempt: attempt.parse()?,
        },
        container,
        generation,
        phase,
    })
}

/// Only positively acknowledged pauses may be thawed, and only for the exact
/// generation. This relies on exclusive managed control of the Engine: Docker
/// cannot detect an external unpause followed by an external pause.
pub(crate) async fn finish(coord: &Coordinator, operation: Uuid) -> Result<()> {
    let _guard = coord.engine.lifecycle_guard().await;
    let row = record(coord, operation).await?;
    ensure!(
        row.phase == "owned",
        "pause ownership is unconfirmed; inspect before recovery"
    );
    let (before, generation) = inspect(coord, &row.identity, &row.container).await?;
    ensure!(
        generation == row.generation,
        "container generation changed; refusing thaw"
    );
    match before.phase {
        Phase::Paused => {
            let _response = tokio::time::timeout(
                API_TIMEOUT,
                coord.engine.client().unpause_container(&row.container),
            )
            .await;
            // A lost unpause reply is resolved by an independent exact-generation inspection.
            let (after, generation) = inspect(coord, &row.identity, &row.container).await?;
            ensure!(
                generation == row.generation && after.phase == Phase::Running,
                "thaw is unconfirmed; pause remains fenced"
            );
        }
        Phase::Running => (),
        _ => bail!("container is not confirmed paused or running; refusing thaw"),
    }
    coord
        .store
        .transaction(move |tx| {
            let changed = tx.execute(
                "DELETE FROM copy_pauses WHERE operation_id=? AND phase='owned'",
                [row.operation.to_string()],
            )?;
            ensure!(changed == 1, "copy pause journal changed");
            super::maintenance::release(tx, row.identity.issue, row.operation)
        })
        .await
}

/// Restart and expiry recovery never guesses the ownership of an unacknowledged pause.
pub(crate) async fn recover(coord: &Coordinator, now: i64, restart: bool) -> Result<()> {
    if restart {
        let uncertain: Vec<String> = coord.store.call(|db| {
            let mut q = db.prepare("SELECT operation_id FROM copy_pauses WHERE phase='intent' ORDER BY expires_at_ms LIMIT 32")?;
            Ok(q.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?)
        }).await?;
        for operation in uncertain {
            eprintln!(
                "{}",
                serde_json::json!({"event":"copy_pause_ownership_unconfirmed", "operation":operation, "reason":"pause response was not durably acknowledged; reservation retained for inspection"})
            );
        }
    }
    let ids: Vec<String> = coord.store.call(move |db| {
        let mut q = db.prepare("SELECT operation_id FROM copy_pauses WHERE phase='owned' AND (? OR expires_at_ms<=?) ORDER BY coalesce(last_recovery_ms,0),expires_at_ms LIMIT 32")?;
        Ok(q.query_map(rusqlite::params![restart,now], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?)
    }).await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    for id in ids {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        let row_id = id.clone();
        coord.store.transaction(move |tx| { tx.execute("UPDATE copy_pauses SET last_recovery_ms=? WHERE operation_id=? AND phase='owned'", rusqlite::params![chrono::Utc::now().timestamp_millis(),row_id])?; Ok(()) }).await?;
        let operation = id.parse()?;
        let result = tokio::time::timeout_at(deadline, finish(coord, operation)).await;
        if !matches!(result, Ok(Ok(()))) {
            eprintln!(
                "{}",
                serde_json::json!({"event":"copy_pause_recovery_deferred", "operation":id, "reason":"thaw remains unconfirmed"})
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{runtime::engine::Engine, store::Store};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::UnixListener,
        sync::Notify,
    };

    struct Fake {
        paused: AtomicBool,
        generation_changed: AtomicBool,
        pause_mode: AtomicU8, // 1: lose reply, 2: block reply
        unpause_lost: AtomicBool,
        pauses: AtomicUsize,
        unpauses: AtomicUsize,
        entered: Notify,
        resume: Notify,
    }
    impl Default for Fake {
        fn default() -> Self {
            Self {
                paused: AtomicBool::new(false),
                generation_changed: AtomicBool::new(false),
                pause_mode: AtomicU8::new(0),
                unpause_lost: AtomicBool::new(false),
                pauses: AtomicUsize::new(0),
                unpauses: AtomicUsize::new(0),
                entered: Notify::new(),
                resume: Notify::new(),
            }
        }
    }

    #[tokio::test]
    async fn production_pause_recovery_and_stop_are_bound_to_exact_generation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("workspaces");
        let db = dir.path().join("db");
        let store = Store::open(&db, &root).await?;
        store.record_config("test", "{}").await?;
        let identity = Identity {
            installation: Uuid::new_v4(),
            issue: Uuid::new_v4(),
            attempt: Uuid::new_v4(),
        };
        let id = "a".repeat(64);
        let db_id = id.clone();
        store.transaction(move |tx| {
            tx.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'i','u','wf','agent','test','running','{}','/unused',0,0)", [identity.issue.to_string()])?;
            tx.execute("INSERT INTO attempts(id,issue_id,agent_id,profile_id,config_revision,state,container_name,docker_id,created_at_ms) VALUES(?,?,'agent','p','test','running',?,?,0)", rusqlite::params![identity.attempt.to_string(),identity.issue.to_string(),identity.name(),db_id])?;
            Ok(())
        }).await?;
        let socket = dir.path().join("engine.sock");
        let listener = UnixListener::bind(&socket)?;
        let fake = Arc::new(Fake::default());
        let server_fake = fake.clone();
        let server_id = id.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await?;
                let fake = server_fake.clone();
                let id = server_id.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0; 2048];
                    loop {
                        let n = socket.read(&mut buf).await?;
                        if n == 0 {
                            return Ok::<_, anyhow::Error>(());
                        }
                        request.extend_from_slice(&buf[..n]);
                        if request.windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let request = String::from_utf8_lossy(&request);
                    if request.contains("/pause ") {
                        fake.pauses.fetch_add(1, Ordering::SeqCst);
                        fake.paused.store(true, Ordering::SeqCst);
                        match fake.pause_mode.load(Ordering::SeqCst) {
                            1 => return Ok(()),
                            2 => {
                                fake.entered.notify_one();
                                fake.resume.notified().await;
                            }
                            _ => (),
                        }
                        socket.write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await?;
                    } else if request.contains("/unpause ") {
                        fake.unpauses.fetch_add(1, Ordering::SeqCst);
                        fake.paused.store(false, Ordering::SeqCst);
                        if fake.unpause_lost.swap(false, Ordering::SeqCst) {
                            return Ok(());
                        }
                        socket.write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await?;
                    } else {
                        let body = if request.contains("/version") { serde_json::json!({"ApiVersion":"1.53","MinAPIVersion":"1.24"}) } else {
                            let paused = fake.paused.load(Ordering::SeqCst);
                            serde_json::json!({"Id":id,"Name":format!("/{}",identity.name()),"Image":"sha256:fixture","Config":{"Labels":{"verkstad.installation":identity.installation.to_string(),"verkstad.issue":identity.issue.to_string(),"verkstad.attempt":identity.attempt.to_string()}},"State":{"Status":if paused {"paused"} else {"running"},"Running":true,"Paused":paused,"StartedAt":if fake.generation_changed.load(Ordering::SeqCst) {"2026-02-01T00:00:00Z"} else {"2026-01-01T00:00:00Z"}}})
                        }.to_string();
                        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await?;
                    }
                    Ok(())
                });
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        });
        let engine = Engine::connect(&format!("unix://{}", socket.display())).await?;
        let mut coord = Coordinator {
            store,
            engine,
            installation: identity.installation,
        };
        // An externally paused container must never be adopted or thawed.
        fake.paused.store(true, Ordering::SeqCst);
        assert!(
            begin(&coord, identity, &id, Uuid::new_v4(), 10_000)
                .await
                .is_err()
        );
        assert_eq!(fake.pauses.load(Ordering::SeqCst), 0);
        assert_eq!(fake.unpauses.load(Ordering::SeqCst), 0);
        fake.paused.store(false, Ordering::SeqCst);
        assert!(
            begin(&coord, identity, "different-id", Uuid::new_v4(), 10_000)
                .await
                .is_err()
        );
        assert_eq!(fake.pauses.load(Ordering::SeqCst), 0);
        let op = Uuid::new_v4();
        begin(&coord, identity, &id, op, 10_000).await?;
        assert!(coord.stop(&identity, &id, 1).await.is_err());
        fake.generation_changed.store(true, Ordering::SeqCst);
        assert!(finish(&coord, op).await.is_err());
        assert_eq!(fake.unpauses.load(Ordering::SeqCst), 0);
        fake.generation_changed.store(false, Ordering::SeqCst);
        fake.unpause_lost.store(true, Ordering::SeqCst);
        finish(&coord, op).await?;
        assert!(!fake.paused.load(Ordering::SeqCst));
        assert!(
            !coord
                .store
                .call(move |db| super::super::maintenance::reserved(db, identity.issue))
                .await?
        );
        // Reopen and recover a positively acknowledged pause.
        let op = Uuid::new_v4();
        begin(&coord, identity, &id, op, 10_000).await?;
        coord.store.close().await?;
        coord.store = Store::open(&db, &root).await?;
        recover(&coord, chrono::Utc::now().timestamp_millis(), true).await?;
        assert!(!fake.paused.load(Ordering::SeqCst));
        let op = Uuid::new_v4();
        begin(&coord, identity, &id, op, 10_000).await?;
        recover(
            &coord,
            chrono::Utc::now().timestamp_millis() + 20_000,
            false,
        )
        .await?;
        assert!(!fake.paused.load(Ordering::SeqCst));
        // A lost pause response stays unconfirmed and is never thawed.
        fake.pause_mode.store(1, Ordering::SeqCst);
        let op = Uuid::new_v4();
        assert!(begin(&coord, identity, &id, op, 10_000).await.is_err());
        let prior = fake.unpauses.load(Ordering::SeqCst);
        recover(&coord, i64::MAX, true).await?;
        assert!(fake.paused.load(Ordering::SeqCst));
        assert_eq!(fake.unpauses.load(Ordering::SeqCst), prior);
        assert!(coord.stop(&identity, &id, 1).await.is_err());
        // Simulate an operator resolving the ambiguous pause before next case.
        fake.paused.store(false, Ordering::SeqCst);
        coord
            .store
            .transaction(move |tx| {
                tx.execute(
                    "DELETE FROM copy_pauses WHERE operation_id=?",
                    [op.to_string()],
                )?;
                super::super::maintenance::release(tx, identity.issue, op)
            })
            .await?;
        // Cancellation after Docker accepted pause cannot manufacture ownership.
        fake.pause_mode.store(2, Ordering::SeqCst);
        let op = Uuid::new_v4();
        let c = Coordinator {
            store: coord.store.clone(),
            engine: coord.engine.clone(),
            installation: coord.installation,
        };
        let target = id.clone();
        let task = tokio::spawn(async move { begin(&c, identity, &target, op, 10_000).await });
        tokio::time::timeout(Duration::from_secs(3), fake.entered.notified()).await?;
        let c = Coordinator {
            store: coord.store.clone(),
            engine: coord.engine.clone(),
            installation: coord.installation,
        };
        let target = id.clone();
        let stop = tokio::spawn(async move { c.stop(&identity, &target, 1).await });
        tokio::task::yield_now().await;
        assert!(!stop.is_finished(), "stop crossed the in-flight pause lock");
        task.abort();
        let _ = task.await;
        assert!(
            stop.await?.is_err(),
            "stop crossed an ambiguous pause fence"
        );
        fake.resume.notify_one();
        recover(&coord, i64::MAX, true).await?;
        assert!(fake.paused.load(Ordering::SeqCst));
        assert_eq!(fake.unpauses.load(Ordering::SeqCst), prior);
        assert_eq!(record(&coord, op).await?.phase, "intent");
        coord.store.close().await?;
        server.abort();
        Ok(())
    }
}
