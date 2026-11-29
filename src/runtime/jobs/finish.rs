use super::*;
use crate::runtime::engine::{Container, Phase};
use anyhow::bail;
use std::io::Write;

pub async fn recover_local_failures(
    coord: &Coordinator,
    cfg: &LoadedConfig,
    now: i64,
) -> Result<()> {
    let live = admission::list_live(&coord.store).await?;
    for a in live
        .into_iter()
        .filter(|a| a.state == "finalizing" && a.docker_id.is_none())
    {
        let id = a.id.clone();
        let failure = coord
            .store
            .call(move |c| {
                Ok(c.query_row(
                    "SELECT json_extract(exit_metadata_json,'$.error') FROM attempts
            WHERE id=? AND json_extract(exit_metadata_json,'$.never_started')=1",
                    [id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?)
            })
            .await?;
        if let Some(message) = failure {
            failed_launch(&coord.store, cfg, &a, &message, now).await?;
        }
    }
    Ok(())
}

/// Stop turns whose issue has a pending control, whose interruption was requested, or whose
/// deadline passed.
pub async fn stop_due(coord: &Coordinator, cfg: &LoadedConfig, now: i64) -> Result<()> {
    for attempt in admission::list_live(&coord.store).await? {
        let id = attempt.id.clone();
        let why = coord
            .store
            .call(move |c| {
                Ok(c.query_row(
                    "SELECT COALESCE(i.control_intent,j.interrupted_reason,
                    CASE WHEN j.deadline_ms<=?2 THEN 'job timeout' END)
             FROM attempts a JOIN issues i ON i.id=a.issue_id LEFT JOIN job_runs j ON j.attempt_id=a.id
             WHERE a.id=?1",
                    params![id, now],
                    |r| r.get::<_, Option<String>>(0),
                )?)
            })
            .await?;
        if let Some(reason) = why {
            interrupt(coord, cfg, &attempt, &reason, now).await?;
        }
    }
    Ok(())
}

pub async fn interrupt(
    coord: &Coordinator,
    cfg: &LoadedConfig,
    a: &Attempt,
    reason: &str,
    now: i64,
) -> Result<()> {
    sandbox::interrupt(coord, cfg, a, reason).await?;
    let identity = coord.identity(a)?;
    let seen = coord
        .engine
        .inspect(&identity, a.docker_id.as_deref())
        .await?;
    if seen
        .as_ref()
        .is_some_and(|c| matches!(c.phase, Phase::Exited { .. }))
    {
        return Ok(());
    }
    let id = a.id.clone();
    let reason = reason.to_string();
    coord
        .store
        .transaction(move |tx| {
            tx.execute(
                "UPDATE job_runs SET interrupted_reason=COALESCE(interrupted_reason,?) WHERE attempt_id=?",
                params![reason, id],
            )?;
            Ok(())
        })
        .await?;
    match seen {
        None if a.docker_id.is_none() => coord.discard_unstarted(a, now).await,
        Some(c) if c.phase == Phase::Created => coord.discard_unstarted(a, now).await,
        Some(c) => {
            admission::observe_container(
                &coord.store,
                &a.id,
                admission::LiveState::Stopping,
                Some(&c.id),
                now,
            )
            .await?;
            coord
                .engine
                .stop(&identity, &c.id, cfg.main.runtime.shutdown_grace_seconds)
                .await?;
            Ok(())
        }
        None => bail!("cannot establish termination of recorded Docker container"),
    }
}

/// Keep the supervisor's copy outside the writable container mount, then mirror it into the
/// workspace where later turns read it. Returns the path a container sees.
pub(crate) fn retain(
    store: &Store,
    ws: &Workspace,
    a: &Attempt,
    name: &str,
    bytes: &[u8],
) -> Result<String> {
    let issue: Uuid = a.issue_id.parse()?;
    let attempt: Uuid = a.id.parse()?;
    let dir = store
        .evidence_root
        .join(issue.to_string())
        .join(attempt.to_string());
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(name);
    let tmp = dir.join(format!(".{}.partial", Uuid::new_v4()));
    let mut file = std::fs::File::create_new(&tmp)?;
    let stored = (|| -> std::io::Result<()> {
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(&tmp, &path)?;
        std::fs::File::open(&dir)?.sync_all()
    })();
    if let Err(error) = stored {
        let _ = std::fs::remove_file(tmp);
        return Err(error).context("persist retained turn output");
    }
    ws.write_job_file(attempt, name, bytes)?;
    Ok(format!("/workspace/jobs/{attempt}/{name}"))
}

pub(super) async fn failed_launch(
    store: &Store,
    cfg: &LoadedConfig,
    a: &Attempt,
    message: &str,
    now: i64,
) -> Result<()> {
    let ended = admission::Ended {
        succeeded: false,
        summary: format!(
            "the {} turn {} could not start: {message}",
            a.agent_id, a.id
        ),
        backoff: (
            cfg.main.transport.backoff_initial_seconds,
            cfg.main.transport.backoff_max_seconds,
        ),
    };
    admission::finalize(store, &a.id, ended, now).await
}

pub async fn finish(
    coord: &Coordinator,
    cfg: &LoadedConfig,
    env: &Environment,
    a: &Attempt,
    c: &Container,
    now: i64,
) -> Result<()> {
    let identity = coord.identity(a)?;
    ensure!(
        identity.matches(c),
        "container does not belong to finalized attempt"
    );
    let Phase::Exited { code, .. } = c.phase else {
        bail!("result collection needs a confirmed exit")
    };
    let run = load(&coord.store, &a.id)
        .await?
        .context("exited attempt is missing its immutable job manifest")?;
    let ws = Workspace::open(&cfg.main.storage.workspace_root, a.issue_id.parse()?)?;
    let logs = coord.engine.logs(&identity, &c.id).await?;
    let job = a.id.parse()?;
    let provider = run.session.provider;
    let refreshed = if let Some(directory) = &run.codex_auth {
        let uid = std::fs::metadata(&ws.root)?.uid();
        directory.read_document(uid).ok()
    } else {
        None
    };
    let scrub_credentials =
        ws.credential_redactor_with_refresh(provider, job, refreshed.as_ref())?;
    // The supervisor's environment can change after this attempt started.
    // Preserve the launch-time redaction set through final evidence collection.
    let launch_history = match ws.live_secrets(job) {
        Ok(values) => values,
        Err(error)
            if error.chain().any(|cause| {
                cause
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound)
            }) =>
        {
            Vec::new()
        }
        Err(error) => return Err(error),
    };
    let mut launch_secrets: Vec<String> = launch_history
        .into_iter()
        .map(String::from_utf8)
        .collect::<std::result::Result<_, _>>()?;
    launch_secrets.sort_unstable_by_key(|s| std::cmp::Reverse(s.len()));
    let scrub = |text: &str| {
        launch_secrets.iter().fold(
            scrub_credentials(&redacted(env, cfg, text)),
            |output, secret| output.replace(secret, "[redacted]"),
        )
    };
    let stdout = scrub(&String::from_utf8_lossy(&logs.stdout));
    let stderr = scrub(&String::from_utf8_lossy(&logs.stderr));
    retain(&coord.store, &ws, a, "stdout.jsonl", stdout.as_bytes())?;
    retain(&coord.store, &ws, a, "stderr.log", stderr.as_bytes())?;
    let last_message = if provider == Provider::Codex {
        match ws.read_job_file(job, "last-message.md") {
            Ok(bytes) => {
                let message = scrub(&String::from_utf8_lossy(&bytes));
                if run.codex_auth.is_some() {
                    ws.write_job_file(job, "last-message.md", message.as_bytes())?;
                }
                Some(message)
            }
            Err(error)
                if error.chain().any(|e| {
                    e.downcast_ref::<std::io::Error>()
                        .is_some_and(|i| i.kind() == std::io::ErrorKind::NotFound)
                }) =>
            {
                None
            }
            Err(error) => return Err(error),
        }
    } else {
        None
    };
    let interrupted = {
        let id = a.id.clone();
        coord
            .store
            .call(move |db| {
                Ok(db.query_row(
                    "SELECT interrupted_reason FROM job_runs WHERE attempt_id=?",
                    [id],
                    |r| r.get::<_, Option<String>>(0),
                )?)
            })
            .await?
    };
    let parsed = match interrupted {
        Some(reason) => Err(anyhow::anyhow!("the turn was interrupted: {reason}")),
        None => providers::parse(
            provider,
            run.session.native_before.as_deref(),
            code,
            stdout.as_bytes(),
            last_message.as_deref().map(str::as_bytes),
        ),
    };
    let native = match &parsed {
        Ok(result) => Some(result.native_session_id.clone()),
        Err(_) => providers::native_session_id(provider, stdout.as_bytes())
            .ok()
            .flatten(),
    }
    .filter(|id| {
        run.session
            .native_before
            .as_ref()
            .is_none_or(|expected| expected == id)
    });
    let summary = match &parsed {
        Ok(result) => {
            let path = retain(
                &coord.store,
                &ws,
                a,
                "final.md",
                scrub(&result.final_message).as_bytes(),
            )?;
            format!(
                "the {} turn {} exited 0. Its final message is in {path}",
                a.agent_id, a.id
            )
        }
        Err(error) => format!(
            "the {} turn {} failed: {}. Its logs are in /workspace/jobs/{}/stdout.jsonl and stderr.log",
            a.agent_id,
            a.id,
            scrub(&format!("{error:#}")),
            a.id
        ),
    };
    let metadata = json!({"attempt_id":a.id,"agent_id":a.agent_id,"provider":provider,"image_digest":run.image_digest,
        "cli_version":run.cli_version,"environment_names":run.env_names,"argv":run.argv,"session":run.session,
        "native_after":native,"exit":c.phase,"summary":summary});
    retain(
        &coord.store,
        &ws,
        a,
        "metadata.json",
        &serde_json::to_vec_pretty(&metadata)?,
    )?;
    let session = run.session.clone();
    ws.archive(session.provider, &session.id, job, native.as_deref(), scrub)?;
    let succeeded = parsed.is_ok();
    let (id, issue, session_id) = (a.id.clone(), a.issue_id.clone(), session.id.clone());
    let recorded = native.clone();
    coord
        .store
        .transaction(move |tx| {
            // A failed native invocation is not resumed.
            tx.execute(
                "UPDATE sessions SET last_used_at_ms=?1,native_id=COALESCE(native_id,?2),resume_enabled=?3
                 WHERE id=?4 AND issue_id=?5",
                params![now, recorded, succeeded, session_id, issue],
            )?;
            tx.execute(
                "UPDATE job_runs SET native_after=? WHERE attempt_id=?",
                params![recorded, id],
            )?;
            Ok(())
        })
        .await?;
    let ended = admission::Ended {
        succeeded,
        summary,
        backoff: (
            cfg.main.transport.backoff_initial_seconds,
            cfg.main.transport.backoff_max_seconds,
        ),
    };
    admission::finalize(&coord.store, &a.id, ended, now).await?;
    recover_cleanup(coord, cfg).await
}
