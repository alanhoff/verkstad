//! Durable admission and ownership of one turn per issue, and what happens when a turn ends.
use super::waits::{self, wake};
use crate::config::{LoadedConfig, ProfileAuth, Workflow, chatgpt::ChatgptDirectory};
use crate::domain::IssueSnapshot;
use crate::observability::{event, record_event};
use crate::store::Store;
use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, Row, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
use uuid::Uuid;

#[cfg(test)]
mod tests;

/// The persisted turn identity used by recovery, including before a Docker ID is known.
#[derive(Debug, Clone, Serialize)]
pub struct Attempt {
    pub id: String,
    pub issue_id: String,
    pub agent_id: String,
    pub profile_id: String,
    pub state: String,
    pub container_name: String,
    pub config_revision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) profile_revision: Option<String>,
    pub workspace_path: PathBuf,
    pub docker_id: Option<String>,
    pub prompt: Option<String>,
    pub workflow_id: String,
    pub owner_agent_id: String,
    pub created_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) codex_auth: Option<ChatgptDirectory>,
}

const ATTEMPT: &str = "SELECT a.id,a.issue_id,a.agent_id,a.profile_id,a.state,
    a.container_name,a.config_revision,i.workspace_path,a.docker_id,a.prompt,
    i.workflow_id,i.owner_agent_id,a.created_at_ms,a.codex_auth_directory,a.profile_revision
    FROM attempts a JOIN issues i ON i.id=a.issue_id";

fn attempt_row(row: &Row<'_>) -> rusqlite::Result<Attempt> {
    Ok(Attempt {
        id: row.get(0)?,
        issue_id: row.get(1)?,
        agent_id: row.get(2)?,
        profile_id: row.get(3)?,
        state: row.get(4)?,
        container_name: row.get(5)?,
        config_revision: row.get(6)?,
        workspace_path: PathBuf::from(row.get::<_, String>(7)?),
        docker_id: row.get(8)?,
        prompt: row.get(9)?,
        workflow_id: row.get(10)?,
        owner_agent_id: row.get(11)?,
        created_at_ms: row.get(12)?,
        codex_auth: row
            .get::<_, Option<String>>(13)?
            .map(|dir| ChatgptDirectory(dir.into())),
        profile_revision: row.get(14)?,
    })
}

/// A decision the run owner declared through the Verkstad server.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum Step {
    NextTurn {
        agent: Option<String>,
        prompt: Option<String>,
    },
    Schedule {
        at_ms: i64,
    },
    Block {
        comment_id: String,
        question: String,
        needle: Option<String>,
        posted_at_ms: i64,
    },
    Finish {
        summary: String,
    },
}

#[derive(Serialize, Deserialize)]
struct Declared {
    attempt: String,
    #[serde(flatten)]
    step: Step,
}

pub async fn list_live(store: &Store) -> Result<Vec<Attempt>> {
    store.call(|c| {
        let mut select = c.prepare(&format!("{ATTEMPT} WHERE a.state IN
          ('launch_intent','created','running','stopping','unknown','finalizing') ORDER BY a.created_at_ms,a.id"))?;
        Ok(select.query_map([], attempt_row)?.collect::<rusqlite::Result<_>>()?)
    }).await
}

pub(crate) fn ingest_tx(
    tx: &Transaction<'_>,
    root: &Path,
    workflow: &Workflow,
    revision: &str,
    remote: (&str, &str),
    snapshot: &IssueSnapshot,
    now: i64,
) -> Result<Option<Uuid>> {
    let (source, source_id) = remote;
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM issue_sources WHERE source=? AND source_id=?)",
        params![source, source_id],
        |row| row.get::<_, bool>(0),
    )? {
        return Ok(None);
    }
    let uuid = Uuid::new_v4();
    let id = uuid.to_string();
    let work = root.join(&id);
    let body = serde_json::to_value(snapshot)?;
    tx.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,priority,ready_at_ms,wake_reason,
                remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms)
            VALUES(?1,?2,?3,?4,?5,?6,'ready',?7,?8,'this is the first turn for the run',?9,?10,?8,?8)",
            params![id,snapshot.identifier,snapshot.url,workflow.id,workflow.orchestrator,revision,snapshot.priority.unwrap_or(0),
                now,body.to_string(),work.to_str().context("workspace_root must have a UTF-8 path")?])?;
    tx.execute(
        "INSERT INTO issue_sources(issue_id,source,source_id,updated_at_ms,closed,digest,observation_json)
         VALUES(?,?,?,0,0,'','{}')",
        params![id, source, source_id],
    )?;
    record_event(
        tx,
        &id,
        &format!("intake:{id}"),
        "issue_discovered",
        &json!({"issue": body, "workflow_id": workflow.id, "owner_agent_id": workflow.orchestrator, "revision": revision}),
        now,
    )?;
    Ok(Some(uuid))
}

/// Admit one turn for the most urgent enabled run while capacity remains.
pub async fn admit_next(store: &Store, cfg: &LoadedConfig, now: i64) -> Result<Option<Attempt>> {
    let cap = cfg.main.runtime.max_active_issues;
    let aging_ms = i64::try_from(cfg.main.runtime.priority_aging_seconds)?
        .saturating_mul(1000)
        .max(1);
    let enabled = serde_json::to_string(&cfg.workflows.keys().collect::<Vec<_>>())?;
    let auth_directories: BTreeMap<_, _> = cfg
        .profiles
        .iter()
        .filter(|(_, profile)| matches!(profile.auth, ProfileAuth::Chatgpt {}))
        .map(|(id, _)| {
            (
                id,
                ChatgptDirectory::for_profile(&cfg.main.storage.database, id),
            )
        })
        .collect();
    let auth_directories = serde_json::to_string(&auth_directories)?;
    let profile_revision = cfg.hash.clone();
    store.transaction(move |tx| {
        let selected = tx.query_row(
            "SELECT i.id,i.owner_agent_id,i.config_revision,i.next_step_json,role.value->>'profile',auth.value
             FROM issues i JOIN config_revisions r ON r.id=i.config_revision
             JOIN json_each(r.sanitized_config_json,'$.roles') role
               ON role.key=COALESCE(i.next_step_json->>'agent',i.owner_agent_id)
             LEFT JOIN json_each(?5) auth ON auth.key=role.value->>'profile'
             WHERE i.state='ready' AND i.ready_at_ms <= ?1 AND i.control_intent IS NULL
               AND i.workflow_id IN (SELECT value FROM json_each(?4))
               AND NOT EXISTS (SELECT 1 FROM attempts
                   WHERE codex_auth_directory=auth.value AND ended_at_ms IS NULL)
               AND NOT EXISTS (SELECT 1 FROM source_findings f WHERE f.workflow_id=i.workflow_id)
               AND (SELECT COUNT(*) FROM active_issues) < ?2
               AND NOT EXISTS (SELECT 1 FROM runtime_incidents WHERE resolved_ms IS NULL)
               AND NOT EXISTS (SELECT 1 FROM active_issues WHERE issue_id=i.id)
             ORDER BY MAX(1, (CASE i.priority WHEN 0 THEN 5 ELSE i.priority END) -
                             ((?1 - i.ready_at_ms) / ?3)), i.ready_at_ms, i.id LIMIT 1",
            params![now, cap, aging_ms, enabled, auth_directories], |row| Ok((
                row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?,
                row.get::<_,Option<String>>(3)?,row.get::<_,String>(4)?,row.get::<_,Option<String>>(5)?
            )),
        ).optional()?;
        let Some((issue, owner, revision, declared, profile, reservation)) = selected else { return Ok(None) };
        let (agent, prompt, selected_by) = match declared {
            Some(raw) => match serde_json::from_str::<Declared>(&raw)? {
                Declared { attempt, step: Step::NextTurn { agent, prompt } } => (agent.unwrap_or(owner), prompt, Some(attempt)),
                _ => anyhow::bail!("ready run has a decision other than next_turn"),
            },
            None => (owner, None, None),
        };
        tx.execute("INSERT INTO active_issues(issue_id,admitted_at_ms) VALUES(?,?)", params![issue, now])?;
        tx.execute("UPDATE issues SET state='running',ready_at_ms=NULL,next_step_json=NULL,updated_at_ms=?2 WHERE id=?1",
            params![issue, now])?;
        let job = Uuid::new_v4();
        let id = job.to_string();
        tx.execute("INSERT INTO attempts(id,issue_id,agent_id,profile_id,prompt,config_revision,state,container_name,created_at_ms,codex_auth_directory,profile_revision)
            VALUES(?1,?2,?3,?4,?5,?6,'launch_intent',?7,?8,?9,?10)",
            params![id,issue,agent,profile,prompt,revision,format!("verkstad-job-{}", job.simple()),now,reservation,profile_revision])?;
        tx.execute("INSERT INTO workspace_claims(issue_id,attempt_id,acquired_at_ms) VALUES(?,?,?)", params![issue,id,now])?;
        event(tx, &issue, "turn_admitted", json!({"attempt_id":id,"agent_id":agent,"selected_by":selected_by}), now)?;
        Ok(Some(tx.query_row(&format!("{ATTEMPT} WHERE a.id=?1"), [id], attempt_row)?))
    }).await
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum LiveState {
    Created,
    Running,
    Paused,
    Stopping,
    Unknown,
}

impl LiveState {
    fn db(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Running | Self::Paused => "running",
            Self::Stopping => "stopping",
            Self::Unknown => "unknown",
        }
    }
}

pub async fn observe_container(
    store: &Store,
    id: &str,
    state: LiveState,
    docker_id: Option<&str>,
    now: i64,
) -> Result<()> {
    let id = id.to_owned();
    let docker_id = docker_id.map(str::to_owned);
    store
        .transaction(move |tx| {
            let (old, owner, known_id): (String, String, Option<String>) = tx.query_row(
                "SELECT state,issue_id,docker_id FROM attempts WHERE id=?1",
                [&id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            if let (Some(expected), Some(actual)) = (&known_id, &docker_id) {
                ensure!(
                    expected == actual,
                    "container ID differs from the persisted attempt"
                );
            }
            let next = state.db();
            ensure!(
                matches!(
                    old.as_str(),
                    "launch_intent" | "created" | "running" | "stopping" | "unknown"
                ),
                "cannot observe a live container from attempt state {old}"
            );
            ensure!(
                !(next == "created" && matches!(old.as_str(), "running" | "stopping")),
                "container regressed to created"
            );
            let owned = tx.execute(
                "UPDATE attempts SET state=?2,docker_id=COALESCE(docker_id,?3)
            WHERE id=?1 AND EXISTS (SELECT 1 FROM workspace_claims WHERE attempt_id=?1)",
                params![id, next, docker_id],
            )?;
            ensure!(owned == 1, "live attempt is missing its workspace claim");
            if old != next {
                event(
                    tx,
                    &owner,
                    "container_observed",
                    json!({"attempt_id": id, "state": format!("{state:?}"), "docker_id": docker_id.or(known_id)}),
                    now,
                )?;
            }
            Ok(())
        })
        .await
}

/// Used after inspecting a terminal container or proving that a failed launch never ran.
pub async fn confirm_exit(store: &Store, id: &str, exit: &Value, now: i64) -> Result<()> {
    let id = id.to_owned();
    let exit = exit.clone();
    store
        .transaction(move |tx| {
            let (state, existing, owner): (String, Option<String>, String) = tx.query_row(
                "SELECT state,exit_metadata_json,issue_id FROM attempts WHERE id=?1",
                [&id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            if matches!(
                state.as_str(),
                "finalizing" | "succeeded" | "failed" | "cancelled"
            ) {
                ensure!(
                    existing.as_deref() == Some(&exit.to_string()),
                    "exit observation changed after capture"
                );
                return Ok(());
            }
            let changed = tx.execute(
                "UPDATE attempts SET state='finalizing',exit_metadata_json=?2
            WHERE id=?1 AND EXISTS(SELECT 1 FROM workspace_claims WHERE attempt_id=?1)",
                params![id, exit.to_string()],
            )?;
            ensure!(
                changed == 1,
                "cannot confirm exit without workspace ownership"
            );
            event(
                tx,
                &owner,
                "container_exited",
                json!({"attempt_id": id, "exit": exit}),
                now,
            )
        })
        .await
}

pub async fn launch_still_valid(store: &Store, id: &str) -> Result<bool> {
    let id = id.to_owned();
    store
        .call(move |db| {
            Ok(db.query_row(
                "SELECT a.state IN ('launch_intent','created')
                    AND i.control_intent IS NULL
                    AND EXISTS(SELECT 1 FROM workspace_claims WHERE attempt_id=a.id)
                 FROM attempts a JOIN issues i ON i.id=a.issue_id WHERE a.id=?1",
                [id],
                |r| r.get(0),
            )?)
        })
        .await
}

/// Caller has established reliable absence or removed a container which never started.
pub async fn retire_unstarted(store: &Store, id: &str, now: i64) -> Result<()> {
    let id = id.to_owned();
    store.transaction(move |tx| {
        let a = tx.query_row(&format!("{ATTEMPT} WHERE a.id=?1"),[&id],attempt_row)?;
        if a.state == "cancelled" { return Ok(()) }
        ensure!(matches!(a.state.as_str(),"created"|"launch_intent"|"unknown"),"attempt may have started");
        tx.execute("UPDATE attempts SET state='cancelled',ended_at_ms=?2,exit_metadata_json=?3 WHERE id=?1",
            params![a.id,now,r#"{"never_started":true}"#])?;
        let summary = format!("the {} turn {} was retired before it started",a.agent_id,a.id);
        event(tx,&a.issue_id,"turn_retired",json!({"attempt_id":a.id,"agent_id":a.agent_id,"never_started":true,"summary":summary}),now)?;
        release(tx,&a,now)?;
        waits::finish_control(tx,&a.issue_id,now)?;
        wake(tx,&a.issue_id,&summary,now)
    }).await
}

/// How a finished turn ended, for the issue's next brief.
pub struct Ended {
    pub succeeded: bool,
    pub pause_issue: bool,
    /// One sentence naming the outcome and where its output is.
    pub summary: String,
    /// Backoff bounds for consecutive failed turns, in seconds.
    pub backoff: (u64, u64),
}

/// Record a turn's end and apply what it declared, all in one transaction.
pub async fn finalize(store: &Store, id: &str, ended: Ended, now: i64) -> Result<()> {
    let id = id.to_owned();
    store
        .transaction(move |tx| {
            let a = tx.query_row(&format!("{ATTEMPT} WHERE a.id=?1"), [&id], attempt_row)?;
            let terminal = if ended.succeeded { "succeeded" } else { "failed" };
            if a.state == terminal {
                return Ok(());
            }
            ensure!(
                a.state == "finalizing",
                "attempt must have a confirmed exit before finalization"
            );
            tx.execute(
                "UPDATE attempts SET state=?2,ended_at_ms=?3 WHERE id=?1",
                params![a.id, terminal, now],
            )?;
            event(
                tx,
                &a.issue_id,
                "turn_ended",
                json!({"attempt_id": a.id, "agent_id": a.agent_id, "succeeded": ended.succeeded, "summary": ended.summary}),
                now,
            )?;
            let declared: Option<String> = tx.query_row(
                "SELECT next_step_json FROM issues WHERE id=?",
                [&a.issue_id],
                |r| r.get(0),
            )?;
            tx.execute(
                "UPDATE issues SET next_step_json=NULL,
                    wake_reply_json=CASE WHEN ?2 THEN NULL ELSE wake_reply_json END WHERE id=?1",
                params![a.issue_id, ended.succeeded],
            )?;
            let step = declared
                .map(|raw| serde_json::from_str::<Declared>(&raw))
                .transpose()?
                .filter(|d| d.attempt == a.id && ended.succeeded && a.agent_id == a.owner_agent_id);
            let control: Option<String> = tx.query_row(
                "SELECT control_intent FROM issues WHERE id=?",
                [&a.issue_id],
                |r| r.get(0),
            )?;
            release(tx, &a, now)?;
            if control.is_some() {
                return waits::finish_control(tx, &a.issue_id, now);
            }
            if ended.pause_issue {
                let retry = Declared {
                    attempt: a.id,
                    step: Step::NextTurn { agent: Some(a.agent_id), prompt: a.prompt },
                };
                tx.execute(
                    "UPDATE issues SET state='paused',ready_at_ms=NULL,next_step_json=?2,wake_reason=?3,updated_at_ms=?4 WHERE id=?1",
                    params![a.issue_id, serde_json::to_string(&retry)?, ended.summary, now],
                )?;
                return Ok(());
            }
            if !ended.succeeded {
                let failures: i64 = tx.query_row(
                    "UPDATE issues SET failures=failures+1 WHERE id=? RETURNING failures",
                    [&a.issue_id],
                    |r| r.get(0),
                )?;
                let (initial, maximum) = ended.backoff;
                let delay = initial
                    .saturating_mul(1u64 << (failures - 1).clamp(0, 30))
                    .min(maximum);
                tx.execute(
                    "UPDATE issues SET state='ready',ready_at_ms=?2,wake_reason=?3,updated_at_ms=?4 WHERE id=?1",
                    params![
                        a.issue_id,
                        now.saturating_add(i64::try_from(delay.saturating_mul(1000))?),
                        format!("the previous turn failed ({failures} consecutive failures); the owner decides what to do next"),
                        now
                    ],
                )?;
                return Ok(());
            }
            tx.execute(
                "UPDATE issues SET failures=0,updated_at_ms=? WHERE id=?",
                params![now, a.issue_id],
            )?;
            match step.as_ref().map(|declared| &declared.step) {
                Some(Step::Finish { summary }) => {
                    tx.execute(
                        "UPDATE issues SET state='done',wake_at_ms=NULL WHERE id=?",
                        [&a.issue_id],
                    )?;
                    // Record the closed status in this pass. A reopen is seen as a closed status turning open.
                    tx.execute(
                        "UPDATE poll_checkpoints SET next_poll_at_ms=0 WHERE stream='tracked_issues'",
                        [],
                    )?;
                    event(tx, &a.issue_id, "issue_finished", json!({"attempt_id":a.id,"summary":summary}), now)
                }
                Some(Step::Schedule { at_ms }) => {
                    tx.execute(
                        "UPDATE issues SET state='waiting',wake_at_ms=?2,wake_reason='the owner scheduled a resume' WHERE id=?1",
                        params![a.issue_id, at_ms],
                    )?;
                    Ok(())
                }
                Some(Step::Block { comment_id, question, needle, posted_at_ms }) => {
                    tx.execute(
                        "UPDATE issues SET state='waiting',block_comment_id=?2,block_question=?3,block_since_ms=?4,
                            block_needle=?5,wake_reason='waiting for a reply to the question' WHERE id=?1",
                        params![a.issue_id, comment_id, question, posted_at_ms, needle],
                    )?;
                    waits::wake_on_reply(tx, &a.issue_id, now)
                }
                Some(Step::NextTurn { .. }) => {
                    wake(tx, &a.issue_id, "the owner selected the next turn", now)?;
                    tx.execute("UPDATE issues SET next_step_json=?2 WHERE id=?1",
                        params![a.issue_id, serde_json::to_string(&step)?])?;
                    Ok(())
                }
                None => wake(tx, &a.issue_id, "the previous turn ended without a decision", now),
            }
        })
        .await
}

/// Release the turn's workspace, token and capacity slot.
fn release(tx: &Transaction<'_>, a: &Attempt, now: i64) -> Result<()> {
    let removed = tx.execute(
        "DELETE FROM workspace_claims WHERE issue_id=?1 AND attempt_id=?2",
        params![a.issue_id, a.id],
    )?;
    ensure!(removed == 1, "attempt lost ownership before finalization");
    tx.execute("DELETE FROM gateway_tokens WHERE attempt_id=?1", [&a.id])?;
    tx.execute("DELETE FROM active_issues WHERE issue_id=?1", [&a.issue_id])?;
    event(
        tx,
        &a.issue_id,
        "turn_released",
        json!({"attempt_id": a.id}),
        now,
    )
}

/// A later decision replaces the slot, but not its audit event.
pub async fn declare(
    store: &Store,
    issue: &str,
    attempt: &str,
    step: Step,
    now: i64,
) -> Result<()> {
    if let Step::Schedule { at_ms } = &step {
        ensure!(*at_ms > now, "schedule requires a future time");
    }
    let issue = issue.to_owned();
    let attempt = attempt.to_owned();
    store
        .transaction(move |tx| {
            let agent: Option<String> = tx
                .query_row(
                    "SELECT a.agent_id FROM attempts a JOIN issues i ON i.id=a.issue_id
                 JOIN workspace_claims c ON c.attempt_id=a.id
                 WHERE a.id=?1 AND i.id=?2 AND a.agent_id=i.owner_agent_id
                   AND a.state IN ('created','running') AND i.control_intent IS NULL",
                    params![attempt, issue],
                    |row| row.get(0),
                )
                .optional()?;
            let agent = agent.context("only the live owner of this run can make a decision")?;
            let declared = Declared {
                attempt: attempt.clone(),
                step,
            };
            tx.execute(
                "UPDATE issues SET next_step_json=?2 WHERE id=?1",
                params![issue, serde_json::to_string(&declared)?],
            )?;
            event(
                tx,
                &issue,
                "turn_decision",
                json!({"attempt_id":attempt,"agent_id":agent,"decision":declared.step}),
                now,
            )
        })
        .await
}
