//! Run readiness, wait conditions and operator controls.
use crate::observability::event;
use crate::store::Store;
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Control {
    Pause,
    Resume,
    Cancel,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ControlOutcome {
    pub issue_id: String,
    pub state: String,
    pub control_intent: Option<String>,
    pub stop_attempt: Option<String>,
}

/// Make a run ready after a wake or the end of its turn.
pub(crate) fn wake(tx: &Transaction<'_>, issue: &str, reason: &str, now: i64) -> Result<()> {
    let woken = tx.execute(
        "UPDATE issues SET state='ready',ready_at_ms=?2,wake_at_ms=NULL,wake_reason=?3,updated_at_ms=?2,
            block_comment_id=NULL,block_question=NULL,block_since_ms=NULL,block_needle=NULL
         WHERE id=?1 AND control_intent IS NULL AND state IN ('running','waiting','done')
           AND NOT EXISTS(SELECT 1 FROM workspace_claims WHERE issue_id=?1)",
        params![issue, now, reason],
    )?;
    if woken == 1 {
        event(tx, issue, "issue_woken", json!({"reason": reason}), now)?;
    }
    Ok(())
}

pub(crate) fn wake_on_reply(tx: &Transaction<'_>, issue: &str, now: i64) -> Result<()> {
    let reply = tx
        .query_row(
            "SELECT i.block_comment_id,i.block_question,c.id,c.body FROM issues i
         JOIN comments c ON c.issue_id=i.id
         WHERE i.id=?1 AND i.state='waiting' AND i.control_intent IS NULL
           AND c.id!=i.block_comment_id AND c.archived=0 AND c.created_at_ms>=i.block_since_ms
           AND ((i.block_needle IS NULL AND c.parent_id=i.block_comment_id)
             OR (i.block_needle IS NOT NULL AND instr(c.body,i.block_needle)>0))
         ORDER BY c.created_at_ms,c.id LIMIT 1",
            [issue],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?;
    if let Some((question_id, question, reply_id, reply)) = reply {
        wake(tx, issue, "an explicit reply arrived in the source", now)?;
        let payload = json!({"question_id":question_id,"question":question,"reply_id":reply_id,"reply":reply});
        tx.execute(
            "UPDATE issues SET wake_reply_json=?2 WHERE id=?1 AND state='ready'",
            params![issue, payload.to_string()],
        )?;
        event(tx, issue, "reply_received", payload, now)?;
    }
    Ok(())
}

/// Wake waiting issues whose declared time has come.
pub async fn tick(store: &Store, now: i64) -> Result<usize> {
    store
        .transaction(move |tx| {
            let due = tx
                .prepare(
                    "SELECT id,wake_at_ms FROM issues WHERE state='waiting' AND wake_at_ms<=?1
                     AND control_intent IS NULL ORDER BY wake_at_ms,id",
                )?
                .query_map([now], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for (issue, at) in &due {
                wake(tx, issue, "the scheduled resume time has arrived", now)?;
                event(tx, issue, "schedule_elapsed", json!({"at_ms":at}), now)?;
            }
            Ok(due.len())
        })
        .await
}

pub async fn apply_control(
    store: &Store,
    selector: &str,
    action: Control,
    now: i64,
) -> Result<ControlOutcome> {
    let selector = selector.to_owned();
    store
        .transaction(move |tx| apply_control_tx(tx, &selector, action, now))
        .await
}

fn apply_control_tx(
    tx: &Transaction<'_>,
    selector: &str,
    action: Control,
    now: i64,
) -> Result<ControlOutcome> {
    let (state, intent): (String, Option<String>) = tx
        .query_row(
            "SELECT state,control_intent FROM issues WHERE id=?",
            [selector],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .context("unknown issue UUID")?;
    let issue = selector;
    match action {
        Control::Pause if state == "paused" || intent.as_deref() == Some("pause") => (),
        Control::Pause if state == "done" => bail!("a done issue cannot be paused"),
        Control::Cancel if state == "cancelled" || intent.as_deref() == Some("cancel") => (),
        Control::Resume => {
            ensure!(
                intent.is_none(),
                "cannot resume until the running turn stops"
            );
            ensure!(state == "paused", "only a paused issue can resume");
            tx.execute(
                "UPDATE issues SET state=CASE WHEN wake_at_ms IS NOT NULL OR block_comment_id IS NOT NULL THEN 'waiting' ELSE 'ready' END,
                    ready_at_ms=CASE WHEN wake_at_ms IS NULL AND block_comment_id IS NULL THEN ?2 END,
                    wake_reason=CASE WHEN wake_at_ms IS NULL AND block_comment_id IS NULL THEN 'an operator resumed the issue' ELSE wake_reason END,
                    updated_at_ms=?2 WHERE id=?1",
                params![issue, now],
            )?;
            event(tx, issue, "operator_resumed", json!({}), now)?;
            wake_on_reply(tx, issue, now)?;
        }
        Control::Pause | Control::Cancel => {
            ensure!(
                state != "cancelled" && intent.as_deref() != Some("cancel"),
                "a cancelled issue cannot change"
            );
            let intent = if matches!(action, Control::Pause) {
                "pause"
            } else {
                "cancel"
            };
            tx.execute(
                "UPDATE issues SET control_intent=?2,ready_at_ms=NULL,updated_at_ms=?3 WHERE id=?1",
                params![issue, intent, now],
            )?;
            event(
                tx,
                issue,
                "operator_control_requested",
                json!({"action": intent}),
                now,
            )?;
            tx.execute(
                "UPDATE attempts SET state='stopping' WHERE issue_id=? AND state='running'",
                [issue],
            )?;
            finish_control(tx, issue, now)?;
        }
    }
    let stop: Option<String> = tx
        .query_row(
            "SELECT c.attempt_id FROM workspace_claims c JOIN issues i ON i.id=c.issue_id
             WHERE c.issue_id=? AND i.control_intent IS NOT NULL",
            [issue],
            |r| r.get(0),
        )
        .optional()?;
    tx.query_row(
        "SELECT state,control_intent FROM issues WHERE id=?",
        [issue],
        |r| {
            Ok(ControlOutcome {
                issue_id: issue.to_owned(),
                state: r.get(0)?,
                control_intent: r.get(1)?,
                stop_attempt: stop,
            })
        },
    )
    .map_err(Into::into)
}

/// Turn a pending control into the issue's state once no turn owns its workspace.
pub(super) fn finish_control(tx: &Transaction<'_>, issue: &str, now: i64) -> Result<()> {
    let applied = tx.execute(
        "UPDATE issues SET state=CASE control_intent WHEN 'pause' THEN 'paused' ELSE 'cancelled' END,
            wake_at_ms=CASE WHEN control_intent='pause' THEN wake_at_ms END,
            block_comment_id=CASE WHEN control_intent='pause' THEN block_comment_id END,
            block_question=CASE WHEN control_intent='pause' THEN block_question END,
            block_since_ms=CASE WHEN control_intent='pause' THEN block_since_ms END,
            block_needle=CASE WHEN control_intent='pause' THEN block_needle END,
            wake_reply_json=CASE WHEN control_intent='pause' THEN wake_reply_json END,
            control_intent=NULL,ready_at_ms=NULL,next_step_json=NULL,updated_at_ms=?2
         WHERE id=?1 AND control_intent IS NOT NULL
           AND NOT EXISTS(SELECT 1 FROM workspace_claims WHERE issue_id=?1)",
        params![issue, now],
    )?;
    if applied == 1 {
        tx.execute("DELETE FROM active_issues WHERE issue_id=?", [issue])?;
        event(tx, issue, "operator_control_applied", json!({}), now)?;
    }
    Ok(())
}
