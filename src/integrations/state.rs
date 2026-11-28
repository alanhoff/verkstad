use crate::{
    config::{LoadedConfig, Workflow},
    domain::{IssueSnapshot, sha256},
    scheduler::{admission, waits},
    store::Store,
};
use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

pub(super) struct Observation {
    pub source_id: String,
    pub snapshot: IssueSnapshot,
    pub updated_at_ms: i64,
    pub closed: bool,
    pub details: Value,
}

#[cfg_attr(test, derive(Clone))]
pub(super) struct Comment {
    pub source_id: String,
    pub id: String,
    pub parent_id: Option<String>,
    pub body: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub archived: bool,
}

pub(super) async fn apply_issue(
    store: &Store,
    cfg: &LoadedConfig,
    workflow: &Workflow,
    observed: Observation,
    matching: Vec<&Workflow>,
    now: i64,
) -> Result<()> {
    let root = cfg.main.storage.workspace_root.clone();
    let revision = cfg.hash.clone();
    let source = workflow.source.name();
    let workflow_id = workflow.id.clone();
    let matching: Vec<_> = matching.into_iter().cloned().collect();
    store.transaction(move |tx| {
        let ob = observed;
        let known: Option<(String, String, bool, i64, String, i64)> = tx
            .query_row(
                "SELECT i.id,i.state,s.closed,s.updated_at_ms,i.workflow_id,i.updated_at_ms FROM issue_sources s
                 JOIN issues i ON i.id=s.issue_id WHERE s.source=? AND s.source_id=?",
                params![source, &ob.source_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )
            .optional()?;
        let (id, state, was_closed, changed) = match known {
            Some((_, _, _, seen, owner, _)) if owner != workflow_id || seen > ob.updated_at_ms => return Ok(()),
            Some((id, state, was_closed, _, _, changed)) => (id, state, was_closed, changed),
            None => match matching.as_slice() {
                [workflow] if workflow.id == workflow_id && !ob.closed => {
                    let id = admission::ingest_tx(
                        tx, &root, workflow, &revision, (source, &ob.source_id), &ob.snapshot, now,
                    )?.context("issue already mapped")?;
                    (id.to_string(), "ready".to_owned(), false, now)
                }
                matches if matches.len() > 1 && !ob.closed => {
                    let workflows: Vec<_> = matches.iter().map(|workflow| &workflow.id).collect();
                    eprintln!("{}", json!({"event":"workflow_intake_conflict","source":source,
                        "source_id":ob.source_id,"identifier":ob.snapshot.identifier,"workflow_ids":workflows}));
                    return Ok(());
                }
                _ => return Ok(()),
            },
        };
        let body = ob.details.to_string();
        tx.execute(
            "UPDATE issue_sources SET updated_at_ms=?2,closed=?3,digest=?4,observation_json=?5 WHERE issue_id=?1",
            params![id, ob.updated_at_ms, ob.closed, sha256(body.as_bytes()), body],
        )?;
        tx.execute(
            "UPDATE issues SET identifier=?2,url=?3,priority=?4,remote_snapshot_json=?5 WHERE id=?1",
            params![id, ob.snapshot.identifier, ob.snapshot.url, ob.snapshot.priority.unwrap_or(0),
                serde_json::to_string(&ob.snapshot)?],
        )?;
        if state == "done" && !ob.closed && (was_closed || ob.updated_at_ms > changed) {
            waits::wake(tx, &id, "the issue was reopened in its source", now)?;
        }
        Ok(())
    }).await
}

pub(super) async fn apply_comment(
    store: &Store,
    workflow: &Workflow,
    comment: Comment,
    now: i64,
) -> Result<()> {
    let source = workflow.source.name();
    let workflow_id = workflow.id.clone();
    store.transaction(move |tx| {
        let issue: Option<String> = tx.query_row(
            "SELECT i.id FROM issue_sources s JOIN issues i ON i.id=s.issue_id
             WHERE s.source=? AND s.source_id=? AND i.workflow_id=?",
            params![source, comment.source_id, workflow_id],
            |r| r.get(0),
        ).optional()?;
        let Some(issue) = issue else { return Ok(()) };
        tx.execute(
            "INSERT INTO comments(id,issue_id,parent_id,body,created_at_ms,updated_at_ms,archived)
             VALUES(?,?,?,?,?,?,?) ON CONFLICT(issue_id,id) DO UPDATE SET parent_id=excluded.parent_id,body=excluded.body,
             updated_at_ms=excluded.updated_at_ms,archived=excluded.archived WHERE excluded.updated_at_ms>=comments.updated_at_ms",
            params![comment.id, issue, comment.parent_id, comment.body, comment.created_at_ms,
                comment.updated_at_ms, comment.archived],
        )?;
        waits::wake_on_reply(tx, &issue, now)
    }).await
}
