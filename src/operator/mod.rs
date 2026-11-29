//! Operator inspection and supervisor-owned cleanup.
mod cleanup;
mod copy;
pub(crate) mod exports;
pub(crate) mod imports;
pub(crate) mod tree;
pub use cleanup::{cleanup, maintain};

use crate::{
    config::{Environment, LoadedConfig, snapshots},
    control::last_database,
    runtime::workspace::files,
    status::rows,
    store::Store,
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
};
use uuid::Uuid;

/// Recover the installed configuration even if the YAML or assets no longer load.
pub(crate) async fn installed_config(path: &Path) -> Result<LoadedConfig> {
    let reader = Store::read_only(&last_database(path)?).await?;
    let cfg = snapshots::active(&reader).await?;
    reader.close().await?;
    cfg.context("no installed configuration snapshot")
}

async fn inspection(path: &Path) -> Result<(LoadedConfig, Store)> {
    let cfg = match installed_config(path).await {
        Ok(cfg) => cfg,
        Err(_) => LoadedConfig::load(path)?,
    };
    let reader = Store::read_only(&cfg.main.storage.database).await?;
    Ok((cfg, reader))
}

fn resolve_issue_in(db: &Connection, reference: &str) -> Result<Uuid> {
    let candidates = rows(
        db,
        "SELECT id,workflow_id FROM issues WHERE id=? OR identifier=? OR url=? ORDER BY workflow_id,id",
        &[reference, reference, reference],
    )?;
    ensure!(!candidates.is_empty(), "unknown issue {reference}");
    ensure!(
        candidates.len() == 1,
        "ambiguous issue {reference}: {}",
        candidates
            .iter()
            .map(|row| format!(
                "{} ({})",
                row["id"].as_str().unwrap_or(""),
                row["workflow_id"].as_str().unwrap_or("")
            ))
            .collect::<Vec<_>>()
            .join(", ")
    );
    Ok(candidates[0]["id"]
        .as_str()
        .context("missing issue ID")?
        .parse()?)
}

pub(crate) async fn resolve_issue(path: &Path, reference: &str) -> Result<Uuid> {
    let (_, store) = inspection(path).await?;
    let reference = reference.to_owned();
    let result = store.call(move |db| resolve_issue_in(db, &reference)).await;
    store.close().await?;
    result
}

fn resolve_turn_in(db: &Connection, reference: &str) -> Result<Uuid> {
    let normalized = reference.to_ascii_lowercase();
    ensure!(
        normalized.len() >= 8
            && normalized
                .chars()
                .all(|c| c.is_ascii_hexdigit() || c == '-'),
        "turn ID must be a UUID or a prefix of at least eight hexadecimal digits"
    );
    let candidates = rows(
        db,
        "SELECT id FROM attempts WHERE id LIKE ? ORDER BY id",
        &[&format!("{normalized}%")],
    )?;
    ensure!(!candidates.is_empty(), "unknown turn {reference}");
    ensure!(
        candidates.len() == 1,
        "ambiguous turn {reference}: {}",
        candidates
            .iter()
            .filter_map(|row| row["id"].as_str())
            .collect::<Vec<_>>()
            .join(", ")
    );
    Ok(candidates[0]["id"]
        .as_str()
        .context("missing turn ID")?
        .parse()?)
}

pub(crate) async fn resolve_turn(path: &Path, reference: &str) -> Result<Uuid> {
    let (_, store) = inspection(path).await?;
    let reference = reference.to_owned();
    let result = store.call(move |db| resolve_turn_in(db, &reference)).await;
    store.close().await?;
    result
}

pub(crate) async fn turn_prefixes(
    path: &Path,
) -> Result<std::collections::HashMap<String, String>> {
    let (_, store) = inspection(path).await?;
    let result = store
        .call(|db| {
            let ids = rows(db, "SELECT id FROM attempts ORDER BY id", &[])?;
            let ids: Vec<_> = ids.iter().filter_map(|row| row["id"].as_str()).collect();
            let mut prefixes = std::collections::HashMap::new();
            for (index, id) in ids.iter().enumerate() {
                let mut len = 8;
                while len < id.len()
                    && (index > 0 && ids[index - 1].starts_with(&id[..len])
                        || index + 1 < ids.len() && ids[index + 1].starts_with(&id[..len]))
                {
                    len += 1;
                }
                prefixes.insert((*id).to_owned(), id[..len].to_owned());
            }
            Ok(prefixes)
        })
        .await;
    store.close().await?;
    result
}

pub(crate) async fn turns(
    path: &Path,
    env: &Environment,
    issue: Uuid,
    state: Option<String>,
    limit: u32,
    before: Option<Uuid>,
) -> Result<Value> {
    ensure!(
        limit > 0 && limit <= 1000,
        "limit must be between 1 and 1000"
    );
    let (cfg, store) = inspection(path).await?;
    let mut report = store
        .call(move |db| turns_in(db, issue, state.as_deref(), limit, before))
        .await?;
    env.redact_document(&mut report, &cfg);
    store.close().await?;
    Ok(report)
}

fn turns_in(
    db: &Connection,
    issue: Uuid,
    state: Option<&str>,
    limit: u32,
    before: Option<Uuid>,
) -> Result<Value> {
    let issue = issue.to_string();
    let cursor = if let Some(before) = before {
        let mut found = rows(
            db,
            "SELECT created_at_ms,id FROM attempts WHERE issue_id=? AND id=?",
            &[&issue, &before.to_string()],
        )?;
        Some(
            found
                .pop()
                .context("pagination turn does not belong to this issue")?,
        )
    } else {
        None
    };
    let timestamp = cursor
        .as_ref()
        .and_then(|v| v["created_at_ms"].as_i64())
        .unwrap_or(i64::MAX)
        .to_string();
    let id = cursor
        .as_ref()
        .and_then(|v| v["id"].as_str())
        .unwrap_or("~");
    let state = state.unwrap_or_default();
    let attempts = rows(
        db,
        "SELECT id,issue_id,agent_id,profile_id,state,created_at_ms,ended_at_ms,coalesce(ended_at_ms,CAST(unixepoch('subsec')*1000 AS INTEGER))-created_at_ms AS duration_ms FROM attempts WHERE issue_id=? AND (?='' OR state=?) AND (created_at_ms < CAST(? AS INTEGER) OR (created_at_ms = CAST(? AS INTEGER) AND id < ?)) ORDER BY created_at_ms DESC,id DESC LIMIT CAST(? AS INTEGER)",
        &[
            &issue,
            state,
            state,
            &timestamp,
            &timestamp,
            id,
            &limit.to_string(),
        ],
    )?;
    Ok(json!({"issue_id":issue,"turns":attempts}))
}

pub(crate) async fn status(path: &Path, env: &Environment, issue: Option<Uuid>) -> Result<Value> {
    let (cfg, reader) = inspection(path).await?;
    let report = crate::status::status(&reader, issue).await;
    reader.close().await?;
    let mut report = report?;
    env.redact_document(&mut report, &cfg);
    Ok(report)
}

pub(crate) async fn retained_copy(
    path: &Path,
    issue: Uuid,
    source: &str,
    destination: &str,
    overwrite: bool,
) -> Result<Value> {
    let (cfg, store) = inspection(path).await?;
    let id = issue.to_string();
    let registered = store
        .call(move |db| {
            Ok(
                db.query_row("SELECT workspace_path FROM issues WHERE id=?", [id], |r| {
                    r.get::<_, String>(0)
                })?,
            )
        })
        .await?;
    store.close().await?;
    let expected = cfg.main.storage.workspace_root.join(issue.to_string());
    ensure!(
        Path::new(&registered) == expected,
        "workspace path does not match issue registration"
    );
    copy::retained_with_options(
        &cfg.main.storage.workspace_root,
        issue,
        source,
        destination,
        overwrite,
    )
}

/// The files `finish` retains for each turn.
const LOG_FILES: &[&str] = &[
    "final.md",
    "stdout.jsonl",
    "stderr.log",
    "metadata.json",
    "setup.stdout.log",
    "setup.stderr.log",
];

/// Only terminal, supervisor-retained streams are eligible for display.
pub(crate) async fn logs(path: &Path, env: &Environment, attempt: Uuid) -> Result<Value> {
    let (cfg, store) = inspection(path).await?;
    let id = attempt.to_string();
    let mut report=store.call(move|db|{
        let mut result=rows(db,"SELECT a.id,a.issue_id,i.identifier,i.workflow_id,i.owner_agent_id,a.agent_id,a.profile_id,a.prompt,a.config_revision,a.state,a.created_at_ms,
            a.ended_at_ms,coalesce(a.ended_at_ms,CAST(unixepoch('subsec')*1000 AS INTEGER))-a.created_at_ms AS duration_ms,
            a.exit_metadata_json,j.session_mode,j.cli_version FROM attempts a JOIN issues i ON i.id=a.issue_id
            LEFT JOIN job_runs j ON j.attempt_id=a.id WHERE a.id=?",&[&id])?;
        result.pop().context("unknown attempt")
    }).await?;
    let issue: Uuid = report["issue_id"]
        .as_str()
        .context("missing issue ID")?
        .parse()?;
    let mut streams = serde_json::Map::new();
    let dir = PathBuf::from(issue.to_string()).join(attempt.to_string());
    for file in LOG_FILES {
        let path = dir.join(file);
        if store.evidence_root.join(&path).try_exists()? {
            streams.insert(
                (*file).into(),
                Value::String(String::from_utf8(files::read(
                    &store.evidence_root,
                    &path,
                )?)?),
            );
        }
    }
    report["files"] = Value::Object(streams);
    env.redact_document(&mut report, &cfg);
    store.close().await?;
    Ok(report)
}

pub fn display_logs(report: &Value) -> String {
    let mut out = format!(
        "{}  {}  {}  {} ms",
        report["identifier"].as_str().unwrap_or(""),
        report["id"].as_str().unwrap_or(""),
        report["state"].as_str().unwrap_or(""),
        report["duration_ms"]
    );
    if let Some(files) = report["files"].as_object() {
        for (name, content) in files {
            let _ = write!(out, "\n\n{name}\n{}", content.as_str().unwrap_or(""));
        }
        if files.is_empty() {
            out.push_str("\nNo retained streams available.");
        }
    }
    out
}

/// Apply a line limit to provider streams while leaving final messages and metadata intact.
pub(crate) fn tail_logs(report: &mut Value, limit: usize) {
    for name in ["stdout.jsonl", "stderr.log"] {
        if let Some(text) = report["files"][name].as_str() {
            let lines: Vec<_> = text.split_inclusive('\n').collect();
            let start = lines.len().saturating_sub(limit);
            report["files"][name] = Value::String(lines[start..].concat());
        }
    }
}

/// Produce follow events from completed, retained output. Live turns require a supervisor stream.
pub(crate) fn retained_log_events(report: &Value) -> Result<Vec<Value>> {
    let state = report["state"].as_str().context("turn state missing")?;
    ensure!(
        matches!(state, "succeeded" | "failed" | "cancelled"),
        "live log following is not yet available; use retained logs after the turn ends"
    );
    let mut events = Vec::new();
    for (name, stream) in [("stdout.jsonl", "stdout"), ("stderr.log", "stderr")] {
        if let Some(content) = report["files"][name].as_str() {
            for line in content.split_inclusive('\n') {
                events.push(json!({"event":"output", "stream":stream, "data":line}));
            }
        }
    }
    events.push(json!({"event":"outcome", "turn":report["id"], "state":state}));
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_follow_labels_streams_and_emits_one_outcome() -> Result<()> {
        let report = json!({"id":"turn", "state":"succeeded", "files":{"stdout.jsonl":"one\ntwo\n", "stderr.log":"error"}});
        let events = retained_log_events(&report)?;
        assert_eq!(events.len(), 4);
        assert_eq!(events[0]["stream"], "stdout");
        assert_eq!(events[2]["stream"], "stderr");
        assert_eq!(events[3]["event"], "outcome");
        let running = json!({"state":"running", "files":{}});
        assert!(retained_log_events(&running).is_err());
        Ok(())
    }

    #[test]
    fn tail_limits_only_retained_provider_streams() {
        let mut report = json!({"files":{"stdout.jsonl":"first\nsecond\nthird", "stderr.log":"one\ntwo\n", "final.md":"result"}});
        tail_logs(&mut report, 1);
        assert_eq!(report["files"]["stdout.jsonl"], "third");
        assert_eq!(report["files"]["stderr.log"], "two\n");
        assert_eq!(report["files"]["final.md"], "result");
        tail_logs(&mut report, 0);
        assert_eq!(report["files"]["stdout.jsonl"], "");
    }

    #[test]
    fn lookup_rejects_ambiguity_and_accepts_exact_references() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE issues(id TEXT, identifier TEXT, url TEXT, workflow_id TEXT); CREATE TABLE attempts(id TEXT);
            INSERT INTO issues VALUES ('00000000-0000-0000-0000-000000000001','owner/repo#22','https://github.com/owner/repo/issues/22','one');
            INSERT INTO issues VALUES ('00000000-0000-0000-0000-000000000002','owner/repo#22','https://other/22','two');
            INSERT INTO attempts VALUES ('abcdef12-0000-0000-0000-000000000001'),('abcdef12-0000-0000-0000-000000000002'),('12345678-0000-0000-0000-000000000003');")?;
        assert_eq!(
            resolve_issue_in(&db, "https://github.com/owner/repo/issues/22")?.to_string(),
            "00000000-0000-0000-0000-000000000001"
        );
        let error = resolve_issue_in(&db, "owner/repo#22")
            .unwrap_err()
            .to_string();
        assert!(error.contains("one") && error.contains("two"));
        assert!(
            resolve_turn_in(&db, "abcdef12")
                .unwrap_err()
                .to_string()
                .contains("000000000002")
        );
        assert_eq!(
            resolve_turn_in(&db, "12345678")?.to_string(),
            "12345678-0000-0000-0000-000000000003"
        );
        assert!(resolve_turn_in(&db, "1234567").is_err());
        Ok(())
    }

    #[test]
    fn history_pages_equal_timestamps_and_filters_states() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE attempts(id TEXT, issue_id TEXT, agent_id TEXT, profile_id TEXT, state TEXT, created_at_ms INTEGER, ended_at_ms INTEGER);
          INSERT INTO attempts VALUES
          ('00000000-0000-0000-0000-000000000001','10000000-0000-0000-0000-000000000000','agent','profile','succeeded',1,2),
          ('00000000-0000-0000-0000-000000000002','10000000-0000-0000-0000-000000000000','agent','profile','failed',1,2),
          ('00000000-0000-0000-0000-000000000003','10000000-0000-0000-0000-000000000000','agent','profile','failed',1,2);")?;
        let issue = "10000000-0000-0000-0000-000000000000".parse()?;
        let first = turns_in(&db, issue, None, 2, None)?;
        assert_eq!(
            first["turns"][0]["id"],
            "00000000-0000-0000-0000-000000000003"
        );
        let next = turns_in(
            &db,
            issue,
            None,
            2,
            Some("00000000-0000-0000-0000-000000000002".parse()?),
        )?;
        assert_eq!(next["turns"].as_array().unwrap().len(), 1);
        assert_eq!(next["turns"][0]["state"], "succeeded");
        assert_eq!(
            turns_in(&db, issue, Some("failed"), 20, None)?["turns"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        Ok(())
    }
}
