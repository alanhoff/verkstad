//! Operator inspection and supervisor-owned cleanup.
mod cleanup;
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

pub(crate) async fn status(path: &Path, env: &Environment, issue: Option<Uuid>) -> Result<Value> {
    let (cfg, reader) = inspection(path).await?;
    let report = crate::status::status(&reader, issue).await;
    reader.close().await?;
    let mut report = report?;
    env.redact_document(&mut report, &cfg);
    Ok(report)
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
