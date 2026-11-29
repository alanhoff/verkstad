//! Read-only snapshots for operators. Every table is read at the same SQLite revision.
use crate::store::Store;
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params_from_iter, types::ValueRef};
use serde_json::{Value, json};
use std::fmt::Write;
use uuid::Uuid;

pub(crate) fn rows(conn: &Connection, sql: &str, args: &[&str]) -> Result<Vec<Value>> {
    let mut statement = conn.prepare(sql)?;
    let names: Vec<String> = statement.column_names().map(|s| s.to_string()).collect();
    let mut result = Vec::new();
    let mut cursor = statement.query(params_from_iter(args))?;
    while let Some(row) = cursor.next()? {
        let mut object = serde_json::Map::new();
        for (index, name) in names.iter().enumerate() {
            let value = match row.get_ref(index)? {
                ValueRef::Integer(n) => json!(n),
                ValueRef::Real(n) => json!(n),
                ValueRef::Text(bytes) => {
                    let text = std::str::from_utf8(bytes)?;
                    if name.ends_with("_json") {
                        serde_json::from_str(text)?
                    } else {
                        json!(text)
                    }
                }
                ValueRef::Null => Value::Null,
                ValueRef::Blob(_) => anyhow::bail!("unexpected blob in operator status"),
            };
            object.insert(name.trim_end_matches("_json").to_owned(), value);
        }
        result.push(Value::Object(object));
    }
    Ok(result)
}

pub async fn status(store: &Store, selected: Option<Uuid>) -> Result<Value> {
    store.call(move |conn| {
        let tx = conn.transaction()?;
        let mut report = json!({
            "incidents":rows(&tx,"SELECT id,kind,detail,first_seen_ms,last_seen_ms FROM runtime_incidents WHERE resolved_ms IS NULL ORDER BY first_seen_ms",&[])?,
            "poll_failures":rows(&tx,"SELECT workflow,stream,scope,failures,next_poll_at_ms FROM poll_checkpoints WHERE failures>0 ORDER BY workflow,stream,scope",&[])?,
            "source_findings":rows(&tx,"SELECT workflow_id,problem,fixable,seen_ms FROM source_findings ORDER BY workflow_id,problem",&[])?,
            "active_config":rows(&tx,"SELECT revision,installed_at_ms FROM active_config",&[])?,
            "config_reloads":rows(&tx,"SELECT id,installed,detail,recorded_at_ms FROM config_reload_history ORDER BY id DESC LIMIT 1",&[])?,
            "admitted":tx.query_row("SELECT count(*) FROM active_issues",[],|r|r.get::<_,i64>(0))?,
        });
        let base = "SELECT i.id,identifier,url,s.source,remote_snapshot_json->>'status' AS source_status,
            workflow_id,owner_agent_id,config_revision,state,control_intent,priority,ready_at_ms,wake_at_ms,
            wake_reason,block_comment_id,block_question,failures,i.updated_at_ms,remote_snapshot_json
            FROM issues i JOIN issue_sources s ON s.issue_id=i.id";
        let mut issues = match selected {
            Some(id) => {
                let items = rows(&tx,&format!("{base} WHERE i.id=?"),&[&id.to_string()])?;
                ensure!(!items.is_empty(), "unknown issue UUID {id}");
                items
            }
            None => rows(&tx,&format!("{base} ORDER BY i.created_at_ms,i.id"),&[])?,
        };
        for issue in &mut issues {
            let id = issue["id"].as_str().context("missing issue ID")?.to_owned();
            for (name,sql) in [
                ("attempts","SELECT id,agent_id,profile_id,state,container_name,docker_id,created_at_ms,CAST(unixepoch('subsec')*1000 AS INTEGER)-created_at_ms AS duration_ms FROM attempts WHERE issue_id=? AND state IN ('launch_intent','created','running','stopping','unknown','finalizing')"),
                ("remote","SELECT updated_at_ms,closed FROM issue_sources WHERE issue_id=?"),
                ("failures","SELECT a.id,a.agent_id,a.exit_metadata_json,a.ended_at_ms-a.created_at_ms AS duration_ms FROM attempts a WHERE a.issue_id=? AND a.state='failed' ORDER BY a.ended_at_ms DESC LIMIT 3"),
                ("cleanup","SELECT generation,started_ms,completed_ms,last_error,retry_ms FROM workspace_cleanups WHERE issue_id=? ORDER BY generation DESC LIMIT 1"),
            ] {
                issue[name] = json!(rows(&tx,sql,&[&id])?);
            }
        }
        report["issues"] = json!(issues);
        tx.commit()?;
        Ok(report)
    }).await
}

fn field<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key].as_str().unwrap_or("—")
}
fn duration(milliseconds: &Value) -> String {
    let seconds = milliseconds.as_i64().unwrap_or_default().max(0) / 1000;
    if seconds >= 3600 {
        format!("{}h {}m", seconds / 3600, seconds % 3600 / 60)
    } else if seconds >= 60 {
        format!("{}m {}s", seconds / 60, seconds % 60)
    } else {
        format!("{seconds}s")
    }
}
fn timestamp(value: &Value) -> String {
    value
        .as_i64()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| "unscheduled".into())
}
pub fn display(report: &Value) -> String {
    let mut out = format!("{} active admissions", report["admitted"]);
    for incident in report["incidents"].as_array().into_iter().flatten() {
        let _ = write!(
            out,
            "\nAttention [{}] {} since {}",
            field(incident, "id"),
            field(incident, "detail"),
            timestamp(&incident["first_seen_ms"])
        );
    }
    for failure in report["poll_failures"].as_array().into_iter().flatten() {
        let _ = write!(
            out,
            "\nPolling {} / {} {} failed {} time(s). Next probe at {}.",
            field(failure, "workflow"),
            field(failure, "stream"),
            field(failure, "scope"),
            failure["failures"],
            timestamp(&failure["next_poll_at_ms"])
        );
    }
    for finding in report["source_findings"].as_array().into_iter().flatten() {
        let repair = if finding["fixable"] == 1 {
            " (run verkstad doctor --fix)"
        } else {
            ""
        };
        let _ = write!(
            out,
            "\nWorkflow {} is on hold: {}{repair}",
            field(finding, "workflow_id"),
            field(finding, "problem")
        );
    }
    if let Some(last) = report["config_reloads"].get(0)
        && last["installed"] == 0
    {
        let _ = write!(
            out,
            "\nConfiguration reload rejected at {}. {}",
            timestamp(&last["recorded_at_ms"]),
            field(last, "detail")
        );
    }
    for issue in report["issues"].as_array().into_iter().flatten() {
        let _ = write!(
            out,
            "\n\n{}  {}  {}\n  {} · {}: {}\n  Workflow {} · Owner {}",
            field(issue, "identifier"),
            field(issue, "state"),
            field(issue, "url"),
            field(issue, "id"),
            field(issue, "source"),
            field(issue, "source_status"),
            field(issue, "workflow_id"),
            field(issue, "owner_agent_id"),
        );
        if let Some(control) = issue["control_intent"].as_str() {
            let _ = write!(out, "\n  Pending {control}");
        }
        if let Some(reason) = issue["wake_reason"].as_str() {
            let _ = write!(out, "\n  Next turn: {reason}");
        }
        if !issue["wake_at_ms"].is_null() {
            let _ = write!(out, "\n  Waits until {}", timestamp(&issue["wake_at_ms"]));
        }
        if let Some(comment) = issue["block_comment_id"].as_str() {
            let _ = write!(out, "\n  Waiting for a reply to question {comment}");
        }
        if let Some(question) = issue["block_question"].as_str() {
            let _ = write!(out, "\n  Question: {question}");
        }
        for a in issue["attempts"].as_array().into_iter().flatten() {
            let _ = write!(
                out,
                "\n  Turn {}  {} / {}  {} for {}",
                field(a, "id"),
                field(a, "agent_id"),
                field(a, "profile_id"),
                field(a, "state"),
                duration(&a["duration_ms"])
            );
        }
        for a in issue["failures"].as_array().into_iter().flatten() {
            let _ = write!(
                out,
                "\n  Failed turn {}  {} after {}",
                field(a, "id"),
                field(a, "agent_id"),
                duration(&a["duration_ms"]),
            );
        }
        for row in issue["cleanup"].as_array().into_iter().flatten() {
            let _ = write!(out, "\n  Cleanup  {row}");
        }
    }
    out
}

/// Format an overview for an interactive terminal. The complete report remains available
/// through the detail view and JSON output.
pub fn overview(
    report: &Value,
    width: usize,
    prefixes: &std::collections::HashMap<String, String>,
) -> String {
    let mut out = format!("{} active admissions", report["admitted"]);
    for incident in report["incidents"].as_array().into_iter().flatten() {
        let _ = write!(out, "\nAttention: {}", field(incident, "detail"));
    }
    for finding in report["source_findings"].as_array().into_iter().flatten() {
        let _ = write!(
            out,
            "\nWorkflow {} on hold: {}",
            field(finding, "workflow_id"),
            field(finding, "problem")
        );
    }
    for failure in report["poll_failures"].as_array().into_iter().flatten() {
        let _ = write!(
            out,
            "\nPolling {} failed {} time(s)",
            field(failure, "workflow"),
            failure["failures"]
        );
    }
    if let Some(last) = report["config_reloads"].get(0)
        && last["installed"] == 0
    {
        let _ = write!(
            out,
            "\nConfiguration reload rejected: {}",
            field(last, "detail")
        );
    }
    for issue in report["issues"].as_array().into_iter().flatten() {
        let _ = write!(
            out,
            "\n{}  {}",
            field(issue, "state"),
            field(issue, "identifier")
        );
        if width >= 100 {
            let _ = write!(
                out,
                "  {}  {}",
                field(issue, "workflow_id"),
                field(issue, "owner_agent_id")
            );
        }
        if let Some(control) = issue["control_intent"].as_str() {
            let _ = write!(out, "\n  Pending {control}");
        }
        if let Some(reason) = issue["block_question"]
            .as_str()
            .or_else(|| issue["wake_reason"].as_str())
        {
            let _ = write!(out, "\n  {reason}");
        }
        if !issue["wake_at_ms"].is_null() {
            let _ = write!(out, "\n  Waits until {}", timestamp(&issue["wake_at_ms"]));
        }
        for turn in issue["attempts"].as_array().into_iter().flatten() {
            let id = field(turn, "id");
            let short = prefixes.get(id).map(String::as_str).unwrap_or(id);
            let separator = if width < 60 { "\n  " } else { "  " };
            let _ = write!(
                out,
                "{separator}turn {short}  {}  {}",
                field(turn, "agent_id"),
                duration(&turn["duration_ms"])
            );
        }
    }
    wrap(&out, width)
}

/// Wrap at word boundaries and split words that exceed the display width.
pub fn wrap(text: &str, width: usize) -> String {
    use unicode_width::UnicodeWidthChar;
    let width = width.max(2);
    let mut result = String::new();
    for (line_index, line) in text.split('\n').enumerate() {
        if line_index > 0 {
            result.push('\n');
        }
        let mut cells = 0;
        for (index, word) in line.split(' ').enumerate() {
            let word_width = unicode_width::UnicodeWidthStr::width(word);
            if index > 0 {
                if cells > 0 && cells + 1 + word_width > width {
                    result.push('\n');
                    cells = 0;
                } else {
                    result.push(' ');
                    cells += 1;
                }
            }
            for ch in word.chars() {
                let size = UnicodeWidthChar::width(ch).unwrap_or(0);
                if cells + size > width {
                    result.push('\n');
                    cells = 0;
                }
                result.push(ch);
                cells += size;
            }
        }
    }
    result
}

pub fn terminal_width() -> Option<usize> {
    use std::io::IsTerminal;
    let stdout = std::io::stdout();
    stdout.is_terminal().then(|| {
        rustix::termios::tcgetwinsize(&stdout)
            .ok()
            .map(|size| usize::from(size.ws_col))
            .filter(|width| *width > 0)
            .unwrap_or(80)
    })
}

pub fn error_terminal_width() -> Option<usize> {
    use std::io::IsTerminal;
    let stderr = std::io::stderr();
    stderr.is_terminal().then(|| {
        rustix::termios::tcgetwinsize(&stderr)
            .ok()
            .map(|size| usize::from(size.ws_col))
            .filter(|width| *width > 0)
            .unwrap_or(80)
    })
}

#[cfg(test)]
mod rendering_tests {
    use super::*;
    use unicode_width::UnicodeWidthStr;

    #[test]
    fn overview_fits_narrow_terminals_and_keeps_unambiguous_turns() {
        let id = "abcdef12-1234-1234-1234-123456789abc";
        let report = json!({"admitted":1,"incidents":[],"source_findings":[],"poll_failures":[],"config_reloads":[],"issues":[{"state":"running","identifier":"非常に長い識別子 e\u{301} abcdefghijklmnopqrstuvwxyz","workflow_id":"workflow","owner_agent_id":"agent","attempts":[{"id":id,"agent_id":"code-agent","duration_ms":72000}]}]});
        let prefixes = [(id.to_owned(), "abcdef12".to_owned())]
            .into_iter()
            .collect();
        for width in [40, 60, 80, 120] {
            let rendered = overview(&report, width, &prefixes);
            assert!(
                rendered
                    .lines()
                    .all(|line| UnicodeWidthStr::width(line) <= width),
                "{rendered}"
            );
            assert!(rendered.contains("abcdef12"));
        }
    }
}
