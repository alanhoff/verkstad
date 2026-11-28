//! Stream committed events without copying issue bodies or provider payloads into service logs.
use crate::{config::Environment, store::Store};
use anyhow::{Result, ensure};
use rusqlite::{Connection, Transaction, params};
use serde_json::Value;
use std::time::Duration;
use uuid::Uuid;

/// An observation's stable key may be delivered repeatedly. Altered content needs a new key.
pub(crate) fn record_event(
    tx: &Transaction<'_>,
    issue: &str,
    key: &str,
    kind: &str,
    payload: &Value,
    now: i64,
) -> Result<i64> {
    let body = serde_json::to_string(payload)?;
    tx.execute(
        "INSERT INTO events(issue_id,dedupe_key,kind,payload_json,observed_at_ms)
        VALUES(?1,?2,?3,?4,?5) ON CONFLICT(dedupe_key) DO NOTHING",
        params![issue, key, kind, body, now],
    )?;
    let (id, matches): (i64, bool) = tx.query_row(
        "SELECT id,(issue_id=?2 AND kind=?3 AND payload_json=?4) FROM events WHERE dedupe_key=?1",
        params![key, issue, kind, body],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    ensure!(
        matches,
        "event key already identifies a different observation"
    );
    Ok(id)
}

pub(crate) fn event(
    tx: &Transaction<'_>,
    issue: &str,
    kind: &str,
    payload: Value,
    now: i64,
) -> Result<()> {
    record_event(tx, issue, &Uuid::new_v4().to_string(), kind, &payload, now).map(drop)
}

fn batch(conn: &Connection, cursor: i64) -> Result<Vec<(i64, Value)>> {
    let mut query = conn.prepare(
        "SELECT e.id, json_object(
            'event',e.kind,'event_id',e.id,'observed_at_ms',e.observed_at_ms,
            'issue_id',i.id,'identifier',i.identifier,'workflow_id',i.workflow_id,'attempt_id',a.id,'agent_id',a.agent_id,
            'elapsed_ms',max(0,e.observed_at_ms-a.created_at_ms))
         FROM events e JOIN issues i ON i.id=e.issue_id
         LEFT JOIN attempts a ON a.issue_id=i.id AND a.id=json_extract(e.payload_json,'$.attempt_id')
         WHERE e.id>? ORDER BY e.id LIMIT 128",
    )?;
    let rows = query.query_map([cursor], |r| Ok((r.get(0)?, r.get::<_, String>(1)?)))?;
    let mut events = Vec::new();
    for row in rows {
        let (id, record) = row?;
        let mut fields: serde_json::Map<String, Value> = serde_json::from_str(&record)?;
        fields.retain(|_, v| !v.is_null() && !v.as_array().is_some_and(Vec::is_empty));
        events.push((id, Value::Object(fields)));
    }
    Ok(events)
}

pub(crate) async fn event_log(store: &Store, env: &Environment) -> Result<()> {
    let mut cursor = store
        .call(|db| Ok(db.query_row("SELECT coalesce(max(id),0) FROM events", [], |r| r.get(0))?))
        .await?;
    loop {
        let rows = store.call(move |db| batch(db, cursor)).await?;
        let backlog = rows.len() == 128;
        for (id, mut event) in rows {
            env.redact_log(&mut event);
            eprintln!("{event}");
            cursor = id;
        }
        if !backlog {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}
