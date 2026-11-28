use super::*;
use crate::config::WorkflowSource;
use crate::integrations::state as shared;
use rusqlite::{OptionalExtension, params};
use std::collections::BTreeSet;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Stream {
    Intake,
    Tracked,
    Comments,
}
impl Stream {
    fn name(self) -> &'static str {
        match self {
            Self::Intake => "issues",
            Self::Tracked => "tracked_issues",
            Self::Comments => "comments",
        }
    }
    fn interval(self, config: &crate::config::source::linear::Linear) -> i64 {
        millis(if self == Self::Tracked {
            config.reconciliation_seconds
        } else {
            config.poll_seconds
        })
    }
}

fn millis(seconds: u64) -> i64 {
    i64::try_from(seconds)
        .unwrap_or(i64::MAX)
        .saturating_mul(1000)
}
fn utc(ms: i64) -> Result<String> {
    Ok(DateTime::from_timestamp_millis(ms)
        .context("scan time outside UTC range")?
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

#[derive(Deserialize, Serialize)]
struct Batch {
    filter: Value,
    ids: Vec<Uuid>,
}
#[derive(Deserialize, Serialize)]
struct Window {
    end: i64,
    full: bool,
    batches: Vec<Batch>,
    current: usize,
}
struct Checkpoint {
    watermark: Option<i64>,
    cursor: Option<String>,
    window: Option<Window>,
    last_full: Option<i64>,
    due: i64,
    failures: u32,
}

async fn checkpoint(
    store: &Store,
    stream: Stream,
    scope: &str,
    workflow: &str,
) -> Result<Checkpoint> {
    let scope = scope.to_owned();
    let workflow = workflow.to_owned();
    store.call(move |db| {
        let row=db.query_row("SELECT completed_watermark_ms,cursor,scan_json,last_full_reconciliation_ms,next_poll_at_ms,failures
            FROM poll_checkpoints WHERE stream=? AND scope=? AND workflow=?",params![stream.name(),scope,workflow],|r|Ok((r.get(0)?,r.get(1)?,r.get::<_,Option<String>>(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
        let (watermark,cursor,window,last_full,due,failures)=row.unwrap_or((None,None,None,None,0,0));
        Ok(Checkpoint{watermark,cursor,window:window.map(|s|serde_json::from_str(&s)).transpose()?,last_full,due,failures})
    }).await
}

async fn start(
    store: &Store,
    source: &LinearSource,
    stream: Stream,
    now: i64,
    checkpoint: &Checkpoint,
) -> Result<Window> {
    let (config, filter) = source.settings();
    let full = checkpoint
        .last_full
        .is_none_or(|last| now >= last.saturating_add(millis(config.reconciliation_seconds)));
    let overlap = millis(config.poll_seconds).min(60_000);
    let mut changed = json!({"lte":utc(now)?});
    if let Some(watermark) = checkpoint.watermark
        && !(stream == Stream::Comments && full)
    {
        changed["gte"] = json!(utc(watermark.saturating_sub(overlap))?);
    }
    let mut batches = vec![];
    if stream == Stream::Intake {
        let teams: Vec<_> = config.teams.iter().map(|team| &team.key).collect();
        let mut conditions = vec![
            json!({"team":{"key":{"in":teams}}}),
            json!({"archivedAt":{"null":true}}),
            json!({"state":{"type":{"nin":CLOSED_TO_INTAKE}}}),
            json!({"updatedAt":changed}),
        ];
        if let Some(filter) = filter.map(compile)
            && filter.as_object().is_some_and(|value| !value.is_empty())
        {
            conditions.push(filter);
        }
        batches.push(Batch {
            filter: json!({"and":conditions}),
            ids: vec![],
        });
    } else {
        // A done issue stays tracked so that reopening it on Linear wakes it. Its comments wake nothing.
        let query = if stream == Stream::Comments {
            "SELECT s.source_id FROM issue_sources s JOIN issues i ON i.id=s.issue_id
             WHERE s.source='linear' AND i.workflow_id=? AND i.state NOT IN ('done','cancelled') ORDER BY s.source_id"
        } else {
            "SELECT s.source_id FROM issue_sources s JOIN issues i ON i.id=s.issue_id
             WHERE s.source='linear' AND i.workflow_id=? AND i.state!='cancelled' ORDER BY s.source_id"
        };
        let workflow = source.workflow.id.clone();
        let ids: Vec<Uuid> = store
            .call(move |db| {
                let mut q = db.prepare(query)?;
                let rows = q
                    .query_map([workflow], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows.into_iter()
                    .map(|id| Ok(Uuid::parse_str(&id)?))
                    .collect()
            })
            .await?;
        for chunk in ids.chunks(50) {
            let ids = json!({"id":{"in":chunk}});
            let filter = if stream == Stream::Comments {
                json!({"issue":ids,"updatedAt":changed})
            } else {
                ids
            };
            batches.push(Batch {
                filter,
                ids: chunk.to_vec(),
            });
        }
    }
    Ok(Window {
        end: now,
        full,
        batches,
        current: 0,
    })
}

async fn save(
    store: &Store,
    stream: Stream,
    scope: &str,
    workflow: &str,
    window: &Window,
    cursor: Option<&str>,
) -> Result<()> {
    let scope = scope.to_owned();
    let workflow = workflow.to_owned();
    let data = serde_json::to_string(window)?;
    let end = window.end;
    let cursor = cursor.map(str::to_owned);
    store.transaction(move|tx|{
        tx.execute("INSERT INTO poll_checkpoints(stream,scope,workflow,window_end_ms,scan_json,cursor) VALUES(?,?,?,?,?,?)
            ON CONFLICT(stream,scope,workflow) DO UPDATE SET window_end_ms=excluded.window_end_ms,scan_json=excluded.scan_json,cursor=excluded.cursor",
            params![stream.name(),scope,workflow,end,data,cursor])?;
        Ok(())
    }).await
}

async fn complete(
    store: &Store,
    stream: Stream,
    scope: &str,
    source: &LinearSource,
    window: &Window,
    now: i64,
) -> Result<()> {
    let scope = scope.to_owned();
    let workflow = source.workflow.id.clone();
    let end = window.end;
    let full = window.full;
    let due = now.saturating_add(stream.interval(source.settings().0));
    store.transaction(move|tx|{
        tx.execute("UPDATE poll_checkpoints SET completed_watermark_ms=?,cursor=NULL,scan_json=NULL,window_end_ms=NULL,
            next_poll_at_ms=?,failures=0,last_full_reconciliation_ms=CASE WHEN ? THEN ? ELSE last_full_reconciliation_ms END WHERE stream=? AND scope=? AND workflow=?",
            params![end,due,full,now,stream.name(),scope,workflow])?;
        Ok(())
    }).await
}

async fn scan(
    store: &Store,
    cfg: &LoadedConfig,
    source: &LinearSource,
    stream: Stream,
    now: i64,
    mut cp: Checkpoint,
) -> Result<()> {
    let api = &source.api;
    let workflow = &source.workflow;
    let (config, _) = source.settings();
    let mut window = match cp.window.take() {
        Some(window) => window,
        None => {
            let window = start(store, source, stream, now, &cp).await?;
            save(store, stream, &cfg.hash, &workflow.id, &window, None).await?;
            window
        }
    };
    let page_size = config.page_size;
    let mut after = cp.cursor;
    let mut cursors = BTreeSet::new();
    while let Some(batch) = window.batches.get(window.current) {
        let variables = json!({"after":after,"first":page_size,"filter":batch.filter});
        let info = if stream == Stream::Comments {
            #[derive(Deserialize)]
            struct Data {
                comments: Page<CommentNode>,
            }
            let data: Data = api
                .query(include_str!("comments.graphql"), variables)
                .await?;
            for node in data.comments.nodes {
                if let Some(observation) = node.observed() {
                    ensure!(
                        batch.ids.contains(&observation.issue_id),
                        "Linear returned a comment outside its requested issue set"
                    );
                    shared::apply_comment(store, workflow, observation.into(), now).await?;
                }
            }
            data.comments.page_info
        } else {
            #[derive(Deserialize)]
            struct Data {
                issues: Page<IssueNode>,
            }
            let mut variables = variables;
            // Bound the nested label/relation fanout independently of the top-level page-size limit.
            variables["first"] = json!(page_size.min(20));
            variables["archived"] = json!(stream == Stream::Tracked);
            let data: Data = api.query(include_str!("issues.graphql"), variables).await?;
            for node in data.issues.nodes {
                if stream == Stream::Tracked {
                    ensure!(
                        batch.ids.contains(&node.id),
                        "Linear returned an unexpected tracked issue"
                    );
                } else if node.archived_at.is_some()
                    || node.trashed == Some(true)
                    || CLOSED_TO_INTAKE.contains(&node.state.kind.as_str())
                {
                    continue;
                }
                let observed = match node.observed(api, page_size).await {
                    Ok(observed) => observed,
                    Err(error)
                        if error
                            .downcast_ref::<client::Error>()
                            .is_some_and(|e| e.not_found()) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                let matching = cfg
                    .workflows
                    .values()
                    .filter(|sibling| {
                        if stream != Stream::Intake {
                            return false;
                        }
                        let WorkflowSource::Linear {
                            config: sibling,
                            filter,
                        } = &sibling.source
                        else {
                            return false;
                        };
                        config.same_remote(sibling)
                            && sibling
                                .teams
                                .iter()
                                .any(|team| team.key == observed.team_key)
                            && filter
                                .as_ref()
                                .is_none_or(|node| filter::matches(node, &observed))
                    })
                    .collect();
                shared::apply_issue(store, cfg, workflow, observed.try_into()?, matching, now)
                    .await?;
            }
            data.issues.page_info
        };
        match info.next(MISSING_CURSOR)? {
            Some(next) => {
                ensure!(
                    after.as_deref() != Some(next.as_str()) && cursors.insert(next.clone()),
                    "repeated Linear page cursor"
                );
                after = Some(next);
            }
            None => {
                window.current += 1;
                cursors.clear();
                after = None;
            }
        }
        save(
            store,
            stream,
            &cfg.hash,
            &workflow.id,
            &window,
            after.as_deref(),
        )
        .await?;
    }
    complete(store, stream, &cfg.hash, source, &window, now).await
}

pub(super) async fn run(
    store: &Store,
    cfg: &LoadedConfig,
    source: &LinearSource,
    stream: Stream,
    now: i64,
) -> Result<()> {
    let workflow = &source.workflow.id;
    let cp = checkpoint(store, stream, &cfg.hash, workflow).await?;
    if now < cp.due {
        return Ok(());
    }
    let fails = cp.failures;
    let answer = scan(store, cfg, source, stream, now, cp).await;
    if let Err(error) = &answer {
        let api_error = error.downcast_ref::<client::Error>();
        let backoff = millis(cfg.main.transport.backoff_initial_seconds)
            .saturating_mul(1_i64 << fails.min(30))
            .min(millis(cfg.main.transport.backoff_max_seconds));
        let due = api_error
            .and_then(|e| e.retry_at_ms)
            .unwrap_or(0)
            .max(now.saturating_add(backoff));
        let reset_cursor = error.to_string().to_ascii_lowercase().contains("cursor");
        let scope = cfg.hash.clone();
        let workflow = workflow.clone();
        store.transaction(move|tx|{
            // Resume after transport backoff. If the server rejected a cursor, replay its fixed batch.
            tx.execute("INSERT INTO poll_checkpoints(stream,scope,workflow,next_poll_at_ms,failures) VALUES(?1,?2,?3,?4,1)
                ON CONFLICT(stream,scope,workflow) DO UPDATE SET cursor=CASE WHEN ?5 THEN NULL ELSE cursor END,
                next_poll_at_ms=excluded.next_poll_at_ms,failures=failures+1",
                params![stream.name(),scope,workflow,due,reset_cursor])?;
            Ok(())
        }).await?;
    }
    answer
}
