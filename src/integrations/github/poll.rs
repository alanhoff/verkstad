use super::{GithubSource, Label, client::PAGE_SIZE};
use crate::{
    config::{
        Filter, LoadedConfig, Operand, Predicate, WorkflowSource,
        source::github::{IssueField, PrField, PullField},
    },
    domain::IssueSnapshot,
    integrations::state,
    store::Store,
};
use anyhow::{Context, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::cmp::Ordering;

#[derive(Clone, Copy)]
enum Stream {
    Backlog,
    Updates,
    Comments,
}

impl Stream {
    fn name(self) -> &'static str {
        match self {
            Self::Backlog => "issues",
            Self::Updates => "updates",
            Self::Comments => "comments",
        }
    }
}

pub(super) async fn poll(
    source: &GithubSource,
    store: &Store,
    cfg: &LoadedConfig,
    now: i64,
) -> Result<()> {
    source
        .checkpoints
        .get_or_try_init(|| async {
            let workflow = source.workflow.id.clone();
            store
                .transaction(move |tx| {
                    tx.execute(
                        "INSERT INTO poll_checkpoints(stream,scope,workflow,completed_watermark_ms)
                 VALUES('updates','',?1,?2),('comments','',?1,?2) ON CONFLICT DO NOTHING",
                        params![workflow, now],
                    )?;
                    Ok(())
                })
                .await
        })
        .await?;
    let mut first_error = None;
    for stream in [Stream::Backlog, Stream::Updates, Stream::Comments] {
        if source.api.pace.next_allowed_ms().await.is_some() {
            break;
        }
        if let Err(error) = run(source, store, cfg, now, stream).await {
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

fn millis(seconds: u64) -> i64 {
    i64::try_from(seconds.saturating_mul(1_000)).unwrap_or(i64::MAX)
}

async fn run(
    source: &GithubSource,
    store: &Store,
    cfg: &LoadedConfig,
    now: i64,
    stream: Stream,
) -> Result<()> {
    let name = stream.name();
    let workflow = source.workflow.id.clone();
    let scope = if matches!(stream, Stream::Backlog) {
        cfg.hash.clone()
    } else {
        String::new()
    };
    let (watermark, due, failures): (Option<i64>, i64, u32) = {
        let workflow = workflow.clone();
        let scope = scope.clone();
        store
            .call(move |db| {
                Ok(db.query_row(
            "SELECT completed_watermark_ms,next_poll_at_ms,failures FROM poll_checkpoints
             WHERE stream=? AND scope=? AND workflow=?",
            params![name, scope, workflow], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).optional()?.unwrap_or((None, 0, 0)))
            })
            .await?
    };
    if due > now || (matches!(stream, Stream::Backlog) && watermark.is_some()) {
        return Ok(());
    }
    let interval = millis(source.config().poll_seconds);
    let since = watermark
        .unwrap_or(now)
        .saturating_sub(interval.min(60_000));
    let result = match stream {
        Stream::Backlog => items(source, store, cfg, now, None).await,
        Stream::Updates => items(source, store, cfg, now, Some(since)).await,
        Stream::Comments => comments(source, store, now, since).await,
    };
    let (watermark, due, failures) = match &result {
        Ok(()) => (Some(now), now.saturating_add(interval), 0),
        Err(_) => {
            let transport = &source.api.limits;
            let delay = millis(transport.backoff_initial_seconds)
                .saturating_mul(1 << failures.min(30))
                .min(millis(transport.backoff_max_seconds));
            let due = source
                .api
                .pace
                .next_allowed_ms()
                .await
                .unwrap_or(0)
                .max(now.saturating_add(delay));
            (watermark, due, failures.saturating_add(1))
        }
    };
    store.transaction(move |tx| {
        tx.execute(
            "INSERT INTO poll_checkpoints(stream,scope,workflow,completed_watermark_ms,next_poll_at_ms,failures)
             VALUES(?,?,?,?,?,?) ON CONFLICT(stream,scope,workflow) DO UPDATE SET
             completed_watermark_ms=excluded.completed_watermark_ms,next_poll_at_ms=excluded.next_poll_at_ms,failures=excluded.failures",
            params![name,scope,workflow,watermark,due,failures],
        )?;
        Ok(())
    }).await?;
    result
}

fn timestamp(ms: i64) -> Result<String> {
    Ok(DateTime::from_timestamp_millis(ms)
        .context("invalid GitHub watermark")?
        .to_rfc3339_opts(SecondsFormat::Secs, true))
}

#[derive(Deserialize)]
struct User {
    login: String,
}
#[derive(Deserialize)]
struct Milestone {
    title: String,
}
#[derive(Deserialize)]
struct Branch {
    r#ref: String,
}

#[derive(Deserialize)]
struct Item {
    number: u64,
    html_url: String,
    title: String,
    body: Option<String>,
    state: String,
    labels: Vec<Label>,
    #[serde(default)]
    assignees: Vec<User>,
    assignee: Option<User>,
    user: Option<User>,
    milestone: Option<Milestone>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    pull_request: Option<Value>,
    base: Option<Branch>,
    head: Option<Branch>,
    draft: Option<bool>,
}

impl Item {
    fn matches<F: Copy + Into<PullField>>(&self, filter: &Filter<F>) -> bool {
        filter.matches(&|predicate| {
            let field = (*predicate.field()).into();
            match predicate {
                Predicate::Eq { value, .. } => self.equals(field, value),
                Predicate::In { values, .. } => {
                    values.iter().any(|value| self.equals(field, value))
                }
                Predicate::Gte { value, .. } => {
                    self.date_order(field, value).is_some_and(Ordering::is_ge)
                }
                Predicate::Lte { value, .. } => {
                    self.date_order(field, value).is_some_and(Ordering::is_le)
                }
                Predicate::IsNull { value, .. } => {
                    let empty = match field {
                        PullField::Issue(IssueField::Assignee) => {
                            self.assignee.is_none() && self.assignees.is_empty()
                        }
                        PullField::Issue(IssueField::Milestone) => self.milestone.is_none(),
                        _ => return false,
                    };
                    empty == *value
                }
            }
        })
    }

    fn date_order(&self, field: PullField, operand: &Operand) -> Option<Ordering> {
        let Operand::Text(text) = operand else {
            return None;
        };
        let expected = DateTime::parse_from_rfc3339(text).ok()?;
        match field {
            PullField::Issue(IssueField::CreatedAt) => self.created_at.partial_cmp(&expected),
            PullField::Issue(IssueField::UpdatedAt) => self.updated_at.partial_cmp(&expected),
            _ => None,
        }
    }

    fn equals(&self, field: PullField, operand: &Operand) -> bool {
        if let Operand::Bool(value) = operand {
            return field == PullField::Pr(PrField::Draft) && self.draft == Some(*value);
        }
        let Operand::Text(value) = operand else {
            return false;
        };
        let matches_user = |user: &User| user.login.eq_ignore_ascii_case(value);
        match field {
            PullField::Issue(IssueField::Label) => self
                .labels
                .iter()
                .any(|label| label.name.eq_ignore_ascii_case(value)),
            PullField::Issue(IssueField::Author) => self.user.as_ref().is_some_and(matches_user),
            PullField::Issue(IssueField::Assignee) => {
                self.assignees.iter().any(matches_user)
                    || self.assignee.as_ref().is_some_and(matches_user)
            }
            PullField::Issue(IssueField::Milestone) => {
                self.milestone.as_ref().is_some_and(|m| &m.title == value)
            }
            PullField::Pr(PrField::Base) => self.base.as_ref().is_some_and(|b| &b.r#ref == value),
            PullField::Pr(PrField::Head) => self.head.as_ref().is_some_and(|b| &b.r#ref == value),
            _ => false,
        }
    }
}

async fn items(
    source: &GithubSource,
    store: &Store,
    cfg: &LoadedConfig,
    now: i64,
    since: Option<i64>,
) -> Result<()> {
    let mut query = Vec::new();
    let formatted;
    if let Some(since) = since {
        query.extend([("state", "all"), ("sort", "updated"), ("direction", "desc")]);
        if !source.pulls() {
            formatted = timestamp(since)?;
            query.push(("since", &formatted));
        }
    } else {
        query.push(("state", "open"));
    }
    let prefix = source.prefix();
    let settings = source.config();
    for page in 1.. {
        let items: Vec<Item> = source
            .api
            .page(&[source.items_path()], &query, page)
            .await?;
        let full = items.len() == PAGE_SIZE;
        for item in items {
            let updated_at_ms = item.updated_at.timestamp_millis();
            if source.pulls()
                && since.is_some_and(|since| updated_at_ms.saturating_add(999) < since)
            {
                return Ok(());
            }
            if !source.pulls() && item.pull_request.is_some() {
                continue;
            }
            let closed = item.state == "closed";
            let matching = if closed {
                Vec::new()
            } else {
                cfg.workflows
                    .values()
                    .filter(|workflow| match &workflow.source {
                        WorkflowSource::GithubIssues { config, filter }
                            if !source.pulls() && settings.same_remote(config) =>
                        {
                            filter.as_ref().is_none_or(|filter| item.matches(filter))
                        }
                        WorkflowSource::GithubPrs { config, filter }
                            if source.pulls() && settings.same_remote(config) =>
                        {
                            filter.as_ref().is_none_or(|filter| item.matches(filter))
                        }
                        _ => false,
                    })
                    .collect()
            };
            let labels: Vec<_> = item.labels.into_iter().map(|label| label.name).collect();
            let status = labels
                .iter()
                .find(|label| {
                    settings
                        .statuses
                        .all()
                        .iter()
                        .any(|name| name.eq_ignore_ascii_case(label))
                })
                .cloned()
                .unwrap_or_else(|| item.state.clone());
            let snapshot = IssueSnapshot {
                identifier: format!("{}#{}", settings.repository, item.number),
                url: item.html_url,
                title: item.title,
                body: item.body.unwrap_or_default(),
                status,
                labels,
                priority: None,
            };
            state::apply_issue(
                store,
                cfg,
                &source.workflow,
                state::Observation {
                    source_id: format!("{prefix}{}", item.number),
                    updated_at_ms,
                    closed,
                    snapshot,
                    details: json!({"number":item.number,"state":item.state}),
                },
                matching,
                now,
            )
            .await?;
        }
        if !full {
            break;
        }
    }
    Ok(())
}

async fn comments(source: &GithubSource, store: &Store, now: i64, since: i64) -> Result<()> {
    #[derive(Deserialize)]
    struct Comment {
        id: u64,
        issue_url: String,
        body: String,
        created_at: DateTime<Utc>,
        updated_at: DateTime<Utc>,
    }
    let prefix = source.prefix();
    let since = timestamp(since)?;
    let mut replies = Vec::new();
    for page in 1.. {
        let comments: Vec<Comment> = source
            .api
            .page(
                &["issues", "comments"],
                &[("since", &since), ("sort", "updated"), ("direction", "asc")],
                page,
            )
            .await?;
        let full = comments.len() == PAGE_SIZE;
        replies.extend(comments);
        if !full {
            break;
        }
    }
    replies.sort_by_key(|comment| (comment.created_at, comment.id));
    for comment in replies {
        let number = comment
            .issue_url
            .rsplit('/')
            .next()
            .context("missing GitHub comment issue")?
            .parse::<u64>()?;
        state::apply_comment(
            store,
            &source.workflow,
            state::Comment {
                source_id: format!("{prefix}{number}"),
                id: comment.id.to_string(),
                parent_id: None,
                body: comment.body,
                created_at_ms: comment.created_at.timestamp_millis(),
                updated_at_ms: comment.updated_at.timestamp_millis(),
                archived: false,
            },
            now,
        )
        .await?;
    }
    Ok(())
}
