mod filter;
pub(super) use filter::validate_names;
mod scan;
#[cfg(test)]
mod tests;
use filter::compile;

use super::{
    LinearSource, Page, State, client,
    state::{CommentObservation, IssueObservation},
};
use crate::{config::LoadedConfig, domain::IssueSnapshot, store::Store};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use uuid::Uuid;

const MISSING_CURSOR: &str = "Linear page omitted its next cursor";
const CLOSED_TO_INTAKE: &[&str] = &["completed", "canceled", "duplicate"];

#[derive(Deserialize)]
struct Id {
    id: Uuid,
}
#[derive(Deserialize)]
struct Team {
    id: Uuid,
    key: String,
}
#[derive(Deserialize)]
struct NamedId {
    id: Uuid,
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct IssueNode {
    id: Uuid,
    identifier: String,
    url: String,
    title: String,
    description: Option<String>,
    priority: f64,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    archived_at: Option<DateTime<Utc>>,
    trashed: Option<bool>,
    team: Team,
    state: State,
    assignee: Option<Id>,
    project: Option<NamedId>,
    labels: Page<NamedId>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommentNode {
    id: Uuid,
    issue: Option<Id>,
    parent: Option<Id>,
    body: String,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    archived_at: Option<DateTime<Utc>>,
}

impl CommentNode {
    fn observed(self) -> Option<CommentObservation> {
        Some(CommentObservation {
            id: self.id,
            issue_id: self.issue?.id,
            parent_id: self.parent.map(|p| p.id),
            body: self.body,
            created_at_ms: self.created_at.timestamp_millis(),
            updated_at_ms: self.updated_at.timestamp_millis(),
            archived: self.archived_at.is_some(),
        })
    }
}

async fn children<T: DeserializeOwned>(
    api: &client::Client,
    id: Uuid,
    mut page: Page<T>,
    doc: &str,
    size: u32,
) -> Result<Vec<T>> {
    #[derive(Deserialize)]
    struct Data<T> {
        issue: More<T>,
    }
    #[derive(Deserialize)]
    struct More<T> {
        more: Page<T>,
    }
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    loop {
        out.extend(page.nodes);
        let Some(next) = page.page_info.next(MISSING_CURSOR)? else {
            return Ok(out);
        };
        ensure!(
            seen.insert(next.clone()),
            "repeated nested issue page cursor"
        );
        let data: Data<T> = api
            .query(doc, json!({"issue":id,"after":next,"first":size}))
            .await?;
        page = data.issue.more;
    }
}

impl IssueNode {
    async fn observed(self, api: &client::Client, size: u32) -> Result<IssueObservation> {
        let id = self.id;
        ensure!(
            self.priority.fract() == 0. && (0.0..=4.0).contains(&self.priority),
            "invalid Linear priority"
        );
        let (mut label_ids, mut labels): (Vec<_>, Vec<_>) = children(
            api,
            id,
            self.labels,
            include_str!("observe/labels.graphql"),
            size,
        )
        .await?
        .into_iter()
        .map(|label| (label.id, label.name))
        .unzip();
        labels.sort();
        label_ids.sort();
        Ok(IssueObservation {
            id,
            created_at: self.created_at,
            updated_at: self.updated_at,
            project_name: self.project.as_ref().map(|project| project.name.clone()),
            label_ids,
            archived: self.archived_at.is_some() || self.trashed == Some(true),
            team_key: self.team.key,
            team_id: self.team.id,
            assignee_id: self.assignee.map(|a| a.id),
            project_id: self.project.map(|p| p.id),
            state_id: self.state.id,
            state_type: self.state.kind,
            snapshot: IssueSnapshot {
                identifier: self.identifier,
                url: self.url,
                title: self.title,
                body: self.description.unwrap_or_default(),
                status: self.state.name,
                labels,
                priority: Some(self.priority as u8),
            },
        })
    }
}

pub(super) async fn poll(
    store: &Store,
    cfg: &LoadedConfig,
    source: &LinearSource,
    now: i64,
) -> Result<()> {
    let api = &source.api;
    if api.next_allowed_ms().await.is_some_and(|ms| ms > now) {
        return Ok(());
    }
    let mut first_error = None;
    for stream in [
        scan::Stream::Intake,
        scan::Stream::Tracked,
        scan::Stream::Comments,
    ] {
        if let Err(error) = scan::run(store, cfg, source, stream, now).await {
            first_error.get_or_insert(error);
            if api.next_allowed_ms().await.is_some_and(|ms| ms > now) {
                break;
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}
