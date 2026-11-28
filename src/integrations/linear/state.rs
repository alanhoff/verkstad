use crate::domain::IssueSnapshot;
use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

#[derive(Serialize)]
pub(super) struct IssueObservation {
    pub id: Uuid,
    pub snapshot: IssueSnapshot,
    pub team_id: Uuid,
    pub team_key: String,
    pub assignee_id: Option<Uuid>,
    pub project_id: Option<Uuid>,
    pub state_id: Uuid,
    pub state_type: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub project_name: Option<String>,
    pub label_ids: Vec<Uuid>,
    pub archived: bool,
}

#[cfg_attr(test, derive(Clone))]
pub(super) struct CommentObservation {
    pub id: Uuid,
    pub issue_id: Uuid,
    pub parent_id: Option<Uuid>,
    pub body: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub archived: bool,
}

impl From<CommentObservation> for super::super::state::Comment {
    fn from(value: CommentObservation) -> Self {
        Self {
            source_id: value.issue_id.to_string(),
            id: value.id.to_string(),
            parent_id: value.parent_id.map(|id| id.to_string()),
            body: value.body,
            created_at_ms: value.created_at_ms,
            updated_at_ms: value.updated_at_ms,
            archived: value.archived,
        }
    }
}

impl TryFrom<IssueObservation> for super::super::state::Observation {
    type Error = serde_json::Error;

    fn try_from(value: IssueObservation) -> Result<Self, Self::Error> {
        Ok(Self {
            updated_at_ms: value.updated_at.timestamp_millis(),
            source_id: value.id.to_string(),
            closed: value.archived
                || matches!(
                    value.state_type.as_str(),
                    "completed" | "canceled" | "duplicate"
                ),
            details: serde_json::to_value(&value)?,
            snapshot: value.snapshot,
        })
    }
}
