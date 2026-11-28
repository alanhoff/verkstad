use super::super::{Operand, Predicate, validate};
use crate::domain::Status;
use anyhow::{Context, Result, ensure};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Linear {
    pub endpoint: String,
    pub auth: LinearAuth,
    pub poll_seconds: u64,
    pub reconciliation_seconds: u64,
    pub page_size: u32,
    pub teams: Vec<Team>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LinearAuth {
    pub kind: LinearAuthKind,
    pub env: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LinearAuthKind {
    ApiKey,
    Oauth,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Team {
    pub key: String,
    pub statuses: Statuses,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Statuses {
    pub working: String,
    pub blocked: String,
    pub scheduled: String,
    pub done: String,
}

impl Statuses {
    pub(crate) fn name(&self, status: Status) -> &str {
        match status {
            Status::Working => &self.working,
            Status::Blocked => &self.blocked,
            Status::Scheduled => &self.scheduled,
            Status::Done => &self.done,
        }
    }
}

impl Linear {
    pub(crate) fn validate(&self) -> Result<()> {
        validate::endpoint(&self.endpoint).context("endpoint")?;
        validate::env_name(&self.auth.env).context("auth.env")?;
        ensure!(
            (1..=250).contains(&self.page_size),
            "page_size must be between 1 and 250"
        );
        ensure!(
            self.poll_seconds > 0 && self.reconciliation_seconds > 0,
            "polling intervals must be positive"
        );
        ensure!(!self.teams.is_empty(), "teams requires a managed team");
        let mut keys = BTreeSet::new();
        for team in &self.teams {
            ensure!(
                !team.key.trim().is_empty() && keys.insert(&team.key),
                "teams contains an empty or duplicate team key"
            );
            let status = &team.statuses;
            let names = [
                &status.working,
                &status.blocked,
                &status.scheduled,
                &status.done,
            ];
            validate::distinct_statuses(names)?;
        }
        Ok(())
    }

    pub(crate) fn same_remote(&self, other: &Self) -> bool {
        self.endpoint == other.endpoint && self.auth.env == other.auth.env
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Field {
    TeamId,
    TeamKey,
    ProjectId,
    ProjectName,
    StatusId,
    StatusName,
    StatusType,
    LabelName,
    Tag,
    LabelId,
    AssigneeId,
    Priority,
    CreatedAt,
    UpdatedAt,
}

pub(crate) fn validate_filter(predicate: &Predicate<Field>) -> Result<()> {
    use Field::{CreatedAt, Priority, UpdatedAt};
    let (field, values): (&Field, &[Operand]) = match predicate {
        Predicate::Eq { field, value } => {
            ensure!(
                !matches!(field, CreatedAt | UpdatedAt),
                "{field:?} requires gte or lte"
            );
            (field, std::slice::from_ref(value))
        }
        Predicate::In { field, values } => {
            ensure!(
                !matches!(field, CreatedAt | UpdatedAt),
                "{field:?} requires gte or lte"
            );
            (field, values)
        }
        Predicate::Gte { field, value } | Predicate::Lte { field, value } => {
            ensure!(
                matches!(field, Priority | CreatedAt | UpdatedAt),
                "range comparison unsupported for {field:?}"
            );
            (field, std::slice::from_ref(value))
        }
        Predicate::IsNull { field, .. } => {
            ensure!(*field == Field::AssigneeId, "is_null supports assignee_id");
            return Ok(());
        }
    };
    for value in values {
        match (field, value) {
            (Priority, Operand::Number(0..=4)) => (),
            (Priority, _) => anyhow::bail!("priority requires an integer from 0 through 4"),
            (CreatedAt | UpdatedAt, Operand::Text(s)) => {
                ensure!(
                    chrono::DateTime::parse_from_rfc3339(s).is_ok(),
                    "{field:?} requires an RFC 3339 timestamp"
                );
            }
            (
                Field::TeamId
                | Field::ProjectId
                | Field::StatusId
                | Field::LabelId
                | Field::AssigneeId,
                Operand::Text(s),
            ) => {
                ensure!(
                    uuid::Uuid::parse_str(s).is_ok(),
                    "{field:?} requires a UUID"
                );
            }
            (Field::StatusType, Operand::Text(s)) => ensure!(
                matches!(
                    s.as_str(),
                    "triage"
                        | "backlog"
                        | "unstarted"
                        | "started"
                        | "completed"
                        | "canceled"
                        | "duplicate"
                ),
                "unsupported status_type"
            ),
            (_, Operand::Text(s)) if !s.trim().is_empty() => (),
            _ => anyhow::bail!("{field:?} requires a nonempty string"),
        }
    }
    Ok(())
}
