use super::super::{Operand, Predicate, validate};
use crate::domain::Status;
use anyhow::{Context, Result, ensure};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Github {
    #[serde(default = "default_endpoint")]
    pub endpoint: String,
    pub repository: String,
    pub token_env: String,
    pub poll_seconds: u64,
    #[serde(default = "default_needle")]
    pub reply_needle: String,
    pub statuses: Labels,
}

fn default_endpoint() -> String {
    "https://api.github.com".into()
}

fn default_needle() -> String {
    "ANSWER:".into()
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Labels {
    pub working: String,
    pub blocked: String,
    pub scheduled: String,
}

impl Labels {
    pub(crate) fn all(&self) -> [&str; 3] {
        [&self.working, &self.blocked, &self.scheduled]
    }

    pub(crate) fn name(&self, status: Status) -> Option<&str> {
        match status {
            Status::Working => Some(&self.working),
            Status::Blocked => Some(&self.blocked),
            Status::Scheduled => Some(&self.scheduled),
            Status::Done => None,
        }
    }
}

impl Github {
    pub(crate) fn validate(&self) -> Result<()> {
        validate::endpoint(&self.endpoint).context("GitHub endpoint")?;
        validate::repository(&self.repository)?;
        validate::env_name(&self.token_env).context("GitHub token_env")?;
        ensure!(
            self.poll_seconds > 0,
            "GitHub poll_seconds must be positive"
        );
        ensure!(
            !self.reply_needle.trim().is_empty(),
            "GitHub reply_needle is blank"
        );
        let labels = self.statuses.all().map(str::to_ascii_lowercase);
        validate::distinct_statuses(labels.each_ref())?;
        Ok(())
    }

    pub(crate) fn same_remote(&self, other: &Self) -> bool {
        self.endpoint.trim_end_matches('/') == other.endpoint.trim_end_matches('/')
            && self.repository.eq_ignore_ascii_case(&other.repository)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IssueField {
    Label,
    Assignee,
    Author,
    Milestone,
    CreatedAt,
    UpdatedAt,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PrField {
    Base,
    Head,
    Draft,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(untagged)]
pub enum PullField {
    Issue(IssueField),
    Pr(PrField),
}

impl From<IssueField> for PullField {
    fn from(field: IssueField) -> Self {
        Self::Issue(field)
    }
}

pub(crate) fn validate_filter<F: Copy + Into<PullField>>(predicate: &Predicate<F>) -> Result<()> {
    let field = (*predicate.field()).into();
    let date = matches!(
        field,
        PullField::Issue(IssueField::CreatedAt | IssueField::UpdatedAt)
    );
    let values = match predicate {
        Predicate::Eq { value, .. } => std::slice::from_ref(value),
        Predicate::In { values, .. } => values.as_slice(),
        Predicate::Gte { value, .. } | Predicate::Lte { value, .. } => {
            ensure!(
                date,
                "GitHub range filters require created_at or updated_at"
            );
            ensure!(
                matches!(value, Operand::Text(text) if chrono::DateTime::parse_from_rfc3339(text).is_ok()),
                "GitHub date filters require an RFC 3339 timestamp"
            );
            return Ok(());
        }
        Predicate::IsNull { .. } => {
            ensure!(
                matches!(
                    field,
                    PullField::Issue(IssueField::Assignee | IssueField::Milestone)
                ),
                "GitHub is_null supports assignee and milestone"
            );
            return Ok(());
        }
    };
    ensure!(!date, "GitHub date filters require gte or lte");
    if field == PullField::Pr(PrField::Draft) {
        ensure!(
            values.iter().all(|value| matches!(value, Operand::Bool(_))),
            "GitHub draft requires a boolean"
        );
    } else {
        ensure!(
            values
                .iter()
                .all(|value| matches!(value, Operand::Text(text) if !text.trim().is_empty())),
            "GitHub filter requires nonempty strings"
        );
    }
    Ok(())
}
