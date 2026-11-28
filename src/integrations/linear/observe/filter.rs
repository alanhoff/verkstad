use super::{IssueObservation, LinearSource};
use crate::config::{Filter, Operand, Predicate, source::linear::Field};
use crate::integrations::Finding;
use anyhow::Result;
use chrono::DateTime;
use serde::Deserialize;
use serde_json::{Value, json};
use std::cmp::Ordering;
use std::collections::BTreeSet;
use uuid::Uuid;

pub fn compile(node: &Filter<Field>) -> Value {
    match node {
        Filter::Empty {} => json!({}),
        Filter::All { all } if all.is_empty() => json!({}),
        Filter::Any { any } if any.is_empty() => json!({}),
        Filter::All { all } => json!({"and":all.iter().map(compile).collect::<Vec<_>>()}),
        Filter::Any { any } => json!({"or":any.iter().map(compile).collect::<Vec<_>>()}),
        Filter::Predicate(predicate) => {
            let (field, comparator) = match predicate {
                Predicate::Eq { field, value } => (field, json!({"eq":value})),
                Predicate::In { field, values } => (field, json!({"in":values})),
                Predicate::Gte { field, value } => (field, json!({"gte":value})),
                Predicate::Lte { field, value } => (field, json!({"lte":value})),
                Predicate::IsNull { field, value } => (field, json!({"null":value})),
            };
            match field {
                Field::TeamId => json!({"team":{"id":comparator}}),
                Field::TeamKey => json!({"team":{"key":comparator}}),
                Field::ProjectName => json!({"project":{"name":comparator}}),
                Field::ProjectId => json!({"project":{"id":comparator}}),
                Field::StatusId => json!({"state":{"id":comparator}}),
                Field::StatusName => json!({"state":{"name":comparator}}),
                Field::StatusType => json!({"state":{"type":comparator}}),
                Field::LabelName | Field::Tag => json!({"labels":{"some":{"name":comparator}}}),
                Field::LabelId => json!({"labels":{"some":{"id":comparator}}}),
                Field::AssigneeId if matches!(predicate, Predicate::IsNull { .. }) => {
                    json!({"assignee":comparator})
                }
                Field::AssigneeId => json!({"assignee":{"id":comparator}}),
                Field::Priority => json!({"priority":comparator}),
                Field::CreatedAt => json!({"createdAt":comparator}),
                Field::UpdatedAt => json!({"updatedAt":comparator}),
            }
        }
    }
}

pub(super) fn matches(node: &Filter<Field>, issue: &IssueObservation) -> bool {
    node.matches(&|predicate| match predicate {
        Predicate::Eq { field, value } => compare(*field, value, issue) == Some(Ordering::Equal),
        Predicate::In { field, values } => values
            .iter()
            .any(|value| compare(*field, value, issue) == Some(Ordering::Equal)),
        Predicate::Gte { field, value } => {
            compare(*field, value, issue).is_some_and(|ord| ord.is_ge())
        }
        Predicate::Lte { field, value } => {
            compare(*field, value, issue).is_some_and(|ord| ord.is_le())
        }
        Predicate::IsNull {
            field: Field::AssigneeId,
            value,
        } => issue.assignee_id.is_none() == *value,
        Predicate::IsNull { .. } => false,
    })
}

fn compare(field: Field, value: &Operand, issue: &IssueObservation) -> Option<Ordering> {
    let snapshot = &issue.snapshot;
    if field == Field::Priority
        && let Operand::Number(number) = value
    {
        return Some(i64::from(snapshot.priority?).cmp(number));
    }
    let Operand::Text(value) = value else {
        return None;
    };
    let uuid = |actual: Uuid| {
        Uuid::try_parse(value)
            .ok()
            .map(|expected| actual.cmp(&expected))
    };
    let text = |actual: &str| Some(actual.cmp(value));
    match field {
        Field::TeamId => uuid(issue.team_id),
        Field::TeamKey => text(&issue.team_key),
        Field::ProjectId => uuid(issue.project_id?),
        Field::ProjectName => text(issue.project_name.as_deref()?),
        Field::StatusId => uuid(issue.state_id),
        Field::StatusName => text(&snapshot.status),
        Field::StatusType => text(&issue.state_type),
        Field::LabelName | Field::Tag => snapshot.labels.contains(value).then_some(Ordering::Equal),
        Field::LabelId => issue
            .label_ids
            .contains(&Uuid::try_parse(value).ok()?)
            .then_some(Ordering::Equal),
        Field::AssigneeId => uuid(issue.assignee_id?),
        Field::CreatedAt | Field::UpdatedAt => {
            let expected = DateTime::parse_from_rfc3339(value).ok()?;
            let actual = if field == Field::CreatedAt {
                issue.created_at
            } else {
                issue.updated_at
            };
            actual.partial_cmp(&expected)
        }
        Field::Priority => None,
    }
}

#[derive(Copy, Clone, Ord, PartialOrd, Eq, PartialEq, Debug)]
enum Named {
    Label,
    Project,
    State,
}

fn team_eligible(node: &Filter<Field>, team: &str) -> bool {
    match node {
        Filter::All { all } => all.iter().all(|s| team_eligible(s, team)),
        Filter::Any { any } => any.is_empty() || any.iter().any(|s| team_eligible(s, team)),
        Filter::Predicate(Predicate::Eq {
            field: Field::TeamKey,
            value: Operand::Text(key),
        }) => key == team,
        Filter::Predicate(Predicate::In {
            field: Field::TeamKey,
            values,
        }) => values
            .iter()
            .any(|v| matches!(v,Operand::Text(s) if s==team)),
        _ => true,
    }
}

fn names(node: &Filter<Field>, team: &str, out: &mut BTreeSet<(Named, String)>) {
    if !team_eligible(node, team) {
        return;
    }
    let (field, values) = match node {
        Filter::Any { any: children } | Filter::All { all: children } => {
            for child in children {
                names(child, team, out);
            }
            return;
        }
        Filter::Predicate(Predicate::Eq { field, value }) => (field, std::slice::from_ref(value)),
        Filter::Predicate(Predicate::In { field, values }) => (field, values.as_slice()),
        _ => return,
    };
    let kind = match field {
        Field::LabelName | Field::Tag => Named::Label,
        Field::ProjectName => Named::Project,
        Field::StatusName => Named::State,
        _ => return,
    };
    for value in values {
        if let Operand::Text(name) = value {
            out.insert((kind, name.clone()));
        }
    }
}

#[derive(Deserialize)]
struct Matches {
    matches: MatchNodes,
}
#[derive(Deserialize)]
struct MatchNodes {
    nodes: Vec<super::Id>,
}

pub(in crate::integrations::linear) async fn validate_names(
    source: &LinearSource,
) -> Result<Vec<Finding>> {
    let mut findings = Vec::new();
    let (config, filter) = source.settings();
    for scope in &config.teams {
        let key = &scope.key;
        let mut candidates = BTreeSet::new();
        if let Some(filter) = filter {
            names(filter, key, &mut candidates);
        }
        for (kind, name) in candidates {
            let team = json!({"key":{"eq":key}});
            let (doc, filter) = match kind {
                Named::Label => (
                    include_str!("issueLabels-names.graphql"),
                    json!({"name":{"eq":name},"or":[{"team":team},{"team":{"null":true}}]}),
                ),
                Named::Project => (
                    include_str!("projects-names.graphql"),
                    json!({"name":{"eq":name},"accessibleTeams":{"some":team}}),
                ),
                Named::State => (
                    include_str!("workflowStates-names.graphql"),
                    json!({"name":{"eq":name},"team":team}),
                ),
            };
            let data: Matches = source.api.query(doc, json!({"filter":filter})).await?;
            if data.matches.nodes.len() > 1 {
                findings.push(Finding {
                    problem: format!("ambiguous {kind:?} name {name} in team {key}; use its ID"),
                    fixable: false,
                });
            }
        }
    }
    Ok(findings)
}
