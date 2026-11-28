pub mod client;
mod observe;
mod state;

use super::{Finding, Mapped, Question, Source};
use crate::config::source::linear::{Field, Linear, LinearAuthKind};
use crate::config::{
    Environment, Filter, InitTeam, LoadedConfig, Transport, Workflow, WorkflowSource,
};
use crate::{domain::Status, store::Store};
use anyhow::{Context, Result, ensure};
use client::Client;
use futures_util::future::BoxFuture;
use serde::Deserialize;
use serde_json::json;
use std::collections::BTreeSet;
use uuid::Uuid;

pub(super) struct LinearSource {
    pub workflow: Workflow,
    pub api: Client,
}

impl LinearSource {
    fn settings(&self) -> (&Linear, Option<&Filter<Field>>) {
        let WorkflowSource::Linear { config, filter } = &self.workflow.source else {
            unreachable!("not a Linear workflow")
        };
        (config, filter.as_ref())
    }

    async fn status_ids(&self, key: &str, name: &str) -> Result<Vec<StateId>> {
        #[derive(Deserialize)]
        struct Data {
            matches: StateIds,
        }
        let data: Data = self
            .api
            .query(
                include_str!("observe/workflowStates-names.graphql"),
                json!({"filter":{"name":{"eq":name},"team":{"key":{"eq":key}}}}),
            )
            .await?;
        Ok(data.matches.nodes)
    }

    async fn check_teams(&self, repair: bool) -> Result<(Vec<Finding>, Vec<String>)> {
        let mut findings = Vec::new();
        let mut repairs = Vec::new();
        for team in &self.settings().0.teams {
            #[derive(Deserialize)]
            struct Data {
                teams: StateIds,
            }
            let data: Data = self
                .api
                .query(include_str!("find-team.graphql"), json!({"key":team.key}))
                .await?;
            let [remote] = data.teams.nodes.as_slice() else {
                findings.push(Finding {
                    problem: format!("Linear requires one accessible team with key {}", team.key),
                    fixable: false,
                });
                continue;
            };
            for status in [
                Status::Working,
                Status::Blocked,
                Status::Scheduled,
                Status::Done,
            ] {
                let name = team.statuses.name(status);
                let ids = self.status_ids(&team.key, name).await?;
                match ids.as_slice() {
                    [] if repair => {
                        let kind = if status == Status::Done {
                            "completed"
                        } else {
                            "started"
                        };
                        self.api.mutate::<serde_json::Value>(
                            include_str!("workflow-state-create.graphql"),
                            json!({"teamId":remote.id,"name":name,"type":kind,"color":"#5e6ad2"}),
                            "workflowStateCreate",
                        ).await?;
                        repairs.push(format!("created Linear status {name} in team {}", team.key));
                    }
                    [] => findings.push(Finding {
                        problem: format!("Linear team {} is missing status {name}", team.key),
                        fixable: true,
                    }),
                    [_] => (),
                    _ => findings.push(Finding {
                        problem: format!(
                            "Linear team {} has more than one status named {name}",
                            team.key
                        ),
                        fixable: false,
                    }),
                }
            }
        }
        Ok((findings, repairs))
    }
}

#[derive(Deserialize)]
struct StateIds {
    nodes: Vec<StateId>,
}
#[derive(Deserialize)]
struct StateId {
    id: Uuid,
}

impl Source for LinearSource {
    fn check(&self) -> BoxFuture<'_, Result<Vec<Finding>>> {
        Box::pin(async move {
            let (mut findings, _) = match self.check_teams(false).await {
                Ok(result) => result,
                Err(error)
                    if error.downcast_ref::<client::Error>().is_some_and(|e| {
                        matches!(e.status, Some(401 | 403))
                            || e.codes.iter().any(|code| {
                                matches!(code.as_str(), "AUTHENTICATION_ERROR" | "FORBIDDEN")
                            })
                    }) =>
                {
                    return Ok(vec![Finding {
                        problem: format!("Linear rejected the credential: {error}"),
                        fixable: false,
                    }]);
                }
                Err(error) => return Err(error),
            };
            findings.extend(observe::validate_names(self).await?);
            Ok(findings)
        })
    }

    fn fix(&self) -> BoxFuture<'_, Result<Vec<String>>> {
        Box::pin(async move { Ok(self.check_teams(true).await?.1) })
    }

    fn poll<'a>(
        &'a self,
        store: &'a Store,
        cfg: &'a LoadedConfig,
        now: i64,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(observe::poll(store, cfg, self, now))
    }

    fn set_status<'a>(&'a self, issue: &'a Mapped, status: Status) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (config, _) = self.settings();
            let key = issue.observation["team_key"]
                .as_str()
                .context("issue has no observed Linear team")?;
            let team = config
                .teams
                .iter()
                .find(|team| team.key == key)
                .with_context(|| format!("no statuses configured for Linear team {key}"))?;
            let name = team.statuses.name(status);
            let ids = self.status_ids(key, name).await?;
            let [state] = ids.as_slice() else {
                anyhow::bail!(
                    "Linear team {key} requires one status named {name}; run verkstad doctor --fix"
                );
            };
            self.api
                .mutate::<serde_json::Value>(
                    include_str!("issue-update.graphql"),
                    json!({"id":issue.source_id,"stateId":state.id}),
                    "issueUpdate",
                )
                .await?;
            Ok(())
        })
    }

    fn ask<'a>(&'a self, issue: &'a Mapped, question: &'a str) -> BoxFuture<'a, Result<Question>> {
        Box::pin(async move {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Data {
                comment_create: Created,
            }
            #[derive(Deserialize)]
            struct Created {
                comment: Posted,
            }
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Posted {
                id: Uuid,
                created_at: chrono::DateTime<chrono::Utc>,
            }
            let data: Data = self.api.mutate(
                include_str!("comment-create.graphql"),
                json!({"issueId":issue.source_id,"body":format!("{question}\n\nTo answer, reply to this comment.")}),
                "commentCreate",
            ).await?;
            let comment = data.comment_create.comment;
            Ok(Question {
                comment_id: comment.id.to_string(),
                posted_at_ms: comment.created_at.timestamp_millis(),
                needle: None,
            })
        })
    }
}

#[derive(Deserialize)]
struct State {
    id: Uuid,
    name: String,
    #[serde(rename = "type")]
    kind: String,
}

fn mapped_name(states: &[State], preferred: &str, kind: &str) -> Result<Option<String>> {
    let candidates: Vec<_> = states.iter().filter(|s| s.kind == kind).collect();
    let matches: Vec<_> = candidates
        .iter()
        .filter(|s| s.name.eq_ignore_ascii_case(preferred))
        .collect();
    ensure!(
        matches.len() <= 1,
        "ambiguous Linear workflow state {preferred}"
    );
    if let Some(s) = matches.first() {
        return Ok(Some(s.name.clone()));
    }
    ensure!(
        candidates.len() <= 1,
        "team has multiple {kind} workflow states, configure the state mapping explicitly"
    );
    Ok(candidates.first().map(|state| state.name.clone()))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page<T> {
    nodes: Vec<T>,
    page_info: PageInfo,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PageInfo {
    has_next_page: bool,
    end_cursor: Option<String>,
}

impl PageInfo {
    fn next(self, missing: &'static str) -> Result<Option<String>> {
        if !self.has_next_page {
            return Ok(None);
        }
        Ok(Some(
            self.end_cursor.filter(|c| !c.is_empty()).context(missing)?,
        ))
    }
}

/// Discover workflow names when init has been given an explicit validation team.
pub async fn discover_init_team(env: &Environment) -> Result<Option<InitTeam>> {
    let Some((id, key)) = env.get("LINEAR_TEAM_ID").zip(env.get("LINEAR_API_KEY")) else {
        return Ok(None);
    };
    let limits = Transport {
        connect_timeout_seconds: 15,
        request_timeout_seconds: 60,
        backoff_initial_seconds: 2,
        backoff_max_seconds: 300,
    };
    let api = Client::connect(
        "https://api.linear.app/graphql",
        LinearAuthKind::ApiKey,
        key,
        &limits,
    )?;
    #[derive(Deserialize)]
    struct Team {
        key: String,
        states: Page<State>,
    }
    #[derive(Deserialize)]
    struct Data {
        team: Team,
    }
    let mut states = vec![];
    let mut seen = BTreeSet::new();
    let mut cursor = None;
    let key = loop {
        let data: Data = api
            .query(
                include_str!("init-team.graphql"),
                json!({"id":id,"after":cursor}),
            )
            .await?;
        states.extend(data.team.states.nodes);
        let Some(next) = data
            .team
            .states
            .page_info
            .next("Linear page missing next cursor")?
        else {
            break data.team.key;
        };
        ensure!(
            seen.insert(next.clone()),
            "Linear repeated a pagination cursor"
        );
        cursor = Some(next);
    };
    let waiting = |name: &str| -> Result<Option<String>> {
        let candidates: Vec<_> = states
            .iter()
            .filter(|state| {
                state.name.eq_ignore_ascii_case(name)
                    && matches!(state.kind.as_str(), "unstarted" | "started")
            })
            .collect();
        ensure!(
            candidates.len() <= 1,
            "ambiguous Linear workflow state {name}"
        );
        Ok(candidates.first().map(|state| state.name.clone()))
    };
    Ok(Some(InitTeam {
        key,
        working: mapped_name(&states, "In Progress", "started")?,
        done: mapped_name(&states, "Done", "completed")?,
        blocked: waiting("Blocked")?,
        scheduled: waiting("Scheduled")?,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn graphql_page_requires_a_cursor_only_when_more_rows_exist() -> Result<()> {
        let page = |has_next_page, end_cursor: Option<&str>| {
            serde_json::from_value::<Page<State>>(json!({"nodes":[],"pageInfo":{
                "hasNextPage":has_next_page,"endCursor":end_cursor,
            }}))
        };
        assert_eq!(
            page(false, Some("unused"))?.page_info.next("missing")?,
            None
        );
        assert_eq!(
            page(true, Some("next"))?
                .page_info
                .next("missing")?
                .as_deref(),
            Some("next")
        );
        for cursor in [None, Some("")] {
            assert_eq!(
                page(true, cursor)?
                    .page_info
                    .next("missing")
                    .unwrap_err()
                    .to_string(),
                "missing"
            );
        }
        Ok(())
    }

    #[test]
    fn initial_workflow_selection_requires_an_unambiguous_name() {
        let state = |name: &str| State {
            id: uuid::Uuid::new_v4(),
            name: name.into(),
            kind: "started".into(),
        };
        let states = [state("Review"), state("Building")];
        assert!(mapped_name(&states, "In Progress", "started").is_err());
        assert_eq!(
            mapped_name(&states, "Building", "started")
                .unwrap()
                .as_deref(),
            Some("Building")
        );
        assert!(
            mapped_name(
                &[state("Building"), state("BUILDING")],
                "Building",
                "started"
            )
            .is_err()
        );
    }
}
