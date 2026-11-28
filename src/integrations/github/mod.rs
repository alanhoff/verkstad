mod client;
mod poll;

use super::{Finding, Mapped, Question, Source};
use crate::{
    config::{
        Environment, LoadedConfig, Transport, Workflow, WorkflowSource, source::github::Github,
    },
    domain::Status,
    store::Store,
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use client::{PAGE_SIZE, Rest};
use futures_util::future::BoxFuture;
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};

pub(super) struct GithubSource {
    workflow: Workflow,
    api: Rest,
    checkpoints: tokio::sync::OnceCell<()>,
}

#[derive(Deserialize)]
struct Label {
    name: String,
}

impl GithubSource {
    pub fn new(
        workflow: Workflow,
        config: &Github,
        env: &Environment,
        limits: &Transport,
    ) -> Result<Self> {
        Ok(Self {
            workflow,
            api: Rest::new(config, env, limits)?,
            checkpoints: tokio::sync::OnceCell::new(),
        })
    }

    fn config(&self) -> &Github {
        match &self.workflow.source {
            WorkflowSource::GithubIssues { config, .. }
            | WorkflowSource::GithubPrs { config, .. } => config,
            _ => unreachable!("not a GitHub workflow"),
        }
    }

    fn pulls(&self) -> bool {
        matches!(self.workflow.source, WorkflowSource::GithubPrs { .. })
    }

    fn items_path(&self) -> &'static str {
        if self.pulls() { "pulls" } else { "issues" }
    }

    fn prefix(&self) -> String {
        format!("{}#", self.config().repository.to_ascii_lowercase())
    }

    fn issue_number<'a>(&self, issue: &'a Mapped) -> Result<&'a str> {
        let number = issue
            .source_id
            .strip_prefix(&self.prefix())
            .context("issue is not in the active GitHub repository")?;
        ensure!(
            number.parse::<u64>().is_ok_and(|n| n > 0),
            "invalid mapped GitHub issue number"
        );
        Ok(number)
    }

    async fn access_findings(&self) -> Result<Vec<Finding>> {
        let config = self.config();
        let answer = self.api.request(Method::GET, &[], &[], None).await;
        let response = match answer {
            Ok(response) => response,
            Err(error)
                if matches!(
                    client::status(&error),
                    Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND)
                ) && self.api.pace.next_allowed_ms().await.is_none() =>
            {
                return Ok(vec![Finding {
                    problem: format!(
                        "GitHub repository {} is unreachable with {}: {error:#}",
                        config.repository, config.token_env
                    ),
                    fixable: false,
                }]);
            }
            Err(error) => return Err(error),
        };
        let scopes = response
            .headers()
            .get("x-oauth-scopes")
            .and_then(|scope| scope.to_str().ok())
            .map(str::to_owned);
        let repo: Value = response.json().await?;
        let mut findings = Vec::new();
        let role = ["triage", "push", "maintain", "admin"]
            .iter()
            .any(|name| repo["permissions"][name] == true);
        let write_scope = scopes.is_none_or(|scopes| {
            scopes.split(',').map(str::trim).any(|scope| {
                scope == "repo" || (scope == "public_repo" && repo["private"] == false)
            })
        });
        if !role || !write_scope {
            findings.push(Finding {
                problem: format!(
                    "{} needs permission to label and comment in GitHub repository {}",
                    config.token_env, config.repository
                ),
                fixable: false,
            });
        }
        if !self.pulls() && repo["has_issues"] != true {
            findings.push(Finding {
                problem: format!("GitHub Issues is disabled in {}", config.repository),
                fixable: false,
            });
        }
        Ok(findings)
    }

    async fn missing_labels(&self) -> Result<Vec<&str>> {
        let mut missing = self.config().statuses.all().to_vec();
        for page in 1.. {
            let labels: Vec<Label> = self.api.page(&["labels"], &[], page).await?;
            missing.retain(|name| {
                !labels
                    .iter()
                    .any(|label| label.name.eq_ignore_ascii_case(name))
            });
            if labels.len() < PAGE_SIZE || missing.is_empty() {
                break;
            }
        }
        Ok(missing)
    }
}

impl Source for GithubSource {
    fn check(&self) -> BoxFuture<'_, Result<Vec<Finding>>> {
        Box::pin(async move {
            let mut findings = self.access_findings().await?;
            if findings.is_empty() {
                findings.extend(
                    self.missing_labels()
                        .await?
                        .into_iter()
                        .map(|label| Finding {
                            problem: format!(
                                "GitHub repository {} is missing status label {label}",
                                self.config().repository
                            ),
                            fixable: true,
                        }),
                );
            }
            Ok(findings)
        })
    }

    fn fix(&self) -> BoxFuture<'_, Result<Vec<String>>> {
        Box::pin(async move {
            if !self.access_findings().await?.is_empty() {
                return Ok(Vec::new());
            }
            let mut repairs = Vec::new();
            for label in self.missing_labels().await? {
                self.api
                    .request(
                        Method::POST,
                        &["labels"],
                        &[],
                        Some(json!({"name":label,"color":"5e6ad2"})),
                    )
                    .await?;
                repairs.push(format!(
                    "created GitHub label {label} in {}",
                    self.config().repository
                ));
            }
            Ok(repairs)
        })
    }

    fn poll<'a>(
        &'a self,
        store: &'a Store,
        cfg: &'a LoadedConfig,
        now: i64,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(poll::poll(self, store, cfg, now))
    }

    fn set_status<'a>(&'a self, issue: &'a Mapped, status: Status) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let number = self.issue_number(issue)?;
            #[derive(Deserialize)]
            struct Current {
                state: String,
                labels: Vec<Label>,
            }
            let current: Current = self.api.get(&[self.items_path(), number]).await?;
            let requested = self.config().statuses.name(status);
            if let Some(label) = requested {
                if let Err(error) = self.api.get::<Label>(&["labels", label]).await {
                    if client::status(&error) == Some(StatusCode::NOT_FOUND) {
                        anyhow::bail!(
                            "GitHub status label {label} is missing; run verkstad doctor --fix"
                        );
                    }
                    return Err(error);
                }
                if !self.pulls() && current.state == "closed" {
                    self.api
                        .request(
                            Method::PATCH,
                            &["issues", number],
                            &[],
                            Some(json!({"state":"open"})),
                        )
                        .await?;
                }
            } else if self.pulls() {
                ensure!(
                    current.state == "closed",
                    "merge or close the pull request first"
                );
            } else {
                self.api
                    .request(
                        Method::PATCH,
                        &["issues", number],
                        &[],
                        Some(json!({"state":"closed","state_reason":"completed"})),
                    )
                    .await?;
            }
            let labels = current.labels.iter().map(|label| label.name.as_str());
            for label in labels.filter(|label| {
                !requested.is_some_and(|name| name.eq_ignore_ascii_case(label))
                    && self
                        .config()
                        .statuses
                        .all()
                        .iter()
                        .any(|name| name.eq_ignore_ascii_case(label))
            }) {
                match self
                    .api
                    .request(
                        Method::DELETE,
                        &["issues", number, "labels", label],
                        &[],
                        None,
                    )
                    .await
                {
                    Err(error) if client::status(&error) == Some(StatusCode::NOT_FOUND) => (),
                    result => {
                        result?;
                    }
                }
            }
            if let Some(label) = requested
                && !current
                    .labels
                    .iter()
                    .any(|existing| existing.name.eq_ignore_ascii_case(label))
            {
                let applied: Vec<Label> = self
                    .api
                    .request(
                        Method::POST,
                        &["issues", number, "labels"],
                        &[],
                        Some(json!({"labels":[label]})),
                    )
                    .await?
                    .json()
                    .await?;
                ensure!(
                    applied
                        .iter()
                        .any(|name| name.name.eq_ignore_ascii_case(label)),
                    "GitHub did not apply status label {label}; run verkstad doctor --fix"
                );
            }
            Ok(())
        })
    }

    fn ask<'a>(&'a self, issue: &'a Mapped, question: &'a str) -> BoxFuture<'a, Result<Question>> {
        Box::pin(async move {
            let number = self.issue_number(issue)?;
            let needle = &self.config().reply_needle;
            let body = format!(
                "{question}\n\nTo answer, comment on this issue with a message containing `{needle}`."
            );
            #[derive(Deserialize)]
            struct Posted {
                id: u64,
                created_at: DateTime<Utc>,
            }
            let posted: Posted = self
                .api
                .request(
                    Method::POST,
                    &["issues", number, "comments"],
                    &[],
                    Some(json!({"body":body})),
                )
                .await?
                .json()
                .await?;
            Ok(Question {
                comment_id: posted.id.to_string(),
                posted_at_ms: posted.created_at.timestamp_millis(),
                needle: Some(needle.clone()),
            })
        })
    }
}
