mod csv;
mod github;
pub mod linear;
mod pacing;
mod state;

use crate::{
    config::{
        Environment, InitTeam, LoadedConfig, SourceType, Transport, Workflow, WorkflowSource,
    },
    domain::Status,
    store::Store,
};
use anyhow::Result;
use futures_util::future::BoxFuture;
use serde_json::Value;

pub(crate) async fn discover_init_team(
    source: SourceType,
    env: &Environment,
) -> Result<Option<InitTeam>> {
    match source {
        SourceType::Linear => linear::discover_init_team(env).await,
        SourceType::GithubIssues | SourceType::GithubPrs | SourceType::Csv => Ok(None),
    }
}

pub trait Source: Send + Sync {
    fn check(&self) -> BoxFuture<'_, Result<Vec<Finding>>>;
    fn fix(&self) -> BoxFuture<'_, Result<Vec<String>>>;
    fn poll<'a>(
        &'a self,
        store: &'a Store,
        cfg: &'a LoadedConfig,
        now: i64,
    ) -> BoxFuture<'a, Result<()>>;
    fn set_status<'a>(&'a self, issue: &'a Mapped, status: Status) -> BoxFuture<'a, Result<()>>;
    fn ask<'a>(&'a self, issue: &'a Mapped, question: &'a str) -> BoxFuture<'a, Result<Question>>;
}

#[derive(serde::Serialize)]
pub struct Finding {
    pub problem: String,
    pub fixable: bool,
}

pub struct Mapped {
    pub issue: String,
    pub source_id: String,
    pub observation: Value,
}

pub struct Question {
    pub comment_id: String,
    pub posted_at_ms: i64,
    pub needle: Option<String>,
}

pub fn open(
    workflow: &Workflow,
    env: &Environment,
    transport: &Transport,
) -> Result<Box<dyn Source>> {
    match &workflow.source {
        WorkflowSource::GithubIssues { config, .. } | WorkflowSource::GithubPrs { config, .. } => {
            Ok(Box::new(github::GithubSource::new(
                workflow.clone(),
                config,
                env,
                transport,
            )?))
        }
        WorkflowSource::Csv { .. } => Ok(Box::new(csv::CsvSource::new(workflow.clone()))),
        WorkflowSource::Linear { config, .. } => Ok(Box::new(linear::LinearSource {
            workflow: workflow.clone(),
            api: linear::client::Client::new(config, env, transport)?,
        })),
    }
}
