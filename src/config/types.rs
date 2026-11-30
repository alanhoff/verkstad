use super::{
    Filter,
    source::{csv, github, linear},
};
use anyhow::Result;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub storage: Storage,
    pub runtime: Runtime,
    pub github: Github,
    pub profiles: Vec<PathBuf>,
    /// Paths to individual agent definitions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<PathBuf>,
    /// Legacy files containing grouped agent definitions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roles_files: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mcp_servers: BTreeMap<String, McpServer>,
    #[serde(default)]
    pub workflows: Vec<PathBuf>,
    /// Printed in each turn's brief.
    pub repository_hints: Vec<RepositoryHint>,
    pub transport: Transport,
    pub gateway: Gateway,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Gateway {
    /// Socket address the supervisor listens on.
    pub listen: String,
    /// Base URL of `listen` as a job container reaches it.
    pub container_url: String,
    /// Variable holding the operator token for the Verkstad server.
    pub operator_token_env: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Storage {
    pub database: PathBuf,
    pub workspace_root: PathBuf,
    pub retain_workspaces: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Runtime {
    pub docker_host: String,
    pub max_active_issues: u32,
    pub scheduler_tick_seconds: u64,
    pub shutdown_grace_seconds: u64,
    pub default_job_timeout_seconds: Option<u64>,
    pub timezone: String,
    #[serde(default = "default_aging")]
    pub priority_aging_seconds: u64,
}

fn default_aging() -> u64 {
    3600
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Workflow {
    pub id: String,
    pub source: WorkflowSource,
    pub orchestrator: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<super::Sandbox>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum SourceType {
    Linear,
    GithubIssues,
    GithubPrs,
    Csv,
}

impl SourceType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Linear => "linear",
            Self::GithubIssues => "github_issues",
            Self::GithubPrs => "github_prs",
            Self::Csv => "csv",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkflowSource {
    GithubIssues {
        config: github::Github,
        #[serde(skip_serializing_if = "Option::is_none")]
        filter: Option<Filter<github::IssueField>>,
    },
    GithubPrs {
        config: github::Github,
        #[serde(skip_serializing_if = "Option::is_none")]
        filter: Option<Filter<github::PullField>>,
    },
    Csv {
        config: csv::Csv,
        #[serde(skip_serializing_if = "Option::is_none")]
        filter: Option<Filter<String>>,
    },
    Linear {
        config: linear::Linear,
        #[serde(skip_serializing_if = "Option::is_none")]
        filter: Option<Filter<linear::Field>>,
    },
}

impl WorkflowSource {
    pub(crate) fn validate(&self) -> Result<()> {
        match self {
            Self::GithubIssues { config, filter } => {
                config.validate()?;
                if let Some(filter) = filter {
                    filter.validate(github::validate_filter)?;
                }
            }
            Self::GithubPrs { config, filter } => {
                config.validate()?;
                if let Some(filter) = filter {
                    filter.validate(github::validate_filter)?;
                }
            }
            Self::Csv { config, filter } => {
                config.validate()?;
                if let Some(filter) = filter {
                    filter.validate(csv::validate_filter)?;
                }
            }
            Self::Linear { config, filter } => {
                config.validate()?;
                if let Some(filter) = filter {
                    filter.validate(linear::validate_filter)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn credential(&self) -> Option<&str> {
        match self {
            Self::Linear { config, .. } => Some(&config.auth.env),
            Self::GithubIssues { config, .. } | Self::GithubPrs { config, .. } => {
                Some(&config.token_env)
            }
            Self::Csv { .. } => None,
        }
    }

    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Linear { .. } => SourceType::Linear,
            Self::GithubIssues { .. } => SourceType::GithubIssues,
            Self::GithubPrs { .. } => SourceType::GithubPrs,
            Self::Csv { .. } => SourceType::Csv,
        }
        .as_str()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Github {
    /// The gateway adds this token to the git transport of every job.
    pub token_env: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProfileFile {
    pub id: String,
    #[serde(flatten)]
    pub profile: Profile,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub provider: Provider,
    pub image: String,
    pub executable: String,
    pub auth: ProfileAuth,
    pub model: Option<String>,
    pub reasoning: Option<String>,
    /// Restrict provider-native delegation to the selected model and reasoning effort.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pin_subagent_settings: bool,
    pub unattended_mode: UnattendedMode,
    pub job_timeout_seconds: Option<u64>,
    pub environment: BTreeMap<String, EnvRef>,
    pub resources: Resources,
    /// Global instructions for this profile, relative to the profile file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agents_md: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plugins: Vec<Plugin>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Plugin {
    /// Provider plugin identifier in `name@marketplace` form.
    pub id: String,
    /// Git marketplace source to register before installing the plugin.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub marketplace: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub approve_hooks: bool,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Provider {
    Codex,
    Claude,
}

impl Provider {
    pub(crate) fn home_variable(self) -> &'static str {
        match self {
            Self::Codex => "CODEX_HOME",
            Self::Claude => "CLAUDE_CONFIG_DIR",
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
        }
    }

    pub(crate) fn from_name(name: &str) -> Option<Self> {
        use serde::de::value::{Error, StrDeserializer};
        Self::deserialize(StrDeserializer::<Error>::new(name)).ok()
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UnattendedMode {
    ContainerFullAccess,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProfileAuth {
    Env {
        env: BTreeMap<String, EnvRef>,
    },
    StateDirectory {
        path: PathBuf,
        provider: Provider,
        strategy: CredentialStrategy,
        refresh_writes: bool,
    },
    Chatgpt {},
    Claude {},
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CredentialStrategy {
    CopyCredentialFile,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EnvRef {
    pub from_env: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    pub memory_mb: u64,
    pub cpus: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RepositoryHint {
    pub repository: String,
    pub base_branch: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Transport {
    pub connect_timeout_seconds: u64,
    pub request_timeout_seconds: u64,
    pub backoff_initial_seconds: u64,
    pub backoff_max_seconds: u64,
}

/// One agent definition, with an ID independent of the file name.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentFile {
    pub id: String,
    #[serde(flatten)]
    pub role: Role,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RoleFile {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mcp_servers: BTreeMap<String, McpServer>,
    pub roles: BTreeMap<String, Role>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct McpServer {
    pub url: String,
    pub bearer_token_env: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Role {
    pub description: String,
    pub profile: String,
    /// Model override for this agent. Omission or null inherits the profile setting.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Reasoning effort override for this agent. Omission or null inherits the profile setting.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<String>,
    pub instructions_file: PathBuf,
    pub skills: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<String>,
}
