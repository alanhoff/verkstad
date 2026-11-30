pub(crate) mod chatgpt;
mod defaults;
mod environment;
mod filter;
mod sandbox;
pub(crate) mod snapshots;
pub mod source;
mod types;
mod validate;

pub use defaults::{InitTeam, write_defaults};
pub use environment::Environment;
pub use filter::{Filter, Operand, Predicate};
pub use sandbox::{Sandbox, SandboxConfig, SetupScript, SetupUser, WorkflowVolume};
pub use types::*;
pub(crate) use validate::repository;

use crate::domain::sha256;
use anyhow::{Context, Result, bail, ensure};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::{Component, Path, PathBuf},
};

fn host_service_credentials<'a>(
    main: &'a Config,
    workflows: &'a BTreeMap<String, Workflow>,
) -> impl Iterator<Item = &'a str> {
    std::iter::once(main.github.token_env.as_str()).chain(
        workflows
            .values()
            .filter_map(|workflow| workflow.source.credential()),
    )
}

fn credential_variables<'a>(
    main: &'a Config,
    profiles: &'a BTreeMap<String, Profile>,
    workflows: &'a BTreeMap<String, Workflow>,
) -> Vec<&'a str> {
    let mut names: Vec<_> = host_service_credentials(main, workflows).collect();
    for profile in profiles.values() {
        match &profile.auth {
            ProfileAuth::Env { env } => {
                names.extend(env.values().map(|binding| binding.from_env.as_str()))
            }
            ProfileAuth::Claude {} => names.push("CLAUDE_CODE_OAUTH_TOKEN"),
            _ => {}
        }
    }
    names
}

#[derive(Clone, Debug)]
pub struct LoadedConfig {
    pub main: Config,
    pub profiles: BTreeMap<String, Profile>,
    pub roles: BTreeMap<String, Role>,
    pub workflows: BTreeMap<String, Workflow>,
    pub mcp_servers: BTreeMap<String, McpServer>,
    /// Immutable input bytes for profiles, agents, and sandbox setup.
    pub assets: BTreeMap<PathBuf, Vec<u8>>,
    pub snapshot: Value,
    pub hash: String,
}

impl LoadedConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let path = fs::canonicalize(path).map_err(|error| {
            let hint = if error.kind() == io::ErrorKind::NotFound {
                " (run verkstad init --source SOURCE or select a file with --config PATH)"
            } else {
                ""
            };
            anyhow::Error::new(error).context(format!("open config {}{hint}", path.display()))
        })?;
        let base = path.parent().context("config has no directory")?;
        let mut main: Config = read_yaml(&path)?;
        main.storage.database = resolve(base, &main.storage.database)?;
        main.storage.workspace_root = resolve(base, &main.storage.workspace_root)?;
        let mut assets = BTreeMap::new();
        let mut profiles = BTreeMap::new();
        for path in &mut main.profiles {
            *path = resolve(base, path)?;
            let ProfileFile { id, mut profile } = read_yaml(path)?;
            let profile_dir = path.parent().context("profile file has no directory")?;
            if let ProfileAuth::StateDirectory { path, .. } = &mut profile.auth {
                *path = resolve(profile_dir, path)?;
            }
            if let Some(instructions) = &mut profile.agents_md {
                *instructions = resolve(profile_dir, instructions)?;
                load_text(instructions, &mut assets)
                    .with_context(|| format!("profile {id} agents_md"))?;
            }
            ensure!(
                profiles.insert(id.clone(), profile).is_none(),
                "duplicate profile ID {id} in {}",
                path.display()
            );
        }
        let mut roles = BTreeMap::new();
        let mut mcp_servers = main.mcp_servers.clone();
        for path in &mut main.agents {
            *path = resolve(base, path)?;
            let AgentFile { id, role } = read_yaml(path)?;
            load_role(path, id, role, &mut roles, &mut assets)?;
        }
        for path in &mut main.roles_files {
            *path = resolve(base, path)?;
            let definitions: RoleFile = read_yaml(path)?;
            for (name, server) in definitions.mcp_servers {
                ensure!(
                    mcp_servers.insert(name.clone(), server).is_none(),
                    "duplicate MCP server {name}"
                );
            }
            for (id, role) in definitions.roles {
                load_role(path, id, role, &mut roles, &mut assets)?;
            }
        }
        let mut workflows = BTreeMap::new();
        for path in &mut main.workflows {
            *path = resolve(base, path)?;
            let mut workflow: Workflow = read_yaml(path)?;
            let workflow_dir = path.parent().context("workflow has no directory")?;
            if let WorkflowSource::Csv { config, .. } = &mut workflow.source {
                config.path = resolve(workflow_dir, &config.path).context("CSV source path")?;
            }
            if let Some(sandbox) = &mut workflow.sandbox {
                sandbox
                    .config
                    .load(workflow_dir, &mut assets)
                    .with_context(|| format!("workflow {} sandbox", workflow.id))?;
            }
            let id = workflow.id.clone();
            ensure!(
                workflows.insert(id.clone(), workflow).is_none(),
                "duplicate workflow ID {id}"
            );
        }
        validate::config(&main, &profiles, &roles, &mcp_servers, &workflows)?;
        let digests: BTreeMap<_, _> = assets.iter().map(|(p, bytes)| (p, sha256(bytes))).collect();
        let snapshot = json!({"config":main, "profiles":profiles, "roles":roles, "workflows":workflows,
            "mcp_servers":mcp_servers, "asset_sha256":digests});
        let hash = sha256(&serde_json::to_vec(&snapshot)?);
        Ok(Self {
            main,
            profiles,
            roles,
            workflows,
            mcp_servers,
            assets,
            snapshot,
            hash,
        })
    }

    pub fn validate_environment(&self, env: &Environment) -> Result<()> {
        let config = &self.main;
        let mut required: BTreeSet<_> =
            credential_variables(config, &self.profiles, &self.workflows)
                .into_iter()
                .collect();
        for profile in self.profiles.values() {
            required.extend(profile.environment.values().map(|r| r.from_env.as_str()));
        }
        // A defined server that no role lists needs no token.
        required.extend(
            self.roles
                .values()
                .flat_map(|role| &role.mcp_servers)
                .filter_map(|name| self.mcp_servers.get(name))
                .filter_map(|s| s.bearer_token_env.as_deref()),
        );
        for name in required {
            ensure!(
                env.get(name).is_some(),
                "unresolved required environment reference {name}"
            );
        }
        if let Some(file) = env.file() {
            for (id, workflow) in &self.workflows {
                if let Some(sandbox) = &workflow.sandbox {
                    sandbox
                        .config
                        .validate_volumes(config, self.profiles.values(), Some(file))
                        .with_context(|| format!("workflow {id} sandbox volumes"))?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn validation_report(&self, env: &Environment) -> Result<Value> {
        self.validate_environment(env)?;
        Ok(
            json!({"valid": true, "hash": self.hash, "agents": self.roles.keys().collect::<Vec<_>>(),
            "workflows": self.workflows.keys().collect::<Vec<_>>()}),
        )
    }

    /// Validate a candidate before the caller atomically installs its snapshot.
    pub fn check_reload(&self, candidate: &Self) -> Result<()> {
        ensure!(
            self.main.storage.database == candidate.main.storage.database
                && self.main.storage.workspace_root == candidate.main.storage.workspace_root
                && self.main.runtime.docker_host == candidate.main.runtime.docker_host
                && self.main.gateway == candidate.main.gateway,
            "database, workspace_root, docker_host or gateway change requires restart"
        );
        Ok(())
    }
}

fn load_role(
    path: &Path,
    id: String,
    mut role: Role,
    roles: &mut BTreeMap<String, Role>,
    assets: &mut BTreeMap<PathBuf, Vec<u8>>,
) -> Result<()> {
    ensure!(
        !roles.contains_key(&id),
        "duplicate agent ID {id} in {}",
        path.display()
    );
    let base = path.parent().context("agent file has no directory")?;
    role.instructions_file = resolve(base, &role.instructions_file)?;
    load_text(&role.instructions_file, assets)
        .with_context(|| format!("agent {id} instructions_file"))?;
    for skill in &mut role.skills {
        *skill = resolve(base, skill)?;
        ensure!(
            skill.join("SKILL.md").is_file(),
            "agent {id} skill directory requires SKILL.md"
        );
        load_directory(skill, assets).with_context(|| format!("agent {id} skills"))?;
    }
    roles.insert(id, role);
    Ok(())
}

fn read_yaml<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let raw = fs::read_to_string(path).with_context(|| format!("read YAML {}", path.display()))?;
    let options = serde_saphyr::options! {
        merge_keys: serde_saphyr::MergeKeyPolicy::Error,
        reject_unsupported_tags: true, strict_booleans: true, with_snippet: false
    };
    serde_saphyr::from_str_with_options(&raw, options)
        .with_context(|| format!("parse YAML {}", path.display()))
}

fn resolve(base: &Path, input: &Path) -> Result<PathBuf> {
    ensure!(!input.as_os_str().is_empty(), "empty configuration path");
    let mut result = PathBuf::new();
    for part in base.join(input).components() {
        match part {
            Component::CurDir => continue,
            Component::ParentDir => {
                result.pop();
            }
            part => {
                result.push(part.as_os_str());
                match fs::canonicalize(&result) {
                    Ok(actual) => result = actual,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        ensure!(
                            !result.is_symlink(),
                            "unresolved symlink {}",
                            result.display()
                        );
                    }
                    Err(err) => {
                        return Err(err).with_context(|| format!("resolve {}", result.display()));
                    }
                }
            }
        }
    }
    Ok(result)
}

fn load_text(path: &Path, assets: &mut BTreeMap<PathBuf, Vec<u8>>) -> Result<()> {
    ensure!(path.is_file(), "missing file {}", path.display());
    let text = fs::read_to_string(path)?;
    ensure!(
        !text.trim().is_empty(),
        "empty instruction file {}",
        path.display()
    );
    assets.insert(path.to_owned(), text.into_bytes());
    Ok(())
}

fn load_directory(path: &Path, assets: &mut BTreeMap<PathBuf, Vec<u8>>) -> Result<()> {
    for entry in fs::read_dir(path).with_context(|| format!("read directory {}", path.display()))? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let path = entry.path();
        if kind.is_dir() {
            load_directory(&path, assets)?;
        } else if kind.is_file() {
            assets.insert(path.clone(), fs::read(path)?);
        } else {
            bail!("unsupported skill file type at {}", path.display());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
