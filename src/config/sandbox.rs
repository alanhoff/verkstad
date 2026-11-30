use super::{Config, ProfileAuth, chatgpt::profiles_root, resolve};
use anyhow::{Context, Result, ensure};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Sandbox {
    pub config: SandboxConfig,
}

#[cfg(test)]
mod copy_helper_tests {
    #[test]
    fn workflow_mounts_cannot_shadow_copy_helper() {
        for path in [
            "/usr/local/bin/verkstad-copy-helper",
            "/usr/local/bin",
            "/usr/local/bin/verkstad-copy-helper/child",
        ] {
            assert!(super::target_path(path).is_err(), "accepted {path}");
        }
        assert!(super::target_path("/mnt/data").is_ok());
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SandboxConfig {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub setup: Vec<SetupScript>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<WorkflowVolume>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SetupScript {
    pub file: PathBuf,
    #[serde(default)]
    pub run_as: SetupUser,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SetupUser {
    #[default]
    User,
    Root,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkflowVolume {
    Bind {
        source: PathBuf,
        target: String,
        #[serde(default = "default_read_only")]
        read_only: bool,
    },
}

fn default_read_only() -> bool {
    true
}

fn overlaps(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

fn target_path(target: &str) -> Result<&Path> {
    ensure!(
        target
            .strip_prefix('/')
            .is_some_and(|parts| parts.split('/').all(|part| !part.is_empty()
                && !matches!(part, "." | "..")
                && !part.contains(char::is_control))),
        "bind target must be a normalized absolute container path: {target:?}"
    );
    let path = Path::new(target);
    for managed in [
        "/workspace",
        "/home/verkstad",
        "/usr/local/bin/verkstad-stdin",
        "/usr/local/bin/verkstad-shell-helper",
        "/usr/local/bin/verkstad-copy-helper",
        "/run/verkstad/shell-receipts",
        "/run/verkstad-setup",
        "/dev",
        "/proc",
        "/sys",
        "/etc/hostname",
        "/etc/hosts",
        "/etc/resolv.conf",
    ] {
        ensure!(
            !overlaps(path, Path::new(managed)),
            "bind target {target} overlaps managed path {managed}"
        );
    }
    Ok(path)
}

impl SandboxConfig {
    pub(super) fn load(
        &mut self,
        base: &Path,
        assets: &mut BTreeMap<PathBuf, Vec<u8>>,
    ) -> Result<()> {
        for step in &mut self.setup {
            step.file = resolve(base, &step.file).context("resolve setup file")?;
            ensure!(
                step.file.is_file(),
                "setup file must be a regular file: {}",
                step.file.display()
            );
            let bytes = fs::read(&step.file)
                .with_context(|| format!("read setup file {}", step.file.display()))?;
            ensure!(
                bytes.starts_with(b"#!"),
                "setup file requires a shebang: {}",
                step.file.display()
            );
            assets.insert(step.file.clone(), bytes);
        }
        for WorkflowVolume::Bind { source, .. } in &mut self.volumes {
            *source = resolve(base, source).context("resolve bind source")?;
        }
        Ok(())
    }

    pub(crate) fn validate_volumes(&self, cfg: &Config, env_file: Option<&Path>) -> Result<()> {
        if self.volumes.is_empty() {
            return Ok(());
        }
        let socket = cfg
            .runtime
            .docker_host
            .strip_prefix("unix://")
            .context("Docker endpoint must be a local Unix socket")?;
        let mut protected = vec![
            cfg.storage.workspace_root.clone(),
            cfg.storage.database.clone(),
            cfg.storage.database.with_added_extension("evidence"),
            profiles_root(&cfg.storage.database),
            PathBuf::from(socket),
        ];
        protected.extend(env_file.map(Path::to_owned));
        protected.extend(
            cfg.profiles
                .values()
                .filter_map(|profile| match &profile.auth {
                    ProfileAuth::StateDirectory { path, .. } => Some(path.clone()),
                    ProfileAuth::Env { .. } | ProfileAuth::Chatgpt {} => None,
                }),
        );
        for path in &mut protected {
            *path = resolve(Path::new("/"), path)?;
        }
        let mut targets = BTreeSet::new();
        for WorkflowVolume::Bind { source, target, .. } in &self.volumes {
            let path = target_path(target)?;
            ensure!(targets.insert(path), "duplicate bind target {target}");
            let actual = source
                .canonicalize()
                .with_context(|| format!("resolve bind source {}", source.display()))?;
            ensure!(
                actual == *source && actual.is_dir() && source.to_str().is_some(),
                "bind source must be a canonical UTF-8 directory: {}",
                source.display()
            );
            for path in &protected {
                ensure!(
                    !overlaps(source, path),
                    "bind source {} overlaps supervisor path {}",
                    source.display(),
                    path.display()
                );
            }
        }
        Ok(())
    }
}
