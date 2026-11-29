pub(crate) mod files;
mod native;

use crate::{
    config::{
        LoadedConfig, Profile, ProfileAuth, Provider,
        chatgpt::{CONTAINER_CREDENTIAL, CREDENTIAL, ChatgptDirectory},
    },
    domain::sha256,
};
use anyhow::{Context, Result, bail, ensure};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
};
use uuid::Uuid;

pub(crate) const SHELL_RECEIPT_TARGET: &str = "/run/verkstad/shell-receipts";
const HOME_DIRECTORIES: &[&str] = &[".cache", ".npm", ".local", ".cargo", ".rustup"];

#[derive(Clone, Debug, Serialize)]
pub struct JobMount {
    pub(super) source: PathBuf,
    pub(super) target: String,
    pub(super) read_only: bool,
}

impl JobMount {
    pub(super) fn validated_source(&self, attempt: Uuid, private: &Path) -> Result<PathBuf> {
        let source = self
            .source
            .canonicalize()
            .context("resolve job mount source")?;
        ensure!(
            source == self.source && source.starts_with(private) && source != private,
            "job mount source must be inside the issue's private directory"
        );
        let path: Vec<_> = self.target.split('/').collect();
        let attempt = attempt.to_string();
        let inputs = private.join("jobs").join(&attempt);
        let (expected_source, directory, readonly) = match path.as_slice() {
            ["", "run", "verkstad", "shell-receipts"] => {
                (private.join("shell-receipts").join(&attempt), true, false)
            }
            [
                "",
                "workspace",
                "jobs",
                id,
                file @ ("system.md" | "prompt.txt" | "gitconfig"),
            ] if *id == attempt => (inputs.join(file), false, true),
            ["", "home", "verkstad", ".agents", "skills"] => (inputs.join("skills"), true, true),
            ["", "home", "verkstad", name] if HOME_DIRECTORIES.contains(name) => {
                (private.join("home").join(name), true, false)
            }
            ["", "workspace", "state", name, context, parts @ ..] if valid_context(context) => {
                let provider = Provider::from_name(name)
                    .with_context(|| format!("unsupported job mount target {}", self.target))?;
                match (provider, parts) {
                    (_, []) => (private.join("state").join(name).join(context), true, false),
                    (provider, [file]) if *file == native::credential_file(provider) => {
                        (inputs.join("credential").join(file), false, true)
                    }
                    (provider, [file]) if *file == shared_instructions_filename(provider) => {
                        (inputs.join(file), false, true)
                    }
                    (Provider::Claude, ["skills"]) => (inputs.join("skills"), true, true),
                    _ => bail!("unsupported provider-state mount target"),
                }
            }
            _ => bail!("unsupported job mount target {}", self.target),
        };
        ensure!(
            source == expected_source,
            "job mount source differs from the supervised input or context path"
        );
        ensure!(
            readonly == self.read_only,
            "job mount has incorrect write access"
        );
        let meta = source.metadata()?;
        ensure!(
            (directory && meta.is_dir()) || (!directory && meta.is_file()),
            "incorrect job mount source type"
        );
        Ok(source)
    }
}

fn valid_context(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

pub struct Workspace {
    pub root: PathBuf,
    pub(super) private: PathBuf,
}

pub struct PreparedWorkspace {
    pub mounts: Vec<JobMount>,
    pub environment: BTreeMap<String, String>,
    system_instructions: Vec<u8>,
    attempt: Uuid,
    pub(crate) persistent_home: bool,
}

pub(crate) fn validate_credential(path: &Path, provider: Provider) -> Result<()> {
    native::import_credential(path, provider).map(drop)
}

fn shared_instructions_filename(provider: Provider) -> &'static str {
    match provider {
        Provider::Codex => "AGENTS.md",
        Provider::Claude => "CLAUDE.md",
    }
}

fn job(attempt: Uuid) -> PathBuf {
    PathBuf::from("jobs").join(attempt.to_string())
}

impl Workspace {
    pub(crate) fn stage_live_secrets(&self, attempt: Uuid, secrets: &[String]) -> Result<()> {
        files::immutable(
            &self.private,
            &job(attempt).join("live-secrets.json"),
            &serde_json::to_vec(secrets)?,
        )?;
        Ok(())
    }

    pub(crate) fn live_secrets(&self, attempt: Uuid) -> Result<Vec<Vec<u8>>> {
        let data = files::read(&self.private, &job(attempt).join("live-secrets.json"))
            .context("launch-time redaction history is unavailable; use retained logs")?;
        let secrets: Vec<String> = serde_json::from_slice(&data)?;
        Ok(secrets
            .into_iter()
            .filter(|v| !v.is_empty())
            .map(String::into_bytes)
            .collect())
    }

    pub(crate) fn forget_live_secrets(&self, attempt: Uuid) -> Result<()> {
        let path = job(attempt).join("live-secrets.json");
        match std::fs::remove_file(self.private.join(path)) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Only an API-key-only Codex credential is known not to refresh in process.
    pub(crate) fn fixed_file_secret(
        &self,
        attempt: Uuid,
        provider: Provider,
    ) -> Result<Option<String>> {
        if provider != Provider::Codex {
            return Ok(None);
        }
        let path = job(attempt)
            .join("credential")
            .join(native::credential_file(provider));
        let auth: serde_json::Value = serde_json::from_slice(&files::read(&self.private, &path)?)?;
        if auth.get("tokens").is_some() {
            return Ok(None);
        }
        Ok(auth["OPENAI_API_KEY"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned))
    }
    pub fn seed(cfg: &LoadedConfig, issue: Uuid) -> Result<Self> {
        let workspace = Self::directories(&cfg.main.storage.workspace_root, issue, true)?;
        if workspace.private.join("seeded").try_exists()? {
            return Ok(workspace);
        }
        for name in [
            "skills",
            "repos",
            "jobs",
            "state",
            "session-archive",
            "artifacts",
        ] {
            files::directory(&workspace.root, Path::new(name), true)?;
        }
        let template = &cfg.main.workspace_templates;
        files::seed(
            &workspace.root,
            Path::new("AGENTS.md"),
            cfg.assets
                .get(&template.agents_md)
                .context("missing shared instructions")?,
        )?;
        files::seed(&workspace.root, Path::new("scratchpad.md"), b"")?;
        for (src, bytes) in &cfg.assets {
            if let Ok(rel) = src.strip_prefix(&template.skills_directory) {
                files::seed(&workspace.root, &Path::new("skills").join(rel), bytes)?;
            }
        }
        files::write(&workspace.private, Path::new("seeded"), cfg.hash.as_bytes())?;
        Ok(workspace)
    }

    pub fn open(root: &Path, issue: Uuid) -> Result<Self> {
        Self::directories(root, issue, false)
    }

    pub(super) fn setup_script(&self, id: Uuid) -> PathBuf {
        self.private.join("sandbox").join(id.to_string())
    }

    pub(super) fn stage_setup(&self, id: Uuid, bytes: &[u8]) -> Result<PathBuf> {
        let script = files::immutable(
            &self.private,
            &Path::new("sandbox").join(id.to_string()),
            bytes,
        )?;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o555))?;
        Ok(script)
    }

    fn directories(root: &Path, issue: Uuid, create: bool) -> Result<Self> {
        let issue_dir = PathBuf::from(issue.to_string());
        let private = files::directory(
            root,
            &Path::new(".verkstad-private").join(&issue_dir),
            create,
        )?;
        let root = files::directory(root, &issue_dir, create)?;
        Ok(Self { root, private })
    }

    pub fn read_job_file(&self, attempt: Uuid, name: &str) -> Result<Vec<u8>> {
        files::name(name)?;
        files::read(&self.root, &job(attempt).join(name))
    }

    pub fn write_job_file(&self, attempt: Uuid, name: &str, bytes: &[u8]) -> Result<()> {
        files::name(name)?;
        files::write(&self.root, &job(attempt).join(name), bytes)?;
        Ok(())
    }

    fn skills(&self, cfg: &LoadedConfig, role: &str) -> Result<BTreeMap<PathBuf, Vec<u8>>> {
        let mut skills = BTreeMap::new();
        files::walk(&self.root, Path::new("skills"), &mut |rel, kind| {
            if !kind.is_dir() {
                ensure!(kind.is_file(), "shared skill asset must be a regular file");
                skills.insert(
                    rel.strip_prefix("skills")?.to_owned(),
                    files::read(&self.root, rel)?,
                );
            }
            Ok(())
        })?;
        for src in &cfg.roles.get(role).context("unknown role")?.skills {
            let skill = Path::new(
                src.file_name()
                    .context("role skill needs a directory name")?,
            );
            for (path, bytes) in &cfg.assets {
                if let Ok(rel) = path.strip_prefix(src) {
                    let target = skill.join(rel);
                    if let Some(prior) = skills.insert(target, bytes.clone()) {
                        ensure!(prior == *bytes, "role skill conflicts with a shared skill");
                    }
                }
            }
        }
        Ok(skills)
    }

    pub(crate) fn instruction_hash(&self, cfg: &LoadedConfig, role: &str) -> Result<String> {
        let selected = cfg.roles.get(role).context("unknown role")?;
        let skills: BTreeMap<_, _> = self
            .skills(cfg, role)?
            .into_iter()
            .map(|(p, b)| (p, sha256(&b)))
            .collect();
        let inputs = json!({"shared":sha256(&files::read(&self.root,Path::new("AGENTS.md"))?),
            "agent":selected,"system":sha256(&cfg.assets[&selected.instructions_file]),"skills":skills});
        Ok(sha256(&serde_json::to_vec(&inputs)?))
    }

    pub fn prepare(
        &self,
        cfg: &LoadedConfig,
        role: &str,
        profile: &Profile,
        context_id: &str,
        attempt: Uuid,
        with_home: bool,
    ) -> Result<PreparedWorkspace> {
        let selected = cfg.roles.get(role).context("unknown role")?;
        let provider = profile.provider;
        files::name(context_id)?;
        let prefix = format!("/workspace/state/{}/{context_id}", provider.name());
        let state_rel = Path::new(prefix.strip_prefix("/workspace/").unwrap());
        let state = files::directory(&self.private, state_rel, true)?;
        files::directory(&self.root, state_rel, true)?;
        let job = job(attempt);
        files::directory(&self.root, &job, true)?;
        let mut mounts = vec![
            JobMount {
                source: state.clone(),
                target: prefix.clone(),
                read_only: false,
            },
            JobMount {
                source: files::directory(
                    &self.private,
                    &Path::new("shell-receipts").join(attempt.to_string()),
                    true,
                )?,
                target: SHELL_RECEIPT_TARGET.into(),
                read_only: false,
            },
        ];
        let home = if with_home {
            HOME_DIRECTORIES
                .iter()
                .map(|name| {
                    Ok(JobMount {
                        source: files::directory(
                            &self.private,
                            &Path::new("home").join(name),
                            true,
                        )?,
                        target: format!("/home/verkstad/{name}"),
                        read_only: false,
                    })
                })
                .collect::<Result<Vec<_>>>()
                .ok()
        } else {
            None
        };
        let persistent_home = home.is_some();
        if let Some(home) = home {
            mounts.extend(home);
        }
        let shared = files::read(&self.root, Path::new("AGENTS.md"))?;
        let instruction = shared_instructions_filename(provider);
        let (home_var, bytes, skills_target) = match provider {
            Provider::Codex => (
                "CODEX_HOME",
                shared,
                "/home/verkstad/.agents/skills".to_owned(),
            ),
            Provider::Claude => (
                "CLAUDE_CONFIG_DIR",
                b"@/workspace/AGENTS.md\n".to_vec(),
                format!("{prefix}/skills"),
            ),
        };
        let mut env = BTreeMap::from([
            ("HOME".to_owned(), "/home/verkstad".to_owned()),
            (home_var.to_owned(), prefix.clone()),
        ]);
        if provider == Provider::Claude {
            env.insert("CLAUDE_CODE_TMPDIR".into(), format!("{prefix}/tmp"));
        }
        // Validate mount points within the writable state tree before handing them to Docker.
        files::seed(&state, Path::new(instruction), b"")?;
        if provider == Provider::Codex {
            native::remove_file_if_any(&state, "AGENTS.override.md")?;
        }
        let source = files::immutable(&self.private, &job.join(instruction), &bytes)?;
        mounts.push(JobMount {
            source,
            target: format!("{prefix}/{instruction}"),
            read_only: true,
        });
        let src = files::directory(&self.private, &job.join("skills"), true)?;
        for (key, bytes) in self.skills(cfg, role)? {
            files::immutable(&src, &key, &bytes)?;
        }
        if provider == Provider::Claude {
            files::directory(&state, Path::new("skills"), true)?;
        }
        mounts.push(JobMount {
            source: src,
            target: skills_target,
            read_only: true,
        });

        let credential_file = native::credential_file(provider);
        match &profile.auth {
            ProfileAuth::Env { .. } => native::remove_file_if_any(&state, credential_file)?,
            ProfileAuth::StateDirectory { path, .. } => {
                let bytes = native::import_credential(path, provider)?;
                let source = files::write(
                    &self.private,
                    &job.join("credential").join(credential_file),
                    &bytes,
                )?;
                files::seed(&state, Path::new(credential_file), b"")?;
                mounts.push(JobMount {
                    source,
                    target: format!("{prefix}/{credential_file}"),
                    read_only: true,
                });
            }
            // The launch manifest records the session before we create its auth link.
            ProfileAuth::Chatgpt {} => (),
        }
        let system_instructions = cfg.assets[&selected.instructions_file].clone();
        Ok(PreparedWorkspace {
            mounts,
            environment: env,
            system_instructions,
            attempt,
            persistent_home,
        })
    }

    pub(super) fn stage_chatgpt(
        &self,
        directory: &ChatgptDirectory,
        context: &str,
        attempt: Uuid,
        uid: u32,
    ) -> Result<()> {
        let login = directory.read_login(uid)?;
        self.stage_chatgpt_redaction(attempt, &login)?;
        let link = self.chatgpt_link(context)?;
        let target = Path::new(CONTAINER_CREDENTIAL);
        match fs::symlink_metadata(&link) {
            Ok(metadata) => ensure!(
                metadata.is_symlink() && fs::read_link(&link)? == target,
                "unexpected Codex auth.json in the session state"
            ),
            Err(error) if error.kind() == io::ErrorKind::NotFound => symlink(target, link)?,
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    fn chatgpt_link(&self, context: &str) -> Result<PathBuf> {
        files::name(context)?;
        let state = files::directory(
            &self.private,
            &Path::new("state/codex").join(context),
            false,
        )?;
        Ok(state.join(CREDENTIAL))
    }

    pub(super) fn forget_chatgpt_link(&self, context: &str) -> Result<()> {
        let link = self.chatgpt_link(context)?;
        match fs::symlink_metadata(&link) {
            Ok(metadata) => {
                if metadata.is_symlink() && fs::read_link(&link)? == Path::new(CONTAINER_CREDENTIAL)
                {
                    fs::remove_file(link)?;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    /// Mount the turn's system instructions, input and git configuration read-only.
    /// The git configuration holds the job token, so it stays out of the shared workspace.
    pub fn stage(
        &self,
        prepared: &mut PreparedWorkspace,
        prompt: &str,
        gitconfig: &str,
    ) -> Result<()> {
        let job = job(prepared.attempt);
        for (name, bytes, shared) in [
            ("system.md", prepared.system_instructions.as_slice(), true),
            ("prompt.txt", prompt.as_bytes(), true),
            ("gitconfig", gitconfig.as_bytes(), false),
        ] {
            let path = job.join(name);
            let source = files::immutable(&self.private, &path, bytes)?;
            if shared {
                files::write(&self.root, &path, bytes)?;
            }
            prepared.mounts.push(JobMount {
                source,
                target: format!("/workspace/{}", path.display()),
                read_only: true,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
