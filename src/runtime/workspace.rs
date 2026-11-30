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
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
};
use uuid::Uuid;

const HOME_DIRECTORIES: &[&str] = &[".cache", ".npm", ".local", ".cargo", ".rustup"];

#[derive(Clone, Debug, Deserialize, Serialize)]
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
                    (provider, [file]) if *file == global_instructions_filename(provider) => {
                        (inputs.join(file), false, true)
                    }
                    (provider, [dir]) if *dir == native::transcript_directory(provider) => {
                        let session = source
                            .parent()
                            .and_then(Path::file_name)
                            .and_then(|name| name.to_str())
                            .filter(|name| valid_context(name))
                            .context("invalid provider transcript mount source")?;
                        (
                            private.join("state").join(name).join(session).join(dir),
                            true,
                            false,
                        )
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

fn global_instructions_filename(provider: Provider) -> &'static str {
    match provider {
        Provider::Codex => "AGENTS.md",
        Provider::Claude => "CLAUDE.md",
    }
}

fn job(attempt: Uuid) -> PathBuf {
    PathBuf::from("jobs").join(attempt.to_string())
}

impl Workspace {
    pub fn seed(cfg: &LoadedConfig, issue: Uuid) -> Result<Self> {
        let workspace = Self::directories(&cfg.main.storage.workspace_root, issue, true)?;
        if workspace.private.join("seeded").try_exists()? {
            return Ok(workspace);
        }
        for name in ["repos", "jobs", "state", "session-archive", "artifacts"] {
            files::directory(&workspace.root, Path::new(name), true)?;
        }
        files::seed(&workspace.root, Path::new("scratchpad.md"), b"")?;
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

    fn skills(cfg: &LoadedConfig, role: &str) -> Result<BTreeMap<PathBuf, Vec<u8>>> {
        let mut skills = BTreeMap::new();
        for src in &cfg.roles.get(role).context("unknown role")?.skills {
            let skill = Path::new(
                src.file_name()
                    .context("role skill needs a directory name")?,
            );
            for (path, bytes) in &cfg.assets {
                if let Ok(rel) = path.strip_prefix(src) {
                    let target = skill.join(rel);
                    if let Some(prior) = skills.insert(target, bytes.clone()) {
                        ensure!(prior == *bytes, "agent skills have conflicting files");
                    }
                }
            }
        }
        Ok(skills)
    }

    pub(super) fn instruction_hash(cfg: &LoadedConfig, role: &str) -> Result<String> {
        let selected = cfg.roles.get(role).context("unknown role")?;
        let skills: BTreeMap<_, _> = Self::skills(cfg, role)?
            .into_iter()
            .map(|(p, b)| (p, sha256(&b)))
            .collect();
        let inputs = json!({"agent":selected,
            "system":sha256(&cfg.assets[&selected.instructions_file]),"skills":skills});
        Ok(sha256(&serde_json::to_vec(&inputs)?))
    }

    pub(super) fn provider_home(&self, provider: Provider, id: &str) -> Result<JobMount> {
        files::name(id)?;
        let relative = Path::new("state").join(provider.name()).join(id);
        files::directory(&self.root, &relative, true)?;
        Ok(JobMount {
            source: files::directory(&self.private, &relative, true)?,
            target: format!("/workspace/state/{}/{id}", provider.name()),
            read_only: false,
        })
    }

    pub(super) fn stage_global_instructions(
        &self,
        provider: Provider,
        attempt: Uuid,
        bytes: &[u8],
    ) -> Result<()> {
        files::immutable(
            &self.private,
            &job(attempt).join(global_instructions_filename(provider)),
            bytes,
        )?;
        Ok(())
    }

    pub fn prepare(
        &self,
        cfg: &LoadedConfig,
        role: &str,
        profile: &Profile,
        (context_id, profile_home): (&str, Option<&str>),
        attempt: Uuid,
        with_home: bool,
    ) -> Result<PreparedWorkspace> {
        let selected = cfg.roles.get(role).context("unknown role")?;
        let provider = profile.provider;
        let home = self.provider_home(provider, profile_home.unwrap_or(context_id))?;
        let state = home.source.clone();
        let prefix = home.target.clone();
        let job = job(attempt);
        files::directory(&self.root, &job, true)?;
        let mut mounts = vec![home];
        if profile_home.is_some() {
            files::name(context_id)?;
            let transcript = native::transcript_directory(provider);
            let relative = Path::new("state")
                .join(provider.name())
                .join(context_id)
                .join(transcript);
            files::directory(&state, Path::new(transcript), true)?;
            mounts.push(JobMount {
                source: files::directory(&self.private, &relative, true)?,
                target: format!("{prefix}/{transcript}"),
                read_only: false,
            });
        }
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
        let mut env = BTreeMap::from([
            ("HOME".to_owned(), "/home/verkstad".to_owned()),
            (provider.home_variable().to_owned(), prefix.clone()),
        ]);
        if provider == Provider::Claude {
            env.insert("CLAUDE_CODE_TMPDIR".into(), format!("{prefix}/tmp"));
        }
        let instruction = global_instructions_filename(provider);
        let source = self.private.join(job.join(instruction));
        if source.try_exists()? {
            files::seed(&state, Path::new(instruction), b"")?;
            mounts.push(JobMount {
                source,
                target: format!("{prefix}/{instruction}"),
                read_only: true,
            });
        }
        if provider == Provider::Codex {
            native::remove_file_if_any(&state, "AGENTS.override.md")?;
        }
        let src = files::directory(&self.private, &job.join("skills"), true)?;
        for (key, bytes) in Self::skills(cfg, role)? {
            files::immutable(&src, &key, &bytes)?;
        }
        let skills_target = match provider {
            Provider::Codex => "/home/verkstad/.agents/skills".to_owned(),
            Provider::Claude => {
                files::directory(&state, Path::new("skills"), true)?;
                format!("{prefix}/skills")
            }
        };
        mounts.push(JobMount {
            source: src,
            target: skills_target,
            read_only: true,
        });

        let credential_file = native::credential_file(provider);
        match &profile.auth {
            ProfileAuth::Env { .. } | ProfileAuth::Claude {} => {
                native::remove_file_if_any(&state, credential_file)?
            }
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
