//! Docker observations and mutations for a single local daemon.
mod login;
mod sandbox;
pub(crate) use login::profile_login;
pub(super) use sandbox::SetupSpec;

use super::workspace::JobMount;
use crate::config::WorkflowVolume;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, bail, ensure};
use bollard::{
    API_DEFAULT_VERSION, Docker,
    container::LogOutput,
    errors::Error,
    models::{
        ContainerCreateBody, ContainerInspectResponse, ContainerState, ContainerStateStatusEnum,
        HostConfig, HostConfigLogConfig, Mount, MountBindOptions, MountType, RestartPolicy,
        RestartPolicyNameEnum,
    },
    query_parameters::{
        CreateContainerOptionsBuilder, ListContainersOptionsBuilder, LogsOptionsBuilder,
        RemoveContainerOptionsBuilder, StopContainerOptionsBuilder,
    },
};
use futures_util::TryStreamExt;
use serde::Serialize;
use tokio::sync::Mutex;
use uuid::Uuid;

pub const INSTALLATION_LABEL: &str = "verkstad.installation";
pub const ISSUE_LABEL: &str = "verkstad.issue";
pub const ATTEMPT_LABEL: &str = "verkstad.attempt";
const SPEC_LABEL: &str = "verkstad.job-spec";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Identity {
    pub installation: Uuid,
    pub issue: Uuid,
    pub attempt: Uuid,
}

impl Identity {
    pub fn name(&self) -> String {
        format!("verkstad-job-{}", self.attempt.simple())
    }

    pub fn labels(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            (INSTALLATION_LABEL.into(), self.installation.to_string()),
            (ISSUE_LABEL.into(), self.issue.to_string()),
            (ATTEMPT_LABEL.into(), self.attempt.to_string()),
        ])
    }

    pub fn matches(&self, container: &Container) -> bool {
        container.name == self.name()
            && self
                .labels()
                .iter()
                .all(|(key, value)| container.labels.get(key) == Some(value))
    }
}

fn verify_live_target(identity: &Identity, id: &str, container: &Container) -> Result<()> {
    ensure!(
        container.id == id && identity.matches(container),
        "persisted Docker ID has conflicting name or labels"
    );
    ensure!(
        container.phase == Phase::Running,
        "turn is no longer running; use retained logs"
    );
    Ok(())
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Created,
    Running,
    Paused,
    Restarting,
    Removing,
    Stopping,
    Exited {
        code: i64,
        oom_killed: bool,
        error: String,
        finished_at: String,
    },
    Unknown,
}

impl Phase {
    fn observed(state: ContainerState) -> Self {
        use ContainerStateStatusEnum as S;
        match state.status {
            Some(S::CREATED) if state.running == Some(false) => Self::Created,
            Some(S::RUNNING) if state.running == Some(true) && state.paused != Some(true) => {
                Self::Running
            }
            Some(S::PAUSED) => Self::Paused,
            Some(S::RESTARTING) => Self::Restarting,
            Some(S::REMOVING) => Self::Removing,
            Some(S::STOPPING) => Self::Stopping,
            Some(S::EXITED) if state.running == Some(false) && state.pid == Some(0) => {
                match (state.exit_code, state.finished_at) {
                    (Some(code), Some(finished_at))
                        if !finished_at.is_empty() && !finished_at.starts_with("0001-") =>
                    {
                        Self::Exited {
                            code,
                            oom_killed: state.oom_killed.unwrap_or(false),
                            error: state.error.unwrap_or_default(),
                            finished_at,
                        }
                    }
                    _ => Self::Unknown,
                }
            }
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Container {
    pub id: String,
    pub name: String,
    pub image_id: String,
    pub labels: BTreeMap<String, String>,
    pub phase: Phase,
}

impl TryFrom<ContainerInspectResponse> for Container {
    type Error = anyhow::Error;

    fn try_from(raw: ContainerInspectResponse) -> Result<Self> {
        Ok(Self {
            id: raw.id.context("Docker inspect omitted container ID")?,
            name: raw
                .name
                .context("Docker inspect omitted container name")?
                .trim_start_matches('/')
                .to_owned(),
            image_id: raw.image.context("Docker inspect omitted image ID")?,
            labels: raw
                .config
                .and_then(|c| c.labels)
                .unwrap_or_default()
                .into_iter()
                .collect(),
            phase: Phase::observed(raw.state.unwrap_or_default()),
        })
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ProviderImage {
    pub id: String,
    pub provider: String,
    pub cli_version: String,
}

fn bind(source: &Path, target: &str, read_only: bool) -> Result<Mount> {
    Ok(Mount {
        typ: Some(MountType::BIND),
        source: Some(
            source
                .to_str()
                .context("Docker requires UTF-8 paths")?
                .into(),
        ),
        target: Some(target.into()),
        read_only: Some(read_only),
        bind_options: Some(MountBindOptions {
            non_recursive: Some(true),
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn validate_image(image: &str) -> Result<()> {
    let digest = image
        .strip_prefix("sha256:")
        .context("container requires a resolved image ID")?;
    ensure!(
        digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid container image digest"
    );
    Ok(())
}

fn host_config(mounts: Vec<Mount>, memory: Option<i64>, nano_cpus: Option<i64>) -> HostConfig {
    HostConfig {
        mounts: Some(mounts),
        log_config: Some(HostConfigLogConfig {
            typ: Some("json-file".into()),
            ..Default::default()
        }),
        init: Some(true),
        auto_remove: Some(false),
        restart_policy: Some(RestartPolicy {
            name: Some(RestartPolicyNameEnum::NO),
            ..Default::default()
        }),
        cap_drop: Some(vec!["ALL".into()]),
        security_opt: Some(vec!["no-new-privileges:true".into()]),
        memory,
        nano_cpus,
        ..Default::default()
    }
}

// Contains resolved environment values. Never serialize this type or derive Debug.
pub struct JobSpec {
    pub workspace: PathBuf,
    pub image: String,
    pub argv: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub user: String,
    pub memory_bytes: Option<i64>,
    pub nano_cpus: Option<i64>,
    pub network_disabled: bool,
    pub extra_mounts: Vec<JobMount>,
    pub workflow_mounts: Vec<WorkflowVolume>,
    pub(crate) codex_auth: Option<crate::config::chatgpt::ChatgptDirectory>,
}

impl JobSpec {
    fn fingerprint(&self) -> Result<String> {
        let standard = (
            &self.workspace,
            &self.image,
            &self.argv,
            self.env.keys().collect::<Vec<_>>(),
            &self.user,
            self.memory_bytes,
            self.nano_cpus,
            self.network_disabled,
            &self.extra_mounts,
        );
        // Keep the fingerprints of existing in-flight turns valid after upgrade.
        let encoded = match &self.codex_auth {
            Some(directory) => serde_json::to_vec(&(standard, &self.workflow_mounts, directory))?,
            None if self.workflow_mounts.is_empty() => serde_json::to_vec(&standard)?,
            None => serde_json::to_vec(&(standard, &self.workflow_mounts))?,
        };
        Ok(crate::domain::sha256(&encoded))
    }

    pub fn expected_labels(&self, identity: &Identity) -> Result<BTreeMap<String, String>> {
        let mut labels = identity.labels();
        labels.insert(SPEC_LABEL.into(), self.fingerprint()?);
        Ok(labels)
    }

    fn create_body(&self, identity: &Identity) -> Result<ContainerCreateBody> {
        validate_image(&self.image)?;
        let workspace = self
            .workspace
            .canonicalize()
            .context("resolve job workspace")?;
        ensure!(
            workspace == self.workspace && workspace.is_dir(),
            "job workspace must be a canonical directory"
        );
        let issue_id = identity.issue.to_string();
        ensure!(
            workspace.file_name().and_then(|n| n.to_str()) == Some(&issue_id),
            "job workspace does not belong to the issue"
        );
        let (uid, gid) = self
            .user
            .split_once(':')
            .context("job user must have numeric UID:GID")?;
        ensure!(
            uid.parse::<u32>()? != 0 && gid.parse::<u32>()? != 0,
            "job user must be non-root"
        );
        ensure!(
            self.argv.first().is_some_and(|s| !s.is_empty())
                && self.argv.iter().all(|s| !s.contains('\0')),
            "invalid job argv"
        );
        ensure!(
            self.memory_bytes.is_none_or(|n| n > 0) && self.nano_cpus.is_none_or(|n| n > 0),
            "invalid job resource limit"
        );
        ensure!(
            self.env
                .iter()
                .all(|(k, v)| !k.is_empty() && !k.contains(['=', '\0']) && !v.contains('\0')),
            "invalid job environment entry"
        );
        let labels = self.expected_labels(identity)?;
        let private = workspace
            .parent()
            .context("missing workspace root")?
            .join(".verkstad-private")
            .join(&issue_id);
        let mut mounts = vec![bind(&workspace, "/workspace", false)?];
        let mut destinations = BTreeSet::new();
        for mount in &self.extra_mounts {
            ensure!(
                destinations.insert(mount.target.as_str()),
                "duplicate job mount target"
            );
            let source = mount.validated_source(identity.attempt, &private)?;
            mounts.push(bind(&source, &mount.target, mount.read_only)?);
        }
        // Redirect before the provider starts. Docker drains both output streams independently
        // of supervisor lifetime, and the regular file supplies EOF after the last input byte.
        let prompt = format!("/workspace/jobs/{}/prompt.txt", identity.attempt);
        if let Some(directory) = &self.codex_auth {
            use crate::config::chatgpt::CONTAINER_DIRECTORY;
            ensure!(
                destinations.contains(prompt.as_str())
                    && self.env.get("CODEX_HOME").is_some_and(|home| {
                        home.starts_with("/workspace/state/codex/")
                            && destinations.contains(home.as_str())
                    }),
                "ChatGPT credential mount requires a Codex agent job"
            );
            directory.open_credential(uid.parse()?)?;
            ensure!(
                destinations.insert(CONTAINER_DIRECTORY),
                "duplicate ChatGPT credential mount target"
            );
            mounts.push(bind(&directory.0, CONTAINER_DIRECTORY, false)?);
        }
        let (entrypoint, cmd) = if destinations.contains(prompt.as_str()) {
            let mut args = vec![prompt];
            args.extend(self.argv.iter().cloned());
            ("/usr/local/bin/verkstad-stdin".to_owned(), args)
        } else {
            (self.argv[0].clone(), self.argv[1..].to_vec())
        };
        destinations.insert("/workspace");
        for WorkflowVolume::Bind {
            source,
            target,
            read_only,
        } in &self.workflow_mounts
        {
            ensure!(
                destinations.insert(target),
                "duplicate job mount target {target}"
            );
            mounts.push(bind(source, target, *read_only)?);
        }
        let mut host_config = host_config(mounts, self.memory_bytes, self.nano_cpus);
        host_config.network_mode = self.network_disabled.then(|| "none".into());
        // Native Linux engines resolve this name only with the mapping.
        host_config.extra_hosts =
            (!self.network_disabled).then(|| vec!["host.docker.internal:host-gateway".into()]);
        Ok(ContainerCreateBody {
            image: Some(self.image.clone()),
            user: Some(self.user.clone()),
            working_dir: Some("/workspace".into()),
            entrypoint: Some(vec![entrypoint]),
            cmd: Some(cmd),
            labels: Some(labels.into_iter().collect()),
            env: Some(self.env.iter().map(|(k, v)| format!("{k}={v}")).collect()),
            tty: Some(false),
            host_config: Some(host_config),
            ..Default::default()
        })
    }
}

#[derive(Default, Debug)]
pub struct JobLogs {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

#[derive(Clone)]
pub struct Engine {
    docker: Docker,
    // Docker's start API can restart a finished process. Serialize inspect-then-start
    // across clones used by the single supervisor.
    lifecycle: Arc<Mutex<()>>,
}

impl Engine {
    pub(super) async fn lifecycle_guard(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.lifecycle.lock().await
    }
    pub async fn connect(endpoint: &str) -> Result<Self> {
        ensure!(
            endpoint.starts_with("unix:///"),
            "Docker endpoint must be a local Unix socket"
        );
        let docker = Docker::connect_with_unix(endpoint, 120, API_DEFAULT_VERSION)?
            .negotiate_version()
            .await
            .context("negotiate local Docker API")?;
        Ok(Self {
            docker,
            lifecycle: Arc::new(Mutex::new(())),
        })
    }

    pub fn client(&self) -> &Docker {
        &self.docker
    }

    pub fn api_version(&self) -> String {
        self.docker.client_version().to_string()
    }

    pub async fn provider_image(&self, name: &str) -> Result<ProviderImage> {
        let image = self
            .docker
            .inspect_image(name)
            .await
            .with_context(|| format!("inspect local provider image {name}"))?;
        let mut labels = image
            .config
            .and_then(|config| config.labels)
            .unwrap_or_default();
        Ok(ProviderImage {
            id: image.id.context("Docker image missing content ID")?,
            provider: labels
                .remove("verkstad.provider")
                .context("provider image missing verkstad.provider")?,
            cli_version: labels
                .remove("verkstad.cli-version")
                .context("provider image missing verkstad.cli-version")?,
        })
    }

    async fn lookup(&self, id: &str) -> Result<Option<Container>> {
        match self.docker.inspect_container(id, None).await {
            Ok(raw) => Ok(Some(raw.try_into()?)),
            Err(Error::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(None),
            Err(error) => Err(error).context("inspect Docker container"),
        }
    }

    async fn list_labeled(&self, filters: Vec<String>) -> Result<Vec<Container>> {
        let options = ListContainersOptionsBuilder::default()
            .all(true)
            .filters(&HashMap::from([("label", filters)]))
            .build();
        let mut found = Vec::new();
        for item in self
            .docker
            .list_containers(Some(options))
            .await
            .context("list managed containers")?
        {
            let id = item.id.context("Docker inventory omitted container ID")?;
            // Disappearance during an inventory is uncertain; repeat before admitting work.
            found.push(
                self.lookup(&id)
                    .await?
                    .context("container disappeared while reading Docker inventory")?,
            );
        }
        Ok(found)
    }

    pub async fn list_owned(&self, installation: Uuid) -> Result<Vec<Container>> {
        self.list_labeled(vec![format!("{INSTALLATION_LABEL}={installation}")])
            .await
    }

    pub async fn inspect(
        &self,
        identity: &Identity,
        saved_id: Option<&str>,
    ) -> Result<Option<Container>> {
        if let Some(id) = saved_id {
            let container = self
                .lookup(id)
                .await?
                .context("persisted Docker ID is missing; ownership is uncertain")?;
            ensure!(
                container.id == id && identity.matches(&container),
                "persisted Docker ID has conflicting name or labels"
            );
            return Ok(Some(container));
        }

        let mut labeled = self
            .list_labeled(
                identity
                    .labels()
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect(),
            )
            .await?;
        let named = self.lookup(&identity.name()).await?;
        ensure!(labeled.len() <= 1, "multiple containers claim this attempt");
        match (named, labeled.pop()) {
            (None, None) => Ok(None),
            (Some(named), Some(labeled)) if named.id == labeled.id && identity.matches(&named) => {
                Ok(Some(named))
            }
            _ => bail!("Docker name and label discovery disagree; ownership is uncertain"),
        }
    }

    async fn owned(&self, identity: &Identity, id: &str) -> Result<Container> {
        self.inspect(identity, Some(id))
            .await?
            .context("managed container missing")
    }

    /// Revalidate a recorded provider container immediately before a live operation.
    pub async fn live_target(&self, identity: &Identity, id: &str) -> Result<Container> {
        let current = self.owned(identity, id).await?;
        verify_live_target(identity, id, &current)?;
        Ok(current)
    }

    pub async fn ensure_created(&self, identity: &Identity, spec: &JobSpec) -> Result<Container> {
        self.ensure_container(identity, spec.create_body(identity)?)
            .await
    }

    async fn ensure_container(
        &self,
        identity: &Identity,
        body: ContainerCreateBody,
    ) -> Result<Container> {
        let _guard = self.lifecycle.lock().await;
        let image = body
            .image
            .clone()
            .context("managed container lacks an image")?;
        let fingerprint = body
            .labels
            .as_ref()
            .and_then(|labels| labels.get(SPEC_LABEL))
            .cloned()
            .context("managed container lacks a job fingerprint")?;
        let container = if let Some(existing) = self.inspect(identity, None).await? {
            existing
        } else {
            let options = CreateContainerOptionsBuilder::default()
                .name(&identity.name())
                .build();
            match self.docker.create_container(Some(options), body).await {
                Ok(response) => self.owned(identity, &response.id).await?,
                Err(Error::DockerResponseServerError {
                    status_code: 409, ..
                }) => self
                    .inspect(identity, None)
                    .await?
                    .context("conflicting Docker create without a matching attempt")?,
                Err(error) => return Err(error).context("create managed container"),
            }
        };
        ensure!(
            container.image_id == image && container.labels.get(SPEC_LABEL) == Some(&fingerprint),
            "existing container differs from the recorded launch specification"
        );
        Ok(container)
    }

    pub async fn start(&self, identity: &Identity, id: &str) -> Result<Container> {
        let _guard = self.lifecycle.lock().await;
        let current = self.owned(identity, id).await?;
        if current.phase == Phase::Created {
            self.docker
                .start_container(id, None)
                .await
                .context("start managed container")?;
            return self.owned(identity, id).await;
        }
        Ok(current)
    }

    pub(super) async fn stop_locked(
        &self,
        identity: &Identity,
        id: &str,
        grace: u64,
    ) -> Result<Container> {
        let current = self.owned(identity, id).await?;
        match current.phase {
            Phase::Created | Phase::Exited { .. } => return Ok(current),
            Phase::Paused => bail!(
                "container is paused without a confirmed copy pause release; refusing to unpause"
            ),
            Phase::Running | Phase::Restarting | Phase::Stopping => (),
            _ => bail!("cannot confirm container is stoppable: {:?}", current.phase),
        }
        let options = StopContainerOptionsBuilder::default()
            .t(grace.try_into()?)
            .build();
        self.docker
            .stop_container(id, Some(options))
            .await
            .context("stop managed container")?;
        let after = self.owned(identity, id).await?;
        ensure!(
            matches!(after.phase, Phase::Exited { .. }),
            "stop returned before confirmed container exit"
        );
        Ok(after)
    }

    pub async fn logs(&self, identity: &Identity, id: &str) -> Result<JobLogs> {
        let current = self.owned(identity, id).await?;
        ensure!(
            matches!(current.phase, Phase::Exited { .. }),
            "log collection requires confirmed exit"
        );
        let options = LogsOptionsBuilder::default()
            .stdout(true)
            .stderr(true)
            .build();
        let mut logs = self.docker.logs(id, Some(options));
        let mut output = JobLogs::default();
        while let Some(frame) = logs
            .try_next()
            .await
            .context("read managed container logs")?
        {
            match frame {
                LogOutput::StdOut { message } | LogOutput::Console { message } => {
                    output.stdout.extend(message)
                }
                LogOutput::StdErr { message } => output.stderr.extend(message),
                LogOutput::StdIn { .. } => bail!("unexpected stdin frame in container logs"),
            }
        }
        Ok(output)
    }

    pub async fn remove_created(&self, identity: &Identity, id: &str) -> Result<()> {
        self.remove(identity, id, true, false).await
    }

    pub async fn remove_exited(&self, identity: &Identity, id: &str) -> Result<()> {
        self.remove(identity, id, false, false).await
    }

    async fn remove(
        &self,
        identity: &Identity,
        id: &str,
        never_started: bool,
        volumes: bool,
    ) -> Result<()> {
        let _guard = self.lifecycle.lock().await;
        let Some(container) = self.lookup(id).await? else {
            return Ok(());
        };
        ensure!(
            container.id == id && identity.matches(&container),
            "refusing removal of unowned container"
        );
        ensure!(
            if never_started {
                container.phase == Phase::Created
            } else {
                matches!(container.phase, Phase::Exited { .. })
            },
            "refusing removal in {:?} state",
            container.phase
        );
        self.docker
            .remove_container(
                id,
                Some(RemoveContainerOptionsBuilder::new().v(volumes).build()),
            )
            .await
            .context("remove managed container")?;
        ensure!(
            self.lookup(id).await?.is_none(),
            "container removal was not confirmed"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_target_requires_recorded_id_name_labels_and_running_phase() -> Result<()> {
        let identity = Identity {
            installation: Uuid::new_v4(),
            issue: Uuid::new_v4(),
            attempt: Uuid::new_v4(),
        };
        let mut container = Container {
            id: "recorded".into(),
            name: identity.name(),
            image_id: "image".into(),
            labels: identity.labels(),
            phase: Phase::Running,
        };
        verify_live_target(&identity, "recorded", &container)?;
        assert!(verify_live_target(&identity, "different", &container).is_err());
        container.name = "different".into();
        assert!(verify_live_target(&identity, "recorded", &container).is_err());
        container.name = identity.name();
        container
            .labels
            .insert(ISSUE_LABEL.into(), Uuid::new_v4().to_string());
        assert!(verify_live_target(&identity, "recorded", &container).is_err());
        container.labels = identity.labels();
        container.phase = Phase::Stopping;
        assert!(verify_live_target(&identity, "recorded", &container).is_err());
        Ok(())
    }

    #[test]
    fn workflow_mounts_extend_the_existing_job_fingerprint() -> Result<()> {
        let mut job = JobSpec {
            workspace: "/work/issue".into(),
            image: format!("sha256:{}", "a".repeat(64)),
            argv: vec!["codex".into()],
            env: BTreeMap::from([("HOME".into(), "/home/verkstad".into())]),
            user: "1000:1000".into(),
            memory_bytes: Some(1024),
            nano_cpus: Some(1_000_000_000),
            network_disabled: false,
            extra_mounts: Vec::new(),
            workflow_mounts: Vec::new(),
            codex_auth: None,
        };
        let established = serde_json::to_vec(&(
            &job.workspace,
            &job.image,
            &job.argv,
            job.env.keys().collect::<Vec<_>>(),
            &job.user,
            job.memory_bytes,
            job.nano_cpus,
            job.network_disabled,
            &job.extra_mounts,
        ))?;
        let original = job.fingerprint()?;
        assert_eq!(original, crate::domain::sha256(&established));
        job.workflow_mounts.push(WorkflowVolume::Bind {
            source: "/work/shared".into(),
            target: "/mnt/shared".into(),
            read_only: true,
        });
        let read_only = job.fingerprint()?;
        assert_ne!(read_only, original);
        let WorkflowVolume::Bind {
            read_only: flag, ..
        } = &mut job.workflow_mounts[0];
        *flag = false;
        assert_ne!(job.fingerprint()?, read_only);
        Ok(())
    }
}
