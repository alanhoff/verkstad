use super::*;
use crate::config::Provider;
use bollard::{
    models::{ContainerConfig, HealthConfig},
    query_parameters::{CommitContainerOptionsBuilder, RemoveImageOptionsBuilder},
};
use serde::Deserialize;

const IMAGE_REPO: &str = "verkstad-sandbox";
const SCRIPT_TARGET: &str = "/run/verkstad-setup/script";

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::runtime) struct SetupSpec {
    pub image: String,
    pub script: PathBuf,
    pub script_sha256: String,
    pub user: String,
    pub memory_bytes: i64,
    pub nano_cpus: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_home: Option<(Provider, JobMount)>,
}

impl SetupSpec {
    fn labels(&self, identity: &Identity) -> Result<BTreeMap<String, String>> {
        let mut labels = identity.labels();
        labels.insert(
            SPEC_LABEL.into(),
            crate::domain::sha256(&serde_json::to_vec(self)?),
        );
        Ok(labels)
    }

    pub(in crate::runtime) fn matches(
        &self,
        identity: &Identity,
        container: &Container,
    ) -> Result<bool> {
        Ok(identity.matches(container)
            && container.image_id == self.image
            && self
                .labels(identity)?
                .iter()
                .all(|(k, v)| container.labels.get(k) == Some(v)))
    }

    fn create_body(&self, identity: &Identity) -> Result<ContainerCreateBody> {
        validate_image(&self.image)?;
        let source = self
            .script
            .canonicalize()
            .context("resolve staged setup script")?;
        ensure!(
            source == self.script && source.is_file(),
            "invalid staged setup script"
        );
        let (uid, gid) = self
            .user
            .split_once(':')
            .context("setup user requires numeric UID:GID")?;
        let ids = (uid.parse::<u32>()?, gid.parse::<u32>()?);
        let root = ids == (0, 0);
        ensure!(root || (ids.0 != 0 && ids.1 != 0), "invalid setup user");
        ensure!(
            self.memory_bytes > 0 && self.nano_cpus > 0,
            "invalid setup resource limit"
        );
        let mut mounts = vec![bind(&source, SCRIPT_TARGET, true)?];
        let mut env = vec![if root {
            "HOME=/root".into()
        } else {
            "HOME=/home/verkstad".into()
        }];
        if let Some((provider, home)) = &self.profile_home {
            let private = source
                .parent()
                .and_then(Path::parent)
                .context("missing setup workspace")?;
            let directory = home.validated_source(identity.attempt, private)?;
            mounts.push(bind(&directory, &home.target, home.read_only)?);
            env.push(format!("{}={}", provider.home_variable(), home.target));
        }
        let mut host_config = host_config(mounts, Some(self.memory_bytes), Some(self.nano_cpus));
        if root {
            // Use Docker's default container capabilities for package installation.
            host_config.cap_drop = None;
        }
        Ok(ContainerCreateBody {
            image: Some(self.image.clone()),
            user: Some(self.user.clone()),
            working_dir: Some("/workspace".into()),
            entrypoint: Some(vec![SCRIPT_TARGET.into()]),
            cmd: Some(Vec::new()),
            healthcheck: Some(HealthConfig {
                test: Some(vec!["NONE".into()]),
                ..Default::default()
            }),
            env: Some(env),
            labels: Some(self.labels(identity)?.into_iter().collect()),
            tty: Some(false),
            host_config: Some(host_config),
            ..Default::default()
        })
    }
}

impl Engine {
    pub(in crate::runtime) async fn ensure_setup(
        &self,
        identity: &Identity,
        spec: &SetupSpec,
    ) -> Result<Container> {
        self.ensure_container(identity, spec.create_body(identity)?)
            .await
    }

    pub(in crate::runtime) async fn commit_setup(
        &self,
        identity: &Identity,
        spec: &SetupSpec,
        id: &str,
    ) -> Result<String> {
        let _guard = self.lifecycle.lock().await;
        let container = self.owned(identity, id).await?;
        ensure!(
            spec.matches(identity, &container)?,
            "setup container specification differs"
        );
        ensure!(
            matches!(&container.phase, Phase::Exited { code: 0, oom_killed: false, error, .. } if error.is_empty()),
            "setup image requires a successful container exit"
        );
        if let Some(image) = self.setup_image(identity, spec).await? {
            return Ok(image);
        }
        let options = CommitContainerOptionsBuilder::new()
            .container(&container.id)
            .repo(IMAGE_REPO)
            .tag(&identity.attempt.simple().to_string())
            .pause(false)
            .build();
        let config = ContainerConfig {
            labels: Some(container.labels.into_iter().collect()),
            ..Default::default()
        };
        self.docker
            .commit_container(options, config)
            .await
            .context("commit prepared sandbox image")?;
        self.setup_image(identity, spec)
            .await?
            .context("committed sandbox image is missing")
    }

    async fn setup_image(&self, identity: &Identity, spec: &SetupSpec) -> Result<Option<String>> {
        let tag = format!("{IMAGE_REPO}:{}", identity.attempt.simple());
        match self.docker.inspect_image(&tag).await {
            Ok(image) => {
                let labels = image.config.and_then(|c| c.labels).unwrap_or_default();
                ensure!(
                    spec.labels(identity)?
                        .iter()
                        .all(|(k, v)| labels.get(k) == Some(v)),
                    "sandbox image tag {tag} has conflicting labels"
                );
                let digest = image.id.context("prepared sandbox image has no ID")?;
                validate_image(&digest)?;
                Ok(Some(digest))
            }
            Err(Error::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(None),
            Err(error) => Err(error).context("inspect prepared sandbox image"),
        }
    }

    pub(in crate::runtime) async fn remove_setup(
        &self,
        identity: &Identity,
        container: &Container,
    ) -> Result<()> {
        self.remove(
            identity,
            &container.id,
            container.phase == Phase::Created,
            true,
        )
        .await
    }

    pub(in crate::runtime) async fn remove_setup_image(
        &self,
        identity: &Identity,
        spec: &SetupSpec,
        expected: &str,
    ) -> Result<()> {
        let Some(digest) = self.setup_image(identity, spec).await? else {
            return Ok(());
        };
        ensure!(
            digest == expected,
            "sandbox image tag points to an unexpected image"
        );
        let tag = format!("{IMAGE_REPO}:{}", identity.attempt.simple());
        let options = RemoveImageOptionsBuilder::new().noprune(true).build();
        self.docker
            .remove_image(&tag, Some(options), None)
            .await
            .context("remove prepared sandbox image")?;
        Ok(())
    }
}
