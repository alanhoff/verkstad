//! Prepare the run's provider images before staging a provider turn.
use super::{
    coordinator::Coordinator,
    engine::{ATTEMPT_LABEL, Container, Identity, Phase, ProviderImage, SetupSpec},
    jobs::{redacted, resource_limits, retain},
    workspace::{JobMount, Workspace},
};
use crate::{
    config::{Environment, LoadedConfig, Profile, SetupScript, SetupUser},
    domain::sha256,
    scheduler::admission::{self, Attempt},
    store::Store,
};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{OptionalExtension, Row, params, types::Type};
use std::{collections::BTreeMap, fmt, os::unix::fs::MetadataExt};
use uuid::Uuid;

const STEP: &str = "SELECT id,issue_id,ordinal,spec_json,deadline_ms,
    docker_id,output_image,failure,cleaned FROM sandbox_steps";

#[derive(Debug)]
pub(super) struct PluginSetupFailure;

impl fmt::Display for PluginSetupFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("profile plugin setup failed")
    }
}

struct Step {
    id: String,
    issue_id: String,
    ordinal: i64,
    spec: SetupSpec,
    deadline_ms: Option<i64>,
    docker_id: Option<String>,
    output_image: Option<String>,
    failure: Option<String>,
    cleaned: bool,
}

impl Step {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        let spec: String = row.get(3)?;
        Ok(Self {
            id: row.get(0)?,
            issue_id: row.get(1)?,
            ordinal: row.get(2)?,
            spec: serde_json::from_str(&spec).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(3, Type::Text, Box::new(error))
            })?,
            deadline_ms: row.get(4)?,
            docker_id: row.get(5)?,
            output_image: row.get(6)?,
            failure: row.get(7)?,
            cleaned: row.get(8)?,
        })
    }

    fn identity(&self, coord: &Coordinator) -> Result<Identity> {
        Ok(Identity {
            installation: coord.installation,
            issue: self.issue_id.parse()?,
            attempt: self.id.parse()?,
        })
    }

    fn matches(&self, identity: &Identity, container: &Container) -> Result<bool> {
        Ok(self.docker_id.as_ref().is_none_or(|id| id == &container.id)
            && self.spec.matches(identity, container)?)
    }

    async fn inspect(&self, coord: &Coordinator) -> Result<Option<Container>> {
        let identity = self.identity(coord)?;
        let container = coord.engine.inspect(&identity, None).await?;
        if let Some(container) = &container {
            ensure!(
                self.matches(&identity, container)?,
                "setup container differs from its recorded intent"
            );
        } else {
            ensure!(
                self.docker_id.is_none() || self.output_image.is_some() || self.failure.is_some(),
                "recorded setup container is missing, exit is uncertain"
            );
        }
        Ok(container)
    }

    async fn record_container(&mut self, store: &Store, id: &str) -> Result<()> {
        if self.docker_id.is_none() {
            let step = self.id.clone();
            let container = id.to_owned();
            store
                .transaction(move |tx| {
                    tx.execute(
                        "UPDATE sandbox_steps SET docker_id=?2 WHERE id=?1",
                        params![step, container],
                    )?;
                    Ok(())
                })
                .await?;
            self.docker_id = Some(id.to_owned());
        }
        Ok(())
    }

    async fn commit(&mut self, coord: &Coordinator, container: &Container) -> Result<()> {
        let image = coord
            .engine
            .commit_setup(&self.identity(coord)?, &self.spec, &container.id)
            .await?;
        let (id, digest) = (self.id.clone(), image.clone());
        coord
            .store
            .transaction(move |tx| {
                tx.execute(
                    "UPDATE sandbox_steps SET output_image=?2 WHERE id=?1",
                    params![id, digest],
                )?;
                Ok(())
            })
            .await?;
        self.output_image = Some(image);
        Ok(())
    }

    async fn fail(&mut self, store: &Store, message: String) -> Result<()> {
        let (id, detail) = (self.id.clone(), message.clone());
        store
            .transaction(move |tx| {
                tx.execute(
                    "UPDATE sandbox_steps SET failure=?2 WHERE id=?1",
                    params![id, detail],
                )?;
                Ok(())
            })
            .await?;
        self.failure = Some(message);
        Ok(())
    }

    async fn remove_container(&mut self, coord: &Coordinator, grace: u64) -> Result<()> {
        if self.cleaned {
            return Ok(());
        }
        ensure!(
            self.output_image.is_some() || self.failure.is_some(),
            "setup outcome must be recorded before cleanup"
        );
        let identity = self.identity(coord)?;
        if let Some(current) = self.inspect(coord).await? {
            let stopped = coord.engine.stop(&identity, &current.id, grace).await?;
            coord.engine.remove_setup(&identity, &stopped).await?;
        }
        let id = self.id.clone();
        coord
            .store
            .transaction(move |tx| {
                tx.execute("UPDATE sandbox_steps SET cleaned=1 WHERE id=?1", [id])?;
                Ok(())
            })
            .await?;
        self.cleaned = true;
        Ok(())
    }
}

async fn latest(store: &Store, attempt: &Attempt) -> Result<Option<Step>> {
    let id = attempt.id.clone();
    store
        .call(move |db| {
            Ok(db
                .query_row(
                    &format!("{STEP} WHERE attempt_id=? ORDER BY ordinal DESC LIMIT 1"),
                    [id],
                    Step::read,
                )
                .optional()?)
        })
        .await
}

pub(super) async fn owns_container(coord: &Coordinator, container: &Container) -> Result<bool> {
    let Some(id) = container.labels.get(ATTEMPT_LABEL).cloned() else {
        return Ok(false);
    };
    let step = coord
        .store
        .call(move |db| {
            Ok(db
                .query_row(
                    &format!("{STEP} WHERE id=? AND cleaned=0"),
                    [id],
                    Step::read,
                )
                .optional()?)
        })
        .await?;
    match step {
        Some(step) => step.matches(&step.identity(coord)?, container),
        None => Ok(false),
    }
}

pub(super) async fn needs_recovery(coord: &Coordinator, attempt: &Attempt) -> Result<bool> {
    let Some(step) = latest(&coord.store, attempt).await?.filter(|s| !s.cleaned) else {
        return Ok(false);
    };
    Ok(step.output_image.is_some()
        || step.failure.is_some()
        || step.inspect(coord).await?.is_some())
}

fn successful_exit(container: &Container) -> bool {
    matches!(&container.phase, Phase::Exited { code: 0, oom_killed: false, error, .. } if error.is_empty())
}

pub(super) async fn interrupt(
    coord: &Coordinator,
    cfg: &LoadedConfig,
    attempt: &Attempt,
    reason: &str,
) -> Result<()> {
    let Some(mut step) = latest(&coord.store, attempt).await?.filter(|s| !s.cleaned) else {
        return Ok(());
    };
    if step.output_image.is_none() && step.failure.is_none() {
        if let Some(container) = step.inspect(coord).await?.filter(successful_exit) {
            step.commit(coord, &container).await?;
        } else {
            step.fail(&coord.store, format!("sandbox setup interrupted: {reason}"))
                .await?;
        }
    }
    step.remove_container(coord, cfg.main.runtime.shutdown_grace_seconds)
        .await
}

struct Preparation<'a> {
    coord: &'a Coordinator,
    cfg: &'a LoadedConfig,
    env: &'a Environment,
    attempt: &'a Attempt,
    ws: &'a Workspace,
    now: i64,
}

impl Preparation<'_> {
    async fn begin(
        &self,
        profile: &Profile,
        (base_image, parent): (&str, &str),
        ordinal: i64,
        bytes: &[u8],
        run_as: SetupUser,
        profile_home: Option<(&str, JobMount)>,
    ) -> Result<Step> {
        let id = Uuid::new_v4();
        let metadata = std::fs::metadata(&self.ws.root)?;
        let user = match run_as {
            SetupUser::User => format!("{}:{}", metadata.uid(), metadata.gid()),
            SetupUser::Root => "0:0".into(),
        };
        let (memory_bytes, nano_cpus) = resource_limits(profile)?;
        let home_id = profile_home.as_ref().map_or("", |(id, _)| *id).to_owned();
        let spec = SetupSpec {
            image: parent.into(),
            script: self.ws.setup_script(id),
            script_sha256: sha256(bytes),
            user,
            memory_bytes,
            nano_cpus,
            profile_home: profile_home.map(|(_, home)| (profile.provider, home)),
        };
        let deadline = profile
            .job_timeout_seconds
            .or(self.cfg.main.runtime.default_job_timeout_seconds)
            .map(i64::try_from)
            .transpose()?
            .map(|seconds| {
                self.attempt
                    .created_at_ms
                    .saturating_add(seconds.saturating_mul(1000))
            });
        let (id, issue_id, attempt_id, base, manifest) = (
            id.to_string(),
            self.attempt.issue_id.clone(),
            self.attempt.id.clone(),
            base_image.to_owned(),
            serde_json::to_string(&spec)?,
        );
        let step_id = id.clone();
        self.coord.store.transaction(move |tx| {
            let changed = tx.execute(
                "INSERT INTO sandbox_steps(id,issue_id,attempt_id,base_image,ordinal,spec_json,deadline_ms,profile_home)
                 SELECT ?1,issue_id,attempt_id,?4,?5,?6,?7,?8 FROM workspace_claims
                 WHERE issue_id=?2 AND attempt_id=?3",
                params![step_id, issue_id, attempt_id, base, ordinal, manifest, deadline, home_id],
            )?;
            ensure!(changed == 1, "sandbox setup requires the active workspace claim");
            Ok(())
        }).await?;
        Ok(Step {
            id,
            issue_id: self.attempt.issue_id.clone(),
            ordinal,
            spec,
            deadline_ms: deadline,
            docker_id: None,
            output_image: None,
            failure: None,
            cleaned: false,
        })
    }

    async fn advance(&self, step: &mut Step, bytes: &[u8], name: &str) -> Result<Option<String>> {
        let grace = self.cfg.main.runtime.shutdown_grace_seconds;
        if step.output_image.is_some() || step.failure.is_some() {
            step.remove_container(self.coord, grace).await?;
            if let Some(failure) = &step.failure {
                bail!("{failure}");
            }
            return Ok(step.output_image.clone());
        }
        let existing = step.inspect(self.coord).await?;
        if step
            .deadline_ms
            .is_some_and(|deadline| deadline <= self.now)
            && !existing
                .as_ref()
                .is_some_and(|c| matches!(c.phase, Phase::Exited { .. }))
        {
            let message = format!("sandbox setup {name} timed out");
            step.fail(&self.coord.store, message.clone()).await?;
            step.remove_container(self.coord, grace).await?;
            bail!("{message}");
        }
        let identity = step.identity(self.coord)?;
        let container = if let Some(container) = existing {
            container
        } else {
            ensure!(
                sha256(bytes) == step.spec.script_sha256,
                "pinned setup script differs from recorded input"
            );
            ensure!(
                self.ws.stage_setup(identity.attempt, bytes)? == step.spec.script,
                "staged setup script path differs from recorded input"
            );
            if !admission::launch_still_valid(&self.coord.store, &self.attempt.id).await? {
                return Ok(None);
            }
            self.coord
                .engine
                .ensure_setup(&identity, &step.spec)
                .await?
        };
        step.record_container(&self.coord.store, &container.id)
            .await?;
        match container.phase {
            Phase::Created => {
                if admission::launch_still_valid(&self.coord.store, &self.attempt.id).await?
                    && let Err(error) = self.coord.engine.start(&identity, &container.id).await
                {
                    if matches!(
                        error.downcast_ref::<bollard::errors::Error>(),
                        Some(bollard::errors::Error::DockerResponseServerError { .. })
                    ) && step
                        .inspect(self.coord)
                        .await?
                        .is_some_and(|c| c.phase == Phase::Created)
                    {
                        let message = redacted(
                            self.env,
                            self.cfg,
                            &format!("start sandbox setup {name}: {error:#}"),
                        );
                        step.fail(&self.coord.store, message.clone()).await?;
                        step.remove_container(self.coord, grace).await?;
                        bail!("{message}");
                    }
                    return Err(error).context("start sandbox setup");
                }
                Ok(None)
            }
            Phase::Running | Phase::Paused | Phase::Restarting | Phase::Stopping => Ok(None),
            Phase::Exited { .. } if successful_exit(&container) => {
                step.commit(self.coord, &container).await?;
                step.remove_container(self.coord, grace).await?;
                Ok(step.output_image.clone())
            }
            Phase::Exited {
                code,
                oom_killed,
                ref error,
                ..
            } => {
                let logs = self.coord.engine.logs(&identity, &container.id).await?;
                for (name, bytes) in [
                    ("setup.stdout.log", logs.stdout),
                    ("setup.stderr.log", logs.stderr),
                ] {
                    let content = redacted(self.env, self.cfg, &String::from_utf8_lossy(&bytes));
                    retain(
                        &self.coord.store,
                        self.ws,
                        self.attempt,
                        name,
                        content.as_bytes(),
                    )?;
                }
                let message = redacted(
                    self.env,
                    self.cfg,
                    &format!(
                        "sandbox setup {name} exited with {code} (OOM: {oom_killed}): {error}",
                    ),
                );
                step.fail(&self.coord.store, message.clone()).await?;
                step.remove_container(self.coord, grace).await?;
                bail!("{message}");
            }
            _ => bail!(
                "cannot determine the state of sandbox setup container {}",
                container.id
            ),
        }
    }

    async fn plugins(
        &self,
        profile: &Profile,
        image: &str,
        ordinal: i64,
    ) -> Result<Option<(String, String)>> {
        let arguments =
            serde_json::to_string(&(&profile.executable, profile.provider, &profile.plugins))?;
        let home = format!(
            "profile-{}",
            sha256(&serde_json::to_vec(&(
                &self.attempt.profile_id,
                image,
                &arguments
            ))?)
        );
        let source = include_str!("plugin_setup.js");
        let bytes = format!(
            "{source}\ninstallPlugins(...{arguments}).catch(error => {{ console.error(error.message); process.exitCode = 1; }});\n"
        );
        let (issue, attempt, base, key) = (
            self.attempt.issue_id.clone(),
            self.attempt.id.clone(),
            image.to_owned(),
            home.clone(),
        );
        let previous = self.coord.store.call(move |db| {
            Ok(db.query_row(
                &format!("{STEP} WHERE issue_id=?1 AND base_image=?2 AND profile_home=?3 AND (output_image IS NOT NULL OR attempt_id=?4)"),
                params![issue, base, key, attempt], Step::read,
            ).optional()?)
        }).await?;
        let mut step = match previous {
            Some(step) => step,
            None => {
                let mount = self.ws.provider_home(profile.provider, &home)?;
                self.begin(
                    profile,
                    (image, image),
                    ordinal,
                    bytes.as_bytes(),
                    SetupUser::User,
                    Some((&home, mount)),
                )
                .await?
            }
        };
        let name = format!("plugins for profile {}", self.attempt.profile_id);
        Ok(self
            .advance(&mut step, bytes.as_bytes(), &name)
            .await?
            .map(|image| (image, home)))
    }
}

pub(super) async fn prepare(
    coord: &Coordinator,
    (cfg, pinned): (&LoadedConfig, &LoadedConfig),
    env: &Environment,
    (attempt, ws): (&Attempt, &Workspace),
    profile: &Profile,
    scripts: &[SetupScript],
    now: i64,
) -> Result<Option<(ProviderImage, Option<String>)>> {
    let active = attempt.id.clone();
    let prior = coord
        .store
        .call(move |db| {
            Ok(db.query_row(
            "SELECT base_image FROM sandbox_steps WHERE attempt_id=? ORDER BY ordinal LIMIT 1",
            [active],
            |row| row.get::<_, String>(0),
        ).optional()?)
        })
        .await?;
    let mut image = coord
        .engine
        .provider_image(prior.as_deref().unwrap_or(&profile.image))
        .await?;
    if image.provider != profile.provider.name() {
        let message = "sandbox base image provider differs from the profile";
        if prior.is_some() {
            interrupt(coord, cfg, attempt, message).await?;
        }
        bail!("{message}");
    }
    let base = image.id.clone();
    let (issue, active, selected) = (attempt.issue_id.clone(), attempt.id.clone(), base.clone());
    let mut steps = coord.store.call(move |db| {
        let mut statement = db.prepare(&format!(
            "{STEP} WHERE issue_id=?1 AND base_image=?2 AND profile_home='' AND (output_image IS NOT NULL OR attempt_id=?3)"
        ))?;
        Ok(statement.query_map(params![issue,selected,active], Step::read)?
            .map(|result| result.map(|step| (step.ordinal, step)))
            .collect::<rusqlite::Result<BTreeMap<_, _>>>()?)
    }).await?;
    let preparation = Preparation {
        coord,
        cfg,
        env,
        attempt,
        ws,
        now,
    };
    for (index, script) in scripts.iter().enumerate() {
        let ordinal = i64::try_from(index)?;
        let bytes = pinned
            .assets
            .get(&script.file)
            .context("pinned setup script is missing")?;
        let mut step = if let Some(step) = steps.remove(&ordinal) {
            ensure!(
                step.spec.image == image.id,
                "sandbox setup image chain differs from recorded progress"
            );
            step
        } else {
            preparation
                .begin(
                    profile,
                    (&base, &image.id),
                    ordinal,
                    bytes,
                    script.run_as,
                    None,
                )
                .await?
        };
        let Some(digest) = preparation
            .advance(&mut step, bytes, &script.file.to_string_lossy())
            .await?
        else {
            return Ok(None);
        };
        image.id = digest;
    }
    if profile.plugins.is_empty() {
        return Ok(Some((image, None)));
    }
    let Some((digest, home)) = preparation
        .plugins(profile, &image.id, i64::try_from(scripts.len())?)
        .await
        .context(PluginSetupFailure)?
    else {
        return Ok(None);
    };
    image.id = digest;
    Ok(Some((image, Some(home))))
}

pub(crate) async fn cleanup_issue(coord: &Coordinator, issue: Uuid) -> Result<()> {
    let id = issue.to_string();
    let steps = coord
        .store
        .call(move |db| {
            let mut statement =
                db.prepare(&format!("{STEP} WHERE issue_id=? ORDER BY ordinal DESC"))?;
            Ok(statement
                .query_map([id], Step::read)?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await?;
    for step in steps {
        ensure!(
            step.cleaned,
            "issue still owns an unreconciled sandbox setup"
        );
        if let Some(digest) = &step.output_image {
            coord
                .engine
                .remove_setup_image(&step.identity(coord)?, &step.spec, digest)
                .await?;
        }
    }
    let id = issue.to_string();
    coord
        .store
        .transaction(move |tx| {
            tx.execute("DELETE FROM sandbox_steps WHERE issue_id=?", [id])?;
            Ok(())
        })
        .await
}

#[cfg(test)]
mod tests;
