//! Reconcile durable turn intents with containers on the configured Docker daemon.
use super::engine::{Container, Engine, Identity, JobSpec, Phase};
use crate::config::{Environment, LoadedConfig};
use crate::scheduler::admission::{self, Attempt, LiveState};
use crate::store::Store;
use anyhow::{Context, Result, bail, ensure};
use chrono::Utc;
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

pub struct Coordinator {
    pub store: Store,
    pub engine: Engine,
    pub installation: Uuid,
}

#[derive(Default)]
pub struct Inventory {
    pub safe_to_admit: bool,
    pub missing_intents: Vec<Attempt>,
    pub created: Vec<(Attempt, Container)>,
    pub finalizing: Vec<(Attempt, Container)>,
}

fn record_inventory(
    tx: &Transaction<'_>,
    incidents: BTreeMap<String, String>,
    now: i64,
    complete_scan: bool,
) -> Result<()> {
    if complete_scan {
        tx.execute(
            "UPDATE runtime_incidents SET resolved_ms=? WHERE kind='inventory' AND resolved_ms IS NULL",
            [now],
        )?;
    }
    for (id, detail) in incidents {
        tx.execute(
            "INSERT INTO runtime_incidents(id,kind,detail,first_seen_ms,last_seen_ms)
             VALUES(?,'inventory',?,?,?) ON CONFLICT(id) DO UPDATE SET
            detail=excluded.detail,last_seen_ms=excluded.last_seen_ms,resolved_ms=NULL",
            params![format!("inventory/{id}"), detail, now, now],
        )?;
    }
    Ok(())
}

impl Coordinator {
    /// Serialize stop with the durable copy-pause fence for this exact attempt.
    pub(crate) async fn stop(
        &self,
        identity: &Identity,
        id: &str,
        grace: u64,
    ) -> Result<Container> {
        ensure!(
            identity.installation == self.installation,
            "installation differs from coordinator"
        );
        let _guard = self.engine.lifecycle_guard().await;
        let attempt = identity.attempt.to_string();
        let fenced: bool = self
            .store
            .call(move |db| {
                Ok(db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM copy_pauses WHERE attempt_id=?)",
                    [attempt],
                    |r| r.get(0),
                )?)
            })
            .await?;
        ensure!(
            !fenced,
            "copy pause requires reconciliation before stopping this turn"
        );
        self.engine.stop_locked(identity, id, grace).await
    }
    pub(crate) async fn connect(
        store: &Store,
        cfg: &LoadedConfig,
        env: &Environment,
    ) -> Result<Option<Self>> {
        let engine = match Engine::connect(&cfg.main.runtime.docker_host).await {
            Ok(engine) => engine,
            Err(error) => {
                let detail = env.redact(&format!("Unable to connect to Docker: {error:#}"));
                eprintln!("{}", json!({"event":"runtime_unavailable","error":detail}));
                store
                    .transaction(move |tx| {
                        record_inventory(
                            tx,
                            BTreeMap::from([("engine".into(), detail)]),
                            Utc::now().timestamp_millis(),
                            false,
                        )
                    })
                    .await?;
                return Ok(None);
            }
        };
        Ok(Some(Self::open(store.clone(), engine, cfg).await?))
    }

    pub async fn open(store: Store, engine: Engine, config: &LoadedConfig) -> Result<Self> {
        crate::config::snapshots::save(&store, config).await?;
        let installation = store.transaction(|tx| {
            tx.execute("INSERT INTO installation(singleton,id) VALUES(1,?) ON CONFLICT(singleton) DO NOTHING", [Uuid::new_v4().to_string()])?;
            let id: String = tx.query_row("SELECT id FROM installation WHERE singleton=1", [], |r|r.get(0))?;
            Ok(Uuid::parse_str(&id)?)
        }).await?;
        Ok(Self {
            store,
            engine,
            installation,
        })
    }

    pub fn identity(&self, attempt: &Attempt) -> Result<Identity> {
        Ok(Identity {
            installation: self.installation,
            issue: Uuid::parse_str(&attempt.issue_id)?,
            attempt: Uuid::parse_str(&attempt.id)?,
        })
    }

    pub async fn bind_spec(&self, attempt: &Attempt, spec: &JobSpec) -> Result<()> {
        ensure!(
            attempt.workspace_path == spec.workspace,
            "job mount differs from the registered workspace"
        );
        let labels = serde_json::to_string(&spec.expected_labels(&self.identity(attempt)?)?)?;
        let image = spec.image.clone();
        let id = attempt.id.clone();
        self.store.transaction(move |tx| {
            let changed = tx.execute("UPDATE attempts SET image_digest=?2,labels_json=?3
                 WHERE id=?1 AND state IN ('launch_intent','created','running','unknown','stopping','finalizing')
                   AND (image_digest IS NULL OR image_digest=?2)
                   AND (labels_json IS NULL OR labels_json=?3)
                   AND EXISTS(SELECT 1 FROM workspace_claims WHERE attempt_id=?1)", params![id,image,labels])?;
            ensure!(changed == 1,"job's image or launch specification differs from its durable intent");
            Ok(())
        }).await
    }

    async fn matches_launch(&self, attempt: &Attempt, observed: &Container) -> Result<bool> {
        let id = attempt.id.clone();
        let (image, labels) = self
            .store
            .call(move |db| {
                Ok(db.query_row(
                    "SELECT image_digest,labels_json FROM attempts WHERE id=?",
                    [id],
                    |row| {
                        Ok((
                            row.get::<_, Option<String>>(0)?,
                            row.get::<_, Option<String>>(1)?,
                        ))
                    },
                )?)
            })
            .await?;
        let Some(labels) = labels else {
            return Ok(false);
        };
        let required: BTreeMap<String, String> = serde_json::from_str(&labels)?;
        Ok(image.as_ref() == Some(&observed.image_id)
            && required
                .iter()
                .all(|(key, value)| observed.labels.get(key) == Some(value)))
    }

    /// Reconcile database intents against the installation's containers before admitting work.
    pub async fn inventory(&self, now: i64) -> Result<Inventory> {
        let owned = match self.engine.list_owned(self.installation).await {
            Ok(containers) => containers,
            Err(error) => {
                self.store
                    .transaction(move |tx| {
                        record_inventory(
                            tx,
                            BTreeMap::from([(
                                "engine".into(),
                                "Docker inventory unavailable".into(),
                            )]),
                            now,
                            false,
                        )
                    })
                    .await?;
                return Err(error).context("Docker inventory unavailable; retained all admissions");
            }
        };
        let mut inventory = Inventory::default();
        let mut seen = BTreeSet::new();
        let mut incidents = BTreeMap::new();
        for attempt in admission::list_live(&self.store).await? {
            let identity = self.identity(&attempt)?;
            let id = attempt.id.clone();
            let retired = self
                .store
                .call(move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT docker_id FROM abandoned_creations WHERE attempt_id=?",
                            [id],
                            |r| r.get::<_, String>(0),
                        )
                        .optional()?)
                })
                .await?;
            if let Some(docker_id) = retired {
                match self.engine.inspect(&identity, None).await {
                    Ok(Some(c)) if c.id == docker_id && c.phase == Phase::Created => {
                        self.engine.remove_created(&identity, &c.id).await?;
                        seen.insert(c.id);
                    }
                    Ok(None) => (),
                    _ => {
                        incidents.insert(
                            attempt.id.clone(),
                            format!(
                                "Cannot confirm retirement of never-started container {docker_id}"
                            ),
                        );
                        continue;
                    }
                }
                admission::retire_unstarted(&self.store, &attempt.id, now).await?;
                continue;
            }
            match self
                .engine
                .inspect(&identity, attempt.docker_id.as_deref())
                .await
            {
                Ok(Some(container)) => {
                    seen.insert(container.id.clone());
                    if !self.matches_launch(&attempt, &container).await? {
                        incidents.insert(attempt.id.clone(), format!("Image or labels disagree with the durable launch specification for {}",attempt.container_name));
                        continue;
                    }
                    self.reflect(&attempt, &container, now).await?;
                    match &container.phase {
                        Phase::Created => inventory.created.push((attempt, container)),
                        Phase::Exited { .. } => inventory.finalizing.push((attempt, container)),
                        _ => (),
                    }
                }
                Ok(None) if attempt.state == "launch_intent" && attempt.docker_id.is_none() => {
                    inventory.missing_intents.push(attempt);
                }
                Ok(None) | Err(_) => {
                    // A missing known container cannot tell us its exit result or external effects.
                    incidents.insert(
                        attempt.id.clone(),
                        format!(
                            "Unable to establish ownership and exit state for {}",
                            attempt.container_name
                        ),
                    );
                }
            }
        }
        for container in owned {
            if seen.contains(&container.id) {
                continue;
            }
            if super::sandbox::owns_container(self, &container).await? {
                continue;
            }
            // A crash after SQLite acceptance but before Docker removal leaves a known stopped producer.
            let id = container.id.clone();
            let finalized = self.store.call(move |conn| {
                Ok(conn.query_row("SELECT state IN ('succeeded','failed','cancelled') FROM attempts WHERE docker_id=?", [id], |row|row.get::<_,bool>(0)).optional()?.unwrap_or(false))
            }).await?;
            if !(finalized && matches!(container.phase, Phase::Exited { .. })) {
                incidents.insert(
                    container.id.clone(),
                    format!(
                        "Reconcile unclaimed container {} ({})",
                        container.name, container.id
                    ),
                );
            }
        }
        inventory.safe_to_admit = incidents.is_empty();
        self.store
            .transaction(move |tx| record_inventory(tx, incidents, now, true))
            .await?;
        Ok(inventory)
    }

    async fn reflect(&self, attempt: &Attempt, container: &Container, now: i64) -> Result<()> {
        let state = match &container.phase {
            Phase::Created => LiveState::Created,
            Phase::Running => LiveState::Running,
            Phase::Paused => LiveState::Paused,
            Phase::Stopping => LiveState::Stopping,
            Phase::Restarting | Phase::Removing | Phase::Unknown => LiveState::Unknown,
            Phase::Exited {
                code,
                oom_killed,
                error,
                finished_at,
            } => {
                // The producer can have completed before the id returned by Docker reached SQLite.
                if attempt.docker_id.is_none() {
                    admission::observe_container(
                        &self.store,
                        &attempt.id,
                        LiveState::Created,
                        Some(&container.id),
                        now,
                    )
                    .await?;
                }
                return admission::confirm_exit(&self.store,&attempt.id,&json!({"docker_id":container.id,"exit_code":code,"oom_killed":oom_killed,"error":error,"finished_at":finished_at}),now).await;
            }
        };
        admission::observe_container(&self.store, &attempt.id, state, Some(&container.id), now)
            .await
    }

    async fn discard_created(
        &self,
        attempt: &Attempt,
        identity: &Identity,
        container: &Container,
        now: i64,
    ) -> Result<()> {
        let id = attempt.id.clone();
        let docker_id = container.id.clone();
        self.store.transaction(move |tx| {
            tx.execute("INSERT INTO abandoned_creations(attempt_id,docker_id,approved_at_ms) VALUES(?,?,?) ON CONFLICT(attempt_id) DO NOTHING",params![id,docker_id,now])?;
            let expected:String=tx.query_row("SELECT docker_id FROM abandoned_creations WHERE attempt_id=?", [id],|r|r.get(0))?;
            ensure!(expected==docker_id,"retirement Docker ID changed");
            Ok(())
        }).await?;
        self.engine.remove_created(identity, &container.id).await
    }

    pub(super) async fn discard_unstarted(&self, attempt: &Attempt, now: i64) -> Result<()> {
        let identity = self.identity(attempt)?;
        match self
            .engine
            .inspect(&identity, attempt.docker_id.as_deref())
            .await?
        {
            Some(container) if container.phase == Phase::Created => {
                self.discard_created(attempt, &identity, &container, now)
                    .await?
            }
            None if attempt.docker_id.is_none() => (),
            _ => bail!("cannot establish that attempt {} never started", attempt.id),
        }
        admission::retire_unstarted(&self.store, &attempt.id, now).await
    }

    pub async fn ensure_started(&self, attempt: &Attempt, spec: &JobSpec, now: i64) -> Result<()> {
        let identity = self.identity(attempt)?;
        ensure!(
            identity.name() == attempt.container_name,
            "persisted container name differs from attempt identity"
        );
        self.bind_spec(attempt, spec).await?;
        let observed = self
            .engine
            .inspect(&identity, attempt.docker_id.as_deref())
            .await?;
        if let Some(ref existing) = observed
            && !matches!(existing.phase, Phase::Created)
        {
            ensure!(
                self.matches_launch(attempt, existing).await?,
                "observed container differs from bound job specification"
            );
            return self.reflect(attempt, existing, now).await;
        }
        if !admission::launch_still_valid(&self.store, &attempt.id).await? {
            if let Some(existing) = observed {
                self.discard_created(attempt, &identity, &existing, now)
                    .await?;
            } else if attempt.docker_id.is_some() {
                bail!(
                    "missing recorded Docker id for {}, retaining ownership",
                    attempt.id
                );
            }
            return admission::retire_unstarted(&self.store, &attempt.id, now).await;
        }
        ensure!(
            observed.is_some() || attempt.docker_id.is_none(),
            "recorded container is missing"
        );
        let held = self
            .store
            .call(|db| {
                Ok(db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM runtime_incidents WHERE resolved_ms IS NULL)",
                    [],
                    |row| row.get::<_, bool>(0),
                )?)
            })
            .await?;
        ensure!(
            !held,
            "container launch is suspended pending reconciliation"
        );
        let container = self.engine.ensure_created(&identity, spec).await?;
        self.reflect(attempt, &container, now).await?;
        if matches!(container.phase, Phase::Created) {
            // A control request can arrive while Docker creates the container.
            if !admission::launch_still_valid(&self.store, &attempt.id).await? {
                self.discard_created(attempt, &identity, &container, now)
                    .await?;
                return admission::retire_unstarted(&self.store, &attempt.id, now).await;
            }
            let started = self.engine.start(&identity, &container.id).await?;
            self.reflect(attempt, &started, now).await?;
        }
        Ok(())
    }
}
