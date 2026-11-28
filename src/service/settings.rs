use super::{Environment, LoadedConfig, Store};
use crate::{
    config::snapshots,
    control,
    integrations::{self, Source},
};
use anyhow::{Context, Result};
use chrono::Utc;
use futures_util::future::join_all;
use rusqlite::params;
use serde_json::json;
use std::{collections::BTreeMap, path::Path};

const CLEAN_CHECK_MS: i64 = 300_000;
const HELD_CHECK_MS: i64 = 30_000;

pub(super) struct EnabledSource {
    pub source: Box<dyn Source>,
    pub held: bool,
    check_at_ms: i64,
}

pub(super) type Sources = BTreeMap<String, EnabledSource>;

fn unchanged(old: &LoadedConfig, new: &LoadedConfig, workflow: &str) -> bool {
    old.snapshot["workflows"].get(workflow) == new.snapshot["workflows"].get(workflow)
        && old.snapshot["config"]["transport"] == new.snapshot["config"]["transport"]
}

fn open(
    cfg: &LoadedConfig,
    env: &Environment,
    mut selected: impl FnMut(&str) -> bool,
) -> Result<Sources> {
    cfg.validate_environment(env)?;
    for profile in cfg.main.profiles.values() {
        if let crate::config::ProfileAuth::StateDirectory { path, provider, .. } = &profile.auth {
            crate::runtime::workspace::validate_credential(path, *provider)
                .context("invalid configured provider login")?;
        }
    }
    cfg.workflows
        .iter()
        .filter(|(id, _)| selected(id))
        .map(|(id, workflow)| {
            let source = integrations::open(workflow, env, &cfg.main.transport)
                .with_context(|| format!("workflow {id} source"))?;
            Ok((
                id.clone(),
                EnabledSource {
                    source,
                    held: false,
                    check_at_ms: 0,
                },
            ))
        })
        .collect()
}

pub(super) async fn install(
    store: &Store,
    path: &Path,
    next: &LoadedConfig,
    prior: Option<&LoadedConfig>,
    env: &Environment,
    startup: bool,
) -> Result<Sources> {
    let mut sources = open(next, env, |id| {
        startup || prior.is_none_or(|old| !unchanged(old, next, id))
    })?;
    let checks = join_all(
        sources
            .iter_mut()
            .filter(|(id, _)| prior.is_none_or(|old| !unchanged(old, next, id)))
            .map(|(id, active)| async move {
                let findings = active.source.check().await;
                active.check_at_ms = Utc::now().timestamp_millis().saturating_add(CLEAN_CHECK_MS);
                (id, findings)
            }),
    )
    .await;
    let mut checked = Vec::new();
    let mut problems = Vec::new();
    for (id, check) in checks {
        match check {
            Ok(findings) if findings.is_empty() => checked.push(id.clone()),
            Ok(findings) => problems.extend(findings.into_iter().map(|finding| {
                let repair = if finding.fixable {
                    " (run verkstad doctor --fix)"
                } else {
                    ""
                };
                format!("workflow {id}: {}{repair}", finding.problem)
            })),
            Err(error) => problems.push(format!("workflow {id} source check: {error:#}")),
        }
    }
    anyhow::ensure!(problems.is_empty(), "{}", problems.join("; "));
    snapshots::install(
        store,
        next,
        path,
        &checked,
        startup,
        Utc::now().timestamp_millis(),
    )
    .await?;
    Ok(sources)
}

pub(super) async fn check_due(
    store: &Store,
    env: &Environment,
    sources: &mut Sources,
) -> Result<()> {
    let now = Utc::now().timestamp_millis();
    for result in join_all(sources.iter_mut().filter(|(_, active)| active.check_at_ms <= now)
        .map(|(id, active)| async move {
            match active.source.check().await {
                Ok(mut findings) => {
                    active.held = !findings.is_empty();
                    for finding in &mut findings {
                        finding.problem = env.redact(&finding.problem);
                        eprintln!("{}", json!({"event":"source_finding","workflow":id,"finding":finding}));
                    }
                    let id = id.clone();
                    let seen = Utc::now().timestamp_millis();
                    store.transaction(move |tx| {
                        tx.execute("DELETE FROM source_findings WHERE workflow_id=?", [&id])?;
                        for finding in findings {
                            tx.execute("INSERT INTO source_findings(workflow_id,problem,fixable,seen_ms)
                                VALUES(?,?,?,?) ON CONFLICT DO NOTHING",
                                params![id, finding.problem, finding.fixable, seen])?;
                        }
                        Ok(())
                    }).await?;
                }
                Err(error) => eprintln!("{}", json!({"event":"source_check_error","workflow":id,
                    "error":env.redact(&format!("{error:#}"))})),
            }
            let delay = if active.held { HELD_CHECK_MS } else { CLEAN_CHECK_MS };
            active.check_at_ms = Utc::now().timestamp_millis().saturating_add(delay);
            Ok::<_, anyhow::Error>(())
        })).await {
        result?;
    }
    Ok(())
}

pub(super) async fn reload(
    path: &Path,
    store: &Store,
    env: &Environment,
    cfg: &mut LoadedConfig,
    sources: &mut Sources,
) -> Result<serde_json::Value> {
    let next = match LoadedConfig::load(path) {
        Ok(next) => next,
        Err(err) => anyhow::bail!("{}", reject(store, env, None, &err).await?),
    };
    let replacement = match install(store, path, &next, Some(cfg), env, false).await {
        Ok(value) => value,
        Err(err) => anyhow::bail!("{}", reject(store, env, Some(next.hash), &err).await?),
    };
    sources.retain(|id, _| next.workflows.contains_key(id) && unchanged(cfg, &next, id));
    sources.extend(replacement);
    let report = serde_json::json!({"previous_revision":cfg.hash,"revision":next.hash,"max_active_issues":next.main.runtime.max_active_issues});
    *cfg = next;
    eprintln!(
        "{}",
        serde_json::json!({"event":"configuration_reloaded","revision":cfg.hash})
    );
    Ok(report)
}

pub(super) async fn reject(
    store: &Store,
    env: &Environment,
    hash: Option<String>,
    error: &anyhow::Error,
) -> Result<String> {
    let detail = env.redact(&format!("{error:#}"));
    snapshots::rejected(store, hash, detail.clone(), Utc::now().timestamp_millis()).await?;
    eprintln!(
        "{}",
        serde_json::json!({"event":"config_rejected","error":detail})
    );
    Ok(detail)
}

pub(super) async fn startup(
    path: &Path,
    env: &Environment,
) -> Result<(Store, LoadedConfig, Sources)> {
    let input = LoadedConfig::load(path);
    let (candidate, parse_error) = match input {
        Ok(cfg) => (cfg, None),
        Err(err) => match crate::operator::installed_config(path).await {
            Ok(old) => (old, Some(err)),
            Err(_) => return Err(err),
        },
    };
    let storage = &candidate.main.storage;
    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    let prior = snapshots::active(&store).await?;
    if let Some(err) = parse_error {
        reject(&store, env, None, &err).await?;
        let sources = restore_holds(&store, open(&candidate, env, |_| true)?).await?;
        return Ok((store, candidate, sources));
    }
    match install(&store, path, &candidate, prior.as_ref(), env, true).await {
        Ok(sources) => {
            control::remember(path, &storage.database)?;
            let sources = restore_holds(&store, sources).await?;
            Ok((store, candidate, sources))
        }
        Err(err) => {
            reject(&store, env, Some(candidate.hash.clone()), &err).await?;
            let Some(prior) = prior else { return Err(err) };
            let store = if prior.main.storage.workspace_root != storage.workspace_root {
                store.close().await?;
                Store::open(
                    &prior.main.storage.database,
                    &prior.main.storage.workspace_root,
                )
                .await?
            } else {
                store
            };
            let sources = restore_holds(&store, open(&prior, env, |_| true)?).await?;
            Ok((store, prior, sources))
        }
    }
}

async fn restore_holds(store: &Store, mut sources: Sources) -> Result<Sources> {
    let held = store
        .call(|db| {
            let mut query = db.prepare("SELECT DISTINCT workflow_id FROM source_findings")?;
            Ok(query
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await?;
    for id in held {
        if let Some(source) = sources.get_mut(&id) {
            source.held = true;
        }
    }
    Ok(sources)
}
