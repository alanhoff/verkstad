//! Persist a turn before launch. Only a confirmed exit ends it.
mod cleanup;
pub use cleanup::recover_cleanup;
mod finish;
pub(super) use finish::retain;
pub use finish::{finish, interrupt, recover_local_failures, stop_due};

use super::coordinator::Coordinator;
use super::engine::{JobSpec, ProviderImage};
use super::sandbox;
use super::workspace::{PreparedWorkspace, Workspace};
use crate::config::{
    Environment, LoadedConfig, Profile, ProfileAuth, Provider,
    chatgpt::{AUTH_ENV, ChatgptDirectory},
};
use crate::domain::{IssueSnapshot, sha256};
use crate::providers::{self, GATEWAY_TOKEN_ENV};
use crate::scheduler::admission::{self, Attempt};
use crate::store::Store;
use anyhow::{Context as _, Result, ensure};
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Session {
    id: String,
    provider: Provider,
    mode: String,
    reason: Option<String>,
    native_before: Option<String>,
    instruction_hash: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct Launch {
    session: Session,
    prompt: String,
    argv: Vec<String>,
    env_names: Vec<String>,
    image_digest: String,
    cli_version: String,
    timeout_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    persistent_home: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    profile_auth: Option<ProfileAuth>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    profile_home: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    codex_auth: Option<ChatgptDirectory>,
}

async fn load(store: &Store, id: &str) -> Result<Option<Launch>> {
    let id = id.to_owned();
    store
        .call(move |conn| {
            let bytes = conn
                .query_row(
                    "SELECT launch_json FROM job_runs WHERE attempt_id=?",
                    [id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?;
            bytes
                .map(|s| serde_json::from_str(&s).context("read persisted job manifest"))
                .transpose()
        })
        .await
}

#[derive(Debug)]
struct Previous {
    id: String,
    provider: String,
    hash: String,
    native: Option<String>,
    enabled: bool,
}

/// Resume only this agent's own latest compatible native session in the run.
async fn session(
    store: &Store,
    ws: &Workspace,
    a: &Attempt,
    profile: &Profile,
    hash: String,
) -> Result<Session> {
    let id = Uuid::new_v4().to_string();
    let issue = a.issue_id.clone();
    let agent = a.agent_id.clone();
    let previous = store
        .call(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT id,provider,instruction_hash,native_id,resume_enabled
            FROM sessions WHERE issue_id=? AND agent_id=?
            ORDER BY last_used_at_ms DESC,rowid DESC LIMIT 1",
                    params![issue, agent],
                    |r| {
                        Ok(Previous {
                            id: r.get(0)?,
                            provider: r.get(1)?,
                            hash: r.get(2)?,
                            native: r.get(3)?,
                            enabled: r.get(4)?,
                        })
                    },
                )
                .optional()?)
        })
        .await?;
    let mut session = Session {
        id,
        provider: profile.provider,
        mode: "initial".into(),
        native_before: None,
        reason: None,
        instruction_hash: hash,
    };
    if let Some(prior) = previous {
        let reason = if prior.provider != profile.provider.name() {
            "provider changed"
        } else if prior.hash != session.instruction_hash {
            "effective instructions, profile or image changed"
        } else if !prior.enabled {
            "previous native invocation failed"
        } else if let Some(native) = prior.native {
            match ws.has_native(profile.provider, &prior.id, &native) {
                Ok(true) => {
                    session.id = prior.id;
                    session.native_before = Some(native);
                    session.mode = "resumed".into();
                    return Ok(session);
                }
                Ok(false) => (),
                Err(error) => {
                    session.mode = "reconstructed".into();
                    session.reason = Some(format!("native state could not be verified: {error:#}"));
                    return Ok(session);
                }
            }
            "native state unavailable"
        } else {
            "no native session ID was confirmed"
        };
        session.mode = "reconstructed".into();
        session.reason = Some(reason.into());
    }
    Ok(session)
}

fn configured_environment(
    profile: &Profile,
    env: &Environment,
    mut vars: BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    for (name, binding) in profile.environment.iter().chain(
        match &profile.auth {
            ProfileAuth::Env { env } => Some(env),
            ProfileAuth::StateDirectory { .. }
            | ProfileAuth::Chatgpt {}
            | ProfileAuth::Claude {} => None,
        }
        .into_iter()
        .flatten(),
    ) {
        let resolved = env
            .get(&binding.from_env)
            .with_context(|| format!("unresolved profile variable {}", binding.from_env))?;
        ensure!(
            !vars.contains_key(name),
            "profile attempts to overwrite workspace environment {name}"
        );
        vars.insert(name.clone(), resolved.into());
    }
    if matches!(profile.auth, ProfileAuth::Claude {}) {
        let token = env
            .get("CLAUDE_CODE_OAUTH_TOKEN")
            .context("unresolved profile variable CLAUDE_CODE_OAUTH_TOKEN")?;
        vars.insert("CLAUDE_CODE_OAUTH_TOKEN".into(), token.into());
        vars.insert("ANTHROPIC_API_KEY".into(), String::new());
        vars.insert("ANTHROPIC_AUTH_TOKEN".into(), String::new());
    }
    if matches!(profile.auth, ProfileAuth::Chatgpt {}) {
        for name in AUTH_ENV {
            vars.insert(name.into(), String::new());
        }
    }
    Ok(vars)
}

pub(super) fn redacted(env: &Environment, cfg: &LoadedConfig, text: &str) -> String {
    let mut value = Value::String(text.into());
    env.redact_document(&mut value, cfg);
    value.as_str().unwrap_or_default().to_owned()
}

async fn brief(
    store: &Store,
    cfg: &LoadedConfig,
    pinned: &LoadedConfig,
    a: &Attempt,
) -> Result<String> {
    let issue = a.issue_id.clone();
    let (snapshot, reason, reply, source, previous, comments) = store
        .call(move |db| {
            let (snapshot, reason, reply, source) = db.query_row(
                "SELECT i.remote_snapshot_json,i.wake_reason,i.wake_reply_json,s.source
                 FROM issues i JOIN issue_sources s ON s.issue_id=i.id WHERE i.id=?",
                [&issue],
                |r| Ok((r.get::<_,String>(0)?, r.get::<_,Option<String>>(1)?,
                    r.get::<_,Option<String>>(2)?,r.get::<_,String>(3)?)),
            )?;
            let previous = db.query_row(
                "SELECT a.id,a.state='succeeded',e.payload_json->>'summary',a.created_at_ms
                 FROM events e JOIN attempts a ON a.id=e.payload_json->>'attempt_id'
                 WHERE e.issue_id=? AND e.kind IN ('turn_ended','turn_retired') ORDER BY e.id DESC LIMIT 1",
                [&issue], |r| Ok((r.get::<_,String>(0)?,r.get::<_,bool>(1)?,r.get::<_,String>(2)?,r.get::<_,i64>(3)?)),
            ).optional()?;
            let comments = if let Some((_, _, _, started)) = &previous {
                db.query_row("SELECT count(*) FROM comments WHERE issue_id=?1 AND archived=0 AND created_at_ms>=?2",
                    params![issue,started], |r| r.get::<_,i64>(0))?
            } else { 0 };
            Ok((serde_json::from_str::<IssueSnapshot>(&snapshot)?, reason, reply, source, previous, comments))
        })
        .await?;
    let mut lines = vec![
        format!(
            "Issue {} (id {}): {}\n{}\n{}",
            snapshot.identifier, a.issue_id, snapshot.url, snapshot.title, snapshot.body
        ),
        format!("Source: {source}. Status in source: {}.", snapshot.status),
        format!(
            "Workflow: {}. Run owner: {}. Your agent: {}.",
            a.workflow_id, a.owner_agent_id, a.agent_id
        ),
        format!(
            "Why this turn: {}.",
            reason.as_deref().unwrap_or("the run is ready")
        ),
    ];
    if a.agent_id == a.owner_agent_id {
        let agents: Vec<_> = pinned
            .roles
            .iter()
            .map(|(id, agent)| format!("{id} ({})", agent.description))
            .collect();
        lines.push(format!("Agents you can select: {}", agents.join("; ")));
    }
    if !cfg.main.repository_hints.is_empty() {
        let repositories: Vec<String> = cfg
            .main
            .repository_hints
            .iter()
            .map(|hint| match &hint.base_branch {
                Some(base) => format!("{} (base {base})", hint.repository),
                None => hint.repository.clone(),
            })
            .collect();
        lines.push(format!("Repositories: {}.", repositories.join(", ")));
    }
    if let Some((turn, succeeded, summary, _)) = previous {
        lines.push(format!("Previous turn: {summary}"));
        if succeeded {
            let result = store
                .evidence_root
                .join(&a.issue_id)
                .join(turn)
                .join("final.md");
            lines.push(format!(
                "Previous result:\n{}",
                std::fs::read_to_string(result)?
            ));
        }
        if comments > 0 {
            lines.push(format!(
                "New comments since the previous turn started: {comments}."
            ));
        }
    }
    if let Some(reply) = reply {
        let reply: Value = serde_json::from_str(&reply)?;
        lines.push(format!(
            "Question ({}):\n{}\nReply ({}):\n{}",
            reply["question_id"].as_str().unwrap_or_default(),
            reply["question"].as_str().unwrap_or_default(),
            reply["reply_id"].as_str().unwrap_or_default(),
            reply["reply"].as_str().unwrap_or_default()
        ));
    }
    if let Some(prompt) = &a.prompt {
        lines.push(format!("Next-turn prompt:\n{prompt}"));
    }
    Ok(lines.join("\n"))
}

/// Git in the container reaches GitHub through the gateway, which adds the host's token.
fn gitconfig(cfg: &LoadedConfig, env: &Environment, token: &str) -> Result<String> {
    let name = env.get("GIT_AUTHOR_NAME").unwrap_or("Verkstad");
    let email = env.get("GIT_AUTHOR_EMAIL").unwrap_or("verkstad@localhost");
    ensure!(
        ![name, email]
            .iter()
            .any(|v| v.contains(['\n', '\r', '\0', '"', '\\'])),
        "invalid Git author identity"
    );
    let base = cfg.main.gateway.container_url.trim_end_matches('/');
    Ok(format!(
        "[user]\n\tname = \"{name}\"\n\temail = \"{email}\"\n[url \"{base}/git/github.com/\"]\n\tinsteadOf = https://github.com/\n[http \"{base}/git/\"]\n\textraHeader = Authorization: Bearer {token}\n"
    ))
}

async fn materialize(
    coord: &Coordinator,
    (cfg, pinned, profile_config): (&LoadedConfig, &LoadedConfig, &LoadedConfig),
    env: &Environment,
    a: &Attempt,
    ws: &Workspace,
    now: i64,
) -> Result<Option<(Launch, PreparedWorkspace, Profile)>> {
    let mut profile = profile_config
        .profiles
        .get(&a.profile_id)
        .context("bound profile is missing")?
        .clone();
    let job: Uuid = a.id.parse()?;
    let recorded = load(&coord.store, &a.id).await?;
    if let Some(auth) = recorded.as_ref().and_then(|run| run.profile_auth.as_ref()) {
        profile.auth = auth.clone();
    }
    if a.codex_auth.is_some() {
        ensure!(
            profile.provider == Provider::Codex,
            "ChatGPT authentication requires a Codex profile"
        );
        profile.auth = ProfileAuth::Chatgpt {};
    }
    ensure!(
        matches!(profile.auth, ProfileAuth::Chatgpt {}) == a.codex_auth.is_some(),
        "the turn was admitted with a different authentication mode"
    );
    if let Some(run) = recorded {
        ensure!(
            run.codex_auth == a.codex_auth,
            "ChatGPT credential mount differs from the admitted turn"
        );
        cleanup::track(&coord.store, a, profile.provider).await?;
        let workspace = ws.prepare(
            pinned,
            &a.agent_id,
            &profile,
            (&run.session.id, run.profile_home.as_deref()),
            job,
            run.persistent_home,
        )?;
        ensure!(
            run.persistent_home == workspace.persistent_home,
            "persisted issue home mounts are unavailable"
        );
        return Ok(Some((run, workspace, profile)));
    }
    let scripts = pinned.workflows[&a.workflow_id]
        .sandbox
        .as_ref()
        .map(|sandbox| sandbox.config.setup.as_slice())
        .unwrap_or_default();
    let image = if scripts.is_empty() && profile.plugins.is_empty() {
        (coord.engine.provider_image(&profile.image).await?, None)
    } else {
        let Some(image) =
            sandbox::prepare(coord, (cfg, pinned), env, (a, ws), &profile, scripts, now).await?
        else {
            return Ok(None);
        };
        image
    };
    let instructions = profile
        .agents_md
        .as_ref()
        .map(|path| {
            profile_config
                .assets
                .get(path)
                .map(Vec::as_slice)
                .context("missing profile instructions")
        })
        .transpose()?;
    cleanup::track(&coord.store, a, profile.provider).await?;
    create_launch(
        &coord.store,
        (cfg, pinned, profile, instructions),
        env,
        a,
        ws,
        now,
        image,
    )
    .await
    .map(Some)
}

async fn create_launch(
    store: &Store,
    (cfg, pinned, mut profile, global): (&LoadedConfig, &LoadedConfig, Profile, Option<&[u8]>),
    env: &Environment,
    a: &Attempt,
    ws: &Workspace,
    now: i64,
    (image, profile_home): (ProviderImage, Option<String>),
) -> Result<(Launch, PreparedWorkspace, Profile)> {
    let job: Uuid = a.id.parse()?;
    ensure!(
        image.provider == profile.provider.name(),
        "configured image provider differs from profile"
    );
    let agent = &pinned.roles[&a.agent_id];
    profile.model = agent.model.clone().or(profile.model);
    profile.reasoning = agent.reasoning.clone().or(profile.reasoning);
    let instructions = Workspace::instruction_hash(pinned, &a.agent_id)?;
    let hash = sha256(&serde_json::to_vec(&(
        instructions,
        global.map(sha256),
        &profile,
        &image.id,
    ))?);
    let selected = session(store, ws, a, &profile, hash).await?;
    let argv = providers::prepare(
        &profile,
        job,
        selected.native_before.as_deref(),
        std::str::from_utf8(&pinned.assets[&agent.instructions_file])?,
        &agent.mcp_servers,
        &cfg.main.gateway.container_url,
    )?;
    if let Some(bytes) = global {
        ws.stage_global_instructions(profile.provider, job, bytes)?;
    }
    let workspace = ws.prepare(
        pinned,
        &a.agent_id,
        &profile,
        (&selected.id, profile_home.as_deref()),
        job,
        true,
    )?;
    let prompt = brief(store, cfg, pinned, a).await?;
    let mut env_names: Vec<_> =
        configured_environment(&profile, env, workspace.environment.clone())?
            .into_keys()
            .chain([GATEWAY_TOKEN_ENV.to_owned(), "GIT_CONFIG_GLOBAL".to_owned()])
            .collect();
    env_names.sort();
    let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let run = Launch {
        session: selected,
        prompt: redacted(env, cfg, &prompt),
        argv,
        env_names,
        image_digest: image.id,
        cli_version: image.cli_version,
        timeout_seconds: profile
            .job_timeout_seconds
            .or(cfg.main.runtime.default_job_timeout_seconds),
        persistent_home: workspace.persistent_home,
        profile_auth: Some(profile.auth.clone()),
        profile_home,
        codex_auth: a.codex_auth.clone(),
    };
    let attempt = a.clone();
    let copy = run.clone();
    store
        .transaction(move |tx| save(tx, &attempt, &copy, &token, now))
        .await?;
    Ok((run, workspace, profile))
}

fn save(tx: &Transaction<'_>, a: &Attempt, run: &Launch, token: &str, now: i64) -> Result<()> {
    let s = &run.session;
    tx.execute(
        "INSERT INTO sessions(id,issue_id,provider,agent_id,instruction_hash,native_id,
        last_used_at_ms,reconstruction_reason) VALUES(?,?,?,?,?,?,?,?)
        ON CONFLICT(id) DO NOTHING",
        params![
            s.id,
            a.issue_id,
            s.provider.name(),
            a.agent_id,
            s.instruction_hash,
            s.native_before,
            now,
            s.reason
        ],
    )?;
    let timeout = run
        .timeout_seconds
        .map(i64::try_from)
        .transpose()?
        .map(|t| now.saturating_add(t.saturating_mul(1000)));
    let n = tx.execute(
        "UPDATE attempts SET session_id=? WHERE id=? AND state='launch_intent'
        AND EXISTS(SELECT 1 FROM workspace_claims WHERE attempt_id=?)",
        params![s.id, a.id, a.id],
    )?;
    ensure!(
        n == 1,
        "cannot materialize a turn without the current launch claim"
    );
    tx.execute("INSERT INTO job_runs(attempt_id,session_id,session_mode,reconstruction_reason,native_before,instruction_hash,
        image_digest,cli_version,launch_json,deadline_ms) VALUES(?,?,?,?,?,?,?,?,?,?)",
        params![a.id,s.id,s.mode,s.reason,s.native_before,s.instruction_hash,run.image_digest,run.cli_version,serde_json::to_string(run)?,timeout])?;
    // Minted once with the launch record, so a relaunch hands the container the same value.
    tx.execute(
        "INSERT INTO gateway_tokens(attempt_id,token) VALUES(?,?)",
        params![a.id, token],
    )?;
    Ok(())
}

async fn gateway_token(store: &Store, attempt: &str) -> Result<String> {
    let id = attempt.to_owned();
    store
        .call(move |db| {
            Ok(db.query_row(
                "SELECT token FROM gateway_tokens WHERE attempt_id=?",
                [id],
                |r| r.get(0),
            )?)
        })
        .await
        .context("launch record lacks its gateway token")
}

pub(super) fn resource_limits(profile: &Profile) -> Result<(i64, i64)> {
    let memory = i64::try_from(profile.resources.memory_mb)?
        .checked_mul(1024 * 1024)
        .context("memory limit overflow")?;
    Ok((memory, (profile.resources.cpus * 1e9) as i64))
}

async fn launch_bound(
    coord: &Coordinator,
    (cfg, pinned, profile_config): (&LoadedConfig, &LoadedConfig, &LoadedConfig),
    env: &Environment,
    a: &Attempt,
    now: i64,
) -> Result<()> {
    let ws = Workspace::seed(cfg, a.issue_id.parse()?)?;
    ensure!(
        ws.root == a.workspace_path,
        "workspace does not match issue admission"
    );
    let Some((run, mut prepared, profile)) =
        materialize(coord, (cfg, pinned, profile_config), env, a, &ws, now).await?
    else {
        return Ok(());
    };
    let workflow_mounts = if let Some(sandbox) = &pinned.workflows[&a.workflow_id].sandbox {
        sandbox.config.validate_volumes(
            &cfg.main,
            cfg.profiles.values().chain(std::iter::once(&profile)),
            env.file(),
        )?;
        sandbox.config.volumes.clone()
    } else {
        Vec::new()
    };
    let token = gateway_token(&coord.store, &a.id).await?;
    let metadata = std::fs::metadata(&ws.root)?;
    if let Some(directory) = &run.codex_auth {
        let home = run.profile_home.as_deref().unwrap_or(&run.session.id);
        ws.stage_chatgpt(directory, home, a.id.parse()?, metadata.uid())
            .with_context(|| format!(
                "ChatGPT login unavailable for profile {}; stop the supervisor and run verkstad profile login {}",
                a.profile_id, a.profile_id
            ))?;
    }
    ws.stage(&mut prepared, &run.prompt, &gitconfig(cfg, env, &token)?)?;
    let mut environment = configured_environment(&profile, env, prepared.environment)?;
    environment.insert(GATEWAY_TOKEN_ENV.into(), token);
    environment.insert(
        "GIT_CONFIG_GLOBAL".into(),
        format!("/workspace/jobs/{}/gitconfig", a.id),
    );
    let (memory_bytes, nano_cpus) = resource_limits(&profile)?;
    let job = JobSpec {
        workspace: ws.root,
        image: run.image_digest,
        argv: run.argv,
        env: environment,
        user: format!("{}:{}", metadata.uid(), metadata.gid()),
        memory_bytes: Some(memory_bytes),
        nano_cpus: Some(nano_cpus),
        network_disabled: false,
        extra_mounts: prepared.mounts,
        workflow_mounts,
        codex_auth: run.codex_auth,
    };
    coord.ensure_started(a, &job, now).await
}

pub async fn launch(
    coord: &Coordinator,
    cfg: &LoadedConfig,
    env: &Environment,
    a: &Attempt,
    now: i64,
) -> Result<()> {
    if !cfg.workflows.contains_key(&a.workflow_id)
        || !admission::launch_still_valid(&coord.store, &a.id).await?
    {
        interrupt(
            coord,
            cfg,
            a,
            "workflow disabled or turn no longer valid",
            now,
        )
        .await?;
        return recover_cleanup(coord, cfg).await;
    }
    let bound = if a.config_revision == cfg.hash {
        None
    } else {
        Some(crate::config::snapshots::revision(&coord.store, &a.config_revision).await?)
    };
    let pinned = bound.as_ref().unwrap_or(cfg);
    let profile_bound = if let Some(revision) = a.profile_revision.as_deref()
        && revision != cfg.hash
        && revision != pinned.hash
    {
        Some(crate::config::snapshots::revision(&coord.store, revision).await?)
    } else {
        None
    };
    let profile_config = if a.profile_revision.as_deref() == Some(pinned.hash.as_str()) {
        pinned
    } else {
        profile_bound.as_ref().unwrap_or(cfg)
    };
    if let Err(error) = launch_bound(coord, (cfg, pinned, profile_config), env, a, now).await {
        if sandbox::needs_recovery(coord, a).await? {
            return Err(error);
        }
        let existing = coord
            .engine
            .inspect(&coord.identity(a)?, a.docker_id.as_deref())
            .await?;
        if existing.is_some() || a.docker_id.is_some() {
            return Err(error);
        }
        let message = redacted(env, cfg, &format!("prepare or launch provider: {error:#}"));
        let pause_issue = error.is::<sandbox::PluginSetupFailure>();
        sandbox::interrupt(coord, cfg, a, &message).await?;
        admission::confirm_exit(
            &coord.store,
            &a.id,
            &json!({"never_started":true,"error":message,"pause_issue":pause_issue}),
            now,
        )
        .await?;
        finish::failed_launch(&coord.store, cfg, a, &message, pause_issue, now).await?;
        recover_cleanup(coord, cfg).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
