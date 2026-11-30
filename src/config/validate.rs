use super::*;
use anyhow::{Context, Result, ensure};
use std::{collections::BTreeSet, path::Path};
use url::Url;

pub(super) fn config(
    main: &Config,
    profiles: &BTreeMap<String, Profile>,
    roles: &BTreeMap<String, Role>,
    mcp_servers: &BTreeMap<String, McpServer>,
    workflows: &BTreeMap<String, Workflow>,
) -> Result<()> {
    ensure!(
        !main
            .storage
            .database
            .starts_with(&main.storage.workspace_root),
        "storage.database must be outside workspace_root"
    );
    let runtime = &main.runtime;
    ensure!(
        runtime.max_active_issues > 0
            && runtime.scheduler_tick_seconds > 0
            && runtime.priority_aging_seconds > 0,
        "runtime capacity, scheduler tick and priority aging must be positive"
    );
    ensure!(
        runtime.default_job_timeout_seconds != Some(0),
        "runtime.default_job_timeout_seconds must be positive or null"
    );
    ensure!(
        runtime.timezone.parse::<chrono_tz::Tz>().is_ok(),
        "runtime.timezone must identify an IANA time zone"
    );
    ensure!(
        runtime
            .docker_host
            .strip_prefix("unix://")
            .is_some_and(|socket| Path::new(socket).is_absolute()),
        "runtime.docker_host must name an absolute local Unix socket"
    );

    env_name(&main.github.token_env).context("github.token_env")?;

    for (id, workflow) in workflows {
        identifier(id).context("workflow ID")?;
        ensure!(
            roles.contains_key(&workflow.orchestrator),
            "workflow {id} references unknown agent {}",
            workflow.orchestrator
        );
        workflow
            .source
            .validate()
            .with_context(|| format!("workflow {id} source"))?;
        if let Some(sandbox) = &workflow.sandbox {
            sandbox
                .config
                .validate_volumes(main, profiles.values(), None)
                .with_context(|| format!("workflow {id} sandbox volumes"))?;
        }
    }
    for (id, role) in roles {
        identifier(id).context("role ID")?;
        ensure!(
            profiles.contains_key(&role.profile),
            "role {id} references unknown profile"
        );
        ensure!(
            !role.description.trim().is_empty(),
            "role {id} requires a description"
        );
        for name in &role.mcp_servers {
            ensure!(
                name == "verkstad" || mcp_servers.contains_key(name),
                "role {id} lists undefined MCP server {name}"
            );
        }
    }
    let gateway = &main.gateway;
    gateway
        .listen
        .parse::<std::net::SocketAddr>()
        .context("gateway.listen must be a socket address")?;
    let url = Url::parse(&gateway.container_url).context("gateway.container_url")?;
    ensure!(
        url.scheme() == "http"
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "gateway.container_url requires an absolute http:// URL without credentials, query or fragment"
    );
    if let Some(var) = &gateway.operator_token_env {
        env_name(var).context("gateway.operator_token_env")?;
        ensure!(
            environment::sensitive_name(var),
            "gateway.operator_token_env must be a credential name so logs redact it"
        );
    }
    for (name, server) in mcp_servers {
        ensure!(
            name != "verkstad"
                && !name.is_empty()
                && name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b)),
            "MCP server name {name} must match [a-z0-9_-]+ and must not be verkstad"
        );
        endpoint(&server.url).with_context(|| format!("mcp_servers.{name}.url"))?;
        if let Some(var) = &server.bearer_token_env {
            env_name(var).with_context(|| format!("mcp_servers.{name}.bearer_token_env"))?;
            ensure!(
                environment::sensitive_name(var),
                "mcp_servers.{name}.bearer_token_env must be a credential name so logs redact it"
            );
        }
    }
    // Credentials the gateway or the observer use on the host. No profile may forward them.
    let reserved: BTreeSet<_> = host_service_credentials(main, workflows)
        .chain(
            mcp_servers
                .values()
                .filter_map(|s| s.bearer_token_env.as_deref()),
        )
        .chain(gateway.operator_token_env.as_deref())
        .collect();
    for (id, profile) in profiles {
        validate_profile(profile, &reserved).with_context(|| format!("profiles.{id}"))?;
        identifier(id).context("profile ID")?;
    }
    for hint in &main.repository_hints {
        repository(&hint.repository).context("repository_hints.repository")?;
        ensure!(
            hint.base_branch
                .as_ref()
                .is_none_or(|s| !s.trim().is_empty()),
            "empty base_branch"
        );
    }
    let t = &main.transport;
    ensure!(
        t.connect_timeout_seconds > 0
            && t.request_timeout_seconds > 0
            && t.backoff_initial_seconds > 0
            && t.backoff_initial_seconds <= t.backoff_max_seconds,
        "transport requires positive timeouts and ordered backoff intervals"
    );
    Ok(())
}

fn validate_profile(profile: &Profile, reserved: &BTreeSet<&str>) -> Result<()> {
    let mut plugins = BTreeSet::new();
    for plugin in &profile.plugins {
        let (name, marketplace) = plugin
            .id
            .split_once('@')
            .context("plugin ID must be name@marketplace")?;
        identifier(name).with_context(|| format!("plugin ID {}", plugin.id))?;
        identifier(marketplace).with_context(|| format!("plugin ID {}", plugin.id))?;
        ensure!(
            plugins.insert(&plugin.id),
            "duplicate plugin ID {}",
            plugin.id
        );
        ensure!(
            plugin
                .marketplace
                .as_ref()
                .is_none_or(|source| !source.trim().is_empty() && !source.contains('\0')),
            "plugin {} has an invalid marketplace source",
            plugin.id
        );
        ensure!(
            profile.provider != Provider::Claude || plugin.approve_hooks,
            "Claude plugin {} requires approve_hooks: true because enabling it enables its hooks",
            plugin.id
        );
        ensure!(
            profile.provider != Provider::Codex || marketplace != "openai-curated-remote",
            "plugin {} requires an account-wide install; use a Git marketplace instead",
            plugin.id
        );
    }
    ensure!(
        !profile.pin_subagent_settings || (profile.model.is_some() && profile.reasoning.is_some()),
        "pin_subagent_settings requires both model and reasoning"
    );
    ensure!(
        !profile.image.trim().is_empty() && !profile.executable.trim().is_empty(),
        "image and executable are required"
    );
    ensure!(
        profile.resources.cpus.is_finite()
            && profile.resources.cpus > 0.
            && profile.resources.memory_mb > 0,
        "invalid resources"
    );
    ensure!(
        profile.job_timeout_seconds != Some(0),
        "job_timeout_seconds must be positive or null"
    );
    for (name, var) in &profile.environment {
        env_name(name)?;
        env_name(&var.from_env)?;
        ensure!(
            !environment::sensitive_name(name)
                && !environment::sensitive_name(&var.from_env)
                && !reserved.contains(var.from_env.as_str()),
            "environment cannot forward a credential; use profile authentication"
        );
        ensure!(
            !matches!(
                name.as_str(),
                "DOCKER_HOST" | "HOME" | "CODEX_HOME" | "CLAUDE_CONFIG_DIR" | "CLAUDE_CODE_TMPDIR"
            ),
            "environment cannot override workspace isolation"
        );
    }
    match &profile.auth {
        ProfileAuth::Env { env } => {
            ensure!(
                env.len() == 1,
                "auth.env must select exactly one credential"
            );
            for (name, var) in env {
                let allowed = match profile.provider {
                    Provider::Codex => name == "CODEX_API_KEY",
                    Provider::Claude => matches!(
                        name.as_str(),
                        "ANTHROPIC_API_KEY" | "CLAUDE_CODE_OAUTH_TOKEN" | "ANTHROPIC_AUTH_TOKEN"
                    ),
                };
                ensure!(allowed, "unsupported authentication variable for provider");
                env_name(&var.from_env)?;
                ensure!(
                    !reserved.contains(var.from_env.as_str()),
                    "profile auth cannot forward a host credential"
                );
            }
        }
        ProfileAuth::StateDirectory {
            path,
            provider,
            refresh_writes,
            ..
        } => {
            ensure!(
                provider == &profile.provider,
                "auth.provider differs from profile.provider"
            );
            ensure!(path.is_dir(), "auth.path must be a credential directory");
            ensure!(
                !refresh_writes,
                "shared credential refresh writes are unsupported; refresh the host credential outside jobs"
            );
        }
        ProfileAuth::Claude {} => {
            ensure!(
                profile.provider == Provider::Claude,
                "Claude authentication requires the Claude provider"
            );
            ensure!(
                !reserved.contains("CLAUDE_CODE_OAUTH_TOKEN"),
                "profile auth cannot forward a host credential"
            );
        }
        ProfileAuth::Chatgpt {} => ensure!(
            profile.provider == Provider::Codex,
            "ChatGPT authentication requires the Codex provider"
        ),
    }
    Ok(())
}

pub(crate) fn repository(s: &str) -> Result<()> {
    let mut parts = s.split('/');
    ensure!(
        parts.clone().count() == 2
            && parts.all(|p| !p.is_empty()
                && p != "."
                && p != ".."
                && p.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b))),
        "repository requires owner/name"
    );
    Ok(())
}

pub(super) fn endpoint(s: &str) -> Result<()> {
    let url = Url::parse(s).map_err(|_| anyhow::anyhow!("invalid absolute URL"))?;
    ensure!(
        (url.scheme() == "https"
            || (url.scheme() == "http"
                && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))))
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "endpoint requires HTTPS (or loopback HTTP) and no credentials, query or fragment"
    );
    Ok(())
}

fn identifier(s: &str) -> Result<()> {
    ensure!(
        s.bytes().next().is_some_and(|b| b.is_ascii_alphanumeric())
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b)),
        "invalid identifier"
    );
    Ok(())
}

pub(super) fn env_name(s: &str) -> Result<()> {
    ensure!(
        s.bytes()
            .next()
            .is_some_and(|b| b == b'_' || b.is_ascii_alphabetic())
            && s.bytes().all(|b| b == b'_' || b.is_ascii_alphanumeric()),
        "invalid environment variable name"
    );
    Ok(())
}

pub(super) fn distinct_statuses<const N: usize>(names: [&String; N]) -> Result<()> {
    ensure!(
        names.iter().all(|name| !name.trim().is_empty()),
        "blank status name"
    );
    ensure!(
        names.into_iter().collect::<BTreeSet<_>>().len() == N,
        "status names must be distinct"
    );
    Ok(())
}
