//! Probe the configured image's own CLI without mounting a workspace or passing authentication.
use super::{engine::Engine, workspace};
use crate::{
    config::{Profile, ProfileAuth, Provider, chatgpt::ChatgptDirectory},
    providers,
};
use anyhow::{Context, Result, ensure};
use bollard::{
    Docker,
    container::LogOutput,
    models::{ContainerCreateBody, HostConfig},
    query_parameters::{
        CreateContainerOptionsBuilder, LogsOptionsBuilder, RemoveContainerOptionsBuilder,
    },
};
use futures_util::TryStreamExt;
use serde_json::{Value, json};
use std::{collections::HashMap, path::Path, time::Duration};
use tokio::time::timeout;
use uuid::Uuid;

const PROBE_TIMEOUT: Duration = Duration::from_secs(20);

pub(crate) async fn probe(
    engine: &Engine,
    docker_host: &str,
    profile: &Profile,
    name: &str,
    database: &Path,
) -> Result<Value> {
    let image = engine.provider_image(&profile.image).await?;
    let provider = profile.provider.name();
    ensure!(
        image.provider == provider,
        "provider image is labeled {} but configured as {provider}",
        image.provider
    );
    let auth = match &profile.auth {
        ProfileAuth::Env { env } => {
            ensure!(
                env.len() == 1,
                "profile requires a single provider authentication source"
            );
            let (key, value) = env
                .first_key_value()
                .context("missing provider authentication reference")?;
            json!({"kind":"env","variable":key,"source_env":value.from_env})
        }
        ProfileAuth::StateDirectory { path, provider, .. } => {
            let path = path.clone();
            let backend = *provider;
            tokio::task::spawn_blocking(move || workspace::validate_credential(&path, backend))
                .await??;
            json!({"kind":"state_directory","credential_file_valid":true})
        }
        ProfileAuth::Claude {} => json!({"kind":"claude","variable":"CLAUDE_CODE_OAUTH_TOKEN"}),
        ProfileAuth::Chatgpt {} => {
            let directory = ChatgptDirectory::for_profile(database, name);
            tokio::task::spawn_blocking(move || {
                directory
                    .read_login(rustix::process::geteuid().as_raw())
                    .map(drop)
            })
            .await?
            .with_context(|| format!(
                "ChatGPT login unavailable for profile {name}; stop the supervisor and run verkstad profile login {name}"
            ))?;
            json!({"kind":"chatgpt","credential_file_valid":true})
        }
    };
    let attempt = Uuid::new_v4();
    let session = Uuid::new_v4().to_string();
    let mut initial = providers::prepare(profile, attempt, None, "", &[], "")?;
    initial.push("--help".into());
    let mut resumed = providers::prepare(profile, attempt, Some(&session), "", &[], "")?;
    resumed.push("--help".into());
    let version_argv = [profile.executable.clone(), "--version".into()];
    let client = engine.client();
    let (version, initial_help, resume_help) = tokio::join!(
        invoke(client, &image.id, &version_argv),
        invoke(client, &image.id, &initial),
        invoke(client, &image.id, &resumed)
    );
    let version = version.context("run provider --version")?;
    let expected = match profile.provider {
        Provider::Codex => format!("codex-cli {}", image.cli_version),
        Provider::Claude => format!("{} (Claude Code)", image.cli_version),
    };
    ensure!(
        version.lines().any(|line| line.trim() == expected),
        "configured provider executable version differs from the image label (expected {expected})"
    );
    let initial_help = initial_help.context("probe initial provider CLI options")?;
    let resume_help = resume_help.context("probe resumed provider CLI options")?;
    let required: &[&str] = match profile.provider {
        Provider::Codex => &["--json", "--skip-git-repo-check", "--output-last-message"],
        Provider::Claude => &[
            "--output-format",
            "--permission-prompts",
            "--permission-mode",
            "--resume",
            "--append-system-prompt",
            "--mcp-config",
            "--strict-mcp-config",
        ],
    };
    for flag in required {
        ensure!(
            initial_help.contains(flag) && resume_help.contains(flag),
            "configured provider CLI lacks required option {flag}"
        );
    }
    if profile.provider == Provider::Codex {
        ensure!(
            initial_help.contains("--sandbox")
                && initial_help.contains("--cd")
                && resume_help.contains("SESSION_ID"),
            "Codex lacks workspace or explicit-ID resumption support"
        );
    }
    Ok(
        json!({"provider":provider,"image":profile.image,"image_id":image.id,"cli_version":image.cli_version,
        "executable":profile.executable,"docker_host":docker_host,"docker_api":engine.api_version(),
        "initial_flags_verified":true,"resume_flags_verified":true,"auth":auth}),
    )
}

async fn invoke(docker: &Docker, image: &str, argv: &[String]) -> Result<String> {
    let name = format!("verkstad-doctor-{}", Uuid::new_v4().simple());
    let options = CreateContainerOptionsBuilder::new().name(&name).build();
    let config = ContainerCreateBody {
        image: Some(image.to_owned()),
        entrypoint: Some(vec![argv[0].clone()]),
        cmd: Some(argv[1..].to_vec()),
        user: Some("1000:1000".into()),
        working_dir: Some("/workspace".into()),
        labels: Some(HashMap::from([("verkstad.doctor".into(), name.clone())])),
        host_config: Some(HostConfig {
            network_mode: Some("none".into()),
            cap_drop: Some(vec!["ALL".into()]),
            security_opt: Some(vec!["no-new-privileges:true".into()]),
            init: Some(true),
            ..Default::default()
        }),
        ..Default::default()
    };
    let creation = timeout(
        PROBE_TIMEOUT,
        docker.create_container(Some(options), config),
    )
    .await
    .context("create provider diagnostic timed out")
    .and_then(|result| result.context("create provider diagnostic container"));
    let container = match creation {
        Ok(container) => container,
        Err(error) => {
            // A lost create reply can still leave the unique, labeled container on this daemon.
            if let Ok(Ok(state)) =
                timeout(PROBE_TIMEOUT, docker.inspect_container(&name, None)).await
                && state
                    .config
                    .and_then(|c| c.labels)
                    .and_then(|l| l.get("verkstad.doctor").cloned())
                    .as_ref()
                    == Some(&name)
                && let Some(id) = state.id
            {
                remove(docker, &id).await?;
            }
            return Err(error);
        }
    };
    let id = container.id;
    let result = timeout(PROBE_TIMEOUT, run_to_exit(docker, &id))
        .await
        .context("provider CLI diagnostic timed out");
    remove(docker, &id).await?;
    result?
}

async fn remove(docker: &Docker, id: &str) -> Result<()> {
    let options = RemoveContainerOptionsBuilder::new()
        .force(true)
        .v(true)
        .build();
    timeout(PROBE_TIMEOUT, docker.remove_container(id, Some(options)))
        .await
        .context("provider diagnostic cleanup timed out")??;
    Ok(())
}

async fn run_to_exit(docker: &Docker, id: &str) -> Result<String> {
    docker.start_container(id, None).await?;
    let wait = docker
        .wait_container(id, None)
        .try_next()
        .await?
        .context("missing diagnostic container exit")?;
    ensure!(
        wait.status_code == 0,
        "provider CLI probe exited with {}",
        wait.status_code
    );
    let options = LogsOptionsBuilder::new()
        .stdout(true)
        .stderr(true)
        .tail("1500")
        .build();
    let mut logs = docker.logs(id, Some(options));
    let mut text = Vec::new();
    while let Some(frame) = logs.try_next().await? {
        if let LogOutput::StdOut { message } | LogOutput::StdErr { message } = frame {
            ensure!(
                text.len() + message.len() <= 1024 * 1024,
                "provider CLI diagnostic output exceeds 1 MiB"
            );
            text.extend_from_slice(&message);
        }
    }
    Ok(String::from_utf8(text)?)
}
