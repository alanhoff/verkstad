use super::*;
use crate::{
    config::{SourceType, write_defaults},
    domain::IssueSnapshot,
    runtime::{engine::Engine, jobs},
};
use std::{fs, path::Path, process::Command, time::Duration};
use tokio::time::{sleep, timeout};

mod chatgpt;

const DOCKERFILE: &str = r#"
FROM busybox:1.37.0
ARG PROVIDER
ENV SANDBOX_PROBE_PROVIDER=$PROVIDER
LABEL verkstad.provider=$PROVIDER verkstad.cli-version=probe
COPY verkstad-stdin probe-job /usr/local/bin/
RUN chmod 0555 /usr/local/bin/verkstad-stdin /usr/local/bin/probe-job
"#;

const ROOT_SETUP: &str = r#"#!/bin/sh
set -eu
test "$(id -u)" -eq 0
test -z "${VERKSTAD_TOKEN-}${CODEX_API_KEY-}${ANTHROPIC_API_KEY-}${GIT_CONFIG_GLOBAL-}"
test ! -e /mnt/readonly
test ! -e /mnt/writable
mkdir -m 0777 /sandbox-probe
printf '%s\n' installed > /sandbox-probe/root
"#;

const USER_SETUP: &str = r#"#!/bin/sh
set -eu
test "$(id -u)" -ne 0
test "$(cat /sandbox-probe/root)" = installed
printf '%s\n' "$SANDBOX_PROBE_PROVIDER" > /sandbox-probe/user
"#;

const PROBE_JOB: &str = r#"#!/bin/sh
set -eu
test "$(id -u)" -ne 0
test -n "${VERKSTAD_TOKEN-}"
test "$(cat /sandbox-probe/root)" = installed
test "$(cat /sandbox-probe/user)" = "$SANDBOX_PROBE_PROVIDER"
test "$(cat /mnt/readonly/input)" = mounted
if touch /mnt/readonly/unexpected; then exit 15; fi
printf '%s' "$SANDBOX_PROBE_PROVIDER" > /mnt/writable/result
while [ ! -f /mnt/writable/release ]; do sleep 0.05; done
if [ "$SANDBOX_PROBE_PROVIDER" = codex ]; then
    while [ "$#" -gt 1 ] && [ "$1" != -o ]; do shift; done
    test "$1" = -o
    echo 'setup complete' > "$2"
    echo '{"type":"thread.started","thread_id":"4ea66121-ae60-42dd-9b85-07a2d6ab4966"}'
    echo '{"type":"turn.completed"}'
else
    echo '{"type":"result","subtype":"success","is_error":false,"result":"setup complete","session_id":"4ea66121-ae60-42dd-9b85-07a2d6ab4966"}'
fi
"#;

fn build_images(context: &Path, tag: &str, providers: &[&str], probe: &str) -> Result<()> {
    fs::write(context.join("Dockerfile"), DOCKERFILE)?;
    fs::write(context.join("probe-job"), probe)?;
    fs::write(
        context.join("verkstad-stdin"),
        include_str!("../../../docker/providers/verkstad-stdin"),
    )?;
    for &provider in providers {
        let status = Command::new("docker")
            .args([
                "build",
                "--build-arg",
                &format!("PROVIDER={provider}"),
                "-t",
                &format!("{tag}:{provider}"),
                ".",
            ])
            .current_dir(context)
            .status()
            .context("build sandbox smoke-test image")?;
        ensure!(
            status.success(),
            "Docker build for {provider} exited {status}"
        );
    }
    Ok(())
}

async fn claim(coord: &Coordinator, cfg: &LoadedConfig, source_id: &str) -> Result<Uuid> {
    let workflow = cfg.workflows["csv-delivery"].clone();
    let snapshot = IssueSnapshot {
        identifier: source_id.into(),
        url: "https://example.test/issue".into(),
        title: "Test workflow sandbox".into(),
        body: String::new(),
        status: "open".into(),
        labels: Vec::new(),
        priority: None,
    };
    let root = cfg.main.storage.workspace_root.clone();
    let revision = cfg.hash.clone();
    let source_id = source_id.to_owned();
    coord
        .store
        .transaction(move |tx| {
            admission::ingest_tx(
                tx,
                &root,
                &workflow,
                &revision,
                ("csv", &source_id),
                &snapshot,
                0,
            )?
            .context("test issue was not claimed")
        })
        .await
}

async fn run_turn(
    coord: &Coordinator,
    cfg: &LoadedConfig,
    env: &Environment,
    attempt: &Attempt,
    output: &Path,
    next: Option<&str>,
) -> Result<String> {
    let identity = coord.identity(attempt)?;
    timeout(Duration::from_secs(45), async {
        loop {
            let inventory = coord.inventory(0).await?;
            ensure!(
                inventory.safe_to_admit,
                "setup caused a Docker inventory incident"
            );
            if let Some((a, container)) = inventory
                .finalizing
                .into_iter()
                .find(|(a, _)| a.id == attempt.id)
            {
                let logs = coord.engine.logs(&identity, &container.id).await?;
                ensure!(successful_exit(&container), "probe failed: {:?}", logs);
                jobs::finish(coord, cfg, env, &a, &container, 0).await?;
                return Ok(container.image_id);
            }
            if let Some(container) = coord.engine.inspect(&identity, None).await? {
                if container.phase == Phase::Running
                    && output.join("result").is_file()
                    && !output.join("release").is_file()
                {
                    if let Some(agent) = next {
                        admission::declare(
                            &coord.store,
                            &attempt.issue_id,
                            &attempt.id,
                            admission::Step::NextTurn {
                                agent: Some(agent.into()),
                                prompt: None,
                            },
                            0,
                        )
                        .await?;
                    }
                    fs::write(output.join("release"), "")?;
                }
            } else {
                jobs::launch(coord, cfg, env, attempt, 0).await?;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("timed out waiting for probe turn")?
}

async fn cleanup_test_issue(
    coord: &Coordinator,
    cfg: &LoadedConfig,
    env: &Environment,
    issue: Uuid,
) -> Result<()> {
    coord
        .store
        .transaction(move |tx| {
            tx.execute(
                "UPDATE issues SET state='done' WHERE id=?",
                [issue.to_string()],
            )?;
            Ok(())
        })
        .await?;
    crate::operator::cleanup(coord, cfg, env, issue, 0).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a local Docker daemon and the Docker CLI"]
async fn workflow_sandbox_survives_restart_and_provider_handoff() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let context = tempfile::tempdir()?;
    let tag = format!("verkstad-sandbox-probe-{}", Uuid::new_v4().simple());
    build_images(context.path(), &tag, &["codex", "claude"], PROBE_JOB)?;
    let path = temp.path().join("verkstad.yaml");
    write_defaults(&path, SourceType::Csv, None, None)?;
    let input = temp.path().join("workflows");
    let workflow = input.join("csv.yaml");
    let readonly = input.join("readonly");
    let writable = input.join("writable");
    fs::create_dir(&readonly)?;
    fs::create_dir(&writable)?;
    fs::write(readonly.join("input"), "mounted")?;
    fs::write(input.join("root.sh"), ROOT_SETUP)?;
    fs::write(input.join("user.sh"), USER_SETUP)?;
    fs::write(
        &workflow,
        fs::read_to_string(&workflow)?
            + r#"
sandbox:
  config:
    setup:
      - file: ./root.sh
        run_as: root
      - file: ./user.sh
    volumes:
      - type: bind
        source: ./readonly
        target: /mnt/readonly
      - type: bind
        source: ./writable
        target: /mnt/writable
        read_only: false
"#,
    )?;
    for provider in ["codex", "claude"] {
        let profile = temp.path().join(format!("profiles/{provider}.yaml"));
        let yaml = fs::read_to_string(&profile)?
            .replace(
                &format!("local/verkstad-{provider}:tested"),
                &format!("{tag}:{provider}"),
            )
            .replace(
                &format!("executable: {provider}"),
                "executable: /usr/local/bin/probe-job",
            );
        fs::write(profile, yaml)?;
    }
    let env_file = temp.path().join(".env");
    fs::write(
        &env_file,
        "GITHUB_TOKEN=probe-github\nOPENAI_API_KEY=probe-codex\nANTHROPIC_API_KEY=probe-claude\n",
    )?;
    let env = Environment::load(&env_file)?;
    let original = LoadedConfig::load(&path)?;
    let engine = Engine::connect(&original.main.runtime.docker_host).await?;
    let storage = &original.main.storage;
    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    let coord = Coordinator::open(store, engine.clone(), &original).await?;
    let issue = claim(&coord, &original, "success").await?;
    let first = admission::admit_next(&coord.store, &original, 0)
        .await?
        .unwrap();
    jobs::launch(&coord, &original, &env, &first, 0).await?;
    let step = latest(&coord.store, &first)
        .await?
        .context("missing running setup step")?;
    assert!(step.inspect(&coord).await?.is_some());
    assert!(coord.inventory(0).await?.safe_to_admit);

    // Restart after the root step starts and make the active config's second step fail.
    coord.store.close().await?;
    fs::write(
        input.join("user.sh"),
        "#!/bin/sh\necho setup-out\necho setup-err >&2\nexit 24\n",
    )?;
    let edited = LoadedConfig::load(&path)?;
    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    let coord = Coordinator::open(store, engine.clone(), &edited).await?;
    let codex = run_turn(&coord, &edited, &env, &first, &writable, None).await?;
    assert_eq!(fs::read_to_string(writable.join("result"))?, "codex");
    fs::remove_file(writable.join("result"))?;
    fs::remove_file(writable.join("release"))?;

    let second = admission::admit_next(&coord.store, &edited, 1)
        .await?
        .unwrap();
    assert_eq!(second.issue_id, issue.to_string());
    assert_eq!(
        run_turn(
            &coord,
            &edited,
            &env,
            &second,
            &writable,
            Some("code-agent")
        )
        .await?,
        codex
    );
    fs::remove_file(writable.join("result"))?;
    fs::remove_file(writable.join("release"))?;

    let third = admission::admit_next(&coord.store, &edited, 1)
        .await?
        .unwrap();
    assert_eq!(third.agent_id, "code-agent");
    let claude = run_turn(&coord, &edited, &env, &third, &writable, None).await?;
    assert_ne!(codex, claude);
    assert_eq!(fs::read_to_string(writable.join("result"))?, "claude");
    assert!(!readonly.join("unexpected").exists());
    let completed: i64 = coord
        .store
        .call(move |db| {
            Ok(db.query_row(
                "SELECT COUNT(*) FROM sandbox_steps WHERE issue_id=? AND output_image IS NOT NULL",
                [issue.to_string()],
                |row| row.get(0),
            )?)
        })
        .await?;
    assert_eq!(completed, 4);
    cleanup_test_issue(&coord, &edited, &env, issue).await?;
    assert!(engine.client().inspect_image(&codex).await.is_err());
    assert!(engine.client().inspect_image(&claude).await.is_err());

    let failed = claim(&coord, &edited, "failure").await?;
    let attempt = admission::admit_next(&coord.store, &edited, 1)
        .await?
        .unwrap();
    let identity = coord.identity(&attempt)?;
    timeout(Duration::from_secs(45), async {
        loop {
            jobs::launch(&coord, &edited, &env, &attempt, 1).await?;
            ensure!(
                engine.inspect(&identity, None).await?.is_none(),
                "provider started after setup failure"
            );
            let id = attempt.id.clone();
            let state = coord
                .store
                .call(move |db| {
                    Ok(
                        db.query_row("SELECT state FROM attempts WHERE id=?", [id], |row| {
                            row.get::<_, String>(0)
                        })?,
                    )
                })
                .await?;
            if state == "failed" {
                return Ok::<_, anyhow::Error>(());
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("timed out waiting for setup failure")??;
    let failure_logs = coord
        .store
        .evidence_root
        .join(failed.to_string())
        .join(&attempt.id);
    assert_eq!(
        fs::read_to_string(failure_logs.join("setup.stdout.log"))?,
        "setup-out\n"
    );
    assert_eq!(
        fs::read_to_string(failure_logs.join("setup.stderr.log"))?,
        "setup-err\n"
    );
    cleanup_test_issue(&coord, &edited, &env, failed).await?;
    for provider in ["codex", "claude"] {
        engine
            .client()
            .remove_image(
                &format!("{tag}:{provider}"),
                None::<bollard::query_parameters::RemoveImageOptions>,
                None,
            )
            .await?;
    }
    coord.store.close().await?;
    Ok(())
}
