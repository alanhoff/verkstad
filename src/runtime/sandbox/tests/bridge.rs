use super::*;
use crate::{
    config::{Config, ProfileAuth, bridge::test_login},
    runtime::workspace::files,
};
use serde_json::Value;

const BRIDGE_JOB: &str = r#"#!/bin/sh
set -eu
test -z "${CODEX_API_KEY-}${OPENAI_API_KEY-}"
test "$(readlink "$CODEX_HOME/auth.json")" = /home/verkstad/.codex-auth/auth.json
test ! -e /home/verkstad/.codex/config.toml
test ! -e /home/verkstad/.codex-auth/config.toml
case " $* " in
    *' cli_auth_credentials_store="file" '*) ;;
    *) exit 20 ;;
esac
native=4ea66121-ae60-42dd-9b85-07a2d6ab4966
case " $* " in
    *' resume '*" $native "*)
        grep -q 'host-access-token' "$CODEX_HOME/auth.json"
        message='resumed with host refresh'
        ;;
    *)
        grep -q 'initial-access-token' "$CODEX_HOME/auth.json"
        auth_dir=/home/verkstad/.codex-auth
        umask 077
        sed 's/initial-access-token/rotated-access-token/' "$auth_dir/auth.json" > "$auth_dir/replacement"
        mv "$auth_dir/replacement" "$auth_dir/auth.json"
        grep -q 'rotated-access-token' "$CODEX_HOME/auth.json"
        message='initial-access-token rotated-access-token'
        ;;
esac
mkdir -p "$CODEX_HOME/sessions"
printf '{"type":"session_meta","payload":{"id":"%s"},"message":"%s"}\n' "$native" "$message" \
    > "$CODEX_HOME/sessions/rollout-bridge-$native.jsonl"
while [ "$#" -gt 1 ] && [ "$1" != -o ]; do shift; done
test "$1" = -o
printf '%s\n' "$message" > "$2"
printf '%s\n' "$message" >&2
printf '{"type":"thread.started","thread_id":"%s"}\n' "$native"
printf '{"type":"turn.completed","message":"%s"}\n' "$message"
touch /workspace/artifacts/result
while [ ! -f /workspace/artifacts/release ]; do sleep 0.05; done
"#;

#[tokio::test]
#[ignore = "requires a local Docker daemon and the Docker CLI"]
async fn codex_bridge_shares_atomic_refreshes_across_supervisor_restart() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let host = temp.path().join("host");
    fs::create_dir(&host)?;
    let bridge = test_login(&host)?;
    fs::write(
        host.join(".codex/config.toml"),
        "private host configuration",
    )?;
    let host_auth = host.join(".codex/auth.json");

    let context = tempfile::tempdir()?;
    let tag = format!("verkstad-bridge-probe-{}", Uuid::new_v4().simple());
    build_images(context.path(), &tag, &["codex"], BRIDGE_JOB)?;
    let path = temp.path().join("verkstad.yaml");
    write_defaults(&path, SourceType::Csv, None, None)?;
    let mut settings: Config = serde_saphyr::from_str(&fs::read_to_string(&path)?)?;
    let profile = settings.profiles.get_mut("codex").unwrap();
    profile.auth = ProfileAuth::Bridge {};
    profile.image = format!("{tag}:codex");
    profile.executable = "/usr/local/bin/probe-job".into();
    fs::write(&path, serde_saphyr::to_string(&settings)?)?;
    let cfg = LoadedConfig::load(&path)?;
    let env_file = temp.path().join(".env");
    fs::write(
        &env_file,
        "GITHUB_TOKEN=probe-github\nANTHROPIC_API_KEY=probe-claude\n",
    )?;
    let env = Environment::load(&env_file)?;
    cfg.validate_environment(&env)?;

    let engine = Engine::connect(&cfg.main.runtime.docker_host).await?;
    let storage = &cfg.main.storage;
    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    let coord = Coordinator::open(store, engine.clone(), &cfg).await?;
    let issue = claim(&coord, &cfg, "bridge").await?;
    let first = admission::admit_with_bridge(&coord.store, &cfg, 0, || Ok(bridge.clone()))
        .await?
        .context("admit the first bridge turn")?;
    let output = first.workspace_path.join("artifacts");
    jobs::launch(&coord, &cfg, &env, &first, 0).await?;
    coord.store.close().await?;

    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    let coord = Coordinator::open(store, engine, &cfg).await?;
    let first = admission::list_live(&coord.store)
        .await?
        .pop()
        .context("recover bridge turn")?;
    assert_eq!(first.codex_bridge.as_ref(), Some(&bridge));
    run_turn(&coord, &cfg, &env, &first, &output, Some("delivery-agent")).await?;
    let rotated = fs::read_to_string(&host_auth)?;
    assert!(host_auth.is_symlink());
    assert!(rotated.contains("rotated-access-token"));
    let files = first.workspace_path.join("jobs").join(&first.id);
    let metadata: Value = serde_json::from_slice(&fs::read(files.join("metadata.json"))?)?;
    let session = metadata["session"]["id"].as_str().unwrap();
    let archived = first
        .workspace_path
        .join("session-archive/codex")
        .join(session)
        .join(&first.id)
        .join("4ea66121-ae60-42dd-9b85-07a2d6ab4966.jsonl");
    for file in [
        files.join("stdout.jsonl"),
        files.join("stderr.log"),
        files.join("last-message.md"),
        files.join("final.md"),
        archived,
    ] {
        assert!(fs::read_to_string(file)?.contains("[redacted] [redacted]"));
    }
    let private = storage
        .workspace_root
        .join(".verkstad-private")
        .join(issue.to_string());
    assert!(
        private
            .join("state/codex")
            .join(session)
            .join("auth.json")
            .symlink_metadata()
            .is_err()
    );
    assert!(
        !private
            .join("jobs")
            .join(&first.id)
            .join("credential/bridge-redaction.json")
            .exists()
    );

    let host_refresh = rotated.replace("rotated-access-token", "host-access-token");
    files::write(&bridge.0, Path::new("auth.json"), host_refresh.as_bytes())?;
    fs::remove_file(output.join("result"))?;
    fs::remove_file(output.join("release"))?;
    let second = admission::admit_with_bridge(&coord.store, &cfg, 1, || Ok(bridge.clone()))
        .await?
        .context("admit the resumed bridge turn")?;
    run_turn(&coord, &cfg, &env, &second, &output, None).await?;
    let final_message = second
        .workspace_path
        .join("jobs")
        .join(&second.id)
        .join("final.md");
    assert_eq!(
        fs::read_to_string(final_message)?.trim(),
        "resumed with host refresh"
    );
    cleanup_test_issue(&coord, &cfg, &env, issue).await?;
    assert_eq!(fs::read_to_string(host_auth)?, host_refresh);
    coord.store.close().await?;
    Ok(())
}
