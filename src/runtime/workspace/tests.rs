use super::*;
use crate::config::{self, CredentialStrategy};
use serde_json::Value;
use std::{fs, os::unix::fs::symlink};

#[test]
fn protects_inputs_and_scopes_native_state_mounts() -> Result<()> {
    let root = tempfile::tempdir()?;
    let attempt = Uuid::new_v4();
    let private = root.path().join("private");
    let inputs = private.join("jobs").join(attempt.to_string());
    let state = private.join("state/codex/session1");
    fs::create_dir_all(&inputs)?;
    fs::create_dir_all(&state)?;
    let source = inputs.join("gitconfig");
    let target = format!("/workspace/jobs/{attempt}/gitconfig");
    fs::write(&source, b"fixture")?;
    let mut mount = JobMount {
        source: source.clone(),
        target,
        read_only: true,
    };
    assert_eq!(mount.validated_source(attempt, &private)?, source);
    mount.read_only = false;
    assert!(mount.validated_source(attempt, &private).is_err());
    mount.target = "/workspace/state/codex/session1".into();
    mount.source = state;
    assert_eq!(mount.validated_source(attempt, &private)?, mount.source);
    mount.target = "/workspace/state/Codex/session1".into();
    mount.source = private.join("state/Codex/session1");
    fs::create_dir_all(&mount.source)?;
    assert!(mount.validated_source(attempt, &private).is_err());
    mount.target = "/workspace/state/codex/session1".into();
    mount.source = inputs.clone();
    assert!(mount.validated_source(attempt, &private).is_err());
    mount.target = "/var/run/docker.sock".into();
    assert!(mount.validated_source(attempt, &private).is_err());
    fs::remove_file(&source)?;
    let outside = root.path().join("private-env");
    fs::write(&outside, b"fixture credential")?;
    symlink(outside, &source)?;
    mount = JobMount {
        source,
        target: format!("/workspace/jobs/{attempt}/gitconfig"),
        read_only: true,
    };
    assert!(mount.validated_source(attempt, &private).is_err());
    for name in HOME_DIRECTORIES {
        let source = private.join("home").join(name);
        fs::create_dir_all(&source)?;
        let mut mount = JobMount {
            source,
            target: format!("/home/verkstad/{name}"),
            read_only: false,
        };
        assert_eq!(mount.validated_source(attempt, &private)?, mount.source);
        mount.read_only = true;
        assert!(mount.validated_source(attempt, &private).is_err());
        mount.read_only = false;
        mount.target = "/home/verkstad/.config".into();
        assert!(mount.validated_source(attempt, &private).is_err());
        mount.target = format!("/home/verkstad/{name}");
        mount.source = inputs.clone();
        assert!(mount.validated_source(attempt, &private).is_err());
    }
    Ok(())
}

fn workspace() -> Result<(tempfile::TempDir, LoadedConfig, Workspace)> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("verkstad.yaml");
    config::write_defaults(&path, crate::config::SourceType::Linear, None, None)?;
    let cfg = LoadedConfig::load(&path)?;
    std::fs::create_dir_all(&cfg.main.storage.workspace_root)?;
    let ws = Workspace::seed(&cfg, Uuid::new_v4())?;
    Ok((root, cfg, ws))
}

#[test]
fn chatgpt_stages_the_session_link_and_scrubs_refreshed_credentials() -> Result<()> {
    let (root, mut cfg, workspace) = workspace()?;
    let login = crate::config::chatgpt::test_login(&root.path().join("db"), "codex")?;
    let profile = cfg.main.profiles.get_mut("codex").unwrap();
    profile.auth = ProfileAuth::Chatgpt {};
    let attempt = Uuid::new_v4();
    let uid = rustix::process::geteuid().as_raw();

    workspace.prepare(
        &cfg,
        "delivery-agent",
        &cfg.main.profiles["codex"],
        "session",
        attempt,
        false,
    )?;
    workspace.stage_chatgpt(&login, "session", attempt, uid)?;
    let link = workspace.private.join("state/codex/session/auth.json");
    assert_eq!(fs::read_link(&link)?, Path::new(CONTAINER_CREDENTIAL));
    let mut refreshed = login.read_login(uid)?;
    refreshed["tokens"]["access_token"] = json!("rotated-access-token");
    files::write(
        &login.0,
        Path::new(CREDENTIAL),
        &serde_json::to_vec(&refreshed)?,
    )?;
    workspace.stage_chatgpt(&login, "session", attempt, uid)?;

    let redact =
        workspace.credential_redactor_with_refresh(Provider::Codex, attempt, Some(&refreshed))?;
    assert_eq!(
        redact("initial-access-token and rotated-access-token"),
        "[redacted] and [redacted]"
    );
    workspace.forget_chatgpt_link("session")?;
    workspace.forget_credential(Provider::Codex, attempt)?;
    assert!(fs::symlink_metadata(&link).is_err());
    assert_eq!(login.read_login(uid)?, refreshed);
    Ok(())
}

#[test]
fn reject_workspace_links_and_other_issue_paths() -> Result<()> {
    let (dir, cfg, ws) = workspace()?;
    let attempt = Uuid::new_v4();
    let outside = dir.path().join("outside");
    std::fs::write(&outside, "outside")?;
    ws.write_job_file(attempt, "stdout.log", b"test")?;
    let result = ws.root.join(job(attempt)).join("provider-result.json");
    symlink(&outside, &result)?;
    assert!(ws.read_job_file(attempt, "provider-result.json").is_err());
    assert!(
        ws.write_job_file(attempt, "provider-result.json", b"overwrite")
            .is_err()
    );
    std::fs::remove_file(&result)?;
    std::fs::hard_link(&outside, &result)?;
    assert!(ws.read_job_file(attempt, "provider-result.json").is_err());
    assert!(
        ws.write_job_file(attempt, "provider-result.json", b"overwrite")
            .is_err()
    );
    assert_eq!(std::fs::read(&outside)?, b"outside");
    let next = Uuid::new_v4();
    symlink(dir.path(), ws.root.join(job(next)))?;
    assert!(ws.write_job_file(next, "x", b"escape").is_err());
    assert!(!dir.path().join("x").exists());
    assert!(
        ws.prepare(
            &cfg,
            "code-agent",
            &cfg.main.profiles["claude"],
            "../escape",
            next,
            false
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn saved_state_import_archive_and_resume_are_context_scoped() -> Result<()> {
    let (dir, mut cfg, ws) = workspace()?;
    let credentials = dir.path().join("login");
    std::fs::create_dir(&credentials)?;
    let secret = "test-secret-from-the-import";
    std::fs::write(
        credentials.join(".credentials.json"),
        serde_json::to_vec(&json!({"claudeAiOauth":{"accessToken":secret}}))?,
    )?;
    std::fs::write(credentials.join("settings.json"), "host only")?;
    cfg.main.profiles.get_mut("claude").unwrap().auth = ProfileAuth::StateDirectory {
        path: credentials,
        provider: Provider::Claude,
        strategy: CredentialStrategy::CopyCredentialFile,
        refresh_writes: false,
    };
    let attempt = Uuid::new_v4();
    let native = Uuid::new_v4().to_string();
    let prepared = ws.prepare(
        &cfg,
        "code-agent",
        &cfg.main.profiles["claude"],
        "ctx",
        attempt,
        false,
    )?;
    for mount in &prepared.mounts {
        assert_eq!(mount.validated_source(attempt, &ws.private)?, mount.source);
    }
    let credential = prepared
        .mounts
        .iter()
        .find(|m| m.target.ends_with(".credentials.json"))
        .unwrap();
    assert!(credential.read_only && credential.source.starts_with(&ws.private));
    assert!(!ws.root.join("state/claude/ctx/.credentials.json").exists());
    let state = prepared.mounts.iter().find(|m| !m.read_only).unwrap();
    assert!(!state.source.join("settings.json").exists());
    assert!(!state.source.join("projects").exists());
    let row = json!({"sessionId":native,"message":secret});
    files::write(
        &state.source,
        &Path::new("projects/-workspace").join(format!("{native}.jsonl")),
        row.to_string().as_bytes(),
    )?;
    assert!(ws.has_native(Provider::Claude, "ctx", &native)?);
    assert!(!ws.has_native(Provider::Claude, "other", &native)?);
    ws.archive(
        Provider::Claude,
        "ctx",
        attempt,
        Some(&native),
        str::to_owned,
    )?;
    ws.archive(
        Provider::Claude,
        "ctx",
        attempt,
        Some(&native),
        str::to_owned,
    )?;
    let path = Path::new("session-archive/claude/ctx")
        .join(attempt.to_string())
        .join(format!("{native}.jsonl"));
    let retained: Value = serde_json::from_slice(&files::read(&ws.root, &path)?)?;
    assert_eq!(retained["message"], "[redacted]");
    ws.forget_credential(Provider::Claude, attempt)?;
    assert!(!credential.source.exists());
    assert_eq!(
        files::read(&ws.private, &path)?,
        files::read(&ws.root, &path)?
    );
    Ok(())
}

#[test]
fn private_inputs_remain_immutable_across_job_recovery() -> Result<()> {
    let (_dir, cfg, ws) = workspace()?;
    let attempt = Uuid::new_v4();
    let profile = &cfg.main.profiles["codex"];
    let mut prepared = ws.prepare(&cfg, "delivery-agent", profile, "ctx", attempt, false)?;
    ws.stage(&mut prepared, "finite prompt", "[user]\n")?;
    for mount in &prepared.mounts {
        assert_eq!(mount.validated_source(attempt, &ws.private)?, mount.source);
    }
    let source = prepared
        .mounts
        .iter()
        .find(|m| m.target.ends_with("/prompt.txt"))
        .unwrap();
    assert!(source.read_only && source.source.starts_with(&ws.private));
    std::fs::write(
        ws.root.join(job(attempt)).join("prompt.txt"),
        "workspace edit",
    )?;
    assert_eq!(std::fs::read(&source.source)?, b"finite prompt");
    // The git configuration carries the job token, so only the private copy exists.
    assert!(!ws.root.join(job(attempt)).join("gitconfig").exists());
    let mut retried = ws.prepare(&cfg, "delivery-agent", profile, "ctx", attempt, false)?;
    ws.stage(&mut retried, "finite prompt", "[user]\n")?;
    assert!(
        ws.stage(&mut retried, "different prompt", "[user]\n")
            .is_err()
    );
    Ok(())
}

#[test]
fn live_redaction_history_is_private_immutable_and_fixed_file_only() -> Result<()> {
    let (_root, _cfg, ws) = workspace()?;
    let attempt = Uuid::new_v4();
    assert!(ws.live_secrets(attempt).is_err());
    let secrets = vec!["launch-key".to_owned(), "turn-token".to_owned()];
    ws.stage_live_secrets(attempt, &secrets)?;
    assert_eq!(
        ws.live_secrets(attempt)?,
        vec![b"launch-key".to_vec(), b"turn-token".to_vec()]
    );
    assert!(
        ws.stage_live_secrets(attempt, &["different".to_owned()])
            .is_err()
    );
    assert!(
        !ws.root
            .join("jobs")
            .join(attempt.to_string())
            .join("live-secrets.json")
            .exists()
    );
    let auth = job(attempt).join("credential/auth.json");
    files::write(&ws.private, &auth, br#"{"OPENAI_API_KEY":"file-key"}"#)?;
    assert_eq!(
        ws.fixed_file_secret(attempt, Provider::Codex)?.as_deref(),
        Some("file-key")
    );
    files::write(
        &ws.private,
        &auth,
        br#"{"tokens":{"access_token":"rotating"}}"#,
    )?;
    assert!(ws.fixed_file_secret(attempt, Provider::Codex)?.is_none());
    assert!(ws.fixed_file_secret(attempt, Provider::Claude)?.is_none());
    ws.forget_live_secrets(attempt)?;
    assert!(ws.live_secrets(attempt).is_err());
    Ok(())
}

#[test]
fn receipt_mount_is_scoped_to_turn_and_writable() -> Result<()> {
    let (_dir, cfg, ws) = workspace()?;
    let attempt = Uuid::new_v4();
    let prepared = ws.prepare(
        &cfg,
        "code-agent",
        &cfg.main.profiles["claude"],
        "receipt-test",
        attempt,
        false,
    )?;
    let mount = prepared
        .mounts
        .iter()
        .find(|m| m.target == SHELL_RECEIPT_TARGET)
        .context("receipt mount missing")?;
    assert_eq!(
        mount.validated_source(attempt, &ws.private)?,
        ws.private.join("shell-receipts").join(attempt.to_string())
    );
    assert!(mount.validated_source(Uuid::new_v4(), &ws.private).is_err());
    let mut invalid = mount.clone();
    invalid.read_only = true;
    assert!(invalid.validated_source(attempt, &ws.private).is_err());
    Ok(())
}
