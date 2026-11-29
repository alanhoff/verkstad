use anyhow::Result;
use std::{fs, path::Path, process::Command};

const CREDENTIALS: &str =
    "GITHUB_TOKEN=test-github\nOPENAI_API_KEY=test-openai\nANTHROPIC_API_KEY=test-anthropic\n";

fn verkstad(directory: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_verkstad"));
    command.current_dir(directory).env_clear();
    command
}

fn run_successfully(command: &mut Command) -> Result<()> {
    let output = command.output()?;
    assert!(
        output.status.success(),
        "{command:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

fn stderr_on_failure(command: &mut Command) -> Result<String> {
    let output = command.output()?;
    assert!(!output.status.success(), "{command:?} succeeded");
    Ok(String::from_utf8(output.stderr)?)
}

#[test]
fn xdg_installation_works_across_working_directories() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let xdg = temp.path().join("xdg");
    let installation = xdg.join("verkstad");
    run_successfully(
        verkstad(temp.path())
            .env("XDG_CONFIG_HOME", &xdg)
            .args(["init", "--source", "csv"]),
    )?;
    assert!(installation.join("verkstad.local.yaml").is_file());
    fs::write(installation.join(".env"), CREDENTIALS)?;

    let elsewhere = temp.path().join("elsewhere");
    fs::create_dir(&elsewhere)?;
    fs::write(elsewhere.join("verkstad.local.yaml"), "invalid YAML config")?;
    fs::write(elsewhere.join(".env"), "invalid dotenv line")?;
    run_successfully(
        verkstad(&elsewhere)
            .env("XDG_CONFIG_HOME", &xdg)
            .args(["config", "validate"]),
    )
}

#[test]
fn home_config_fallback_and_missing_config_diagnostic() -> Result<()> {
    let temp = tempfile::tempdir()?;
    run_successfully(verkstad(temp.path()).arg("--help"))?;
    let home = temp.path().join("home");
    let config = home.join(".config/verkstad/verkstad.local.yaml");
    let stderr = stderr_on_failure(
        verkstad(temp.path())
            .env("HOME", &home)
            .env("XDG_CONFIG_HOME", "relative")
            .args(["config", "validate"]),
    )?;
    assert!(
        stderr.contains(config.to_string_lossy().as_ref()),
        "{stderr}"
    );
    assert!(stderr.contains("verkstad init"), "{stderr}");
    assert!(stderr.contains("--config PATH"), "{stderr}");

    run_successfully(
        verkstad(temp.path())
            .env("HOME", &home)
            .args(["init", "--source", "csv"]),
    )?;
    assert!(config.is_file());
    run_successfully(
        verkstad(temp.path())
            .env("HOME", &home)
            .env("XDG_CONFIG_HOME", "")
            .env("GITHUB_TOKEN", "test-github")
            .env("OPENAI_API_KEY", "test-openai")
            .env("ANTHROPIC_API_KEY", "test-anthropic")
            .args(["config", "validate"]),
    )
}

#[test]
fn explicit_paths_and_process_values_take_precedence() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let config = "custom/installation.yaml";
    let dotenv = temp.path().join("custom/.env");
    run_successfully(verkstad(temp.path()).args(["--config", config, "init", "--source", "csv"]))?;
    fs::write(&dotenv, CREDENTIALS)?;
    run_successfully(verkstad(temp.path()).args(["config", "validate", "--config", config]))?;

    fs::write(&dotenv, "GITHUB_TOKEN='test-malformed-value")?;
    let stderr =
        stderr_on_failure(verkstad(temp.path()).args(["config", "validate", "--config", config]))?;
    assert!(
        stderr.contains("invalid environment file custom/.env"),
        "{stderr}"
    );
    assert!(!stderr.contains("test-malformed-value"));
    fs::write(
        temp.path().join("override.env"),
        "GITHUB_TOKEN=\nOPENAI_API_KEY=test-openai\nANTHROPIC_API_KEY=test-anthropic\n",
    )?;
    run_successfully(
        verkstad(temp.path())
            .env("GITHUB_TOKEN", "test-process-value")
            .args([
                "--config",
                config,
                "--env-file",
                "override.env",
                "config",
                "validate",
            ]),
    )?;

    fs::write(&dotenv, CREDENTIALS)?;
    let stderr = stderr_on_failure(verkstad(temp.path()).args([
        "--config",
        config,
        "--env-file",
        "missing.env",
        "config",
        "validate",
    ]))?;
    assert!(
        stderr.contains("open environment file missing.env"),
        "{stderr}"
    );
    Ok(())
}

#[test]
fn shell_rejects_noninteractive_input() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let stderr = stderr_on_failure(verkstad(temp.path()).args([
        "--config",
        "missing.yaml",
        "shell",
        "12345678",
    ]))?;
    assert!(
        stderr.contains("requires an interactive input and output terminal"),
        "{stderr}"
    );
    Ok(())
}
