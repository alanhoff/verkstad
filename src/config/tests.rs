use super::*;
use std::fs;
use tempfile::tempdir;

const SAMPLE: &str = include_str!("../../config/verkstad.yaml");

#[test]
fn provider_names_match_the_config_and_persisted_tags() -> Result<()> {
    for (provider, name) in [(Provider::Codex, "codex"), (Provider::Claude, "claude")] {
        assert_eq!(provider.name(), name);
        assert_eq!(serde_json::to_value(provider)?, name);
        assert_eq!(Provider::from_name(name), Some(provider));
    }
    Ok(())
}

#[test]
fn only_servers_listed_by_a_role_require_an_environment_value() -> Result<()> {
    let root = tempdir()?;
    let path = root.path().join("verkstad.yaml");
    write_defaults(&path, crate::config::SourceType::Linear, None, None)?;
    let mut cfg = LoadedConfig::load(&path)?;
    let dotenv = root.path().join(".env");
    fs::write(
        &dotenv,
        "LINEAR_API_KEY=test-linear\nGITHUB_TOKEN=test-github\nOPENAI_API_KEY=test-openai\nANTHROPIC_API_KEY=test-anthropic\n",
    )?;
    let env = Environment::load(&dotenv)?;
    let token = "VERKSTAD_GOVERNANCE_UNLISTED_MCP_TOKEN";
    cfg.mcp_servers.insert(
        "extra".into(),
        McpServer {
            url: "https://example.test/mcp".into(),
            bearer_token_env: Some(token.into()),
        },
    );
    cfg.validation_report(&env)?;
    cfg.roles
        .get_mut("code-agent")
        .unwrap()
        .mcp_servers
        .push("extra".into());
    assert_eq!(
        cfg.validation_report(&env).unwrap_err().to_string(),
        format!("unresolved required environment reference {token}")
    );
    Ok(())
}

#[test]
fn generated_and_shipped_defaults_parse_with_their_own_assets() -> Result<()> {
    let shipped = LoadedConfig::load(Path::new("config/verkstad.yaml"))?;
    let dir = tempdir()?;
    let path = dir.path().join("verkstad.yaml");
    let team = InitTeam {
        key: "OPS".into(),
        working: Some("Building".into()),
        blocked: None,
        done: Some("Released".into()),
        scheduled: None,
    };
    write_defaults(
        &path,
        crate::config::SourceType::Linear,
        Some(&team),
        Some("example/tools"),
    )?;
    let loaded = LoadedConfig::load(&path)?;
    assert_eq!(
        loaded.main.storage.database,
        dir.path().join("var/verkstad.sqlite3")
    );
    let WorkflowSource::Linear { config, .. } = &loaded.workflows["linear-delivery"].source else {
        anyhow::bail!("expected a Linear workflow");
    };
    assert_eq!(config.teams[0].key, "OPS");
    assert_eq!(config.teams[0].statuses.working, "Building");
    assert_eq!(loaded.main.repository_hints[0].repository, "example/tools");
    assert_eq!(
        loaded.roles.keys().collect::<Vec<_>>(),
        shipped.roles.keys().collect::<Vec<_>>()
    );
    assert!(
        loaded
            .assets
            .contains_key(&loaded.roles["code-agent"].instructions_file)
    );
    assert!(write_defaults(&path, crate::config::SourceType::Linear, None, None).is_err());
    Ok(())
}

#[test]
fn configuration_rejects_invalid_references_types_and_weakened_acceptance() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("verkstad.yaml");
    write_defaults(&path, crate::config::SourceType::Linear, None, None)?;
    for (source, replacement) in [
        ("  codex:\n", "  codex: {}\n  codex:\n"),
        (
            "token_env: GITHUB_TOKEN",
            "token_env: GITHUB_TOKEN\n  merge_method: squash",
        ),
        (
            "./agents/core.yaml",
            "./agents/core.yaml\n  - ./agents/core.yaml",
        ),
        ("from_env: OPENAI_API_KEY", "from_env: GITHUB_TOKEN"),
        ("./var/verkstad.sqlite3", "./var/workspaces/leaked.sqlite3"),
        ("listen: 127.0.0.1:7411", "listen: localhost:7411"),
    ] {
        let mutated = SAMPLE.replace(source, replacement);
        assert_ne!(SAMPLE, mutated);
        fs::write(&path, mutated)?;
        assert!(LoadedConfig::load(&path).is_err(), "{source}");
    }
    fs::write(&path, SAMPLE)?;
    let workflow_path = dir.path().join("workflows/linear.yaml");
    let workflow = include_str!("../../config/workflows/linear.yaml");
    for (source, replacement) in [
        ("page_size: 50", "page_size: 50\n    mystery: 1"),
        ("field: priority", "field: team_key, field: priority"),
        ("field: team_key", "field: typo"),
        ("op: in, values: [ENG]", "op: in, value: ENG, values: [ENG]"),
        ("{field: team_key, op: in, values: [ENG]}", "{any: []}"),
    ] {
        fs::write(&workflow_path, workflow.replace(source, replacement))?;
        assert!(LoadedConfig::load(&path).is_err(), "{source}");
    }
    fs::write(&workflow_path, workflow)?;
    let role_path = dir.path().join("agents/core.yaml");
    let roles = fs::read_to_string(&role_path)?;
    for (source, replacement) in [
        ("  delivery-agent:", "  renamed:"),
        ("profile: codex", "profile: missing"),
        ("./prompts/delivery.md", "./absent"),
    ] {
        fs::write(&role_path, roles.replace(source, replacement))?;
        assert!(LoadedConfig::load(&path).is_err());
    }
    let code = roles.split_once("  code-agent:\n").unwrap().1;
    let specialist = code.split_once("  review-agent:\n").unwrap().0;
    fs::write(&role_path, format!("{roles}\n  researcher:\n{specialist}"))?;
    assert_eq!(LoadedConfig::load(&path)?.roles.len(), 4);
    Ok(())
}

#[test]
fn snapshots_keep_instruction_bytes_and_reload_refuses_restart_only_changes() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("verkstad.yaml");
    write_defaults(&path, crate::config::SourceType::Linear, None, None)?;
    let loaded = LoadedConfig::load(&path)?;
    let role_path = loaded.roles["code-agent"].instructions_file.clone();
    fs::write(&role_path, "Updated agent instructions")?;
    fs::write(
        &path,
        SAMPLE.replace("max_active_issues: 3", "max_active_issues: 1"),
    )?;
    let candidate = LoadedConfig::load(&path)?;
    loaded.check_reload(&candidate)?;
    assert_ne!(loaded.hash, candidate.hash);
    assert_ne!(loaded.assets[&role_path], candidate.assets[&role_path]);
    for (source, replacement) in [
        ("./var/verkstad.sqlite3", "./other.db"),
        ("listen: 127.0.0.1:7411", "listen: 127.0.0.1:7412"),
    ] {
        fs::write(&path, SAMPLE.replace(source, replacement))?;
        assert!(loaded.check_reload(&LoadedConfig::load(&path)?).is_err());
    }
    Ok(())
}

#[test]
fn environment_load_uses_data_and_redacts_diagnostics() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join(".env");
    fs::write(
        &path,
        "PATH=ignored\nVERKSTAD_TEST_TOKEN='do-not-print'\nVERKSTAD_TEST_STRING='$(false)'\n",
    )?;
    let env = Environment::load(&path)?;
    assert_eq!(env.get("PATH"), std::env::var("PATH").ok().as_deref());
    assert_eq!(env.get("VERKSTAD_TEST_STRING"), Some("$(false)"));
    assert_eq!(env.redact("error: do-not-print"), "error: [redacted]");
    assert_eq!(
        env.redact("https://example.org/spec?v=1 and https://store.test/a?X-Goog-Signature=unknown&Expires=2"),
        "https://example.org/spec?v=1 and [redacted URL]"
    );
    assert_eq!(
        env.redact("https://user:private@host.invalid/"),
        "[redacted URL]"
    );
    fs::write(&path, "SECRET=(bad secret line\n")?;
    assert!(
        !Environment::load(&path)
            .err()
            .unwrap()
            .to_string()
            .contains("bad secret")
    );
    Ok(())
}

#[test]
fn interrupted_init_reuses_identical_assets_and_detects_conflicts_before_publication() -> Result<()>
{
    let dir = tempdir()?;
    let path = dir.path().join("verkstad.yaml");
    write_defaults(&path, crate::config::SourceType::Linear, None, None)?;
    fs::remove_file(&path)?;
    let prompts = dir.path().join("agents/prompts");
    fs::remove_file(prompts.join("delivery.md"))?;
    write_defaults(&path, crate::config::SourceType::Linear, None, None)?;
    fs::remove_file(&path)?;
    fs::remove_file(prompts.join("delivery.md"))?;
    fs::write(prompts.join("code-change.md"), "user content")?;
    assert!(write_defaults(&path, crate::config::SourceType::Linear, None, None).is_err());
    assert!(!prompts.join("delivery.md").exists());
    assert!(!path.exists());
    let fresh = tempdir()?;
    assert!(
        write_defaults(
            &fresh.path().join("agents"),
            crate::config::SourceType::Linear,
            None,
            None
        )
        .is_err()
    );
    assert!(fs::read_dir(fresh.path())?.next().is_none());
    Ok(())
}
