use super::*;
use crate::store::Store;
use std::fs;
use tempfile::tempdir;

const SAMPLE: &str = include_str!("../../config/verkstad.yaml");

#[test]
fn chatgpt_auth_is_codex_only_and_protects_profile_storage() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("verkstad.yaml");
    write_defaults(&path, SourceType::Csv, None, None)?;
    let profile_path = dir.path().join("profiles/codex.yaml");
    let mut settings: ProfileFile = read_yaml(&profile_path)?;
    settings.profile.auth = ProfileAuth::Chatgpt {};
    fs::write(&profile_path, serde_saphyr::to_string(&settings)?)?;
    let config = LoadedConfig::load(&path)?;
    assert!(matches!(
        config.profiles["codex"].auth,
        ProfileAuth::Chatgpt {}
    ));
    fs::write(
        dir.path().join(".env"),
        "GITHUB_TOKEN=fixture\nANTHROPIC_API_KEY=fixture\n",
    )?;
    config.validate_environment(&Environment::load(&dir.path().join(".env"))?)?;

    let profiles = chatgpt::profiles_root(&config.main.storage.database);
    fs::create_dir_all(&profiles)?;
    let sandbox = SandboxConfig {
        setup: Vec::new(),
        volumes: vec![WorkflowVolume::Bind {
            source: profiles,
            target: "/mnt/host".into(),
            read_only: true,
        }],
    };
    assert!(
        sandbox
            .validate_volumes(&config.main, config.profiles.values(), None)
            .unwrap_err()
            .to_string()
            .contains("overlaps supervisor path")
    );

    settings.profile.provider = Provider::Claude;
    fs::write(&profile_path, serde_saphyr::to_string(&settings)?)?;
    assert!(
        format!("{:#}", LoadedConfig::load(&path).unwrap_err())
            .contains("requires the Codex provider")
    );
    assert!(serde_saphyr::from_str::<ProfileAuth>("kind: chatgpt\npath: /tmp\n").is_err());
    Ok(())
}

#[tokio::test]
async fn sandbox_paths_are_workflow_relative_and_scripts_are_pinned() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("verkstad.yaml");
    write_defaults(&path, SourceType::Csv, None, None)?;
    let original = LoadedConfig::load(&path)?;
    assert!(
        original.snapshot["workflows"]["csv-delivery"]
            .get("sandbox")
            .is_none()
    );
    let root = dir.path().canonicalize()?.join("workflows");
    let path_to_yaml = root.join("csv.yaml");
    let original_yaml = fs::read_to_string(&path_to_yaml)?;
    let script = root.join("prepare.sh");
    let source = root.join("data");
    fs::create_dir(&source)?;
    fs::write(&script, "#!/bin/sh\necho first\n")?;
    fs::write(
        &path_to_yaml,
        format!(
            "{original_yaml}\nsandbox:\n  config:\n    setup:\n      - file: ./prepare.sh\n    volumes:\n      - type: bind\n        source: ./data\n        target: /mnt/data\n"
        ),
    )?;
    let first = LoadedConfig::load(&path)?;
    let sandbox = &first.workflows["csv-delivery"]
        .sandbox
        .as_ref()
        .unwrap()
        .config;
    assert_eq!(sandbox.setup[0].file, script);
    assert!(matches!(sandbox.setup[0].run_as, SetupUser::User));
    let WorkflowVolume::Bind {
        source: actual,
        target,
        read_only,
    } = &sandbox.volumes[0];
    assert_eq!(actual, &source);
    assert_eq!(target, "/mnt/data");
    assert!(read_only);

    let store = Store::open(
        &first.main.storage.database,
        &first.main.storage.workspace_root,
    )
    .await?;
    snapshots::save(&store, &first).await?;
    fs::write(&script, "#!/bin/sh\necho edited\n")?;
    let edited = LoadedConfig::load(&path)?;
    assert_ne!(first.hash, edited.hash);
    let recovered = snapshots::revision(&store, &first.hash).await?;
    assert_eq!(recovered.assets[&script], b"#!/bin/sh\necho first\n");
    let old =
        serde_json::from_value::<Workflow>(original.snapshot["workflows"]["csv-delivery"].clone())?;
    assert!(old.sandbox.is_none());
    store.close().await?;
    Ok(())
}

#[test]
fn sandbox_rejects_invalid_inputs_and_protects_supervisor_paths() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("verkstad.yaml");
    write_defaults(&path, SourceType::Csv, None, None)?;
    let workflow = dir.path().join("workflows/csv.yaml");
    let original = fs::read_to_string(&workflow)?;
    fs::create_dir(dir.path().join("workflows/share"))?;
    fs::create_dir(dir.path().join("var"))?;
    fs::write(
        dir.path().join("workflows/prepare.sh"),
        "echo missing shebang\n",
    )?;
    let bind = "      - type: bind\n        source: ./share\n        target: /mnt/share\n";
    for (key, yaml, error) in [
        (
            "missing script",
            "    setup: [{file: ./missing}]\n".into(),
            "regular file",
        ),
        (
            "run user",
            "    setup: [{file: ./prepare.sh, run_as: other}]\n".into(),
            "other",
        ),
        (
            "shebang",
            "    setup: [{file: ./prepare.sh}]\n".into(),
            "shebang",
        ),
        (
            "mount type",
            format!(
                "    volumes:\n{}",
                bind.replace("type: bind", "type: volume")
            ),
            "volume",
        ),
        (
            "relative target",
            format!("    volumes:\n{}", bind.replace("/mnt/share", "mnt/share")),
            "absolute",
        ),
        (
            "parent component",
            format!(
                "    volumes:\n{}",
                bind.replace("/mnt/share", "/mnt/../workspace")
            ),
            "normalized",
        ),
        (
            "workspace target",
            format!(
                "    volumes:\n{}",
                bind.replace("/mnt/share", "/workspace/jobs")
            ),
            "managed path",
        ),
        (
            "wrapper target",
            format!(
                "    volumes:\n{}",
                bind.replace("/mnt/share", "/usr/local/bin")
            ),
            "managed path",
        ),
        (
            "duplicate target",
            format!("    volumes:\n{bind}{bind}"),
            "duplicate bind target",
        ),
        (
            "missing source",
            format!("    volumes:\n{}", bind.replace("./share", "./missing")),
            "resolve bind source",
        ),
        (
            "database source",
            format!("    volumes:\n{}", bind.replace("./share", "../var")),
            "supervisor path",
        ),
    ] {
        fs::write(
            &workflow,
            format!("{original}\nsandbox:\n  config:\n{yaml}"),
        )?;
        let detail = format!("{:#}", LoadedConfig::load(&path).expect_err(key));
        assert!(detail.contains(error), "{key}: {detail}");
    }

    fs::write(
        &workflow,
        format!("{original}\nsandbox:\n  config:\n    volumes:\n{bind}"),
    )?;
    let cfg = LoadedConfig::load(&path)?;
    let data = dir.path().join("workflows/share");
    let dotenv = data.join("credentials");
    fs::write(
        &dotenv,
        "GITHUB_TOKEN=test-github\nOPENAI_API_KEY=test-codex\nANTHROPIC_API_KEY=test-claude\n",
    )?;
    assert!(
        format!(
            "{:#}",
            cfg.validate_environment(&Environment::load(&dotenv)?)
                .unwrap_err()
        )
        .contains("supervisor path")
    );
    fs::remove_file(dotenv)?;
    fs::remove_dir(&data)?;
    std::os::unix::fs::symlink(dir.path().join("var"), &data)?;
    assert!(
        cfg.workflows["csv-delivery"]
            .sandbox
            .as_ref()
            .unwrap()
            .config
            .validate_volumes(&cfg.main, cfg.profiles.values(), None)
            .is_err()
    );
    Ok(())
}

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
    assert_eq!(loaded.main.agents.len(), 3);
    assert!(loaded.mcp_servers.contains_key("linear"));
    assert!(write_defaults(&path, crate::config::SourceType::Linear, None, None).is_err());
    for source in [
        SourceType::GithubIssues,
        SourceType::GithubPrs,
        SourceType::Csv,
    ] {
        let path = dir.path().join(source.as_str()).join("verkstad.yaml");
        write_defaults(&path, source, None, None)?;
        let loaded = LoadedConfig::load(&path)?;
        assert_eq!(loaded.main.agents.len(), 3);
        assert!(!loaded.mcp_servers.contains_key("linear"));
        assert!(
            loaded
                .roles
                .values()
                .all(|agent| agent.mcp_servers.iter().all(|name| name != "linear"))
        );
    }
    Ok(())
}

#[test]
fn configuration_rejects_invalid_references_types_and_weakened_acceptance() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("verkstad.yaml");
    write_defaults(&path, crate::config::SourceType::Linear, None, None)?;
    for (source, replacement) in [
        (
            "./profiles/codex.yaml",
            "./profiles/codex.yaml\n  - ./profiles/codex.yaml",
        ),
        (
            "token_env: GITHUB_TOKEN",
            "token_env: GITHUB_TOKEN\n  merge_method: squash",
        ),
        (
            "./agents/delivery-agent.yaml",
            "./agents/delivery-agent.yaml\n  - ./agents/delivery-agent.yaml",
        ),
        ("./var/verkstad.sqlite3", "./var/workspaces/leaked.sqlite3"),
        ("listen: 127.0.0.1:7411", "listen: localhost:7411"),
    ] {
        let mutated = SAMPLE.replace(source, replacement);
        assert_ne!(SAMPLE, mutated);
        fs::write(&path, mutated)?;
        assert!(LoadedConfig::load(&path).is_err(), "{source}");
    }
    fs::write(&path, SAMPLE)?;
    let profile_path = dir.path().join("profiles/codex.yaml");
    let profile = fs::read_to_string(&profile_path)?;
    fs::write(
        &profile_path,
        profile.replace("from_env: OPENAI_API_KEY", "from_env: GITHUB_TOKEN"),
    )?;
    assert!(LoadedConfig::load(&path).is_err());
    fs::write(&profile_path, profile)?;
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
    let agent_file = dir.path().join("agents/delivery-agent.yaml");
    let agent = fs::read_to_string(&agent_file)?;
    for (source, replacement) in [
        ("id: delivery-agent\n", ""),
        ("id: delivery-agent", "id: renamed"),
        ("profile: codex", "profile: missing"),
        ("./prompts/delivery.md", "./absent"),
        ("skills: [", "mystery: true\nskills: ["),
    ] {
        fs::write(&agent_file, agent.replace(source, replacement))?;
        assert!(LoadedConfig::load(&path).is_err(), "{source}");
    }
    fs::write(&agent_file, agent)?;

    let mut config: Config = read_yaml(&path)?;
    config.agents.push("./agents/researcher.yaml".into());
    fs::write(&path, serde_saphyr::to_string(&config)?)?;
    let researcher_file = dir.path().join("agents/researcher.yaml");
    let code = fs::read_to_string(dir.path().join("agents/code-agent.yaml"))?;
    fs::write(&researcher_file, &code)?;
    assert!(
        LoadedConfig::load(&path)
            .unwrap_err()
            .to_string()
            .contains("duplicate agent ID code-agent")
    );
    fs::write(
        &researcher_file,
        format!(
            "{}\nmodel: sonnet\nreasoning: high\n",
            code.replace("id: code-agent", "id: researcher")
        ),
    )?;
    let loaded = LoadedConfig::load(&path)?;
    assert_eq!(loaded.roles.len(), 4);
    assert_eq!(loaded.roles["researcher"].model.as_deref(), Some("sonnet"));
    assert_eq!(
        loaded.roles["researcher"].reasoning.as_deref(),
        Some("high")
    );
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
