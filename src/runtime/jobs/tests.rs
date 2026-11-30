use super::*;
use crate::config::{Config, ProfileFile, SourceType, snapshots, write_defaults};
use std::fs;

#[tokio::test]
async fn launches_use_pinned_agent_overrides_and_active_profile_defaults() -> Result<()> {
    let cases = [
        (
            "delivery-agent",
            "codex",
            "    model: agent-model\n    reasoning: null\n",
            "agent-model",
            ["-c", "model_reasoning_effort=\"low\""],
        ),
        (
            "review-agent",
            "codex",
            "    reasoning: high\n",
            "profile-model",
            ["-c", "model_reasoning_effort=\"high\""],
        ),
        (
            "code-agent",
            "claude",
            "    model: agent-model\n    reasoning: high\n",
            "agent-model",
            ["--effort", "high"],
        ),
        (
            "default-agent",
            "codex",
            "",
            "profile-model",
            ["-c", "model_reasoning_effort=\"low\""],
        ),
    ];
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("verkstad.yaml");
    write_defaults(&path, SourceType::Csv, None, None)?;
    let current = fs::read_to_string(&path)?;
    // Exercise jobs pinned to a grouped configuration before upgrading the installation.
    let mut legacy: Config = serde_saphyr::from_str(&current)?;
    legacy.agents.clear();
    legacy.mcp_servers.clear();
    legacy.roles_files = vec!["./agents/core.yaml".into()];
    fs::write(&path, serde_saphyr::to_string(&legacy)?)?;
    let roles_path = dir.path().join("agents/core.yaml");
    let mut roles = String::from(
        "mcp_servers:\n  github:\n    url: https://api.githubcopilot.com/mcp/\n    bearer_token_env: GITHUB_TOKEN\nroles:\n",
    );
    for (agent, profile, overrides, ..) in cases {
        roles.push_str(&format!(
            "  {agent}:\n    description: Test agent\n    profile: {profile}\n    instructions_file: prompts/delivery.md\n    skills: []\n{overrides}"
        ));
    }
    fs::write(&roles_path, roles)?;
    let pinned = LoadedConfig::load(&path)?;
    let storage = &pinned.main.storage;
    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    snapshots::save(&store, &pinned).await?;
    let pinned = snapshots::revision(&store, &pinned.hash).await?;
    assert!(pinned.mcp_servers.contains_key("github"));

    let mut config: Config = serde_saphyr::from_str(&current)?;
    config.runtime.max_active_issues = u32::try_from(cases.len())?;
    for profile_path in &config.profiles {
        let profile_path = dir.path().join(profile_path);
        let mut settings: ProfileFile =
            serde_saphyr::from_str(&fs::read_to_string(&profile_path)?)?;
        let profile = &mut settings.profile;
        profile.model = Some("profile-model".into());
        profile.reasoning = Some("low".into());
        if let ProfileAuth::Env { env } = &mut profile.auth {
            for binding in env.values_mut() {
                binding.from_env = "VERKSTAD_TEST_PROVIDER_KEY".into();
            }
        }
        fs::write(&profile_path, serde_saphyr::to_string(&settings)?)?;
    }
    fs::write(&path, serde_saphyr::to_string(&config)?)?;
    let active = LoadedConfig::load(&path)?;
    snapshots::save(&store, &active).await?;
    let env_file = dir.path().join(".env");
    fs::write(&env_file, "VERKSTAD_TEST_PROVIDER_KEY=test\n")?;
    let env = Environment::load(&env_file)?;

    for (agent, provider, _, model, reasoning) in cases {
        let mut workflow = pinned.workflows["csv-delivery"].clone();
        workflow.orchestrator = agent.into();
        let root = active.main.storage.workspace_root.clone();
        let revision = pinned.hash.clone();
        let issue = store
            .transaction(move |tx| {
                let snapshot = IssueSnapshot {
                    identifier: agent.into(),
                    url: "https://example.test/issue".into(),
                    title: "Test agent settings".into(),
                    body: String::new(),
                    status: "open".into(),
                    labels: Vec::new(),
                    priority: None,
                };
                admission::ingest_tx(
                    tx,
                    &root,
                    &workflow,
                    &revision,
                    ("csv", agent),
                    &snapshot,
                    0,
                )?
                .context("test issue was not claimed")
            })
            .await?;
        let attempt = admission::admit_next(&store, &active, 0)
            .await?
            .context("test turn was not admitted")?;
        let profile = active.profiles[&attempt.profile_id].clone();
        let image = ProviderImage {
            id: "test-image".into(),
            provider: provider.into(),
            cli_version: "test".into(),
        };
        let workspace = Workspace::seed(&active, issue)?;
        let (run, _, _) = create_launch(
            &store,
            (&active, &pinned, profile, None),
            &env,
            &attempt,
            &workspace,
            0,
            (image, None),
        )
        .await?;
        assert!(
            run.argv.windows(2).any(|args| args == ["--model", model]),
            "{agent} should use model {model}"
        );
        assert!(
            run.argv.windows(2).any(|args| args == reasoning),
            "{agent} should use reasoning flags {reasoning:?}"
        );
    }
    store.close().await?;
    Ok(())
}
