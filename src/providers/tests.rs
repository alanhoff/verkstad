use super::*;
use crate::config::ProfileFile;
use serde_json::{Value, json};

const SESSION: &str = "4ea66121-ae60-42dd-9b85-07a2d6ab4966";

fn config() -> std::collections::BTreeMap<String, Profile> {
    [
        include_str!("../../config/profiles/codex.yaml"),
        include_str!("../../config/profiles/claude.yaml"),
    ]
    .into_iter()
    .map(|source| {
        let ProfileFile { id, profile } = serde_saphyr::from_str(source).unwrap();
        (id, profile)
    })
    .collect()
}

fn lines(events: &[Value]) -> Vec<u8> {
    events
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
        .into_bytes()
}

#[test]
fn chatgpt_selects_file_credentials_on_initial_and_resumed_invocations() -> Result<()> {
    let mut profile = config()["codex"].clone();
    for resume in [None, Some(SESSION)] {
        let args = prepare(&profile, Uuid::new_v4(), resume, "", &[], "")?;
        assert!(
            !args
                .iter()
                .any(|arg| arg.starts_with("cli_auth_credentials_store="))
        );
    }
    profile.auth = ProfileAuth::Chatgpt {};
    for resume in [None, Some(SESSION)] {
        let args = prepare(&profile, Uuid::new_v4(), resume, "", &[], "")?;
        assert!(
            args.windows(2)
                .any(|arg| arg == ["-c", "cli_auth_credentials_store=\"file\""])
        );
        assert_eq!(args.iter().any(|arg| arg == SESSION), resume.is_some());
    }
    Ok(())
}

#[test]
fn mcp_clients_use_the_turns_token_environment_variable() -> Result<()> {
    let cfg = config();
    let attempt = Uuid::new_v4();
    let servers = ["verkstad".into()];
    let gateway = "http://gateway.example.test:7411/";
    let endpoint = "http://gateway.example.test:7411/mcp/verkstad";
    for resume in [None, Some(SESSION)] {
        let codex = prepare(&cfg["codex"], attempt, resume, "", &servers, gateway)?;
        assert!(codex.windows(2).any(|v| v
            == [
                "-c",
                "mcp_servers.verkstad.bearer_token_env_var=\"VERKSTAD_TOKEN\""
            ]));
        assert!(
            codex
                .windows(2)
                .any(|v| v == ["-c", &format!("mcp_servers.verkstad.url=\"{endpoint}\"")])
        );
        let claude = prepare(&cfg["claude"], attempt, resume, "", &servers, gateway)?;
        let argument = claude.windows(2).find(|v| v[0] == "--mcp-config").unwrap();
        let config: Value = serde_json::from_str(&argument[1])?;
        assert_eq!(
            config,
            json!({"mcpServers":{"verkstad":{"type":"http","url":endpoint,
            "headers":{"Authorization":"Bearer ${VERKSTAD_TOKEN}"}}}})
        );
    }
    Ok(())
}

#[test]
fn selected_flags_and_model_apply_on_initial_and_explicit_resume() -> Result<()> {
    let cfg = config();
    let attempt = Uuid::new_v4();
    for (name, provider) in [("codex", Provider::Codex), ("claude", Provider::Claude)] {
        let mut profile = cfg[name].clone();
        profile.model = Some("selected-model".into());
        profile.reasoning = Some("high".into());
        profile.pin_subagent_settings = true;
        for resume in [None, Some(SESSION)] {
            let argv = prepare(&profile, attempt, resume, "Own it.\nSay \"done\".", &[], "")?;
            assert!(argv.windows(2).any(|v| v == ["--model", "selected-model"]));
            assert_eq!(argv.iter().any(|a| a == SESSION), resume.is_some());
            assert!(
                !argv
                    .iter()
                    .any(|a| matches!(a.as_str(), "--last" | "--continue" | "--mcp-config"))
            );
            match provider {
                Provider::Codex => {
                    for setting in ["agents.enabled=false", "features.multi_agent_v2=false"] {
                        assert!(argv.windows(2).any(|v| v == ["-c", setting]));
                    }
                    assert_eq!(argv.last().unwrap(), "-");
                    assert_eq!(argv.iter().any(|a| a == "resume"), resume.is_some());
                    assert!(
                        argv.windows(2)
                            .any(|v| v == ["--sandbox", "danger-full-access"])
                    );
                    assert!(
                        argv.windows(2)
                            .any(|v| v == ["-c", "model_reasoning_effort=\"high\""])
                    );
                    assert!(
                        argv.windows(2)
                            .any(|v| v
                                == ["-c", r#"developer_instructions="Own it.\nSay \"done\".""#])
                    );
                    assert!(argv.windows(2).any(
                        |v| v == ["-o", &format!("/workspace/jobs/{attempt}/last-message.md")]
                    ));
                }
                Provider::Claude => {
                    let settings = argv.windows(2).find(|v| v[0] == "--settings").unwrap();
                    let settings: Value = serde_json::from_str(&settings[1])?;
                    assert_eq!(
                        settings["env"],
                        json!({
                            "CLAUDE_CODE_SUBAGENT_MODEL": "selected-model",
                            "CLAUDE_CODE_SUBAGENT_MODEL_FORCE": "1",
                            "CLAUDE_CODE_EFFORT_LEVEL": "high"
                        })
                    );
                    assert_eq!(argv.iter().any(|a| a == "--resume"), resume.is_some());
                    assert!(
                        argv.windows(2)
                            .any(|v| v == ["--permission-prompts", "none"])
                    );
                    assert!(argv.windows(2).any(|v| v == ["--effort", "high"]));
                }
            }
        }
    }
    Ok(())
}

#[test]
fn codex_returns_its_last_message_for_a_completed_matching_thread() -> Result<()> {
    let events = lines(&[
        json!({"type":"thread.started","thread_id":SESSION}),
        json!({"type":"turn.started"}),
        json!({"type":"item.completed","item":{"type":"agent_message","text":"different from final file"}}),
        json!({"type":"turn.completed","usage":{}}),
    ]);
    let done = parse(Provider::Codex, Some(SESSION), 0, &events, Some(b"Done."))?;
    assert_eq!(
        (done.native_session_id.as_str(), done.final_message.as_str()),
        (SESSION, "Done.")
    );
    assert!(parse(Provider::Codex, None, 0, &events, None).is_err());
    assert!(parse(Provider::Codex, None, 1, &events, Some(b"Done.")).is_err());
    assert!(
        parse(
            Provider::Codex,
            Some(&Uuid::new_v4().to_string()),
            0,
            &events,
            Some(b"Done.")
        )
        .is_err()
    );
    let interrupted = [
        events,
        br#"
{"type":"turn.started"}
{"type":"turn."#
            .to_vec(),
    ]
    .concat();
    assert_eq!(
        native_session_id(Provider::Codex, &interrupted)?.as_deref(),
        Some(SESSION)
    );
    assert!(parse(Provider::Codex, None, 0, &interrupted, Some(b"Done.")).is_err());
    Ok(())
}

#[test]
fn claude_consumes_notifications_and_rejects_an_error_result_or_interruption() -> Result<()> {
    let result = |text: &str| {
        json!({"type":"result","subtype":"success","session_id":SESSION,"is_error":false,
            "terminal_reason":"completed","result":text})
    };
    let mut frames = vec![
        json!({"type":"system","subtype":"init","session_id":SESSION}),
        result("first"),
        json!({"type":"system","subtype":"task_notification","session_id":SESSION}),
        json!({"type":"assistant","session_id":SESSION}),
        result("second"),
    ];
    assert_eq!(
        parse(Provider::Claude, None, 0, &lines(&frames), None)?.final_message,
        "second"
    );
    let final_idx = frames.len() - 1;
    for (key, value) in [
        ("terminal_reason", json!("aborted_tools")),
        ("subtype", json!("error_during_execution")),
        ("is_error", json!(true)),
        ("api_error_status", json!(403)),
        ("result", json!(null)),
    ] {
        frames[final_idx] = result("second");
        frames[final_idx][key] = value;
        assert!(parse(Provider::Claude, None, 0, &lines(&frames), None).is_err());
    }
    frames.pop();
    assert!(parse(Provider::Claude, None, 0, &lines(&frames), None).is_err());
    Ok(())
}
