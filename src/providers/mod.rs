//! Native CLI protocols. The caller owns the container, captures both streams and confirms exit.
mod stream;

pub use stream::{native_session_id, parse};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::config::{Profile, ProfileAuth, Provider, UnattendedMode, chatgpt::FILE_STORAGE};

pub(crate) const GATEWAY_TOKEN_ENV: &str = "VERKSTAD_TOKEN";

/// The argv of one turn. `instructions` are the agent's system instructions: Codex takes them
/// inline, Claude reads the staged `system.md`. `servers` are the agent's MCP server names,
/// reached through the gateway at `container_url`.
pub fn prepare(
    profile: &Profile,
    attempt: Uuid,
    resume: Option<&str>,
    instructions: &str,
    servers: &[String],
    container_url: &str,
) -> Result<Vec<String>> {
    if let Some(id) = resume {
        Uuid::parse_str(id)?;
    }
    let url = |name: &str| format!("{}/mcp/{name}", container_url.trim_end_matches('/'));
    ensure!(
        profile.unattended_mode == UnattendedMode::ContainerFullAccess,
        "unsupported unattended permission profile"
    );
    let job = format!("/workspace/jobs/{attempt}");
    let mut argv = vec![profile.executable.clone()];
    match profile.provider {
        Provider::Codex => {
            argv.extend(
                [
                    "exec",
                    "-C",
                    "/workspace",
                    "-c",
                    "approval_policy=\"never\"",
                    "-c",
                    if profile.plugins.is_empty() {
                        "features.plugins=false"
                    } else {
                        "features.plugins=true"
                    },
                    "-c",
                    "features.remote_plugin=false",
                    "--sandbox",
                    "danger-full-access",
                ]
                .map(str::to_owned),
            );
            if !profile.plugins.is_empty() {
                argv.extend(["-c".into(), "features.hooks=true".into()]);
            }
            if matches!(profile.auth, ProfileAuth::Chatgpt {}) {
                argv.extend(["-c".into(), FILE_STORAGE.into()]);
            }
            // Codex adds this as a developer message and keeps its own model instructions.
            // A JSON string is a TOML basic string once DEL is escaped.
            // shortcut: an argument holds at most 128 KiB, use a file setting if Codex gains one
            argv.extend([
                "-c".into(),
                format!(
                    "developer_instructions={}",
                    serde_json::to_string(instructions)?.replace('\u{7f}', "\\u007f")
                ),
            ]);
            for name in servers {
                argv.extend([
                    "-c".into(),
                    format!("mcp_servers.{name}.url=\"{}\"", url(name)),
                    "-c".into(),
                    format!("mcp_servers.{name}.bearer_token_env_var=\"{GATEWAY_TOKEN_ENV}\""),
                ]);
            }
            if resume.is_some() {
                argv.push("resume".into());
            }
            append_model_settings(&mut argv, profile)?;
            append_codex_output(&mut argv, &job);
            if let Some(id) = resume {
                argv.push(id.to_owned());
            }
            argv.push("-".into());
        }
        Provider::Claude => {
            argv.push("-p".into());
            if let Some(id) = resume {
                argv.extend(["--resume".into(), id.into()]);
            }
            argv.extend(
                [
                    "--output-format",
                    "stream-json",
                    "--verbose",
                    "--permission-mode",
                    "bypassPermissions",
                    "--permission-prompts",
                    "none",
                ]
                .map(str::to_owned),
            );
            argv.extend([
                "--append-system-prompt-file".into(),
                format!("{job}/system.md"),
            ]);
            if !servers.is_empty() {
                // The CLI expands the variable, so the argv carries no secret.
                let config: serde_json::Map<String, Value> = servers
                    .iter()
                    .map(|name| {
                        let server = json!({"type":"http","url":url(name),
                            "headers":{"Authorization":format!("Bearer ${{{GATEWAY_TOKEN_ENV}}}")}});
                        (name.clone(), server)
                    })
                    .collect();
                // --mcp-config takes several values, so the flag after it ends the list.
                argv.extend([
                    "--mcp-config".into(),
                    json!({"mcpServers": config}).to_string(),
                    "--strict-mcp-config".into(),
                ]);
            }
            append_model_settings(&mut argv, profile)?;
        }
    }
    Ok(argv)
}

fn append_codex_output(argv: &mut Vec<String>, job: &str) {
    argv.extend(["--skip-git-repo-check", "--json", "-o"].map(str::to_owned));
    argv.push(format!("{job}/last-message.md"));
}

fn append_model_settings(argv: &mut Vec<String>, profile: &Profile) -> Result<()> {
    if let Some(model) = &profile.model {
        ensure!(
            !model.trim().is_empty() && !model.starts_with('-'),
            "invalid model name"
        );
        argv.extend(["--model".into(), model.clone()]);
    }
    if let Some(effort) = &profile.reasoning {
        match profile.provider {
            Provider::Claude => {
                ensure!(
                    matches!(effort.as_str(), "low" | "medium" | "high" | "xhigh" | "max"),
                    "unsupported Claude --effort value"
                );
                argv.extend(["--effort".into(), effort.clone()]);
            }
            Provider::Codex => {
                ensure!(
                    effort
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_')
                        && !effort.is_empty(),
                    "invalid Codex reasoning effort value"
                );
                argv.extend(["-c".into(), format!("model_reasoning_effort=\"{effort}\"")]);
            }
        }
    }
    if profile.pin_subagent_settings {
        match profile.provider {
            Provider::Claude => {
                let settings = json!({"env": {
                    "CLAUDE_CODE_SUBAGENT_MODEL": profile.model.as_deref().context("missing pinned model")?,
                    "CLAUDE_CODE_SUBAGENT_MODEL_FORCE": "1",
                    "CLAUDE_CODE_EFFORT_LEVEL": profile.reasoning.as_deref().context("missing pinned reasoning")?,
                }});
                argv.extend(["--settings".into(), settings.to_string()]);
            }
            Provider::Codex => {
                // Codex has no child-only model allowlist. Its v2 flag can override agents.enabled.
                argv.extend(
                    [
                        "-c",
                        "agents.enabled=false",
                        "-c",
                        "features.multi_agent_v2=false",
                    ]
                    .map(str::to_owned),
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
