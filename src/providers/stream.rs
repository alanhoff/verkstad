use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use uuid::Uuid;

use crate::config::Provider;

#[derive(Debug)]
pub struct ProviderResult {
    pub native_session_id: String,
    pub final_message: String,
}

/// Inspect identity independently of terminal success, including interrupted streams.
pub fn native_session_id(provider: Provider, stdout: &[u8]) -> Result<Option<String>> {
    let mut native = None;
    for line in stdout.split(|b| *b == b'\n') {
        if let Ok(frame) = serde_json::from_slice::<Value>(line) {
            capture_id(provider, &frame, &mut native)?;
        }
    }
    Ok(native)
}

fn capture_id(provider: Provider, frame: &Value, native: &mut Option<String>) -> Result<()> {
    let kind = frame.get("type").and_then(Value::as_str);
    let field = match (provider, kind) {
        (Provider::Codex, Some("thread.started")) => "thread_id",
        (Provider::Claude, Some("system")) if frame["subtype"] == "init" => "session_id",
        (Provider::Claude, Some("result")) => "session_id",
        _ => return Ok(()),
    };
    let id = frame[field]
        .as_str()
        .context("provider omitted the native session ID")?;
    let parsed = Uuid::parse_str(id)
        .context("provider returned an invalid native session UUID")?
        .to_string();
    ensure!(
        native.as_ref().is_none_or(|previous| previous == &parsed),
        "provider changed native sessions during one job"
    );
    *native = Some(parsed);
    Ok(())
}

/// Call only with the exit status observed after draining both streams to the retained job logs.
/// A turn fails on a non-zero exit or a CLI error result; otherwise its final message is returned.
pub fn parse(
    provider: Provider,
    resume: Option<&str>,
    exit_code: i64,
    stdout: &[u8],
    codex_final: Option<&[u8]>,
) -> Result<ProviderResult> {
    ensure!(
        exit_code == 0,
        "provider exited with status {exit_code}; inspect retained stdout and stderr"
    );
    let mut native = None;
    let mut completed = false;
    let mut claude_final = None;
    for (index, line) in stdout.split(|b| *b == b'\n').enumerate() {
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let frame: Value = serde_json::from_slice(line)
            .with_context(|| format!("invalid provider JSONL at line {}", index + 1))?;
        let kind = frame["type"]
            .as_str()
            .context("provider JSONL object has no event type")?;
        capture_id(provider, &frame, &mut native)?;
        match provider {
            Provider::Codex => match kind {
                "turn.started" => completed = false,
                "turn.completed" => completed = true,
                "turn.failed" | "error" => bail!(
                    "Codex reported a fatal {kind} event at stdout line {}",
                    index + 1
                ),
                _ => {}
            },
            Provider::Claude => match kind {
                "result" => {
                    ensure!(
                        frame["subtype"] == "success" && frame["is_error"].as_bool() == Some(false),
                        "Claude reported an unsuccessful result at stdout line {}",
                        index + 1
                    );
                    ensure!(
                        frame
                            .get("terminal_reason")
                            .is_none_or(|r| r == "completed"),
                        "Claude turn did not finish normally at stdout line {}",
                        index + 1
                    );
                    ensure!(
                        frame.get("api_error_status").is_none_or(Value::is_null),
                        "Claude reported an API failure at stdout line {}",
                        index + 1
                    );
                    claude_final = frame["result"].as_str().map(str::to_owned);
                    completed = true;
                }
                "assistant" if frame.get("parent_tool_use_id").is_none_or(Value::is_null) => {
                    // A task notification can generate a new top-level turn after the first result.
                    completed = false;
                    claude_final = None;
                }
                "error" => bail!(
                    "Claude reported a native error at stdout line {}",
                    index + 1
                ),
                _ => {}
            },
        }
    }
    let native_session_id = native.context("provider did not report its native session ID")?;
    if let Some(expected) = resume {
        ensure!(
            Uuid::parse_str(expected)?.to_string() == native_session_id,
            "provider did not resume the requested native session"
        );
    }
    ensure!(completed, "provider stream ended without a completed turn");
    let final_message = match provider {
        Provider::Codex => {
            String::from_utf8_lossy(codex_final.context("Codex wrote no last-message.md")?)
                .into_owned()
        }
        Provider::Claude => claude_final.context("Claude result has no final message")?,
    };
    Ok(ProviderResult {
        native_session_id,
        final_message,
    })
}
