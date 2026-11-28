//! Verkstad's own MCP server at `/mcp/verkstad`: tools only, revision 2025-06-18, one JSON reply per POST.
use super::{Body, Caller, Gateway, Job, empty};
use crate::config::{LoadedConfig, snapshots};
use crate::domain::Status;
use crate::integrations::{self, Mapped, Source};
use crate::scheduler::admission::{self, Step};
use crate::scheduler::waits::{self, Control};
use anyhow::{Context, Result, bail, ensure};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode, header};
use schemars::{JsonSchema, schema_for};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

const REVISION: &str = "2025-06-18";

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct StatusArgs {
    /// Issue UUID. Omit it for every issue.
    issue: Option<Uuid>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct LogsArgs {
    attempt: Uuid,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct IssueArgs {
    /// Issue UUID.
    issue: Uuid,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct CleanupArgs {
    issue: Uuid,
    /// Must be true, as `verkstad cleanup --confirm` requires.
    confirm: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct NoArgs {}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct NextTurnArgs {
    /// Agent ID from this run's pinned configuration. Defaults to the run owner.
    agent: Option<String>,
    /// Additional input for the next turn only.
    prompt: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ScheduleArgs {
    /// Future RFC 3339 time at which the owner can resume.
    at: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct BlockArgs {
    question: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SetStatusArgs {
    status: Status,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct FinishArgs {
    summary: String,
}

/// Who may call a tool: the operator, any agent on its own run, or its owner.
#[derive(Clone, Copy, PartialEq)]
enum Access {
    Operator,
    Issue,
    Owner,
}

fn allowed(caller: &Caller, access: Access) -> bool {
    match (caller, access) {
        (Caller::Operator, access) => access != Access::Owner,
        (Caller::Job(_), Access::Issue) => true,
        (Caller::Job(job), Access::Owner) => job.agent == job.owner,
        (Caller::Job(_), Access::Operator) => false,
    }
}

/// Name, description, input schema and access of each tool.
fn tools() -> [(&'static str, &'static str, Value, Access); 13] {
    [
        (
            "status",
            "Report issues, their live attempts and installation health. A job sees only its own issue.",
            schema_for!(StatusArgs).to_value(),
            Access::Issue,
        ),
        (
            "logs",
            "Read an attempt's outcome and retained logs.",
            schema_for!(LogsArgs).to_value(),
            Access::Issue,
        ),
        (
            "pause",
            "Pause an issue and stop its running turn.",
            schema_for!(IssueArgs).to_value(),
            Access::Operator,
        ),
        (
            "resume",
            "Resume a paused issue.",
            schema_for!(IssueArgs).to_value(),
            Access::Operator,
        ),
        (
            "cancel",
            "Cancel an issue and stop its running job.",
            schema_for!(IssueArgs).to_value(),
            Access::Operator,
        ),
        (
            "cleanup",
            "Remove a finished issue's workspace caches.",
            schema_for!(CleanupArgs).to_value(),
            Access::Operator,
        ),
        (
            "config_validate",
            "Validate the supervisor's configuration file and its environment references.",
            schema_for!(NoArgs).to_value(),
            Access::Operator,
        ),
        (
            "config_reload",
            "Install the supervisor's configuration file.",
            schema_for!(NoArgs).to_value(),
            Access::Operator,
        ),
        (
            "next_turn",
            "After a clean exit, use the given agent, prompt, or both for one turn. The owner receives a different agent's result. Replaces any earlier decision.",
            schema_for!(NextTurnArgs).to_value(),
            Access::Owner,
        ),
        (
            "set_status",
            "Change the status of this issue in its source, without declaring a next step.",
            schema_for!(SetStatusArgs).to_value(),
            Access::Owner,
        ),
        (
            "schedule",
            "Set the source status to scheduled. After a clean exit, resume the owner at or after the specified time.",
            schema_for!(ScheduleArgs).to_value(),
            Access::Owner,
        ),
        (
            "block",
            "Set the source status to blocked and post the question. After a clean exit, wait for a reply in the source.",
            schema_for!(BlockArgs).to_value(),
            Access::Owner,
        ),
        (
            "finish",
            "Set the source status to done. After a clean exit, remove the completed issue from the queue.",
            schema_for!(FinishArgs).to_value(),
            Access::Owner,
        ),
    ]
}

fn reply(status: StatusCode, document: Value) -> Response<Body> {
    let mut response = Response::new(
        Full::new(Bytes::from(document.to_string()))
            .map_err(|never| match never {})
            .boxed_unsync(),
    );
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    response
}

impl Gateway {
    pub(super) async fn verkstad(
        &self,
        caller: &Caller,
        request: Request<Incoming>,
    ) -> Result<Response<Body>, StatusCode> {
        // No server-initiated stream: GET gets 405 as the transport allows.
        if request.method() != Method::POST {
            let mut response = empty(StatusCode::METHOD_NOT_ALLOWED);
            response
                .headers_mut()
                .insert(header::ALLOW, header::HeaderValue::from_static("POST"));
            return Ok(response);
        }
        if request
            .headers()
            .get("mcp-protocol-version")
            .is_some_and(|v| v != REVISION)
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        let bytes = Limited::new(request.into_body(), 1 << 20)
            .collect()
            .await
            .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?
            .to_bytes();
        let Ok(message) = serde_json::from_slice::<Value>(&bytes) else {
            return Ok(reply(
                StatusCode::BAD_REQUEST,
                json!({"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}),
            ));
        };
        // Notifications, such as notifications/initialized, and client responses get no body.
        let (Some(id), Some(method)) = (message.get("id"), message["method"].as_str()) else {
            return Ok(empty(StatusCode::ACCEPTED));
        };
        let params = &message["params"];
        let result = match method {
            "initialize" => {
                eprintln!(
                    "{}",
                    json!({"event":"mcp_client","client":params["clientInfo"]["name"],"version":params["clientInfo"]["version"],
                        "requested_revision":params["protocolVersion"],"job":match caller {Caller::Job(job)=>Some(&job.attempt),Caller::Operator=>None}})
                );
                json!({"protocolVersion":REVISION,"capabilities":{"tools":{}},
                    "serverInfo":{"name":"verkstad","version":env!("CARGO_PKG_VERSION")}})
            }
            "ping" => json!({}),
            "tools/list" => {
                let tools: Vec<Value> = tools()
                    .into_iter()
                    .filter(|(.., access)| allowed(caller, *access))
                    .map(|(name, description, schema, _)| {
                        json!({"name":name,"description":description,"inputSchema":schema})
                    })
                    .collect();
                json!({"tools": tools})
            }
            "tools/call" => {
                let name = params["name"].as_str().unwrap_or_default();
                let arguments = params.get("arguments").cloned().unwrap_or(json!({}));
                match self.call(caller, name, arguments).await {
                    Ok(document) => json!({"content":[{"type":"text",
                        "text":serde_json::to_string_pretty(&document).unwrap_or_default()}],"isError":false}),
                    Err(error) => json!({"content":[{"type":"text",
                        "text":self.env.redact(&format!("{error:#}"))}],"isError":true}),
                }
            }
            _ => {
                return Ok(reply(
                    StatusCode::OK,
                    json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}}),
                ));
            }
        };
        Ok(reply(
            StatusCode::OK,
            json!({"jsonrpc":"2.0","id":id,"result":result}),
        ))
    }

    /// Run a tool and return the JSON document that `--json` prints for the same command.
    async fn call(&self, caller: &Caller, name: &str, arguments: Value) -> Result<Value> {
        let job = match caller {
            Caller::Job(job) => Some(job),
            Caller::Operator => None,
        };
        let access = tools()
            .into_iter()
            .find(|(tool, ..)| *tool == name)
            .with_context(|| format!("unknown tool {name}"))?
            .3;
        ensure!(
            allowed(caller, access),
            "{name} is not available to this caller"
        );
        let now = chrono::Utc::now().timestamp_millis();
        match name {
            "status" => {
                let StatusArgs { issue } = serde_json::from_value(arguments)?;
                let selected = match job {
                    Some(job) => {
                        let own = job.issue.parse::<Uuid>()?;
                        ensure!(
                            issue.is_none_or(|id| id == own),
                            "a job may act only on its own issue"
                        );
                        Some(own)
                    }
                    None => issue,
                };
                let report = crate::operator::status(&self.path, &self.env, selected).await?;
                Ok(match job {
                    // A job sees its own issue without installation-wide state.
                    Some(_) => json!({"issues": report["issues"]}),
                    None => report,
                })
            }
            "logs" => {
                let LogsArgs { attempt } = serde_json::from_value(arguments)?;
                if let Some(job) = job {
                    let id = attempt.to_string();
                    let issue: Option<String> = self
                        .store
                        .call(move |db| {
                            Ok(rusqlite::OptionalExtension::optional(db.query_row(
                                "SELECT issue_id FROM attempts WHERE id=?",
                                [id],
                                |r| r.get(0),
                            ))?)
                        })
                        .await?;
                    ensure!(
                        issue.as_deref() == Some(job.issue.as_str()),
                        "a job may read only the attempts of its own issue"
                    );
                }
                crate::operator::logs(&self.path, &self.env, attempt).await
            }
            "pause" | "resume" | "cancel" => {
                let IssueArgs { issue } = serde_json::from_value(arguments)?;
                let action = match name {
                    "pause" => Control::Pause,
                    "resume" => Control::Resume,
                    _ => Control::Cancel,
                };
                Ok(json!(
                    waits::apply_control(&self.store, &issue.to_string(), action, now).await?
                ))
            }
            "cleanup" => {
                let CleanupArgs { issue, confirm } = serde_json::from_value(arguments)?;
                ensure!(confirm, "cleanup requires confirm: true");
                // The control socket hands the request to the supervisor, as the CLI does.
                crate::control::cleanup(&self.path, issue).await
            }
            "config_validate" => {
                let NoArgs {} = serde_json::from_value(arguments)?;
                let loaded = LoadedConfig::load(&self.path)?;
                loaded.validation_report(&self.env)
            }
            "config_reload" => {
                let NoArgs {} = serde_json::from_value(arguments)?;
                crate::control::reload(&self.path).await
            }
            "set_status" => {
                let job = job.context("only the run owner can set status")?;
                let SetStatusArgs { status } = serde_json::from_value(arguments)?;
                let _decision = self.decisions.lock().await;
                self.move_status(job, status).await?;
                Ok(json!({"status":status}))
            }
            "next_turn" | "schedule" | "block" | "finish" => {
                let job = job.context("only the run owner can make a decision")?;
                let _decision = self.decisions.lock().await;
                let now = chrono::Utc::now().timestamp_millis();
                let step = self.step(job, name, arguments, now).await?;
                let declared = serde_json::to_value(&step)?;
                admission::declare(&self.store, &job.issue, &job.attempt, step, now).await?;
                Ok(json!({"declared": declared, "applies": "after this turn exits cleanly"}))
            }
            _ => bail!("unknown tool {name}"),
        }
    }

    /// Validate a declaration against the turn's own configuration revision and issue.
    async fn step(&self, job: &Job, name: &str, arguments: Value, now: i64) -> Result<Step> {
        match name {
            "next_turn" => {
                let NextTurnArgs { agent, prompt } = serde_json::from_value(arguments)?;
                ensure!(
                    agent.is_some() || prompt.is_some(),
                    "next_turn requires an agent or prompt"
                );
                ensure!(
                    prompt.as_ref().is_none_or(|p| !p.trim().is_empty()),
                    "the prompt is empty"
                );
                if let Some(agent) = &agent {
                    let pinned = snapshots::revision(&self.store, &job.revision).await?;
                    ensure!(
                        pinned.roles.contains_key(agent),
                        "unknown agent {agent} in this run"
                    );
                }
                Ok(Step::NextTurn { agent, prompt })
            }
            "schedule" => {
                let ScheduleArgs { at } = serde_json::from_value(arguments)?;
                let at_ms = chrono::DateTime::parse_from_rfc3339(&at)
                    .context("at must be an RFC 3339 time")?
                    .timestamp_millis();
                ensure!(at_ms > now, "schedule requires a future time");
                self.move_status(job, Status::Scheduled).await?;
                Ok(Step::Schedule { at_ms })
            }
            "block" => {
                let BlockArgs { question } = serde_json::from_value(arguments)?;
                ensure!(!question.trim().is_empty(), "the question is empty");
                let (source, issue) = self.move_status(job, Status::Blocked).await?;
                let posted = source.ask(&issue, &question).await?;
                Ok(Step::Block {
                    comment_id: posted.comment_id,
                    question,
                    needle: posted.needle,
                    posted_at_ms: posted.posted_at_ms,
                })
            }
            _ => {
                let FinishArgs { summary } = serde_json::from_value(arguments)?;
                ensure!(!summary.trim().is_empty(), "the summary is empty");
                self.move_status(job, Status::Done).await?;
                Ok(Step::Finish { summary })
            }
        }
    }

    async fn move_status(&self, job: &Job, status: Status) -> Result<(Box<dyn Source>, Mapped)> {
        let cfg = self.active().await?;
        let workflow = cfg
            .workflows
            .get(&job.workflow)
            .with_context(|| format!("workflow {} is not enabled", job.workflow))?;
        let kind = workflow.source.name();
        let internal = job.issue.clone();
        let turn = job.attempt.clone();
        let issue = self
            .store
            .call(move |db| {
                let (source_id, observation): (String, String) = db
                    .query_row(
                        "SELECT s.source_id,s.observation_json FROM issue_sources s
                 JOIN issues i ON i.id=s.issue_id JOIN workspace_claims c ON c.issue_id=i.id
                 JOIN attempts a ON a.id=c.attempt_id
                 WHERE s.issue_id=?1 AND s.source=?2 AND a.id=?3 AND a.agent_id=i.owner_agent_id
                    AND a.state IN ('created','running') AND i.control_intent IS NULL",
                        rusqlite::params![internal, kind, turn],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .context("the live owner needs a mapping for the active workflow's source")?;
                Ok(Mapped {
                    issue: internal,
                    source_id,
                    observation: serde_json::from_str(&observation)?,
                })
            })
            .await?;
        let source = integrations::open(workflow, &self.env, &cfg.main.transport)?;
        source.set_status(&issue, status).await?;
        let audit_issue = issue.issue.clone();
        let turn = job.attempt.clone();
        self.store
            .transaction(move |tx| {
                crate::observability::event(
                    tx,
                    &audit_issue,
                    "status_set",
                    json!({"attempt_id":turn,"status":status}),
                    chrono::Utc::now().timestamp_millis(),
                )
            })
            .await?;
        Ok((source, issue))
    }
}
