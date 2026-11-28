//! The supervisor's HTTP listener. A job container reaches the MCP servers its agent lists and
//! GitHub's git transport through it, and the host adds each credential so no token enters a job.
//! `/mcp/verkstad` is served here; see `verkstad`.
mod verkstad;

use crate::config::{Environment, LoadedConfig, snapshots};
use crate::domain::sha256;
use crate::store::Store;
use anyhow::{Context, Result};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use futures_util::TryStreamExt;
use http_body_util::{BodyExt, Empty, StreamBody, combinators::UnsyncBoxBody};
use hyper::body::{Body as _, Bytes, Frame, Incoming};
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use rusqlite::OptionalExtension;
use serde_json::json;
use std::{convert::Infallible, fmt::Display, path::PathBuf, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Mutex, task::JoinSet};

type Body = UnsyncBoxBody<Bytes, reqwest::Error>;

struct Gateway {
    store: Store,
    env: Environment,
    client: reqwest::Client,
    /// The supervisor's configuration file, which also locates its control socket.
    path: PathBuf,
    /// SHA-256 of the operator token, when its variable is set.
    operator: Option<String>,
    decisions: Mutex<()>,
}

enum Caller {
    Operator,
    Job(Job),
}

/// The live attempt that holds a job token.
struct Job {
    attempt: String,
    issue: String,
    agent: String,
    owner: String,
    revision: String,
    workflow: String,
}

/// Serve on an already bound listener until an accept fails.
pub async fn serve(
    listener: TcpListener,
    store: Store,
    env: Environment,
    cfg: LoadedConfig,
    path: PathBuf,
) -> Result<()> {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(
            cfg.main.transport.connect_timeout_seconds,
        ))
        // MCP servers hold event streams open, so there is no total timeout.
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let operator = cfg
        .main
        .gateway
        .operator_token_env
        .as_deref()
        .and_then(|var| env.get(var))
        .map(|token| sha256(token.as_bytes()));
    let gateway = Arc::new(Gateway {
        store,
        env,
        client,
        path,
        operator,
        decisions: Mutex::new(()),
    });
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            // Each connection holds a descriptor. Without a cap a job could exhaust them and stop accept.
            accepted = listener.accept(), if connections.len() < 256 => {
                let (stream, _) = accepted?;
                let gateway = gateway.clone();
                connections.spawn(async move {
                    let service = hyper::service::service_fn(move |request| {
                        let gateway = gateway.clone();
                        async move { Ok::<_, Infallible>(gateway.handle(request).await) }
                    });
                    // A client that drops its connection ends only that connection.
                    // The timer enables hyper's 30-second limit for reading request headers.
                    let _ = hyper::server::conn::http1::Builder::new()
                        .timer(TokioTimer::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
            Some(_) = connections.join_next() => {}
        }
    }
}

fn empty(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(Empty::new().map_err(|never| match never {}).boxed_unsync());
    *response.status_mut() = status;
    response
}

impl Gateway {
    async fn handle(&self, request: Request<Incoming>) -> Response<Body> {
        self.route(request).await.unwrap_or_else(empty)
    }

    async fn route(&self, request: Request<Incoming>) -> Result<Response<Body>, StatusCode> {
        // The CLIs send no Origin. Refusing it keeps a browser page from reaching the
        // listener through DNS rebinding, as the MCP transport requires.
        if request.headers().contains_key(header::ORIGIN) {
            return Err(StatusCode::FORBIDDEN);
        }
        // The MCP transport uses only these. TRACE would echo the host credential back.
        if !matches!(
            *request.method(),
            Method::GET | Method::POST | Method::DELETE
        ) {
            return Err(StatusCode::METHOD_NOT_ALLOWED);
        }
        let token = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or(StatusCode::UNAUTHORIZED)?
            .to_owned();
        let caller = self.caller(token).await?;
        if let Some(rest) = request.uri().path().strip_prefix("/git/github.com/") {
            let Caller::Job(_) = &caller else {
                return Err(StatusCode::NOT_FOUND);
            };
            let rest = rest.to_owned();
            return self.git(request, &rest).await;
        }
        let name = match (
            request.uri().path().strip_prefix("/mcp/"),
            request.uri().query(),
        ) {
            (Some(name), None) => name.to_owned(),
            _ => return Err(StatusCode::NOT_FOUND),
        };
        // The pinned agent grants access; the active installation names the upstream.
        let server = match &caller {
            Caller::Operator => None,
            Caller::Job(job) => {
                let cfg = snapshots::revision(&self.store, &job.revision)
                    .await
                    .map_err(|e| self.fail(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")))?;
                if !cfg
                    .roles
                    .get(&job.agent)
                    .is_some_and(|role| role.mcp_servers.contains(&name))
                {
                    return Err(StatusCode::NOT_FOUND);
                }
                if name == "verkstad" {
                    None
                } else {
                    self.active()
                        .await
                        .map_err(|e| {
                            self.fail(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}"))
                        })?
                        .mcp_servers
                        .remove(&name)
                }
            }
        };
        match (name.as_str(), server) {
            ("verkstad", _) => self.verkstad(&caller, request).await,
            (_, Some(server)) => {
                let auth = server
                    .bearer_token_env
                    .as_deref()
                    .map(|var| self.credential(var, "Bearer", |token| token.to_owned()))
                    .transpose()?;
                self.forward(request, &server.url, auth, mcp_header).await
            }
            _ => Err(StatusCode::NOT_FOUND),
        }
    }

    /// Forward git's smart-HTTP endpoints of one github.com repository with the host's token.
    async fn git(
        &self,
        request: Request<Incoming>,
        rest: &str,
    ) -> Result<Response<Body>, StatusCode> {
        let mut parts = rest.splitn(3, '/');
        let (Some(owner), Some(repository), Some(endpoint)) =
            (parts.next(), parts.next(), parts.next())
        else {
            return Err(StatusCode::NOT_FOUND);
        };
        let name = repository.strip_suffix(".git").unwrap_or(repository);
        if crate::config::repository(&format!("{owner}/{name}")).is_err()
            || !matches!(
                endpoint,
                "info/refs" | "git-upload-pack" | "git-receive-pack"
            )
        {
            return Err(StatusCode::NOT_FOUND);
        }
        let cfg = self
            .active()
            .await
            .map_err(|e| self.fail(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")))?;
        let auth = self.credential(&cfg.main.github.token_env, "Basic", |token| {
            BASE64.encode(format!("x-access-token:{token}"))
        })?;
        let mut url = format!("https://github.com/{owner}/{name}.git/{endpoint}");
        if let Some(query) = request.uri().query() {
            url.push('?');
            url.push_str(query);
        }
        self.forward(request, &url, Some(auth), git_header).await
    }

    async fn active(&self) -> Result<LoadedConfig> {
        snapshots::active(&self.store)
            .await?
            .context("no active installation configuration")
    }

    /// The host credential in `var` as an Authorization value of `scheme`.
    fn credential(
        &self,
        var: &str,
        scheme: &str,
        encode: impl Fn(&str) -> String,
    ) -> Result<HeaderValue, StatusCode> {
        let token = self
            .env
            .get(var)
            .ok_or_else(|| self.fail(StatusCode::BAD_GATEWAY, format!("{var} is unset")))?;
        let mut value =
            HeaderValue::from_str(&format!("{scheme} {}", encode(token))).map_err(|_| {
                self.fail(
                    StatusCode::BAD_GATEWAY,
                    format!("{var} is not a valid header value"),
                )
            })?;
        value.set_sensitive(true);
        Ok(value)
    }

    /// The operator, by digest, or the live attempt that holds this job token.
    async fn caller(&self, token: String) -> Result<Caller, StatusCode> {
        if self.operator.as_deref() == Some(sha256(token.as_bytes()).as_str()) {
            return Ok(Caller::Operator);
        }
        self.store
            .call(move |db| {
                Ok(db
                    .query_row(
                        "SELECT a.id,i.id,a.agent_id,i.owner_agent_id,a.config_revision,i.workflow_id FROM gateway_tokens t
                         JOIN attempts a ON a.id=t.attempt_id JOIN issues i ON i.id=a.issue_id
                         JOIN workspace_claims c ON c.attempt_id=a.id
                         WHERE t.token=? AND a.state IN ('created','running') AND i.control_intent IS NULL",
                        [token],
                        |r| {
                            Ok(Job {
                                attempt: r.get(0)?,
                                issue: r.get(1)?,
                                agent: r.get(2)?,
                                owner: r.get(3)?,
                                revision: r.get(4)?,
                                workflow: r.get(5)?,
                            })
                        },
                    )
                    .optional()?)
            })
            .await
            .map_err(|e| self.fail(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")))?
            .map(Caller::Job)
            .ok_or(StatusCode::UNAUTHORIZED)
    }

    /// Forward the request with only the caller's headers that `pass` allows, so a job cannot
    /// steer the upstream under the host's credential.
    async fn forward(
        &self,
        request: Request<Incoming>,
        url: &str,
        authorization: Option<HeaderValue>,
        pass: fn(&str) -> bool,
    ) -> Result<Response<Body>, StatusCode> {
        let (parts, body) = request.into_parts();
        let mut headers: HeaderMap = parts
            .headers
            .iter()
            .filter(|(name, _)| pass(name.as_str()))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        if let Some(value) = authorization {
            headers.insert(header::AUTHORIZATION, value);
        }
        let mut outgoing = self.client.request(parts.method, url).headers(headers);
        if !body.is_end_stream() {
            outgoing = outgoing.body(reqwest::Body::wrap_stream(body.into_data_stream()));
        }
        let upstream = outgoing
            .send()
            .await
            .map_err(|e| self.fail(StatusCode::BAD_GATEWAY, e))?;
        let status = upstream.status();
        let headers: HeaderMap = upstream
            .headers()
            .iter()
            .filter(|(name, _)| !hop_by_hop(name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        let mut response = Response::new(
            StreamBody::new(upstream.bytes_stream().map_ok(Frame::data)).boxed_unsync(),
        );
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        Ok(response)
    }

    fn fail(&self, status: StatusCode, error: impl Display) -> StatusCode {
        eprintln!(
            "{}",
            json!({"event":"gateway_error","status":status.as_u16(),"error":self.env.redact(&error.to_string())})
        );
        status
    }
}

/// An MCP server must not receive options such as X-MCP-Toolsets from the job.
fn mcp_header(name: &str) -> bool {
    matches!(
        name,
        "accept" | "content-type" | "last-event-id" | "user-agent"
    ) || name.starts_with("mcp-")
}

fn git_header(name: &str) -> bool {
    matches!(
        name,
        "accept"
            | "accept-encoding"
            | "content-type"
            | "content-encoding"
            | "git-protocol"
            | "user-agent"
    )
}

/// Framing headers of the upstream connection. Hyper frames the response to the job itself.
fn hop_by_hop(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection" | "keep-alive" | "transfer-encoding" | "upgrade"
    )
}
