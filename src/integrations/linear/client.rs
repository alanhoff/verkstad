//! A GraphQL call is one attempt. Reconcile uncertain mutations before resubmitting them.
use crate::config::{
    Environment, Transport,
    source::linear::{Linear, LinearAuthKind},
};
use crate::integrations::pacing::Pace;
use anyhow::{Context, Result, anyhow, bail, ensure};
use chrono::{DateTime, Utc};
use reqwest::{
    Url,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
    redirect::Policy,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{fmt, time::Duration};

#[derive(Debug)]
pub struct Error {
    pub status: Option<u16>,
    pub codes: Vec<String>,
    pub retry_at_ms: Option<i64>,
    message: String,
    not_found: bool,
}

impl Error {
    pub fn not_found(&self) -> bool {
        self.not_found
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Linear")?;
        if let Some(status) = self.status {
            write!(f, " HTTP {status}")?;
        }
        write!(f, " {}", self.message)?;
        if let Some(ms) = self.retry_at_ms {
            write!(f, " (eligible again at {ms} UTC ms)")?;
        }
        Ok(())
    }
}
impl std::error::Error for Error {}

#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    endpoint: Url,
    auth: HeaderValue,
    limits: Transport,
    pace: Pace,
}

#[derive(Deserialize)]
struct Envelope {
    data: Option<Value>,
    #[serde(default)]
    errors: Vec<Problem>,
}

#[derive(Deserialize)]
struct Problem {
    message: String,
    #[serde(default)]
    extensions: Value,
}

impl Problem {
    fn code(&self) -> &str {
        self.extensions["code"].as_str().unwrap_or("UNKNOWN")
    }

    fn missing(&self) -> bool {
        matches!(self.code(), "NOT_FOUND" | "ENTITY_NOT_FOUND")
            || (self.code() == "INPUT_ERROR"
                && self.extensions["type"] == "invalid input"
                && self
                    .message
                    .strip_prefix("Entity not found: ")
                    .is_some_and(|kind| {
                        !kind.is_empty() && kind.bytes().all(|c| c.is_ascii_alphanumeric())
                    }))
    }
}

impl Client {
    pub fn new(linear: &Linear, env: &Environment, limits: &Transport) -> Result<Self> {
        let token = env
            .get(&linear.auth.env)
            .with_context(|| format!("missing Linear credential {}", linear.auth.env))?;
        Self::connect(&linear.endpoint, linear.auth.kind, token, limits)
    }

    pub(super) fn connect(
        endpoint: &str,
        kind: LinearAuthKind,
        token: &str,
        limits: &Transport,
    ) -> Result<Self> {
        let authorization = match kind {
            LinearAuthKind::ApiKey => token.to_owned(),
            LinearAuthKind::Oauth => format!("Bearer {token}"),
        };
        let mut auth = HeaderValue::from_str(&authorization)
            .map_err(|_| anyhow!("invalid Linear authorization header"))?;
        auth.set_sensitive(true);
        Ok(Self {
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(limits.connect_timeout_seconds))
                .timeout(Duration::from_secs(limits.request_timeout_seconds))
                .redirect(Policy::none())
                .build()?,
            endpoint: Url::parse(endpoint).context("invalid Linear endpoint")?,
            auth,
            limits: limits.clone(),
            pace: Default::default(),
        })
    }

    pub async fn next_allowed_ms(&self) -> Option<i64> {
        self.pace.next_allowed_ms().await
    }

    pub async fn query<T: DeserializeOwned>(&self, document: &str, variables: Value) -> Result<T> {
        let data = self.execute(document, variables).await?;
        self.decode(data)
    }

    pub async fn mutate<T: DeserializeOwned>(
        &self,
        document: &str,
        variables: Value,
        field: &str,
    ) -> Result<T> {
        let data = self.execute(document, variables).await?;
        ensure!(
            data.get(field)
                .and_then(|f| f.get("success"))
                .and_then(Value::as_bool)
                == Some(true),
            "Linear {field} did not confirm success"
        );
        self.decode(data)
    }

    fn decode<T: DeserializeOwned>(&self, data: Value) -> Result<T> {
        serde_json::from_value(data).map_err(|e| {
            anyhow!(
                "invalid Linear response data: {}",
                self.redact(&e.to_string())
            )
        })
    }

    pub(super) fn redact(&self, message: &str) -> String {
        let value = self.auth.to_str().unwrap_or_default();
        let token = value.strip_prefix("Bearer ").unwrap_or(value);
        let cleaned = if token.is_empty() {
            message.to_owned()
        } else {
            message.replace(token, "[redacted]")
        };
        cleaned
            .split_whitespace()
            .map(|w| {
                if (w.contains("https://") || w.contains("http://")) && w.contains('?') {
                    "[redacted URL]"
                } else {
                    w
                }
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// The upload PUT uses a separate unsigned client. Only Linear's asset host may receive this header.
    pub fn authenticated_asset_get(&self, url: &Url) -> Result<reqwest::RequestBuilder> {
        let official = url.scheme() == "https"
            && url.host_str() == Some("uploads.linear.app")
            && url.port().is_none();
        let local_fixture = self.endpoint.scheme() == "http"
            && matches!(
                self.endpoint.host_str(),
                Some("localhost" | "127.0.0.1" | "[::1]")
            )
            && url.origin() == self.endpoint.origin();
        ensure!(
            (official || local_fixture)
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "invalid authenticated Linear asset origin or URL"
        );
        Ok(self
            .http
            .get(url.clone())
            .header(AUTHORIZATION, self.auth.clone()))
    }

    async fn execute(&self, document: &str, variables: Value) -> Result<Value> {
        if let Some(next) = self.next_allowed_ms().await {
            return Err(Error {
                message: "request deferred by backoff".into(),
                status: None,
                codes: vec![],
                retry_at_ms: Some(next),
                not_found: false,
            }
            .into());
        }
        let request = self
            .http
            .post(self.endpoint.clone())
            .header(AUTHORIZATION, self.auth.clone())
            .json(&json!({"query":document,"variables":variables}));
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                return Err(Error {
                    status: None,
                    codes: vec![],
                    retry_at_ms: self.pace.cooldown(&self.limits, true, None).await,
                    message: self.redact(&error.without_url().to_string()),
                    not_found: false,
                }
                .into());
            }
        };
        let status = response.status();
        let headers = response.headers().clone();
        let now = Utc::now().timestamp_millis();
        let bytes = match response.bytes().await {
            Ok(bytes) => bytes,
            Err(e) => {
                return Err(Error {
                    status: Some(status.as_u16()),
                    codes: vec![],
                    retry_at_ms: self
                        .pace
                        .cooldown(
                            &self.limits,
                            true,
                            reset(&headers, now, status.as_u16() == 429),
                        )
                        .await,
                    message: self.redact(&e.without_url().to_string()),
                    not_found: false,
                }
                .into());
            }
        };
        let payload = serde_json::from_slice::<Envelope>(&bytes);
        let errors = payload
            .as_ref()
            .map(|x| x.errors.as_slice())
            .unwrap_or_default();
        let limited = status.as_u16() == 429
            || errors
                .iter()
                .any(|p| matches!(p.code(), "RATELIMITED" | "RATE_LIMITED"));
        let transient = limited
            || status.is_server_error()
            || status.as_u16() == 408
            || errors.iter().any(|p| {
                matches!(
                    p.code(),
                    "INTERNAL_SERVER_ERROR" | "SERVICE_UNAVAILABLE" | "TIMEOUT"
                )
            });
        let retry_at_ms = self
            .pace
            .cooldown(&self.limits, transient, reset(&headers, now, limited))
            .await;
        if !status.is_success() || !errors.is_empty() {
            let message = if errors.is_empty() {
                format!("request rejected ({status})")
            } else {
                errors
                    .iter()
                    .map(|p| format!("{}: {}", self.redact(p.code()), self.redact(&p.message)))
                    .collect::<Vec<_>>()
                    .join(" | ")
            };
            let not_found =
                status.is_success() && !errors.is_empty() && errors.iter().all(Problem::missing);
            return Err(Error {
                status: Some(status.as_u16()),
                codes: errors.iter().map(|p| self.redact(p.code())).collect(),
                retry_at_ms,
                message,
                not_found,
            }
            .into());
        }
        let Some(data) = payload
            .map_err(|_| anyhow!("Linear returned malformed GraphQL JSON at HTTP {status}"))?
            .data
        else {
            bail!("Linear response omitted required GraphQL data")
        };
        Ok(data)
    }
}

fn reset(headers: &HeaderMap, now: i64, limited: bool) -> Option<i64> {
    let value = |key: &str| headers.get(key).and_then(|v| v.to_str().ok());
    let mut reset = value("retry-after").and_then(|text| {
        text.parse::<u64>()
            .ok()
            .and_then(|s| i64::try_from(s).ok())
            .map(|s| now.saturating_add(s.saturating_mul(1000)))
            .or_else(|| {
                DateTime::parse_from_rfc2822(text)
                    .ok()
                    .map(|t| t.timestamp_millis())
            })
    });
    for bucket in [
        "requests",
        "endpoint-requests",
        "complexity",
        "endpoint-complexity",
    ] {
        let remaining =
            value(&format!("x-ratelimit-{bucket}-remaining")).and_then(|v| v.parse::<u64>().ok());
        if (remaining == Some(0) || (limited && remaining.is_none()))
            && let Some(ms) =
                value(&format!("x-ratelimit-{bucket}-reset")).and_then(|v| v.parse::<i64>().ok())
        {
            reset = Some(reset.unwrap_or(ms).max(ms));
        }
    }
    reset.filter(|&ms| ms > now)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> Transport {
        Transport {
            connect_timeout_seconds: 1,
            request_timeout_seconds: 2,
            backoff_initial_seconds: 1,
            backoff_max_seconds: 8,
        }
    }

    #[test]
    fn protects_authorization_and_signed_urls() -> Result<()> {
        let oauth = Client::connect(
            "https://api.linear.app/graphql",
            LinearAuthKind::Oauth,
            "test-api-secret",
            &limits(),
        )?;
        let key = Client::connect(
            "https://api.linear.app/graphql",
            LinearAuthKind::ApiKey,
            "test-api-secret",
            &limits(),
        )?;
        assert_eq!(oauth.auth.to_str()?, "Bearer test-api-secret");
        assert_eq!(key.auth.to_str()?, "test-api-secret");
        assert!(key.auth.is_sensitive());
        assert_eq!(
            key.redact("Failed test-api-secret at https://files.invalid/upload?signature=private"),
            "Failed [redacted] at [redacted URL]"
        );
        for url in [
            "https://uploads.linear.app.evil.invalid/file",
            "https://uploads.linear.app:123/path",
            "https://uploads.linear.app/path?X-Sig=private",
        ] {
            assert!(key.authenticated_asset_get(&Url::parse(url)?).is_err());
        }
        assert!(
            key.authenticated_asset_get(&Url::parse("https://uploads.linear.app/entry")?)
                .is_ok()
        );
        Ok(())
    }

    #[tokio::test]
    async fn honors_exhausted_buckets_and_retry_after_across_client_clones() -> Result<()> {
        let now = Utc::now().timestamp_millis();
        let mut headers = HeaderMap::new();
        let global = now + 64_000;
        let endpoint = now + 95_000;
        headers.insert("x-ratelimit-requests-remaining", "0".parse()?);
        headers.insert("x-ratelimit-requests-reset", global.to_string().parse()?);
        headers.insert("x-ratelimit-endpoint-requests-remaining", "12".parse()?);
        headers.insert(
            "x-ratelimit-endpoint-requests-reset",
            endpoint.to_string().parse()?,
        );
        headers.insert("retry-after", "3".parse()?);
        assert_eq!(reset(&headers, now, true), Some(global));
        let api = Client::connect(
            "https://api.linear.app/graphql",
            LinearAuthKind::ApiKey,
            "example",
            &limits(),
        )?;
        assert_eq!(
            api.pace.cooldown(&api.limits, true, Some(global)).await,
            Some(global)
        );
        let err = api
            .clone()
            .query::<Value>("query { viewer { id } }", json!({}))
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<Error>().unwrap().retry_at_ms,
            Some(global)
        );
        Ok(())
    }

    #[test]
    fn distinguishes_absence_from_an_invalid_request() {
        let mut p = Problem {
            message: "Entity not found: Comment".into(),
            extensions: json!({"code":"INPUT_ERROR","type":"invalid input"}),
        };
        assert!(p.missing());
        p.message = "Invalid input".into();
        assert!(!p.missing());
        p.message = "Entity not found: Comment".into();
        p.extensions = json!({"code":"FORBIDDEN","type":"forbidden"});
        assert!(!p.missing());
    }
}
