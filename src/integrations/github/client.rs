use crate::{
    config::{Environment, Transport, source::github::Github},
    integrations::pacing::Pace,
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use reqwest::{
    Client, Method, Response, StatusCode, Url,
    header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue, RETRY_AFTER, USER_AGENT},
};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::time::Duration;

pub(super) const PAGE_SIZE: usize = 100;

pub(super) struct Rest {
    client: Client,
    root: Url,
    token: HeaderValue,
    pub pace: Pace,
    pub limits: Transport,
}

impl Rest {
    pub fn new(config: &Github, env: &Environment, limits: &Transport) -> Result<Self> {
        let credential = env
            .get(&config.token_env)
            .with_context(|| format!("missing GitHub credential {}", config.token_env))?;
        let mut token = HeaderValue::from_str(&format!("Bearer {credential}"))
            .map_err(|_| anyhow::anyhow!("invalid GitHub authorization header"))?;
        token.set_sensitive(true);
        let mut root = Url::parse(&config.endpoint)?;
        root.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("invalid GitHub endpoint"))?
            .pop_if_empty()
            .push("repos")
            .extend(config.repository.split('/'));
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(limits.connect_timeout_seconds))
            .timeout(Duration::from_secs(limits.request_timeout_seconds))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            client,
            root,
            token,
            pace: Pace::default(),
            limits: limits.clone(),
        })
    }

    pub async fn request(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, &str)],
        body: Option<Value>,
    ) -> Result<Response> {
        if let Some(until) = self.pace.next_allowed_ms().await {
            anyhow::bail!("GitHub request deferred by backoff until {until} UTC ms");
        }
        let mut url = self.root.clone();
        url.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("invalid GitHub endpoint"))?
            .extend(path);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query.iter().copied());
        }
        let mut request = self
            .client
            .request(method, url)
            .header(USER_AGENT, "verkstad")
            .header(ACCEPT, "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .header(AUTHORIZATION, self.token.clone());
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                self.pace.cooldown(&self.limits, true, None).await;
                return Err(error.without_url()).context("GitHub REST request");
            }
        };
        let status = response.status();
        let now = Utc::now().timestamp_millis();
        let headers = response.headers();
        let exhausted = header(headers, "x-ratelimit-remaining") == Some("0");
        let reset = header(headers, "x-ratelimit-reset")
            .and_then(|value| value.parse::<i64>().ok())
            .filter(|_| exhausted)
            .map(|secs| secs.saturating_mul(1_000));
        let retry_after = headers
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| {
                value
                    .parse::<i64>()
                    .ok()
                    .map(|secs| now.saturating_add(secs.saturating_mul(1_000)))
                    .or_else(|| {
                        DateTime::parse_from_rfc2822(value)
                            .ok()
                            .map(|at| at.timestamp_millis())
                    })
            });
        if let Err(error) = response.error_for_status_ref() {
            let secondary = status == StatusCode::TOO_MANY_REQUESTS
                || (status == StatusCode::FORBIDDEN
                    && (retry_after.is_some()
                        || response
                            .text()
                            .await
                            .unwrap_or_default()
                            .contains("secondary rate limit")));
            let backoff = retry_after
                .or(reset)
                .or_else(|| secondary.then(|| now.saturating_add(60_000)));
            self.pace
                .cooldown(
                    &self.limits,
                    secondary || exhausted || status.is_server_error(),
                    backoff,
                )
                .await;
            return Err(error.without_url()).context("GitHub REST request");
        }
        self.pace
            .cooldown(&self.limits, false, retry_after.or(reset))
            .await;
        ensure!(
            status.is_success(),
            "unexpected GitHub REST response {status}"
        );
        Ok(response)
    }

    pub async fn get<T: DeserializeOwned>(&self, path: &[&str]) -> Result<T> {
        Ok(self
            .request(Method::GET, path, &[], None)
            .await?
            .json()
            .await?)
    }

    pub async fn page<T: DeserializeOwned>(
        &self,
        path: &[&str],
        query: &[(&str, &str)],
        page: usize,
    ) -> Result<Vec<T>> {
        let page = page.to_string();
        let page_size = PAGE_SIZE.to_string();
        let mut query = query.to_vec();
        query.extend([("page", page.as_str()), ("per_page", page_size.as_str())]);
        Ok(self
            .request(Method::GET, path, &query, None)
            .await?
            .json()
            .await?)
    }
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

pub(super) fn status(error: &anyhow::Error) -> Option<StatusCode> {
    error
        .downcast_ref::<reqwest::Error>()
        .and_then(reqwest::Error::status)
}
