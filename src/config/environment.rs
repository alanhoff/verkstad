use anyhow::{Context, Result, anyhow};
use std::{
    collections::BTreeMap,
    env,
    path::{Path, PathBuf},
};

/// Keep resolved values out of configuration serialization and Debug output.
#[derive(Clone)]
pub struct Environment {
    values: BTreeMap<String, String>,
    file: Option<PathBuf>,
}

impl Environment {
    pub(crate) fn stream_secrets(&self, cfg: &super::LoadedConfig) -> Vec<Vec<u8>> {
        let mut names = super::credential_variables(&cfg.main, &cfg.workflows);
        names.extend(
            cfg.main
                .profiles
                .values()
                .flat_map(|p| p.environment.values().map(|v| v.from_env.as_str())),
        );
        names.extend(
            cfg.mcp_servers
                .values()
                .filter_map(|server| server.bearer_token_env.as_deref()),
        );
        names.extend(cfg.main.gateway.operator_token_env.as_deref());
        self.values
            .iter()
            .filter(|(name, value)| {
                !value.is_empty() && (sensitive_name(name) || names.contains(&name.as_str()))
            })
            .map(|(_, value)| value.as_bytes().to_vec())
            .collect()
    }
    pub fn process() -> Self {
        Self {
            values: env::vars_os()
                .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
                .collect(),
            file: None,
        }
    }

    pub fn load(path: &Path) -> Result<Self> {
        Self::load_path(path, false)
    }

    pub(crate) fn load_if_present(path: &Path) -> Result<Self> {
        Self::load_path(path, true)
    }

    fn load_path(path: &Path, allow_missing: bool) -> Result<Self> {
        let resolved = match path.canonicalize() {
            Err(error) if allow_missing && error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::process());
            }
            result => {
                result.with_context(|| format!("open environment file {}", path.display()))?
            }
        };
        let rows = dotenvy::from_path_iter(&resolved)
            .with_context(|| format!("open environment file {}", path.display()))?;
        let mut values = BTreeMap::new();
        for row in rows {
            // The dotenv parser error may contain the offending line and its value.
            let (key, value) =
                row.map_err(|_| anyhow!("invalid environment file {}", path.display()))?;
            values.insert(key, value);
        }
        values.extend(Self::process().values);
        Ok(Self {
            values,
            file: Some(resolved),
        })
    }

    pub(crate) fn file(&self) -> Option<&Path> {
        self.file.as_deref()
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.values
            .get(name)
            .map(String::as_str)
            .filter(|s| !s.is_empty())
    }

    pub fn redact(&self, text: &str) -> String {
        self.redact_with(text, std::iter::empty::<&str>())
    }

    pub fn redact_with<'a>(
        &self,
        text: &str,
        configured: impl IntoIterator<Item = &'a str>,
    ) -> String {
        let mut secrets: Vec<&str> = self
            .values
            .iter()
            .filter(|(name, _)| sensitive_name(name))
            .map(|(_, v)| v.as_str())
            .chain(configured.into_iter().filter_map(|name| self.get(name)))
            .filter(|v| !v.is_empty())
            .collect();
        secrets.sort_unstable_by_key(|s| std::cmp::Reverse(s.len()));
        secrets.dedup();
        secrets.into_iter().fold(redact_urls(text), |out, secret| {
            out.replace(secret, "[redacted]")
        })
    }
}

fn redact_urls(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest
        .as_bytes()
        .windows(4)
        .position(|s| s.eq_ignore_ascii_case(b"http"))
    {
        out.push_str(&rest[..start]);
        rest = &rest[start..];
        if ![b"https://".as_slice(), b"http://"].iter().any(|prefix| {
            rest.as_bytes()
                .get(..prefix.len())
                .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
        }) {
            out.push_str(&rest[..4]);
            rest = &rest[4..];
            continue;
        }
        let end = rest
            .find(|c: char| {
                c.is_whitespace()
                    || c.is_control()
                    || matches!(c, '"' | '\'' | '<' | '>' | '\\' | '`')
            })
            .unwrap_or(rest.len());
        let raw = &rest[..end];
        let sensitive = url::Url::parse(raw).is_ok_and(|url| {
            !url.username().is_empty()
                || url.password().is_some()
                || url.query_pairs().any(|(k, _)| {
                    let key = k.to_ascii_lowercase();
                    key.starts_with("x-amz-")
                        || key.starts_with("x-goog-")
                        || matches!(
                            key.as_str(),
                            "signature"
                                | "sig"
                                | "googleaccessid"
                                | "awsaccesskeyid"
                                | "access_token"
                                | "token"
                                | "api_key"
                                | "apikey"
                        )
                })
        });
        out.push_str(if sensitive { "[redacted URL]" } else { raw });
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

pub(crate) fn sensitive_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    [
        "KEY",
        "TOKEN",
        "SECRET",
        "CREDENTIAL",
        "PASSWORD",
        "PASSWD",
        "COOKIE",
        "SIGNATURE",
        "AUTHORIZATION",
    ]
    .iter()
    .any(|part| upper.split('_').any(|word| word == *part))
}

impl Environment {
    pub(crate) fn redact_log(&self, document: &mut serde_json::Value) {
        self.redact_values(document, &[]);
    }

    pub fn redact_document(&self, document: &mut serde_json::Value, config: &super::LoadedConfig) {
        self.redact_values(
            document,
            &super::credential_variables(&config.main, &config.workflows),
        );
    }

    fn redact_values(&self, value: &mut serde_json::Value, credentials: &[&str]) {
        use serde_json::Value;
        match value {
            Value::String(text) => *text = self.redact_with(text, credentials.iter().copied()),
            Value::Array(items) => {
                for item in items {
                    self.redact_values(item, credentials);
                }
            }
            Value::Object(fields) => {
                for (key, item) in fields {
                    if matches!(
                        key.to_ascii_lowercase().as_str(),
                        "uploadurl" | "upload_url" | "signedurl" | "signed_url"
                    ) {
                        *item = Value::String("[redacted URL]".into());
                    } else {
                        self.redact_values(item, credentials);
                    }
                }
            }
            _ => (),
        }
    }
}
