use super::{Workspace, files, job};
use crate::config::Provider;
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{
    fs, io,
    path::{Path, PathBuf},
};
use uuid::Uuid;

const CHATGPT_REDACTION: &str = "chatgpt-redaction.json";

fn credential_values(auth: &Value) -> impl Iterator<Item = &str> {
    [
        "/OPENAI_API_KEY",
        "/tokens/access_token",
        "/tokens/refresh_token",
        "/tokens/id_token",
        "/agent_identity",
        "/agent_identity/agent_private_key",
        "/claudeAiOauth/accessToken",
        "/claudeAiOauth/refreshToken",
    ]
    .into_iter()
    .filter_map(|field| auth.pointer(field).and_then(Value::as_str))
    .filter(|secret| !secret.is_empty())
}

pub(super) fn credential_file(provider: Provider) -> &'static str {
    match provider {
        Provider::Codex => "auth.json",
        Provider::Claude => ".credentials.json",
    }
}

pub(super) fn transcript_directory(provider: Provider) -> &'static str {
    match provider {
        Provider::Codex => "sessions",
        Provider::Claude => "projects",
    }
}

pub(super) fn import_credential(path: &Path, provider: Provider) -> Result<Vec<u8>> {
    let bytes = files::read(path, Path::new(credential_file(provider)))
        .context("read provider credential file")?;
    let document: Value = serde_json::from_slice(&bytes)
        .map_err(|_| anyhow::anyhow!("provider credential file must be JSON"))?;
    let has_token = |pointer: &str| {
        document
            .pointer(pointer)
            .and_then(Value::as_str)
            .is_some_and(|v| !v.is_empty())
    };
    let keep = |src: &Value, fields: &[&str]| {
        Value::Object(
            fields
                .iter()
                .filter_map(|&key| src.get(key).cloned().map(|val| (key.to_string(), val)))
                .collect(),
        )
    };
    let imported = match provider {
        Provider::Codex => {
            ensure!(
                has_token("/tokens/access_token") != has_token("/OPENAI_API_KEY"),
                "select exactly one supported Codex file-based credential"
            );
            let mut auth = keep(&document, &["auth_mode", "OPENAI_API_KEY", "last_refresh"]);
            if has_token("/tokens/access_token") {
                auth["tokens"] = keep(
                    &document["tokens"],
                    &["access_token", "id_token", "refresh_token", "account_id"],
                );
            }
            auth
        }
        Provider::Claude => {
            ensure!(
                has_token("/claudeAiOauth/accessToken"),
                "missing Claude file-based OAuth credential"
            );
            serde_json::json!({"claudeAiOauth":keep(&document["claudeAiOauth"],&["accessToken","refreshToken","expiresAt","scopes","subscriptionType","rateLimitTier"])})
        }
    };
    Ok(serde_json::to_vec(&imported)?)
}

pub(super) fn remove_file_if_any(root: &Path, name: &str) -> Result<()> {
    let path = root.join(name);
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            ensure!(
                meta.is_file(),
                "unexpected non-file state entry {}",
                path.display()
            );
            fs::remove_file(path)?;
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

impl Workspace {
    fn transcript(&self, provider: Provider, ctx: &str, id: &str) -> Result<Option<PathBuf>> {
        files::name(ctx)?;
        Uuid::parse_str(id).context("invalid native session UUID")?;
        let state = PathBuf::from("state").join(provider.name()).join(ctx);
        let parent = state.join(transcript_directory(provider));
        match fs::symlink_metadata(self.private.join(&parent)) {
            Ok(m) => ensure!(
                m.is_dir(),
                "native transcript path is not a plain directory"
            ),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let mut candidate = None;
        let exact = format!("{id}.jsonl");
        let suffix = format!("-{id}.jsonl");
        files::walk(&self.private, &parent, &mut |rel, kind| {
            let filename = rel.file_name().and_then(|s| s.to_str()).unwrap_or("");
            let matched = match provider {
                Provider::Codex => filename.starts_with("rollout-") && filename.ends_with(&suffix),
                Provider::Claude => filename == exact,
            };
            if matched {
                ensure!(
                    kind.is_file() && candidate.is_none(),
                    "ambiguous or invalid native transcript"
                );
                let bytes = files::read(&self.private, rel)?;
                let identity = std::str::from_utf8(&bytes)?.lines().any(|line| {
                    let Ok(row) = serde_json::from_str::<Value>(line) else {
                        return false;
                    };
                    match provider {
                        Provider::Codex => {
                            row["type"] == "session_meta"
                                && row["payload"]["id"].as_str() == Some(id)
                        }
                        Provider::Claude => row["sessionId"].as_str() == Some(id),
                    }
                });
                if identity {
                    candidate = Some(rel.to_owned());
                }
            }
            Ok(())
        })?;
        Ok(candidate)
    }

    pub fn has_native(
        &self,
        provider: Provider,
        context_id: &str,
        native_id: &str,
    ) -> Result<bool> {
        Ok(self.transcript(provider, context_id, native_id)?.is_some())
    }

    pub fn credential_redactor(
        &self,
        provider: Provider,
        attempt: Uuid,
    ) -> Result<impl Fn(&str) -> String + use<>> {
        self.credential_redactor_with_refresh(provider, attempt, None)
    }

    pub(super) fn stage_chatgpt_redaction(&self, attempt: Uuid, login: &Value) -> Result<()> {
        let path = job(attempt).join("credential").join(CHATGPT_REDACTION);
        let secrets: Vec<_> = credential_values(login).collect();
        files::seed(&self.private, &path, &serde_json::to_vec(&secrets)?)
    }

    pub(crate) fn credential_redactor_with_refresh(
        &self,
        provider: Provider,
        attempt: Uuid,
        refreshed: Option<&Value>,
    ) -> Result<impl Fn(&str) -> String + use<>> {
        let dir = job(attempt).join("credential");
        let cred_rel = dir.join(credential_file(provider));
        let mut secrets = Vec::new();
        if self.private.join(&cred_rel).try_exists()? {
            let auth: Value = serde_json::from_slice(&files::read(&self.private, &cred_rel)?)?;
            secrets.extend(credential_values(&auth).map(str::to_owned));
        }
        let managed = dir.join(CHATGPT_REDACTION);
        if self.private.join(&managed).try_exists()? {
            let initial: Vec<String> =
                serde_json::from_slice(&files::read(&self.private, &managed)?)?;
            secrets.extend(initial);
        }
        if let Some(auth) = refreshed {
            secrets.extend(credential_values(auth).map(str::to_owned));
        }
        secrets.sort_unstable_by_key(|s| std::cmp::Reverse(s.len()));
        Ok(move |text: &str| {
            secrets.iter().fold(text.to_owned(), |out, secret| {
                out.replace(secret, "[redacted]")
            })
        })
    }

    pub fn forget_credential(&self, provider: Provider, attempt: Uuid) -> Result<()> {
        let parent = job(attempt).join("credential");
        if self.private.join(&parent).is_dir() {
            let dir = files::directory(&self.private, &parent, false)?;
            remove_file_if_any(&dir, credential_file(provider))?;
            if provider == Provider::Codex {
                remove_file_if_any(&dir, CHATGPT_REDACTION)?;
            }
        }
        Ok(())
    }

    pub fn archive(
        &self,
        provider: Provider,
        context_id: &str,
        attempt: Uuid,
        native_id: Option<&str>,
        redact: impl Fn(&str) -> String,
    ) -> Result<()> {
        files::name(context_id)?;
        let scrub_auth = self.credential_redactor(provider, attempt)?;
        let scrub = |s: &str| scrub_auth(&redact(s));
        let dest = PathBuf::from("session-archive")
            .join(provider.name())
            .join(context_id)
            .join(attempt.to_string());
        if let Some(id) = native_id
            && let Some(rel) = self.transcript(provider, context_id, id)?
        {
            let archived = dest.join(format!("{id}.jsonl"));
            let retained = if self.private.join(&archived).try_exists()? {
                files::read(&self.private, &archived)?
            } else {
                let bytes = files::read(&self.private, &rel)?;
                let clean = scrub(std::str::from_utf8(&bytes)?).into_bytes();
                files::immutable(&self.private, &archived, &clean)?;
                clean
            };
            files::write(&self.root, &archived, &retained)?;
        }
        Ok(())
    }
}
