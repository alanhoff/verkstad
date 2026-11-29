//! Same-user, bounded live provider log delivery.
use crate::{
    config::{self, Environment, ProfileAuth, Provider},
    runtime::{
        engine::{Engine, Identity},
        stream_redaction::StreamRedactor,
    },
    store::Store,
};
use anyhow::{Context, Result, bail, ensure};
use bollard::{container::LogOutput, query_parameters::LogsOptionsBuilder};
use futures_util::TryStreamExt;
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};
use uuid::Uuid;

pub(crate) async fn serve(
    stream: &mut UnixStream,
    store: &Store,
    env: &Environment,
    attempt: Uuid,
    tail: usize,
) -> Result<()> {
    ensure!(tail <= 10000, "tail must not exceed 10000 lines");
    let attempt_id = attempt.to_string();
    let (installation, issue, name, docker, revision, manifest, token): (String,String,String,String,String,String,String) = store.call(move |db| {
        Ok(db.query_row("SELECT (SELECT id FROM installation WHERE singleton=1), a.issue_id,a.container_name,a.docker_id,a.config_revision,j.launch_json,g.token FROM attempts a JOIN gateway_tokens g ON g.attempt_id=a.id JOIN job_runs j ON j.attempt_id=a.id WHERE a.id=? AND a.state='running'", [attempt_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?)))?)
    }).await.context("turn is not running or lacks its recorded identity; use retained logs")?;
    let cfg = config::snapshots::revision(store, &revision).await?;
    let manifest: serde_json::Value = serde_json::from_str(&manifest)?;
    let auth: ProfileAuth = serde_json::from_value(
        manifest
            .get("profile_auth")
            .cloned()
            .context("launch authentication unavailable; use retained logs")?,
    )?;
    let provider: Provider = serde_json::from_value(manifest["session"]["provider"].clone())?;
    let identity = Identity {
        installation: installation.parse()?,
        issue: issue.parse()?,
        attempt,
    };
    ensure!(
        name == identity.name(),
        "recorded container name conflicts with turn identity"
    );
    let engine = Engine::connect(&cfg.main.runtime.docker_host).await?;
    engine.live_target(&identity, &docker).await?;
    let workspace = crate::runtime::workspace::Workspace::open(
        &cfg.main.storage.workspace_root,
        identity.issue,
    )?;
    let secrets = workspace.live_secrets(attempt)?;
    ensure!(
        secrets.iter().any(|s| s == token.as_bytes()),
        "launch-time token history differs; use retained logs"
    );
    match auth {
        ProfileAuth::Env { .. } => (),
        ProfileAuth::StateDirectory { .. } => {
            let file = workspace.fixed_file_secret(attempt, provider)?.context(
                "live logs unavailable for refreshable file credentials; use retained logs",
            )?;
            ensure!(
                secrets.iter().any(|s| s == file.as_bytes()),
                "launch-time file credential history differs; use retained logs"
            );
        }
        ProfileAuth::Chatgpt {} => {
            bail!("live logs unavailable for refreshable credentials; use retained logs")
        }
    }
    ensure!(
        secrets.iter().all(|value| !value.contains(&b'\n')),
        "live logs unavailable for multiline credentials; use retained logs"
    );
    let options = LogsOptionsBuilder::default()
        .stdout(true)
        .stderr(true)
        .follow(true)
        .tail(&tail.to_string())
        .build();
    let logs = engine.client().logs(&docker, Some(options));
    if !pump(stream, Box::pin(logs), secrets, env).await? {
        return Ok(());
    }
    let mut disconnected = [0u8; 1];
    let id = attempt.to_string();
    for _ in 0..120 {
        let id = id.clone();
        let state: String = store
            .call(move |db| {
                Ok(db.query_row("SELECT state FROM attempts WHERE id=?", [id], |r| r.get(0))?)
            })
            .await?;
        if matches!(state.as_str(), "succeeded" | "failed" | "cancelled") {
            send(
                stream,
                json!({"event":"outcome","turn":attempt,"state":state}),
            )
            .await?;
            return Ok(());
        }
        tokio::select! {
            read = stream.read(&mut disconnected) => { let _ = read?; return Ok(()); }
            _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => {}
        }
    }
    bail!("turn outcome is not yet retained; use logs after it finishes")
}

async fn pump<S>(
    stream: &mut UnixStream,
    mut logs: S,
    secrets: Vec<Vec<u8>>,
    env: &Environment,
) -> Result<bool>
where
    S: futures_util::stream::Stream<Item = std::result::Result<LogOutput, bollard::errors::Error>>
        + Unpin,
{
    let mut stdout = Lines::new(secrets.clone())?;
    let mut stderr = Lines::new(secrets)?;
    let mut disconnected = [0u8; 1];
    loop {
        let frame = tokio::select! {
            read = stream.read(&mut disconnected) => { let _ = read?; return Ok(false); }
            frame = logs.try_next() => frame.context("read live Docker logs")?,
        };
        let Some(frame) = frame else { break };
        let (lines, channel, bytes) = match frame {
            LogOutput::StdOut { message } | LogOutput::Console { message } => {
                (&mut stdout, "stdout", message)
            }
            LogOutput::StdErr { message } => (&mut stderr, "stderr", message),
            LogOutput::StdIn { .. } => bail!("unexpected stdin frame"),
        };
        for chunk in bytes.chunks(4096) {
            for line in lines.push(chunk, env)? {
                send(
                    stream,
                    json!({"event":"output","stream":channel,"data":line}),
                )
                .await?;
            }
        }
    }
    for (lines, channel) in [(&mut stdout, "stdout"), (&mut stderr, "stderr")] {
        for line in lines.finish(env)? {
            send(
                stream,
                json!({"event":"output","stream":channel,"data":line}),
            )
            .await?;
        }
    }
    Ok(true)
}

async fn send(stream: &mut UnixStream, value: serde_json::Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(&value)?;
    ensure!(bytes.len() <= 65535, "live record exceeds protocol limit");
    bytes.push(b'\n');
    stream.write_all(&bytes).await?;
    Ok(())
}

struct Lines {
    scrub: StreamRedactor,
    pending: Vec<u8>,
}
impl Lines {
    fn new(secrets: Vec<Vec<u8>>) -> Result<Self> {
        Ok(Self {
            scrub: StreamRedactor::new(secrets)?,
            pending: Vec::new(),
        })
    }
    fn push(&mut self, bytes: &[u8], env: &Environment) -> Result<Vec<String>> {
        let sanitized = self.scrub.push(bytes);
        self.consume(&sanitized, false, env)
    }
    fn finish(&mut self, env: &Environment) -> Result<Vec<String>> {
        let sanitized = self.scrub.finish();
        self.consume(&sanitized, true, env)
    }
    fn consume(&mut self, bytes: &[u8], finish: bool, env: &Environment) -> Result<Vec<String>> {
        let mut output = Vec::new();
        for &byte in bytes {
            self.pending.push(byte);
            ensure!(
                self.pending.len() <= 8192,
                "live log line exceeds 8192 bytes; use retained logs"
            );
            if byte == b'\n' {
                output.push(env.redact(std::str::from_utf8(&self.pending)?));
                self.pending.clear();
            }
        }
        if finish && !self.pending.is_empty() {
            output.push(env.redact(std::str::from_utf8(&self.pending)?));
            self.pending.clear();
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncBufReadExt;

    #[tokio::test]
    async fn fake_frames_stream_once_with_split_secret_and_outcome() -> Result<()> {
        let (mut server, client) = UnixStream::pair()?;
        let env = Environment::process();
        let frames = futures_util::stream::iter(vec![
            Ok(LogOutput::StdOut {
                message: b"hello to".as_slice().into(),
            }),
            Ok(LogOutput::StdErr {
                message: b"error\n".as_slice().into(),
            }),
            Ok(LogOutput::StdOut {
                message: b"ken-secret!\n".as_slice().into(),
            }),
        ]);
        let task = tokio::spawn(async move {
            let ended = pump(&mut server, frames, vec![b"token-secret".to_vec()], &env).await?;
            assert!(ended);
            send(
                &mut server,
                json!({"event":"outcome","turn":"test","state":"succeeded"}),
            )
            .await
        });
        let mut lines = tokio::io::BufReader::new(client).lines();
        let mut events = Vec::new();
        while let Some(line) = lines.next_line().await? {
            events.push(serde_json::from_str::<serde_json::Value>(&line)?);
        }
        task.await??;
        assert_eq!(events.len(), 3);
        assert_eq!(events.iter().filter(|v| v["event"] == "outcome").count(), 1);
        assert!(
            events
                .iter()
                .any(|v| v["stream"] == "stdout" && v["data"] == "hello [redacted]!\n")
        );
        assert!(
            events
                .iter()
                .any(|v| v["stream"] == "stderr" && v["data"] == "error\n")
        );
        Ok(())
    }

    #[tokio::test]
    async fn disconnected_client_stops_idle_source() -> Result<()> {
        let (mut server, client) = UnixStream::pair()?;
        drop(client);
        let source = futures_util::stream::pending::<
            std::result::Result<LogOutput, bollard::errors::Error>,
        >();
        let completed = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            pump(&mut server, source, vec![], &Environment::process()),
        )
        .await??;
        assert!(!completed);
        Ok(())
    }
}
