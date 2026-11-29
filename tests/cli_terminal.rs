//! PTY acceptance for compact output and plain pipe compatibility.
use anyhow::{Context, Result, ensure};
use std::{
    io::Read,
    process::{Command, Stdio},
};
use unicode_width::UnicodeWidthStr;
use uuid::Uuid;

fn tty(args: &[&str], width: u16, height: u16) -> Result<(bool, String)> {
    let master = rustix::pty::openpt(
        rustix::pty::OpenptFlags::RDWR
            | rustix::pty::OpenptFlags::NOCTTY
            | rustix::pty::OpenptFlags::CLOEXEC,
    )?;
    rustix::pty::grantpt(&master)?;
    rustix::pty::unlockpt(&master)?;
    let name = rustix::pty::ptsname(&master, Vec::new())?;
    let slave = std::fs::File::from(rustix::fs::open(
        name.as_c_str(),
        rustix::fs::OFlags::RDWR | rustix::fs::OFlags::NOCTTY | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )?);
    rustix::termios::tcsetwinsize(
        &slave,
        rustix::termios::Winsize {
            ws_row: height,
            ws_col: width,
            ws_xpixel: 0,
            ws_ypixel: 0,
        },
    )?;
    let mut child = Command::new(env!("CARGO_BIN_EXE_verkstad"))
        .args(args)
        .env("NO_COLOR", "1")
        .env("TERM", "xterm")
        .stdin(Stdio::null())
        .stdout(Stdio::from(slave.try_clone()?))
        .stderr(Stdio::from(slave.try_clone()?))
        .spawn()?;
    drop(slave);
    let read = std::thread::spawn(move || {
        let mut out = Vec::new();
        let _ = std::fs::File::from(master).read_to_end(&mut out);
        String::from_utf8_lossy(&out).replace('\r', "")
    });
    let success = child.wait()?.success();
    Ok((
        success,
        read.join()
            .map_err(|_| anyhow::anyhow!("PTY reader panicked"))?,
    ))
}

#[tokio::test]
async fn summaries_help_and_diagnostics_fit_terminals_and_pipes_remain_complete() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let config = temp.path().join("config.yaml");
    verkstad::config::write_defaults(&config, verkstad::config::SourceType::Csv, None, None)?;
    let loaded = verkstad::config::LoadedConfig::load(&config)?;
    let store = verkstad::store::Store::open(
        &loaded.main.storage.database,
        &loaded.main.storage.workspace_root,
    )
    .await?;
    store.record_config("test", "{}").await?;
    let issue = Uuid::new_v4();
    let turn = Uuid::new_v4();
    let issue_id = issue.to_string();
    let attempt_id = turn.to_string();
    store.transaction(move |db| {
        db.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms,block_question) VALUES(?,'非常に長い識別子 abcdefghijklmnopqrstuvwxyz','https://example.test/issue','workflow','agent','test','waiting','{}','/unused',0,0,'A long question to show the operator what must happen next')", [&issue_id])?;
        db.execute("INSERT INTO issue_sources(issue_id,source,source_id,updated_at_ms,closed,digest,observation_json) VALUES(?,'csv','fixture',0,0,'digest','{}')", [&issue_id])?;
        db.execute("INSERT INTO attempts(id,issue_id,agent_id,profile_id,config_revision,state,container_name,created_at_ms,ended_at_ms) VALUES(?,?,'long-agent-name','p','test','succeeded','test-container',1,1001)", rusqlite::params![attempt_id,issue_id])?;
        Ok(())
    }).await?;
    store.close().await?;
    let config = config.to_str().context("config path")?;
    let id = issue.to_string();
    for (width, height) in [(40, 12), (60, 16), (80, 24), (120, 32)] {
        let cases: Vec<Vec<&str>> = vec![
            vec!["--help"],
            vec!["status", "--help"],
            vec!["cp", "--help"],
            vec!["turns", "--help"],
            vec!["--config", config, "status"],
            vec!["--config", config, "status", &id],
            vec!["--config", config, "turns", &id],
            vec!["--config", config, "cleanup", &id],
        ];
        for args in cases {
            let (_, output) = tty(&args, width, height)?;
            ensure!(!output.is_empty(), "missing PTY output for {args:?}");
            for line in output.lines() {
                ensure!(
                    UnicodeWidthStr::width(line) <= width as usize,
                    "{width}x{height} {args:?}: {line:?}"
                );
            }
        }
    }
    let output = Command::new(env!("CARGO_BIN_EXE_verkstad"))
        .args(["--config", config, "--json", "status"])
        .output()?;
    ensure!(
        output.status.success(),
        "JSON status failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let document: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    ensure!(document["issues"][0]["id"] == id, "wrong JSON status");
    let output = Command::new(env!("CARGO_BIN_EXE_verkstad"))
        .args(["--config", config, "turns", &id])
        .output()?;
    ensure!(
        output.status.success()
            && String::from_utf8_lossy(&output.stdout).contains(&turn.to_string()),
        "pipe lost full turn ID"
    );
    Ok(())
}
