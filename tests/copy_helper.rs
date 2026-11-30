//! Process-level tests for the internal, unexposed live-copy components.
use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::Path,
    process::{Child, ChildStdin, Command, Stdio},
};
use uuid::Uuid;

struct Processes {
    sender: Child,
    publisher: Child,
    input: ChildStdin,
    output: BufReader<std::process::ChildStdout>,
}
impl Drop for Processes {
    fn drop(&mut self) {
        let _ = self.sender.kill();
        let _ = self.sender.wait();
        let _ = self.publisher.kill();
        let _ = self.publisher.wait();
    }
}
fn send(input: &mut ChildStdin, value: Value) -> Result<()> {
    writeln!(input, "{value}")?;
    input.flush()?;
    Ok(())
}
fn receive(output: &mut impl BufRead) -> Result<Value> {
    let mut line = String::new();
    ensure!(output.read_line(&mut line)? > 0, "helper closed output");
    Ok(serde_json::from_str(&line)?)
}
fn launch(root: &Path, socket: &Path, fault: u8) -> Result<Processes> {
    fs::set_permissions(
        socket.parent().context("socket parent")?,
        fs::Permissions::from_mode(0o700),
    )?;
    let session = Uuid::new_v4();
    let token = "ab".repeat(32);
    let uid = rustix::process::geteuid().as_raw();
    let gid = rustix::process::getegid().as_raw();
    let mut sender = Command::new(env!("CARGO_BIN_EXE_verkstad-copy-helper"))
        .arg("handoff")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    send(
        sender.stdin.as_mut().context("sender stdin")?,
        json!({"socket":socket,"root":root,"session":if fault == 2 {Uuid::new_v4()} else {session},"secret":if fault == 4 {"cd".repeat(32)} else {token.clone()},"publisher_uid":uid}),
    )?;
    drop(sender.stdin.take());
    let stat = fs::read_to_string(format!("/proc/{}/stat", sender.id()))?;
    let sender_start: u64 = stat
        .rsplit_once(") ")
        .context("stat")?
        .1
        .split_whitespace()
        .nth(19)
        .context("start")?
        .parse()?;
    let metadata = fs::metadata(root)?;
    let mut publisher = Command::new(env!("CARGO_BIN_EXE_verkstad-copy-helper"))
        .arg("publisher")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut input = publisher.stdin.take().context("publisher stdin")?;
    let output = BufReader::new(publisher.stdout.take().context("publisher stdout")?);
    send(
        &mut input,
        json!({"socket":socket,"session":session,"secret":token,"sender_pid":if fault == 1 {sender.id()+1} else {sender.id()},"sender_start":sender_start + u64::from(fault == 5),"sender_uid":uid,"sender_gid":gid + u32::from(fault == 6),"root_dev":metadata.dev(),"root_ino":metadata.ino()+u64::from(fault == 3)}),
    )?;
    Ok(Processes {
        sender,
        publisher,
        input,
        output,
    })
}
fn run(root: &Path, op: Value) -> Result<(bool, Option<Value>)> {
    let parent = tempfile::tempdir()?;
    let mut p = launch(root, &parent.path().join("socket"), 0)?;
    ensure!(
        receive(&mut p.output)?["event"] == "listening",
        "not listening"
    );
    ensure!(
        receive(&mut p.output)?["event"] == "ready",
        "handoff failed"
    );
    send(&mut p.input, op)?;
    let result = receive(&mut p.output).ok();
    let status = p.publisher.wait()?;
    Ok((status.success(), result))
}
#[test]
fn actual_processes_copy_binary_and_refuse_unsafe_paths() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::create_dir(dir.path().join("nested"))?;
    let data = [0, 255, 1, 2, 0];
    let (ok, result) = run(
        dir.path(),
        json!({"type":"import","path":"nested/input","data":STANDARD.encode(data)}),
    )?;
    ensure!(
        !ok && result.is_none(),
        "import published without verified freeze"
    );
    ensure!(
        !dir.path().join("nested/input").exists(),
        "unverified import created a destination"
    );
    ensure!(
        fs::read_dir(dir.path().join("nested"))?.next().is_none(),
        "staging was not removed"
    );
    fs::write(dir.path().join("nested/input"), data)?;
    let (ok, result) = run(dir.path(), json!({"type":"export","path":"nested/input"}))?;
    ensure!(
        ok && STANDARD.decode(
            result.context("missing result")?["result"]["data"]
                .as_str()
                .context("data")?
        )? == data,
        "wrong export"
    );
    let (ok, _) = run(
        dir.path(),
        json!({"type":"import","path":"nested/input","data":STANDARD.encode(b"bad")}),
    )?;
    ensure!(
        !ok && fs::read(dir.path().join("nested/input"))? == data,
        "existing destination clobbered"
    );
    symlink("input", dir.path().join("nested/link"))?;
    fs::hard_link(
        dir.path().join("nested/input"),
        dir.path().join("nested/hard"),
    )?;
    for path in [
        "../escape",
        "/etc/passwd",
        "nested//input",
        "nested/./input",
        "nested/link",
        "nested/hard",
    ] {
        let (ok, _) = run(dir.path(), json!({"type":"export","path":path}))?;
        ensure!(!ok, "accepted unsafe path {path}");
    }
    let too_large = vec![7u8; 1024 * 1024 + 1];
    let (ok, _) = run(
        dir.path(),
        json!({"type":"import", "path":"nested/oversized", "data":STANDARD.encode(too_large)}),
    )?;
    ensure!(
        !ok && !dir.path().join("nested/oversized").exists(),
        "oversized copy was published"
    );
    let (ok, _) = run(
        Path::new("/"),
        json!({"type":"export", "path":"proc/self/status"}),
    )?;
    ensure!(!ok, "copy crossed into a nested proc mount");
    Ok(())
}
#[test]
fn real_handoff_rejects_wrong_peer_session_and_handle() -> Result<()> {
    let root = tempfile::tempdir()?;
    for fault in 1..=6 {
        let temp = tempfile::tempdir()?;
        let mut p = launch(root.path(), &temp.path().join("socket"), fault)?;
        ensure!(
            receive(&mut p.output)?["event"] == "listening",
            "not listening"
        );
        ensure!(receive(&mut p.output).is_err(), "unexpected ready");
        ensure!(!p.publisher.wait()?.success(), "accepted invalid handoff");
    }
    Ok(())
}
#[test]
fn removed_root_is_rejected_after_handoff() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("root");
    fs::create_dir(&root)?;
    let mut p = launch(&root, &temp.path().join("socket"), 0)?;
    ensure!(
        receive(&mut p.output)?["event"] == "listening",
        "not listening"
    );
    ensure!(receive(&mut p.output)?["event"] == "ready", "not ready");
    fs::remove_dir(&root)?;
    send(
        &mut p.input,
        json!({"type":"import","path":"file","data":STANDARD.encode(b"bad")}),
    )?;
    ensure!(receive(&mut p.output).is_err(), "stale root accepted");
    ensure!(!p.publisher.wait()?.success(), "stale root succeeded");
    Ok(())
}

#[test]
fn dead_handoff_process_cannot_authorize_a_copy() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("root");
    fs::create_dir(&root)?;
    let mut p = launch(&root, &temp.path().join("socket"), 0)?;
    ensure!(
        receive(&mut p.output)?["event"] == "listening",
        "not listening"
    );
    ensure!(receive(&mut p.output)?["event"] == "ready", "not ready");
    p.sender.kill()?;
    p.sender.wait()?;
    send(
        &mut p.input,
        json!({"type":"import","path":"file","data":STANDARD.encode(b"bad")}),
    )?;
    ensure!(receive(&mut p.output).is_err(), "dead peer accepted");
    ensure!(
        !p.publisher.wait()?.success() && !root.join("file").exists(),
        "copy outlived handoff peer"
    );
    Ok(())
}

#[test]
#[ignore = "requires Docker and local/verkstad-codex:tested built from this checkout"]
fn provider_image_contains_unprivileged_copy_helper() -> Result<()> {
    let status = Command::new("docker")
        .args([
            "run",
            "--rm",
            "--network=none",
            "--pull=never",
            "--entrypoint",
            "/bin/sh",
            "local/verkstad-codex:tested",
            "-c",
            "test -x /usr/local/bin/verkstad-copy-helper && test $(id -u) -ne 0",
        ])
        .status()?;
    ensure!(
        status.success(),
        "copy helper missing or image runs as root"
    );
    Ok(())
}

#[test]
fn bootstrap_waits_for_authenticated_handoff_before_running_provider() -> Result<()> {
    use std::time::{Duration, Instant};
    for invalid_session in [false, true] {
        let temp = tempfile::tempdir()?;
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700))?;
        let root = temp.path().join("root");
        fs::create_dir(&root)?;
        let socket = temp.path().join("socket");
        let config = temp.path().join("bootstrap.json");
        let prompt = temp.path().join("prompt");
        let marker = temp.path().join("provider-ran");
        fs::write(&prompt, b"provider input")?;
        let session = Uuid::new_v4();
        let secret = "ab".repeat(32);
        let uid = rustix::process::geteuid().as_raw();
        let gid = rustix::process::getegid().as_raw();
        fs::write(
            &config,
            serde_json::to_vec(
                &json!({"socket":socket,"root":root,"session":session,"secret":secret,"publisher_uid":uid}),
            )?,
        )?;
        fs::set_permissions(&config, fs::Permissions::from_mode(0o600))?;
        let mut sender = Command::new(env!("CARGO_BIN_EXE_verkstad-copy-helper"))
            .args([
                "bootstrap",
                config.to_str().unwrap(),
                prompt.to_str().unwrap(),
                "/bin/sh",
                "-c",
                "cat > \"$1\"",
                "probe",
                marker.to_str().unwrap(),
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        let start = Instant::now();
        while config.exists() && start.elapsed() < Duration::from_secs(3) {
            std::thread::sleep(Duration::from_millis(10));
        }
        ensure!(
            !config.exists() && !marker.exists(),
            "provider started before handoff or config was not consumed"
        );
        let stat = fs::read_to_string(format!("/proc/{}/stat", sender.id()))?;
        let sender_start: u64 = stat
            .rsplit_once(") ")
            .context("stat")?
            .1
            .split_whitespace()
            .nth(19)
            .context("start")?
            .parse()?;
        let meta = fs::metadata(&root)?;
        let mut publisher = Command::new(env!("CARGO_BIN_EXE_verkstad-copy-helper"))
            .arg("rendezvous")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut input = publisher.stdin.take().context("publisher stdin")?;
        let mut output = BufReader::new(publisher.stdout.take().context("publisher stdout")?);
        send(
            &mut input,
            json!({"socket":socket,"session":if invalid_session {Uuid::new_v4()} else {session},"secret":secret,"sender_pid":sender.id(),"sender_start":sender_start,"sender_uid":uid,"sender_gid":gid,"root_dev":meta.dev(),"root_ino":meta.ino()}),
        )?;
        ensure!(
            receive(&mut output)?["event"] == "listening",
            "not listening"
        );
        if invalid_session {
            ensure!(receive(&mut output).is_err(), "wrong session accepted");
            ensure!(
                !publisher.wait()?.success(),
                "wrong session publisher succeeded"
            );
            ensure!(
                !sender.wait()?.success(),
                "provider started after failed authentication"
            );
            ensure!(!marker.exists(), "provider ran after failed authentication");
        } else {
            ensure!(
                receive(&mut output)?["event"] == "ready",
                "rendezvous failed"
            );
            ensure!(sender.wait()?.success(), "provider failed");
            ensure!(
                fs::read(&marker)? == b"provider input",
                "provider received wrong prompt"
            );
            ensure!(
                publisher.try_wait()?.is_none(),
                "descriptor holder exited with provider"
            );
            send(&mut input, json!({"type":"close"}))?;
            ensure!(
                publisher.wait()?.success(),
                "descriptor holder failed to close"
            );
        }
    }
    Ok(())
}
