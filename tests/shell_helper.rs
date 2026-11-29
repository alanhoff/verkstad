//! Exercises the experimental helper as an actual process, not a relay mock.
use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rustix::process::{self, Pid, PidfdFlags, Signal};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::{Duration, Instant},
};

struct Helper {
    child: Child,
    input: Option<ChildStdin>,
    events: Receiver<Value>,
}
impl Helper {
    fn start() -> Result<Self> {
        Self::start_with_missing_shell(false)
    }
    fn start_with_missing_shell(missing: bool) -> Result<Self> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_verkstad-shell-helper"));
        if missing {
            command.env("VERKSTAD_TEST_MISSING_SHELL", "1");
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let input = child.stdin.take();
        let output = child.stdout.take().context("stdout")?;
        let (tx, events) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                if let Ok(event) = serde_json::from_str(&line)
                    && tx.send(event).is_err()
                {
                    break;
                }
            }
        });
        Ok(Self {
            child,
            input,
            events,
        })
    }
    fn send(&mut self, value: Value) -> Result<()> {
        let input = self.input.as_mut().context("input closed")?;
        writeln!(input, "{value}")?;
        input.flush()?;
        Ok(())
    }
    fn command(&mut self, text: &str) -> Result<()> {
        self.send(json!({"type":"input", "data":STANDARD.encode(text)}))
    }
    fn wait_text(&mut self, expected: &str, duration: Duration) -> Result<()> {
        let deadline = Instant::now() + duration;
        let mut output = Vec::new();
        while Instant::now() < deadline {
            if let Ok(event) = self.events.recv_timeout(Duration::from_millis(100)) {
                if event["event"] == "challenge" {
                    self.send(json!({"type":"ack","id":event["id"]}))?;
                }
                if event["event"] == "output" {
                    output.extend(STANDARD.decode(event["data"].as_str().context("output data")?)?);
                }
                if String::from_utf8_lossy(&output).contains(expected) {
                    return Ok(());
                }
            }
        }
        anyhow::bail!(
            "missing {expected:?} in {:?}",
            String::from_utf8_lossy(&output)
        )
    }
    fn finish(&mut self, duration: Duration) -> Result<std::process::ExitStatus> {
        let until = Instant::now() + duration;
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            ensure!(Instant::now() < until, "helper did not exit");
            thread::sleep(Duration::from_millis(20));
        }
    }
}

#[test]
#[cfg(debug_assertions)]
fn failed_shell_exec_reports_error_before_readiness() -> Result<()> {
    let mut helper = Helper::start_with_missing_shell(true)?;
    helper.send(json!({"type":"arm","rows":12,"columns":40}))?;
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut failure = false;
    while Instant::now() < deadline {
        if let Ok(event) = helper.events.recv_timeout(Duration::from_millis(100)) {
            ensure!(
                event["event"] != "started",
                "reported readiness after exec failure"
            );
            if event["event"] == "error" {
                let text = event["message"].as_str().context("missing diagnostic")?;
                ensure!(
                    text.contains("/bin/sh") && text.contains("executable shell"),
                    "{text}"
                );
                failure = true;
                break;
            }
        }
    }
    ensure!(failure, "missing startup diagnostic");
    let _ = helper.finish(Duration::from_secs(5))?;
    Ok(())
}
impl Drop for Helper {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn real_pty_resize_ctrl_c_and_eof_reap_detached_child() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut sentinel = Command::new("sleep").arg("30").spawn()?;
    let mut helper = Helper::start()?;
    let result = (|| -> Result<()> {
        helper.send(json!({"type":"arm","rows":12,"columns":40}))?;
        helper.command("stty size\n")?;
        helper.wait_text("12 40", Duration::from_secs(5))?;
        helper.send(json!({"type":"resize","rows":24,"columns":80}))?;
        helper.command("stty size\n")?;
        helper.wait_text("24 80", Duration::from_secs(5))?;
        helper.command("sleep 30\n")?;
        thread::sleep(Duration::from_millis(150));
        helper.send(json!({"type":"input","data":STANDARD.encode([3])}))?;
        helper.command("printf AFTER_%s INTERRUPT\n")?;
        helper.wait_text("AFTER_INTERRUPT", Duration::from_secs(5))?;
        let pids = tmp.path().join("child");
        helper.command(&format!(
            "setsid /bin/sh -c 'echo $$ > {}; exec sleep 30' &\n",
            pids.display()
        ))?;
        let until = Instant::now() + Duration::from_secs(5);
        let raw: i32 = loop {
            if let Ok(text) = fs::read_to_string(&pids)
                && let Ok(id) = text.trim().parse()
            {
                break id;
            }
            ensure!(Instant::now() < until, "detached child did not start");
            thread::sleep(Duration::from_millis(10));
        };
        let fd = process::pidfd_open(Pid::from_raw(raw).context("pid")?, PidfdFlags::empty())?;
        drop(helper.input.take());
        ensure!(
            helper.finish(Duration::from_secs(5))?.code() == Some(42),
            "helper failed"
        );
        ensure!(
            matches!(
                process::pidfd_send_signal(&fd, Signal::CONT),
                Err(rustix::io::Errno::SRCH)
            ),
            "detached child survived"
        );
        ensure!(sentinel.try_wait()?.is_none(), "sibling was killed");
        Ok(())
    })();
    let _ = sentinel.kill();
    let _ = sentinel.wait();
    result
}

#[test]
fn missing_lease_ack_expires_even_with_transport_open() -> Result<()> {
    let mut helper = Helper::start()?;
    helper.send(json!({"type":"arm","rows":12,"columns":40}))?;
    let tmp = tempfile::tempdir()?;
    let pids = tmp.path().join("child");
    helper.command(&format!(
        "setsid /bin/sh -c 'echo $$ > {}; exec sleep 30' &\nsleep 3; printf LEASE_%s RENEWED\n",
        pids.display()
    ))?;
    let started = Instant::now();
    helper.wait_text("LEASE_RENEWED", Duration::from_secs(6))?;
    let raw: i32 = fs::read_to_string(pids)?.trim().parse()?;
    let fd = process::pidfd_open(Pid::from_raw(raw).context("pid")?, PidfdFlags::empty())?;
    // Keep the input pipe open, but acknowledge no further challenges.
    let status = helper.finish(Duration::from_secs(14))?;
    ensure!(!status.success(), "expired lease must report failure");
    ensure!(
        started.elapsed() >= Duration::from_secs(11),
        "renewal did not extend lease"
    );
    ensure!(
        matches!(
            process::pidfd_send_signal(&fd, Signal::CONT),
            Err(rustix::io::Errno::SRCH)
        ),
        "detached child survived lease expiry"
    );
    Ok(())
}

#[test]
fn either_owner_death_reaps_detached_descendants() -> Result<()> {
    for kill_inner in [true, false] {
        let tmp = tempfile::tempdir()?;
        let mut sentinel = Command::new("sleep").arg("30").spawn()?;
        let mut helper = Helper::start()?;
        let outcome = (|| -> Result<()> {
            helper.send(json!({"type":"arm","rows":12,"columns":40}))?;
            let child_file = tmp.path().join("detached");
            helper.command(&format!(
                "setsid /bin/sh -c 'echo $$ > {}; exec sleep 30' &\n",
                child_file.display()
            ))?;
            let deadline = Instant::now() + Duration::from_secs(5);
            let raw: i32 = loop {
                if let Ok(text) = fs::read_to_string(&child_file)
                    && let Ok(id) = text.trim().parse()
                {
                    break id;
                }
                ensure!(Instant::now() < deadline, "detached fixture did not start");
                thread::sleep(Duration::from_millis(10));
            };
            let detached =
                process::pidfd_open(Pid::from_raw(raw).context("pid")?, PidfdFlags::empty())?;
            if kill_inner {
                let children = format!(
                    "/proc/{}/task/{}/children",
                    helper.child.id(),
                    helper.child.id()
                );
                let inner: i32 = fs::read_to_string(children)?
                    .split_whitespace()
                    .next()
                    .context("inner missing")?
                    .parse()?;
                let fd = process::pidfd_open(
                    Pid::from_raw(inner).context("inner pid")?,
                    PidfdFlags::empty(),
                )?;
                process::pidfd_send_signal(&fd, Signal::KILL)?;
                ensure!(
                    helper.finish(Duration::from_secs(6))?.code() == Some(42),
                    "outer failed to prove drain"
                );
            } else {
                helper.child.kill()?;
                let _ = helper.child.wait()?;
            }
            let until = Instant::now() + Duration::from_secs(6);
            loop {
                if matches!(
                    process::pidfd_send_signal(&detached, Signal::CONT),
                    Err(rustix::io::Errno::SRCH)
                ) {
                    break;
                }
                ensure!(
                    Instant::now() < until,
                    "detached child survived owner death"
                );
                thread::sleep(Duration::from_millis(20));
            }
            ensure!(sentinel.try_wait()?.is_none(), "sibling was killed");
            Ok(())
        })();
        let _ = sentinel.kill();
        let _ = sentinel.wait();
        outcome?;
    }
    Ok(())
}

#[test]
fn readiness_and_completion_are_reported_by_transport() -> Result<()> {
    let mut helper = Helper::start()?;
    helper.send(json!({"type":"arm","rows":12,"columns":40}))?;
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        ensure!(Instant::now() < until, "shell readiness missing");
        if let Ok(event) = helper.events.recv_timeout(Duration::from_millis(100)) {
            if event["event"] == "started" {
                break;
            }
            if event["event"] == "challenge" {
                helper.send(json!({"type":"ack","id":event["id"]}))?;
            }
        }
    }
    helper.send(json!({"type":"close"}))?;
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        ensure!(Instant::now() < until, "verified completion missing");
        if let Ok(event) = helper.events.recv_timeout(Duration::from_millis(100))
            && event["event"] == "completed"
        {
            ensure!(event["drained"] == true, "completion missing drain proof");
            break;
        }
    }
    ensure!(
        helper.finish(Duration::from_secs(5))?.code() == Some(42),
        "missing verified exit code"
    );
    Ok(())
}

/// Build the shipped image first with `./docker/build-providers`.
#[test]
#[ignore = "requires Docker and local/verkstad-codex:tested built from this checkout"]
fn shipped_provider_image_runs_helper_as_job_user() -> Result<()> {
    let provider = Command::new("docker")
        .args([
            "run",
            "--detach",
            "--rm",
            "--entrypoint",
            "/bin/sh",
            "local/verkstad-codex:tested",
            "-c",
            "while :; do sleep 1; done",
        ])
        .output()?;
    ensure!(
        provider.status.success(),
        "provider fixture failed to start"
    );
    let id = String::from_utf8(provider.stdout)?.trim().to_owned();
    ensure!(!id.is_empty(), "missing provider id");
    let result = (|| -> Result<()> {
        let mut child = Command::new("docker")
            .args([
                "exec",
                "-i",
                "--user",
                "1000:1000",
                "--workdir",
                "/workspace",
                &id,
                "/usr/local/bin/verkstad-shell-helper",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let input = child.stdin.take();
        let output = child.stdout.take().context("docker stdout")?;
        let (tx, events) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                if let Ok(event) = serde_json::from_str(&line)
                    && tx.send(event).is_err()
                {
                    break;
                }
            }
        });
        let mut helper = Helper {
            child,
            input,
            events,
        };
        helper.send(json!({"type":"arm","rows":12,"columns":40}))?;
        helper.command("printf USER_%s $(id -u)\n")?;
        helper.wait_text("USER_1000", Duration::from_secs(15))?;
        helper.command("printf GROUP_%s $(id -g)\n")?;
        helper.wait_text("GROUP_1000", Duration::from_secs(5))?;
        helper.command("printf DIR_%s $(pwd)\n")?;
        helper.wait_text("DIR_/workspace", Duration::from_secs(5))?;
        helper.send(json!({"type":"close"}))?;
        ensure!(
            helper.finish(Duration::from_secs(10))?.code() == Some(42),
            "missing drain confirmation"
        );
        let state = Command::new("docker")
            .args(["inspect", "--format", "{{.State.Running}}", &id])
            .output()?;
        ensure!(
            state.status.success() && state.stdout == b"true\n",
            "provider did not remain running"
        );
        Ok(())
    })();
    let _ = Command::new("docker").args(["rm", "-f", &id]).output();
    result
}

#[tokio::test]
async fn supervisor_preflight_reads_real_helper_with_fake_engine_frames() -> Result<()> {
    use bollard::container::LogOutput;
    use tokio::io::AsyncReadExt;
    let mut helper = Command::new(env!("CARGO_BIN_EXE_verkstad-shell-helper"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut line = String::new();
    BufReader::new(helper.stdout.take().context("helper stdout")?).read_line(&mut line)?;
    let bytes = line.into_bytes();
    let frames = vec![
        Ok(LogOutput::StdOut {
            message: bytes[..3].to_vec().into(),
        }),
        Ok(LogOutput::StdOut {
            message: bytes[3..].to_vec().into(),
        }),
    ];
    let mut output = futures_util::stream::iter(frames);
    let (mut engine_input, mut observer) = tokio::io::duplex(16);
    verkstad::runtime::shell_access::probe(&mut output, &mut engine_input).await?;
    let mut input = Vec::new();
    observer.read_to_end(&mut input).await?;
    ensure!(input.is_empty(), "preflight must not send ARM");
    drop(helper.stdin.take());
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        if helper.try_wait()?.is_some() {
            break;
        }
        ensure!(Instant::now() < until, "unarmed helper did not exit");
        thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

// Internal vertical session test. The production socket remains gated; this
// adapter substitutes a local helper process for Docker's attached exec.
#[tokio::test]
async fn journalled_session_disconnect_expires_lease_and_spares_provider() -> Result<()> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    use tokio::sync::{mpsc as async_mpsc, watch};
    use uuid::Uuid;
    use verkstad::runtime::shell::{self, Input, ShellBackend};
    use verkstad::store::Store;

    struct LocalEngine {
        child: tokio::process::Child,
        input: tokio::process::ChildStdin,
        output: tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStdout>>,
    }
    impl ShellBackend for LocalEngine {
        async fn input(&mut self, bytes: Vec<u8>) -> Result<()> {
            self.input
                .write_all(
                    format!(
                        "{}\n",
                        json!({"type":"input","data":STANDARD.encode(bytes)})
                    )
                    .as_bytes(),
                )
                .await?;
            Ok(())
        }
        async fn resize(&mut self, rows: u16, columns: u16) -> Result<()> {
            self.input
                .write_all(
                    format!(
                        "{}\n",
                        json!({"type":"resize","rows":rows,"columns":columns})
                    )
                    .as_bytes(),
                )
                .await?;
            Ok(())
        }
        async fn output(&mut self) -> Result<Option<Vec<u8>>> {
            loop {
                let Some(line) = self.output.next_line().await? else {
                    return Ok(None);
                };
                ensure!(line.len() <= 32768, "helper output frame too large");
                let event: Value = serde_json::from_str(&line)?;
                match event["event"].as_str() {
                    Some("challenge") => {
                        self.input
                            .write_all(
                                format!("{}\n", json!({"type":"ack","id":event["id"]})).as_bytes(),
                            )
                            .await?
                    }
                    Some("output") => {
                        return Ok(Some(
                            STANDARD.decode(event["data"].as_str().context("data")?)?,
                        ));
                    }
                    Some("completed") => return Ok(None),
                    _ => (),
                }
            }
        }
        async fn cleanup(&mut self) -> Result<()> {
            // Deliberately keep stdin open and send no CLOSE or ACK: loss of the
            // viewer must stop renewals even if Docker retains its attach pipe.
            let status = tokio::time::timeout(Duration::from_secs(15), self.child.wait()).await??;
            ensure!(
                status.code() == Some(42),
                "helper drain unconfirmed: {status}"
            );
            Ok(())
        }
    }

    let temp = tempfile::tempdir()?;
    let store = Store::open(&temp.path().join("db"), &temp.path().join("workspaces")).await?;
    store.record_config("test", "{}").await?;
    let issue = Uuid::new_v4();
    let attempt = Uuid::new_v4();
    let session = Uuid::new_v4();
    store.transaction(move |db| {
        db.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'i','u','wf','agent','test','running','{}','/unused',0,0)", [issue.to_string()])?;
        db.execute("INSERT INTO attempts(id,issue_id,agent_id,profile_id,config_revision,state,container_name,docker_id,created_at_ms) VALUES(?,?,'a','p','test','running','container','docker-id',0)", rusqlite::params![attempt.to_string(),issue.to_string()])?;
        db.execute("INSERT INTO shell_sessions(id,attempt_id,container_id,start_generation,exec_id,phase,created_at_ms) VALUES(?,?, 'docker-id','generation','fake-exec','started_unarmed',0)", rusqlite::params![session.to_string(),attempt.to_string()])?;
        Ok(())
    }).await?;
    let confirmed: bool = store.call(move |db| Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM shell_sessions WHERE id=? AND attempt_id=? AND container_id='docker-id' AND start_generation='generation' AND exec_id='fake-exec' AND phase='started_unarmed')", rusqlite::params![session.to_string(),attempt.to_string()], |r| r.get(0))?)).await?;
    ensure!(confirmed, "refuse ARM without the recorded session");
    let mut sentinel = Command::new("sleep").arg("30").spawn()?;
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_verkstad-shell-helper"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let mut input = child.stdin.take().context("helper stdin")?;
    let output = child.stdout.take().context("helper stdout")?;
    let armed_at = Instant::now();
    input
        .write_all(b"{\"type\":\"arm\",\"rows\":12,\"columns\":40}\n")
        .await?;
    let backend = LocalEngine {
        child,
        input,
        output: tokio::io::BufReader::new(output).lines(),
    };
    let (viewer, incoming) = async_mpsc::channel(8);
    let (outgoing, mut output) = async_mpsc::channel(16);
    let (_turn, running) = watch::channel(true);
    let task = tokio::spawn(shell::relay(backend, incoming, outgoing, running));
    let file = temp.path().join("pid");
    let command = format!(
        "setsid /bin/sh -c 'echo $$ > {}; exec sleep 30' &\nprintf READY_%s YES\n",
        file.display()
    );
    viewer.send(Input::Bytes(command.into_bytes())).await?;
    let until = Instant::now() + Duration::from_secs(5);
    let pid: i32 = loop {
        if let Ok(contents) = fs::read_to_string(&file)
            && let Ok(pid) = contents.trim().parse()
        {
            break pid;
        }
        ensure!(Instant::now() < until, "detached child did not start");
        tokio::select! { _ = output.recv() => {}, _ = tokio::time::sleep(Duration::from_millis(20)) => {} }
    };
    let handle = process::pidfd_open(Pid::from_raw(pid).context("pid")?, PidfdFlags::empty())?;
    drop(viewer);
    let outcome = tokio::time::timeout(Duration::from_secs(16), task).await???;
    ensure!(
        outcome == shell::End::ViewerClosed,
        "unexpected relay result"
    );
    ensure!(
        armed_at.elapsed() >= Duration::from_secs(9),
        "helper exited before lease expiry"
    );
    ensure!(
        matches!(
            process::pidfd_send_signal(&handle, Signal::CONT),
            Err(rustix::io::Errno::SRCH)
        ),
        "detached child survived"
    );
    ensure!(
        sentinel.try_wait()?.is_none(),
        "provider sentinel was killed"
    );
    let _ = sentinel.kill();
    let _ = sentinel.wait();
    store.close().await?;
    Ok(())
}

#[test]
fn real_helper_receipt_survives_either_owner_loss_and_rejects_wrong_identity() -> Result<()> {
    use uuid::Uuid;
    use verkstad::runtime::shell_receipt::{self, Identity, Spec};
    for kill_inner in [false, true] {
        let temp = tempfile::tempdir()?;
        let spec = Spec {
            identity: Identity {
                session: Uuid::new_v4(),
                attempt: Uuid::new_v4(),
                container: "a".repeat(64),
                generation: "generation-1".into(),
                exec: "exec-1".into(),
            },
            key: hex::encode([42u8; 32]),
            directory: temp.path().canonicalize()?.to_string_lossy().into_owned(),
        };
        let mut helper = Helper::start()?;
        ensure!(
            !shell_receipt::verify(&spec)?,
            "unexpected receipt before arm"
        );
        helper.send(json!({"type":"arm","rows":12,"columns":40,"receipt":spec}))?;
        let file = temp.path().join("pid");
        helper.command(&format!(
            "setsid /bin/sh -c 'echo $$ > {}; exec sleep 30' &\n",
            file.display()
        ))?;
        let deadline = Instant::now() + Duration::from_secs(5);
        let pid: i32 = loop {
            if let Ok(text) = fs::read_to_string(&file)
                && let Ok(id) = text.trim().parse()
            {
                break id;
            }
            ensure!(Instant::now() < deadline, "child not started");
            thread::sleep(Duration::from_millis(10));
        };
        let child = process::pidfd_open(Pid::from_raw(pid).context("pid")?, PidfdFlags::empty())?;
        if kill_inner {
            let path = format!(
                "/proc/{}/task/{}/children",
                helper.child.id(),
                helper.child.id()
            );
            let id: i32 = fs::read_to_string(path)?
                .split_whitespace()
                .next()
                .context("inner")?
                .parse()?;
            let fd =
                process::pidfd_open(Pid::from_raw(id).context("inner pid")?, PidfdFlags::empty())?;
            process::pidfd_send_signal(&fd, Signal::KILL)?;
        } else {
            helper.child.kill()?;
            let _ = helper.child.wait()?;
        }
        let deadline = Instant::now() + Duration::from_secs(7);
        loop {
            if shell_receipt::verify(&spec).unwrap_or(false) {
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "receipt missing after owner loss"
            );
            thread::sleep(Duration::from_millis(20));
        }
        ensure!(
            matches!(
                process::pidfd_send_signal(&child, Signal::CONT),
                Err(rustix::io::Errno::SRCH)
            ),
            "child survived receipt"
        );
        let mut wrong = spec.clone();
        wrong.key = hex::encode([43u8; 32]);
        ensure!(!shell_receipt::verify(&wrong)?, "wrong key accepted");
        let mut stale = spec.clone();
        stale.identity.generation = "generation-2".into();
        ensure!(!shell_receipt::verify(&stale)?, "stale generation accepted");
    }
    Ok(())
}
