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
        let mut child = Command::new(env!("CARGO_BIN_EXE_verkstad-shell-helper"))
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
