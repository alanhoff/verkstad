//! A child process restores terminal settings if the shell client disappears.
use anyhow::{Context, Result, ensure};
use std::{
    io::{Read, Write},
    os::fd::AsFd,
    process::{Child, ChildStdin, Command, Stdio},
    time::{Duration, Instant},
};

pub(super) struct Watcher {
    child: Child,
    pipe: Option<ChildStdin>,
}
impl Watcher {
    pub(super) fn start(terminal: impl AsFd) -> Result<Self> {
        let tty = std::fs::File::from(rustix::io::dup(terminal)?);
        // Ignore SIGTTOU in the child so it can restore after its parent loses
        // foreground ownership; arguments are passed as positional values.
        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg("trap '' HUP TTOU; exec \"$1\" --internal-terminal-watch")
            .arg("watch")
            .arg(std::env::current_exe()?)
            .stdin(Stdio::piped())
            .stdout(Stdio::from(tty))
            .stderr(Stdio::piped())
            .spawn()?;
        let pipe = child.stdin.take().context("watcher input")?;
        let mut ready = child.stderr.take().context("watcher readiness")?;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let mut bytes = [0u8; 3];
            let result = ready.read_exact(&mut bytes).map(|_| bytes);
            let _ = tx.send(result);
        });
        match rx.recv_timeout(Duration::from_secs(3)) {
            Ok(Ok(bytes)) if &bytes == b"OK\n" => Ok(Self {
                child,
                pipe: Some(pipe),
            }),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                anyhow::bail!("terminal watcher failed to start")
            }
        }
    }
}
impl Drop for Watcher {
    fn drop(&mut self) {
        if let Some(mut pipe) = self.pipe.take() {
            let _ = pipe.write_all(b"D");
        }
        let until = Instant::now() + Duration::from_secs(1);
        while Instant::now() < until {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) => std::thread::sleep(Duration::from_millis(10)),
                Err(_) => break,
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Internal child entry point. stdin is the liveness pipe and stdout is the tty.
pub fn run() -> Result<()> {
    let terminal = std::io::stdout();
    let saved = rustix::termios::tcgetattr(&terminal)?;
    let foreground = rustix::termios::tcgetpgrp(&terminal)?;
    ensure!(
        foreground == rustix::process::getpgrp(),
        "terminal is not in the foreground"
    );
    std::io::stderr().write_all(b"OK\n")?;
    std::io::stderr().flush()?;
    let mut byte = [0u8; 1];
    let _ = std::io::stdin().read(&mut byte);
    let mut raw = saved.clone();
    raw.make_raw();
    let current = rustix::termios::tcgetattr(&terminal)?;
    // Restore only our raw settings, including when normal cleanup failed.
    if current.input_modes == raw.input_modes
        && current.output_modes == raw.output_modes
        && current.control_modes == raw.control_modes
        && current.local_modes == raw.local_modes
    {
        rustix::termios::tcsetattr(&terminal, rustix::termios::OptionalActions::Now, &saved)?;
    }
    Ok(())
}
