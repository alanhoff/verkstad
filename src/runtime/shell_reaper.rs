//! Linux child-reaper primitives for a future in-job shell helper.
//!
//! Run these only in a dedicated, single-threaded child-management process.
//! They are not a complete shell helper and are not wired to Docker or the CLI.
use anyhow::{Context, Result, bail, ensure};
use rustix::process::{self, Pid, PidfdFlags, Signal, WaitId, WaitIdOptions};
use std::{
    os::fd::AsFd,
    time::{Duration, Instant},
};

/// Become the subreaper for children created after this call.
pub fn become_subreaper() -> Result<()> {
    process::set_child_subreaper(Pid::from_raw(1))?;
    ensure!(
        process::child_subreaper()?.is_some(),
        "subreaper was not enabled"
    );
    Ok(())
}

/// Kill and reap direct and adopted children, never signalling an unverified PID.
/// Success requires the kernel to report that no waitable children remain.
pub fn drain_children(timeout: Duration) -> Result<()> {
    ensure!(
        process::child_subreaper()?.is_some(),
        "process is not a child subreaper"
    );
    let deadline = Instant::now() + timeout;
    let options = WaitIdOptions::EXITED
        | WaitIdOptions::NOHANG
        | WaitIdOptions::from_bits_retain(0x4000_0000);
    loop {
        // Adopted children may be assigned to the thread-group leader, even if
        // another thread originally spawned their ancestor.
        let mut children = String::new();
        for entry in std::fs::read_dir("/proc/self/task").context("enumerate helper threads")? {
            let path = entry?.path().join("children");
            match std::fs::read_to_string(path) {
                Ok(text) => {
                    children.push_str(&text);
                    children.push(' ');
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => return Err(error).context("enumerate direct children"),
            }
        }
        for text in children.split_whitespace() {
            let raw: i32 = text.parse().context("invalid procfs child PID")?;
            let pid = Pid::from_raw(raw).context("invalid child PID")?;
            let fd = match process::pidfd_open(pid, PidfdFlags::empty()) {
                Ok(fd) => fd,
                Err(rustix::io::Errno::SRCH) => continue,
                Err(error) => return Err(error.into()),
            };
            match process::waitid(WaitId::PidFd(fd.as_fd()), options | WaitIdOptions::NOWAIT) {
                Ok(_) => match process::pidfd_send_signal(&fd, Signal::KILL) {
                    Ok(()) | Err(rustix::io::Errno::SRCH) => (),
                    Err(error) => return Err(error.into()),
                },
                Err(rustix::io::Errno::CHILD) | Err(rustix::io::Errno::SRCH) => continue,
                Err(error) => return Err(error.into()),
            }
        }
        loop {
            match process::waitid(WaitId::All, options) {
                Ok(Some(_)) => continue,
                Ok(None) => break,
                Err(rustix::io::Errno::CHILD) => return Ok(()),
                Err(error) => return Err(error.into()),
            }
        }
        if Instant::now() >= deadline {
            bail!(
                "child cleanup timed out; completion is unconfirmed: {}",
                children
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        process::{Command, Stdio},
        time::Duration,
    };

    // This test is invoked in a dedicated test-process: a subreaper must not share
    // child ownership with the rest of the parallel test runner.
    #[test]
    fn reaper_worker() -> Result<()> {
        let Some(root) = std::env::var_os("VERKSTAD_REAPER_TEST_ROOT") else {
            return Ok(());
        };
        let root = std::path::PathBuf::from(root);
        become_subreaper()?;
        let pids = root.join("pids");
        let child = Command::new("/bin/sh")
            .arg("-c")
            .arg("echo $$ >> \"$1\"; sleep 30 & echo $! >> \"$1\"; setsid /bin/sh -c 'sleep 30 & echo $! >> \"$1\"; wait' nested \"$1\" & echo $! >> \"$1\"; wait")
            .arg("fixture").arg(&pids)
            .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn()?;
        let _child = child;
        let until = Instant::now() + Duration::from_secs(8);
        let result = loop {
            if root.join("go").exists() {
                break Ok(());
            }
            if Instant::now() >= until {
                break Err(anyhow::anyhow!("test coordination timed out"));
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        let drained = drain_children(Duration::from_secs(5));
        result.and(drained)
    }

    #[test]
    fn real_subreaper_drains_detached_descendants_without_touching_sibling() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut sentinel = Command::new("sleep").arg("30").spawn()?;
        let mut worker = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "runtime::shell_reaper::tests::reaper_worker",
                "--nocapture",
            ])
            .env("VERKSTAD_REAPER_TEST_ROOT", tmp.path())
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn()?;
        let result = (|| -> Result<()> {
            let pids = tmp.path().join("pids");
            let deadline = Instant::now() + Duration::from_secs(5);
            let values = loop {
                let text = fs::read_to_string(&pids).unwrap_or_default();
                let ids = text
                    .lines()
                    .filter_map(|line| line.parse::<i32>().ok())
                    .collect::<Vec<_>>();
                if ids.len() >= 4 {
                    break ids;
                }
                ensure!(Instant::now() < deadline, "fixture processes did not start");
                std::thread::sleep(Duration::from_millis(10));
            };
            let handles = values
                .into_iter()
                .map(|raw| {
                    let pid = Pid::from_raw(raw).context("invalid fixture PID")?;
                    Ok(process::pidfd_open(pid, PidfdFlags::empty())?)
                })
                .collect::<Result<Vec<_>>>()?;
            fs::write(tmp.path().join("go"), b"")?;
            let deadline = Instant::now() + Duration::from_secs(8);
            let status = loop {
                if let Some(status) = worker.try_wait()? {
                    break status;
                }
                ensure!(Instant::now() < deadline, "reaper did not finish");
                std::thread::sleep(Duration::from_millis(10));
            };
            ensure!(status.success(), "reaper worker failed");
            for fd in &handles {
                ensure!(
                    matches!(
                        process::pidfd_send_signal(fd, Signal::CONT),
                        Err(rustix::io::Errno::SRCH)
                    ),
                    "fixture descendant remains alive"
                );
            }
            ensure!(sentinel.try_wait()?.is_none(), "unrelated sibling exited");
            Ok(())
        })();
        let _ = worker.kill();
        let _ = worker.wait();
        let _ = sentinel.kill();
        let _ = sentinel.wait();
        result
    }
}
