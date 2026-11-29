//! Experimental two-owner PTY helper. Not yet connected to the supervisor or shipped.
//! The protocol is private and may change before the two-owner lifecycle is ready.
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rustix::{pty, termios, time};
use serde::Deserialize;
use serde_json::json;
use std::{
    fs::OpenOptions,
    io::{self, BufRead, Read, Write},
    os::unix::process::CommandExt,
    process::{Command, Stdio},
    sync::{
        Arc, Mutex,
        mpsc::{self, SyncSender},
    },
    thread,
    time::Duration,
};
use verkstad::runtime::{
    shell_reaper::{become_subreaper, drain_children},
    shell_receipt,
};

const MAX_FRAME: u64 = 32 * 1024;
const LEASE: Duration = Duration::from_secs(10);
const CHALLENGE: Duration = Duration::from_secs(2);
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Frame {
    Arm {
        rows: u16,
        columns: u16,
        #[serde(default)]
        receipt: Option<shell_receipt::Spec>,
    },
    Input {
        data: String,
    },
    Resize {
        rows: u16,
        columns: u16,
    },
    Ack {
        id: u64,
    },
    Close,
}
fn now() -> Duration {
    let t = time::clock_gettime(time::ClockId::Boottime);
    Duration::new(t.tv_sec as u64, t.tv_nsec as u32)
}
fn emit(tx: &SyncSender<String>, value: serde_json::Value) -> Result<()> {
    tx.try_send(format!("{value}\n"))
        .context("output blocked or disconnected")
}
fn size(fd: &impl std::os::fd::AsFd, rows: u16, columns: u16) -> Result<()> {
    ensure!(rows > 0 && columns > 0, "invalid terminal size");
    termios::tcsetwinsize(
        fd,
        termios::Winsize {
            ws_row: rows,
            ws_col: columns,
            ws_xpixel: 0,
            ws_ypixel: 0,
        },
    )?;
    Ok(())
}
fn main() {
    let result = match std::env::args().nth(1).as_deref() {
        Some("--inner") => inner(),
        Some("--pty-child") => pty_child(),
        None => transport(),
        _ => Err(anyhow::anyhow!("unknown helper mode")),
    };
    match result {
        Ok(verified_transport) => {
            if verified_transport {
                std::process::exit(42);
            }
        }
        Err(e) => {
            eprintln!("shell helper: {e:#}");
            std::process::exit(1);
        }
    }
}
fn pty_child() -> Result<bool> {
    rustix::process::setsid()?;
    rustix::process::ioctl_tiocsctty(io::stdin())?;
    Err(Command::new("/bin/sh").arg("-i").exec().into())
}

// Only this dedicated process may call drain_children: it owns no provider children.
// Pipes are private to this process tree, close on exec, and carry bounded inner frames.
fn transport() -> Result<bool> {
    become_subreaper()?;
    let mut child = Command::new(std::env::current_exe()?)
        .arg("--inner")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
    let inner_pid =
        rustix::process::Pid::from_raw(i32::try_from(child.id())?).context("invalid inner pid")?;
    let inner_handle =
        rustix::process::pidfd_open(inner_pid, rustix::process::PidfdFlags::empty())?;
    let mut to_inner = child.stdin.take().context("inner stdin")?;
    let from_inner = child.stdout.take().context("inner stdout")?;
    let receipt: Arc<Mutex<Option<shell_receipt::Spec>>> = Arc::new(Mutex::new(None));
    let input_receipt = receipt.clone();
    let (lost_tx, lost_rx) = mpsc::sync_channel::<()>(1);
    thread::spawn(move || {
        let mut source = io::BufReader::new(io::stdin().lock());
        loop {
            let mut line = Vec::new();
            let result = (&mut source)
                .take(MAX_FRAME + 1)
                .read_until(b'\n', &mut line);
            if !matches!(result, Ok(n) if n > 0 && n as u64 <= MAX_FRAME)
                || line.last() != Some(&b'\n')
            {
                break;
            }
            if let Ok(Frame::Arm {
                receipt: Some(spec),
                ..
            }) = serde_json::from_slice::<Frame>(&line)
                && let Ok(mut saved) = input_receipt.lock()
            {
                *saved = Some(spec);
            }
            if to_inner.write_all(&line).is_err() {
                break;
            }
        }
        drop(to_inner);
        let _ = lost_tx.send(());
    });
    let (tx, rx) = mpsc::sync_channel::<String>(32);
    let (written_tx, written_rx) = mpsc::sync_channel::<()>(1);
    thread::spawn(move || {
        let mut stdout = io::stdout().lock();
        for frame in rx {
            if stdout
                .write_all(frame.as_bytes())
                .and_then(|_| stdout.flush())
                .is_err()
            {
                return;
            }
        }
        let _ = written_tx.send(());
    });
    let output = tx.clone();
    let reader = thread::spawn(move || {
        let mut source = io::BufReader::new(from_inner);
        loop {
            let mut line = Vec::new();
            let result = (&mut source)
                .take(MAX_FRAME + 1)
                .read_until(b'\n', &mut line);
            if !matches!(result, Ok(n) if n > 0 && n as u64 <= MAX_FRAME)
                || line.last() != Some(&b'\n')
            {
                break;
            }
            // The inner drained message is not an independently confirmed receipt.
            if serde_json::from_slice::<serde_json::Value>(&line)
                .ok()
                .and_then(|v| v.get("event").and_then(|e| e.as_str()).map(str::to_owned))
                .as_deref()
                == Some("drained")
            {
                continue;
            }
            let Ok(line) = String::from_utf8(line) else {
                break;
            };
            if output.try_send(line).is_err() {
                break;
            }
        }
    });
    // The inner owner has its own boot-time lease. Once it exits, any surviving
    // children have been reparented here; ECHILD is the only cleanup proof.
    let mut lost_at = None;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if lost_at.is_none() && lost_rx.try_recv().is_ok() {
            lost_at = Some(now());
        }
        if lost_at.is_some_and(|lost| now() >= lost + Duration::from_secs(5)) {
            match rustix::process::pidfd_send_signal(&inner_handle, rustix::process::Signal::KILL) {
                Ok(()) | Err(rustix::io::Errno::SRCH) => (),
                Err(error) => return Err(error.into()),
            }
            break child.wait()?;
        }
        thread::sleep(Duration::from_millis(20));
    };
    drain_children(Duration::from_secs(5))?;
    if let Some(spec) = receipt
        .lock()
        .map_err(|_| anyhow::anyhow!("receipt state unavailable"))?
        .as_ref()
    {
        shell_receipt::publish(spec)?;
    }
    reader
        .join()
        .map_err(|_| anyhow::anyhow!("inner output reader panicked"))?;
    emit(
        &tx,
        json!({"event":"completed", "inner_status":status.code(), "drained":true}),
    )?;
    drop(tx);
    // A blocked transport is never treated as a delivered completion frame.
    let _ = written_rx.recv_timeout(Duration::from_secs(1));
    Ok(true)
}
fn inner() -> Result<bool> {
    become_subreaper()?;
    let (out_tx, out_rx) = mpsc::sync_channel::<String>(32);
    thread::spawn(move || {
        let mut out = io::stdout().lock();
        for frame in out_rx {
            if out
                .write_all(frame.as_bytes())
                .and_then(|_| out.flush())
                .is_err()
            {
                break;
            }
        }
    });
    let (in_tx, in_rx) = mpsc::sync_channel::<Option<Frame>>(16);
    thread::spawn(move || {
        let mut input = io::BufReader::new(io::stdin().lock());
        loop {
            let mut line = Vec::new();
            let result = (&mut input)
                .take(MAX_FRAME + 1)
                .read_until(b'\n', &mut line);
            if !matches!(result, Ok(n) if n > 0 && n as u64 <= MAX_FRAME)
                || line.last() != Some(&b'\n')
            {
                let _ = in_tx.send(None);
                break;
            }
            match serde_json::from_slice::<Frame>(&line) {
                Ok(frame) => {
                    if in_tx.send(Some(frame)).is_err() {
                        break;
                    }
                }
                Err(_) => {
                    let _ = in_tx.send(None);
                    break;
                }
            }
        }
    });
    emit(&out_tx, json!({"event":"hello","version":1}))?;
    let deadline = now() + LEASE;
    let (rows, columns, receipt) = loop {
        ensure!(now() < deadline, "arm deadline expired");
        match in_rx.recv_timeout(Duration::from_millis(50)) {
            Ok(Some(Frame::Arm {
                rows,
                columns,
                receipt,
            })) => break (rows, columns, receipt),
            Ok(_) | Err(mpsc::RecvTimeoutError::Disconnected) => bail!("expected arm"),
            Err(mpsc::RecvTimeoutError::Timeout) => (),
        }
    };
    let master =
        pty::openpt(pty::OpenptFlags::RDWR | pty::OpenptFlags::NOCTTY | pty::OpenptFlags::CLOEXEC)?;
    pty::grantpt(&master)?;
    pty::unlockpt(&master)?;
    size(&master, rows, columns)?;
    let path = pty::ptsname(&master, Vec::new())?;
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::OsStr::from_bytes(path.as_bytes());
    let slave = OpenOptions::new().read(true).write(true).open(path)?;
    let mut child = Command::new(std::env::current_exe()?)
        .arg("--pty-child")
        .stdin(Stdio::from(slave.try_clone()?))
        .stdout(Stdio::from(slave.try_clone()?))
        .stderr(Stdio::from(slave))
        .spawn()?;
    let result = session(&master, &mut child, &in_rx, &out_tx);
    // All paths after spawn terminate only this dedicated helper's descendants.
    drop(master);
    let cleanup = drain_children(Duration::from_secs(5));
    if cleanup.is_ok() {
        if let Some(spec) = &receipt {
            shell_receipt::publish(spec)?;
        }
        let _ = emit(&out_tx, json!({"event":"drained"}));
    }
    // Give the bounded writer a chance to publish the receipt before exiting.
    drop(out_tx);
    thread::sleep(Duration::from_millis(30));
    cleanup?;
    result?;
    Ok(false)
}
fn session(
    master: &impl std::os::fd::AsFd,
    child: &mut std::process::Child,
    input: &mpsc::Receiver<Option<Frame>>,
    out: &SyncSender<String>,
) -> Result<()> {
    use std::os::fd::OwnedFd;
    let read_fd: OwnedFd = master.as_fd().try_clone_to_owned()?;
    let flags = rustix::fs::fcntl_getfl(&read_fd)?;
    rustix::fs::fcntl_setfl(&read_fd, flags | rustix::fs::OFlags::NONBLOCK)?;
    let output = out.clone();
    thread::spawn(move || {
        let mut reader = std::fs::File::from(read_fd);
        let mut bytes = [0; 8192];
        loop {
            match reader.read(&mut bytes) {
                Ok(0) => break,
                Ok(n) => {
                    if emit(
                        &output,
                        json!({"event":"output","data":STANDARD.encode(&bytes[..n])}),
                    )
                    .is_err()
                    {
                        break;
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10))
                }
                Err(_) => break,
            }
        }
    });
    // The child PID stays unreaped while inspected, so it cannot be reused.
    // Do not claim shell readiness while the intermediate launcher is still alive.
    use std::os::unix::fs::MetadataExt;
    let shell = std::fs::metadata("/bin/sh").context("inspect shell executable")?;
    let launch_deadline = now() + Duration::from_secs(3);
    loop {
        ensure!(
            child.try_wait()?.is_none(),
            "shell launcher exited before readiness"
        );
        if let Ok(exe) = std::fs::metadata(format!("/proc/{}/exe", child.id()))
            && (exe.dev(), exe.ino()) == (shell.dev(), shell.ino())
        {
            break;
        }
        ensure!(now() < launch_deadline, "shell exec was not confirmed");
        thread::sleep(Duration::from_millis(5));
    }
    emit(out, json!({"event":"started"}))?;
    let mut writer = std::fs::File::from(master.as_fd().try_clone_to_owned()?);
    let mut deadline = now() + LEASE;
    let mut next = now() + CHALLENGE;
    let mut outstanding: Option<(u64, Duration)> = None;
    let mut id = 0u64;
    loop {
        let current = now();
        ensure!(current < deadline, "lease expired");
        if let Some(status) = child.try_wait()? {
            emit(out, json!({"event":"exit","code":status.code()}))?;
            return Ok(());
        }
        if current >= next && outstanding.is_none() {
            id = id.checked_add(1).context("challenge overflow")?;
            emit(out, json!({"event":"challenge","id":id}))?;
            outstanding = Some((id, current));
        }
        let received = input.recv_timeout(Duration::from_millis(20));
        ensure!(now() < deadline, "lease expired");
        match received {
            Ok(Some(Frame::Input { data })) => {
                let data = STANDARD.decode(data)?;
                ensure!(data.len() <= 16 * 1024, "input frame too large");
                writer.write_all(&data)?;
            }
            Ok(Some(Frame::Resize { rows, columns })) => size(master, rows, columns)?,
            Ok(Some(Frame::Ack { id })) => {
                if let Some((expected, issued)) = outstanding
                    && id == expected
                {
                    deadline = issued + LEASE;
                    next = current + CHALLENGE;
                    outstanding = None;
                }
            }
            Ok(Some(Frame::Close)) | Ok(None) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Ok(());
            }
            Ok(Some(Frame::Arm { .. })) => bail!("duplicate arm"),
            Err(mpsc::RecvTimeoutError::Timeout) => (),
        }
    }
}
