//! Experimental inner PTY owner. Not yet connected to the supervisor or shipped.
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
    sync::mpsc::{self, SyncSender},
    thread,
    time::Duration,
};
use verkstad::runtime::shell_reaper::{become_subreaper, drain_children};

const MAX_FRAME: u64 = 32 * 1024;
const LEASE: Duration = Duration::from_secs(10);
const CHALLENGE: Duration = Duration::from_secs(2);
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Frame {
    Arm { rows: u16, columns: u16 },
    Input { data: String },
    Resize { rows: u16, columns: u16 },
    Ack { id: u64 },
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
    if let Err(e) = run() {
        eprintln!("shell helper: {e:#}");
        std::process::exit(1);
    }
}
fn run() -> Result<()> {
    if std::env::args().nth(1).as_deref() == Some("--pty-child") {
        rustix::process::setsid()?;
        rustix::process::ioctl_tiocsctty(io::stdin())?;
        return Err(Command::new("/bin/sh").arg("-i").exec().into());
    }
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
    let (rows, columns) = loop {
        ensure!(now() < deadline, "arm deadline expired");
        match in_rx.recv_timeout(Duration::from_millis(50)) {
            Ok(Some(Frame::Arm { rows, columns })) => break (rows, columns),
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
        let _ = emit(&out_tx, json!({"event":"drained"}));
    }
    // Give the bounded writer a chance to publish the receipt before exiting.
    drop(out_tx);
    thread::sleep(Duration::from_millis(30));
    cleanup?;
    result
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
