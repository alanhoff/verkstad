//! Local interactive client for the same-user supervisor stream.
use crate::runtime::shell::TerminalGuard;
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    fs::OpenOptions,
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::UnixStream,
    signal::unix::{SignalKind, signal},
};
use uuid::Uuid;

fn size() -> Result<(u16, u16)> {
    let size = rustix::termios::tcgetwinsize(io::stdin())?;
    Ok((
        if size.ws_row == 0 { 24 } else { size.ws_row },
        if size.ws_col == 0 { 80 } else { size.ws_col },
    ))
}
async fn send(writer: &mut (impl AsyncWrite + Unpin), value: Value) -> Result<()> {
    let mut frame = serde_json::to_vec(&value)?;
    ensure!(frame.len() <= 32767, "shell frame too large");
    frame.push(b'\n');
    tokio::time::timeout(Duration::from_secs(5), writer.write_all(&frame))
        .await
        .context("shell connection write timed out")??;
    Ok(())
}
pub(super) async fn run(config: &Path, attempt: Uuid) -> Result<()> {
    let (rows, columns) = size()?;
    let mut stream = UnixStream::connect(super::location::socket(config)?)
        .await
        .context("supervisor is offline; use retained logs after the turn ends")?;
    send(
        &mut stream,
        json!({"command":"shell","attempt":attempt,"rows":rows,"columns":columns}),
    )
    .await?;
    let (mut reader, mut writer) = stream.into_split();
    let mut pending = Vec::new();
    let mut data = [0u8; 4096];
    let mut started = false;
    let mut input_closed = false;
    let mut completed = false;
    let mut exit_code: Option<i64> = None;
    struct SessionNotice(Option<Uuid>);
    impl Drop for SessionNotice {
        fn drop(&mut self) {
            if let Some(id) = self.0 {
                super::diagnostic(&format!(
                    "\r\nShell session {id} cleanup unconfirmed; check with shell-receipt using the same configuration."
                ));
            }
        }
    }
    let mut session = SessionNotice(None);
    let mut term = signal(SignalKind::terminate())?;
    let mut hup = signal(SignalKind::hangup())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut quit = signal(SignalKind::quit())?;
    let mut resize = signal(SignalKind::window_change())?;
    let mut suspend = signal(SignalKind::from_raw(20))?; // Linux SIGTSTP
    let tty = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(
            rustix::fs::OFlags::NONBLOCK.bits() as i32 | rustix::fs::OFlags::CLOEXEC.bits() as i32,
        )
        .open("/dev/tty")
        .context("open controlling terminal")?;
    let mut tty = Some(tty);
    let (sender, mut keys) = tokio::sync::mpsc::channel::<io::Result<Vec<u8>>>(8);
    let mut sender = Some(sender);
    struct Stop(Arc<AtomicBool>);
    impl Drop for Stop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let stop = Stop(Arc::new(AtomicBool::new(false)));
    let paused = Arc::new(AtomicBool::new(false));
    let mut watcher: Option<super::terminal_watcher::Watcher> = None;
    let mut guard: Option<TerminalGuard> = None;
    loop {
        tokio::select! {
            _=term.recv()=>bail!("shell interrupted; cleanup unconfirmed"),
            _=hup.recv()=>bail!("shell interrupted; cleanup unconfirmed"),
            _=interrupt.recv()=>bail!("shell interrupted; cleanup unconfirmed"),
            _=quit.recv()=>bail!("shell interrupted; cleanup unconfirmed"),
            _=resize.recv(), if started => { let (rows,columns)=size()?; send(&mut writer,json!({"type":"resize","rows":rows,"columns":columns})).await?; }
            _=suspend.recv(), if started => {
                paused.store(true, Ordering::Release);
                if let Some(mut raw)=guard.take() { raw.restore()?; }
                drop(watcher.take());
                rustix::process::kill_process(rustix::process::getpid(),rustix::process::Signal::STOP)?;
                while rustix::termios::tcgetpgrp(io::stdin())? != rustix::process::getpgrp() {
                    tokio::select! {
                        _=term.recv()=>bail!("shell interrupted; cleanup unconfirmed"),
                        _=hup.recv()=>bail!("shell interrupted; cleanup unconfirmed"),
                        _=interrupt.recv()=>bail!("shell interrupted; cleanup unconfirmed"),
                        _=quit.recv()=>bail!("shell interrupted; cleanup unconfirmed"),
                        _=tokio::time::sleep(Duration::from_millis(100))=>(),
                    }
                }
                watcher=Some(super::terminal_watcher::Watcher::start(io::stdin())?);
                guard=Some(TerminalGuard::enter(io::stdin())?);
                paused.store(false, Ordering::Release);
                let (rows,columns)=size()?; send(&mut writer,json!({"type":"resize","rows":rows,"columns":columns})).await?;
            }
            key=keys.recv(), if started && !input_closed => {
                match key {
                    Some(Ok(bytes)) if !bytes.is_empty() => send(&mut writer,json!({"type":"input","data":STANDARD.encode(bytes)})).await?,
                    Some(Ok(_)) | None => { input_closed=true; send(&mut writer,json!({"type":"close"})).await?; },
                    Some(Err(error)) => return Err(error.into()),
                }
            }
            read=reader.read(&mut data) => {
                let n=read?;
                if n==0 { if !completed { bail!("shell connection ended; cleanup unconfirmed"); } break; }
                for &byte in &data[..n] {
                    pending.push(byte); ensure!(pending.len()<=32768,"shell event exceeds limit");
                    if byte != b'\n' { continue; }
                    let event:Value=serde_json::from_slice(&pending)?; pending.clear();
                    match event["event"].as_str() {
                        Some("session") => { session.0=Some(event["session"].as_str().context("invalid shell session")?.parse()?); },
                        Some("started") => {
                            ensure!(!started,"duplicate shell readiness");
                            watcher=Some(super::terminal_watcher::Watcher::start(io::stdin())?);
                            guard=Some(TerminalGuard::enter(io::stdin())?);
                            let mut tty=tty.take().context("terminal already consumed")?;
                            let tx=sender.take().context("terminal input already started")?;
                            let done=stop.0.clone();
                            let paused_input=paused.clone();
                            std::thread::spawn(move || { let mut bytes=[0u8;4096]; while !done.load(Ordering::Acquire) {
                                if paused_input.load(Ordering::Acquire) { std::thread::sleep(Duration::from_millis(10)); continue; }
                                match tty.read(&mut bytes) {
                                    Ok(n) => { if tx.blocking_send(Ok(bytes[..n].to_vec())).is_err() || n==0 { break; } },
                                    Err(e) if e.kind()==io::ErrorKind::WouldBlock => std::thread::sleep(Duration::from_millis(10)),
                                    Err(e) => { let _=tx.blocking_send(Err(e)); break; },
                                }
                            }});
                            started=true;
                            let (rows,columns)=size()?;
                            send(&mut writer,json!({"type":"resize","rows":rows,"columns":columns})).await?;
                        },
                        Some("output") => { let bytes=STANDARD.decode(event["data"].as_str().context("invalid shell output")?)?; ensure!(bytes.len()<=16384,"shell output exceeds limit"); io::stdout().write_all(&bytes)?; io::stdout().flush()?; },
                        Some("exit") => exit_code=event["code"].as_i64(),
                        Some("completed") => { ensure!(event["drained"]==true,"shell cleanup unconfirmed"); ensure!(started,"shell ended before startup; check that the job image contains an executable /bin/sh"); completed=true; },
                        Some("error") => bail!("{}",event["message"].as_str().unwrap_or("shell failed; cleanup unconfirmed")),
                        _ => (),
                    }
                }
                if completed { break; }
            }
        }
    }
    drop(guard);
    drop(watcher);
    match (exit_code, session.0.take()) {
        (Some(code), Some(id)) => super::diagnostic(&format!(
            "\r\nShell exited ({code}); session {id}; check cleanup with shell-receipt using the same configuration"
        )),
        (None, Some(id)) => super::diagnostic(&format!(
            "\r\nShell ended; session {id}; check cleanup with shell-receipt using the same configuration"
        )),
        (Some(code), None) => super::diagnostic(&format!(
            "\r\nShell exited ({code}); cleanup receipt pending."
        )),
        (None, None) => super::diagnostic("\r\nShell ended; cleanup receipt pending."),
    }
    Ok(())
}
