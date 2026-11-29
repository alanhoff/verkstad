//! Building blocks for a separately managed interactive exec session.
//!
//! A concrete backend must prove that cleanup terminates only its own exec. This
//! module is not yet exposed through the operator socket.
use anyhow::{Result, ensure};
use std::{
    future::Future,
    os::fd::{AsFd, OwnedFd},
};
use tokio::sync::{mpsc, watch};

/// Restore terminal settings even when a relay returns an error or unwinds.
pub struct TerminalGuard {
    fd: OwnedFd,
    previous: rustix::termios::Termios,
    restored: bool,
}

impl TerminalGuard {
    pub fn enter(fd: impl AsFd) -> Result<Self> {
        let owned = rustix::io::dup(fd)?;
        let previous = rustix::termios::tcgetattr(&owned)?;
        let mut raw = previous.clone();
        raw.make_raw();
        rustix::termios::tcsetattr(&owned, rustix::termios::OptionalActions::Now, &raw)?;
        Ok(Self {
            fd: owned,
            previous,
            restored: false,
        })
    }

    pub fn restore(&mut self) -> Result<()> {
        if !self.restored {
            rustix::termios::tcsetattr(
                &self.fd,
                rustix::termios::OptionalActions::Now,
                &self.previous,
            )?;
            self.restored = true;
        }
        Ok(())
    }
}
impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

/// Operator input delivered to a single shell PTY.
#[derive(Debug)]
pub enum Input {
    Bytes(Vec<u8>),
    Resize { rows: u16, columns: u16 },
    Eof,
}

/// The transport and lifecycle operations for one distinct exec session.
pub trait ShellBackend: Send {
    fn input(&mut self, bytes: Vec<u8>) -> impl Future<Output = Result<()>> + Send;
    fn resize(&mut self, rows: u16, columns: u16) -> impl Future<Output = Result<()>> + Send;
    fn output(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>>> + Send;
    /// Must terminate or confirm exit of this exec without signalling the provider.
    fn cleanup(&mut self) -> impl Future<Output = Result<()>> + Send;
}

/// Why the session ended. An input channel close represents a disconnected viewer.
#[derive(Debug, PartialEq, Eq)]
pub enum End {
    ShellExited,
    ViewerClosed,
    TurnEnded,
}

/// Relay bounded inputs and outputs, then await explicit backend cleanup on normal
/// completion and errors. The owner must not drop the future without separately
/// arranging cleanup; process death also needs a recoverable lifecycle mechanism.
pub async fn relay<B: ShellBackend>(
    mut backend: B,
    mut input: mpsc::Receiver<Input>,
    output: mpsc::Sender<Vec<u8>>,
    mut running: watch::Receiver<bool>,
) -> Result<End> {
    let result = async {
        loop {
            if !*running.borrow() { break Ok(End::TurnEnded); }
            tokio::select! {
                event = input.recv() => match event {
                    Some(Input::Bytes(bytes)) => { ensure!(bytes.len() <= 16384, "shell input frame exceeds limit"); backend.input(bytes).await?; },
                    Some(Input::Resize { rows, columns }) => { ensure!(rows > 0 && columns > 0, "terminal dimensions must be nonzero"); backend.resize(rows, columns).await?; },
                    Some(Input::Eof) | None => break Ok(End::ViewerClosed),
                },
                chunk = backend.output() => match chunk? {
                    Some(bytes) => {
                        ensure!(bytes.len() <= 16384, "shell output frame exceeds limit");
                        if tokio::time::timeout(std::time::Duration::from_secs(5), output.send(bytes)).await?.is_err() { break Ok(End::ViewerClosed); }
                    },
                    None => break Ok(End::ShellExited),
                },
                changed = running.changed() => { if changed.is_err() || !*running.borrow() { break Ok(End::TurnEnded); } }
                _ = output.closed() => break Ok(End::ViewerClosed),
            }
        }
    }.await;
    let cleanup = backend.cleanup().await;
    match (result, cleanup) {
        (Ok(end), Ok(())) => Ok(end),
        (Err(error), Err(cleanup)) => {
            Err(error.context(format!("shell cleanup also failed: {cleanup:#}")))
        }
        (Err(error), Ok(())) => Err(error),
        (_, Err(error)) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    struct Fake {
        events: Arc<Mutex<Vec<String>>>,
        chunks: mpsc::Receiver<Vec<u8>>,
        fail_input: bool,
    }
    impl ShellBackend for Fake {
        async fn input(&mut self, bytes: Vec<u8>) -> Result<()> {
            self.events.lock().unwrap().push(format!("input:{bytes:?}"));
            ensure!(!self.fail_input, "fake input failure");
            Ok(())
        }
        async fn resize(&mut self, rows: u16, columns: u16) -> Result<()> {
            self.events
                .lock()
                .unwrap()
                .push(format!("resize:{rows}x{columns}"));
            Ok(())
        }
        async fn output(&mut self) -> Result<Option<Vec<u8>>> {
            Ok(self.chunks.recv().await)
        }
        async fn cleanup(&mut self) -> Result<()> {
            self.events.lock().unwrap().push("cleanup".into());
            Ok(())
        }
    }

    #[tokio::test]
    async fn fake_shell_relays_resize_and_ctrl_c_then_cleans_up() -> Result<()> {
        let events = Arc::new(Mutex::new(Vec::new()));
        let (chunks, receiver) = mpsc::channel(4);
        let (commands, input) = mpsc::channel(4);
        let (output, mut viewer) = mpsc::channel(4);
        let (_turn, running) = watch::channel(true);
        let task = tokio::spawn(relay(
            Fake {
                events: events.clone(),
                chunks: receiver,
                fail_input: false,
            },
            input,
            output,
            running,
        ));
        commands
            .send(Input::Resize {
                rows: 12,
                columns: 40,
            })
            .await?;
        commands.send(Input::Bytes(vec![3])).await?;
        chunks.send(b"hello\r\n".to_vec()).await?;
        assert_eq!(viewer.recv().await.unwrap(), b"hello\r\n");
        commands.send(Input::Eof).await?;
        assert_eq!(task.await??, End::ViewerClosed);
        let events = events.lock().unwrap();
        assert!(events.contains(&"resize:12x40".to_owned()));
        assert!(events.contains(&"input:[3]".to_owned()));
        assert_eq!(
            events
                .iter()
                .filter(|event| event.as_str() == "cleanup")
                .count(),
            1
        );
        Ok(())
    }

    #[tokio::test]
    async fn fake_shell_cleans_up_on_exit_turn_end_and_error() -> Result<()> {
        for case in 0..3 {
            let events = Arc::new(Mutex::new(Vec::new()));
            let (chunks, receiver) = mpsc::channel(2);
            let (commands, input) = mpsc::channel(2);
            let (output, _viewer) = mpsc::channel(2);
            let (turn, running) = watch::channel(true);
            let task = tokio::spawn(relay(
                Fake {
                    events: events.clone(),
                    chunks: receiver,
                    fail_input: case == 2,
                },
                input,
                output,
                running,
            ));
            match case {
                0 => drop(chunks),
                1 => {
                    turn.send(false)?;
                }
                _ => {
                    commands.send(Input::Bytes(vec![1])).await?;
                }
            }
            let result = task.await?;
            match case {
                0 => assert_eq!(result?, End::ShellExited),
                1 => assert_eq!(result?, End::TurnEnded),
                _ => assert!(result.is_err()),
            }
            assert_eq!(
                events
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|event| event.as_str() == "cleanup")
                    .count(),
                1
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn viewer_disconnect_cleans_up_an_idle_shell() -> Result<()> {
        let events = Arc::new(Mutex::new(Vec::new()));
        let (_chunks, receiver) = mpsc::channel(2);
        let (_commands, input) = mpsc::channel(2);
        let (output, viewer) = mpsc::channel(2);
        let (_turn, running) = watch::channel(true);
        drop(viewer);
        let end = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            relay(
                Fake {
                    events: events.clone(),
                    chunks: receiver,
                    fail_input: false,
                },
                input,
                output,
                running,
            ),
        )
        .await??;
        assert_eq!(end, End::ViewerClosed);
        assert_eq!(events.lock().unwrap().as_slice(), ["cleanup"]);
        Ok(())
    }

    #[test]
    fn real_pty_raw_mode_ctrl_c_resize_and_restore() -> Result<()> {
        use std::io::{Read, Write};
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
        let mut master = std::fs::File::from(master);
        let original = rustix::termios::tcgetattr(&slave)?;
        {
            let _guard = TerminalGuard::enter(&slave)?;
            let raw = rustix::termios::tcgetattr(&slave)?;
            assert_ne!(raw.local_modes, original.local_modes);
            let size = rustix::termios::Winsize {
                ws_row: 12,
                ws_col: 40,
                ws_xpixel: 0,
                ws_ypixel: 0,
            };
            rustix::termios::tcsetwinsize(&slave, size)?;
            assert_eq!(rustix::termios::tcgetwinsize(&slave)?.ws_col, 40);
            master.write_all(&[3])?;
            let mut reader = &slave;
            let mut byte = [0u8; 1];
            reader.read_exact(&mut byte)?;
            assert_eq!(byte, [3]);
        }
        let restored = rustix::termios::tcgetattr(&slave)?;
        assert_eq!(restored.local_modes, original.local_modes);
        assert_eq!(restored.input_modes, original.input_modes);
        let failure: Result<()> = (|| {
            let _guard = TerminalGuard::enter(&slave)?;
            anyhow::bail!("simulated relay failure")
        })();
        assert!(failure.is_err());
        let restored = rustix::termios::tcgetattr(&slave)?;
        assert_eq!(restored.local_modes, original.local_modes);
        assert_eq!(restored.input_modes, original.input_modes);
        Ok(())
    }
}
