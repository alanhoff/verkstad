//! Internal, unexposed same-kernel descriptor handoff and bounded file publisher.
//! The caller must establish a verified freeze and preserve it until this process
//! exits. This binary alone does not establish pause ownership or mount policy.
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rustix::{
    fs::{self as unix, Mode, OFlags, ResolveFlags},
    net,
};
use serde::Deserialize;
use serde_json::json;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, IoSlice, IoSliceMut, Read, Write},
    mem::MaybeUninit,
    os::{
        fd::AsFd,
        unix::{
            fs::{MetadataExt, PermissionsExt},
            net::{UnixListener, UnixStream},
            process::CommandExt,
        },
    },
    path::{Component, Path},
    time::{Duration, Instant},
};
use uuid::Uuid;

const LIMIT: usize = 1024 * 1024;
const FRAME: u64 = 2 * 1024 * 1024;
const RESOLVE: ResolveFlags = ResolveFlags::BENEATH
    .union(ResolveFlags::NO_SYMLINKS)
    .union(ResolveFlags::NO_XDEV);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Handoff {
    socket: String,
    root: String,
    session: Uuid,
    secret: String,
    publisher_uid: u32,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publisher {
    socket: String,
    session: Uuid,
    secret: String,
    sender_pid: i32,
    sender_start: u64,
    sender_uid: u32,
    sender_gid: u32,
    root_dev: u64,
    root_ino: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hello {
    session: Uuid,
    secret: String,
}
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    Export { path: String },
    Import { path: String, data: String },
}

fn line<T: serde::de::DeserializeOwned>(reader: &mut impl BufRead, limit: u64) -> Result<T> {
    let mut bytes = Vec::new();
    let n = reader.take(limit + 1).read_until(b'\n', &mut bytes)?;
    ensure!(
        n > 0 && n as u64 <= limit && bytes.last() == Some(&b'\n'),
        "invalid or oversized frame"
    );
    Ok(serde_json::from_slice(&bytes)?)
}
fn secret(value: &str) -> Result<Vec<u8>> {
    let bytes = hex::decode(value).context("invalid secret")?;
    ensure!(bytes.len() == 32, "secret must contain 32 bytes");
    Ok(bytes)
}
fn process_start(pid: i32) -> Result<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let tail = stat.rsplit_once(") ").context("invalid process stat")?.1;
    Ok(tail
        .split_whitespace()
        .nth(19)
        .context("process start missing")?
        .parse()?)
}

fn verify_groups(pid: i32) -> Result<()> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status"))?;
    let groups = status
        .lines()
        .find_map(|line| line.strip_prefix("Groups:"))
        .context("peer groups missing")?;
    let mut expected = groups
        .split_whitespace()
        .map(str::parse::<u32>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut actual = rustix::process::getgroups()?
        .into_iter()
        .map(|gid| gid.as_raw())
        .collect::<Vec<_>>();
    expected.sort_unstable();
    actual.sort_unstable();
    ensure!(
        actual == expected,
        "publisher supplementary groups differ from job"
    );
    let ours = std::fs::read_to_string("/proc/self/status")?;
    for name in ["CapEff:", "CapPrm:", "CapInh:", "CapAmb:"] {
        let value = ours
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .context("publisher capabilities missing")?;
        ensure!(
            u64::from_str_radix(value.trim(), 16)? == 0,
            "publisher has capabilities"
        );
    }
    Ok(())
}
fn handoff(config: Handoff) -> Result<()> {
    let _ = secret(&config.secret)?;
    ensure!(
        Path::new(&config.root).is_absolute(),
        "root must be absolute"
    );
    let root = File::from(unix::open(
        &config.root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut stream = loop {
        match UnixStream::connect(&config.socket) {
            Ok(stream) => break stream,
            Err(error)
                if Instant::now() < deadline
                    && matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) =>
            {
                std::thread::sleep(Duration::from_millis(10))
            }
            Err(error) => return Err(error.into()),
        }
    };
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    let peer = net::sockopt::socket_peercred(&stream)?;
    ensure!(
        peer.uid.as_raw() == config.publisher_uid,
        "publisher UID differs"
    );
    let fds = [root.as_fd()];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = net::SendAncillaryBuffer::new(&mut space);
    ensure!(
        control.push(net::SendAncillaryMessage::ScmRights(&fds)),
        "cannot encode descriptor"
    );
    ensure!(
        net::sendmsg(
            &stream,
            &[IoSlice::new(b"H")],
            &mut control,
            net::SendFlags::NOSIGNAL
        )? == 1,
        "descriptor send failed"
    );
    writeln!(
        stream,
        "{}",
        json!({"session":config.session,"secret":config.secret})
    )?;
    let mut ack = [0u8; 1];
    stream
        .read_exact(&mut ack)
        .context("publisher did not acknowledge handoff")?;
    ensure!(ack == *b"A", "invalid publisher acknowledgement");
    Ok(())
}

fn accept(config: &Publisher) -> Result<(File, UnixStream)> {
    let expected_secret = secret(&config.secret)?;
    let path = Path::new(&config.socket);
    ensure!(path.is_absolute(), "handoff socket must be absolute");
    let parent = path.parent().context("missing socket parent")?;
    let metadata = std::fs::symlink_metadata(parent)?;
    ensure!(
        metadata.is_dir()
            && metadata.uid() == rustix::process::geteuid().as_raw()
            && metadata.mode() & 0o077 == 0
            && parent.canonicalize()? == parent,
        "handoff socket parent must be private and canonical: {} uid={} mode={:o} resolved={}",
        parent.display(),
        metadata.uid(),
        metadata.mode(),
        parent.canonicalize()?.display()
    );
    let listener = UnixListener::bind(path).context("bind one-use handoff socket")?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    struct SocketPath<'a>(&'a Path);
    impl Drop for SocketPath<'_> {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(self.0);
        }
    }
    let _socket = SocketPath(path);
    println!("{}", json!({"event":"listening"}));
    io::stdout().flush()?;
    listener.set_nonblocking(true)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    let (mut stream, _) = loop {
        match listener.accept() {
            Ok(connection) => break connection,
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(10))
            }
            Err(error) => return Err(error.into()),
        }
    };
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    let peer = net::sockopt::socket_peercred(&stream)?;
    ensure!(
        peer.pid.as_raw_pid() == config.sender_pid
            && peer.uid.as_raw() == config.sender_uid
            && peer.gid.as_raw() == config.sender_gid,
        "unexpected handoff peer"
    );
    ensure!(
        process_start(config.sender_pid)? == config.sender_start,
        "handoff process generation differs"
    );
    ensure!(
        peer.uid.as_raw() == rustix::process::geteuid().as_raw()
            && peer.gid.as_raw() == rustix::process::getegid().as_raw(),
        "publisher does not run as the job user"
    );
    ensure!(
        peer.uid.as_raw() != 0 && peer.gid.as_raw() != 0,
        "publisher must be non-root"
    );
    verify_groups(config.sender_pid)?;
    let mut byte = [0u8; 1];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut ancillary = net::RecvAncillaryBuffer::new(&mut space);
    let message = net::recvmsg(
        &stream,
        &mut [IoSliceMut::new(&mut byte)],
        &mut ancillary,
        net::RecvFlags::CMSG_CLOEXEC,
    )?;
    ensure!(
        message.bytes == 1 && byte == *b"H" && !message.flags.contains(net::ReturnFlags::CTRUNC),
        "invalid descriptor frame"
    );
    let mut fds = Vec::new();
    for msg in ancillary.drain() {
        if let net::RecvAncillaryMessage::ScmRights(rights) = msg {
            fds.extend(rights);
        } else {
            bail!("unexpected ancillary data");
        }
    }
    ensure!(fds.len() == 1, "expected exactly one directory handle");
    let root = File::from(fds.pop().context("missing directory handle")?);
    let meta = root.metadata()?;
    ensure!(
        meta.is_dir()
            && meta.nlink() > 0
            && meta.dev() == config.root_dev
            && meta.ino() == config.root_ino,
        "stale or unexpected directory handle"
    );
    let hello: Hello = line(&mut BufReader::new(&mut stream), 4096)?;
    let got = secret(&hello.secret)?;
    ensure!(
        hello.session == config.session && openssl::memcmp::eq(&got, &expected_secret),
        "handoff authentication failed"
    );
    ensure!(
        process_start(config.sender_pid)? == config.sender_start,
        "handoff process exited or changed"
    );
    Ok((root, stream))
}

fn relative(path: &str) -> Result<&Path> {
    let path = Path::new(path);
    let normalized: std::path::PathBuf = path.components().collect();
    ensure!(
        !path.as_os_str().is_empty()
            && normalized == path
            && path.components().all(|c| matches!(c, Component::Normal(_)))
            && normalized.to_str() == path.to_str(),
        "invalid relative path"
    );
    Ok(path)
}
fn regular(file: &File) -> Result<()> {
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.nlink() == 1,
        "expected regular file without links"
    );
    Ok(())
}
fn copy(root: &File, operation: Operation) -> Result<serde_json::Value> {
    ensure!(root.metadata()?.nlink() > 0, "root handle is stale");
    match operation {
        Operation::Export { path } => {
            let mut source = File::from(unix::openat2(
                root,
                relative(&path)?,
                OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
                Mode::empty(),
                RESOLVE,
            )?);
            regular(&source)?;
            let mut bytes = Vec::new();
            std::io::Read::by_ref(&mut source)
                .take((LIMIT + 1) as u64)
                .read_to_end(&mut bytes)?;
            ensure!(bytes.len() <= LIMIT, "file exceeds transfer limit");
            Ok(json!({"bytes":bytes.len(),"data":STANDARD.encode(bytes)}))
        }
        Operation::Import { path, data } => {
            let bytes = STANDARD.decode(data)?;
            ensure!(bytes.len() <= LIMIT, "file exceeds transfer limit");
            let path = relative(&path)?;
            let parent = path.parent().context("missing parent")?;
            let parent = if parent.as_os_str().is_empty() {
                root.try_clone()?
            } else {
                File::from(unix::openat2(
                    root,
                    parent,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                    Mode::empty(),
                    RESOLVE,
                )?)
            };
            let _name = path.file_name().context("missing destination")?;
            let tmp = format!(".verkstad-copy-{}", Uuid::new_v4());
            let mut output = File::from(unix::openat(
                &parent,
                tmp.as_str(),
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?);
            let result = (|| -> Result<()> {
                output.write_all(&bytes)?;
                output.sync_all()?;
                // The transport does not yet receive verifiable coordinator
                // pause ownership. Never publish with an uncertain freeze.
                bail!("publication requires a verified copy pause lease")
            })();
            if result.is_err() {
                let _ = unix::unlinkat(&parent, tmp.as_str(), unix::AtFlags::empty());
            }
            result?;
            Ok(json!({"bytes":bytes.len()}))
        }
    }
}

/// An optional job entrypoint: consume and remove the one-use configuration,
/// complete the handoff, then start the provider with its prompt on stdin.
/// No current JobSpec selects this mode.
fn bootstrap(args: &[std::ffi::OsString]) -> Result<()> {
    ensure!(
        args.len() >= 3,
        "bootstrap requires config, prompt and provider"
    );
    let config_path = Path::new(&args[0]);
    ensure!(
        config_path.is_absolute() && config_path.canonicalize()? == config_path,
        "bootstrap config must be canonical"
    );
    let parent = config_path
        .parent()
        .context("bootstrap config parent missing")?;
    let parent_meta = std::fs::symlink_metadata(parent)?;
    ensure!(
        parent_meta.is_dir()
            && parent_meta.uid() == rustix::process::geteuid().as_raw()
            && parent_meta.mode() & 0o077 == 0,
        "bootstrap directory must be private"
    );
    let mut file = File::from(unix::open(
        config_path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let meta = file.metadata()?;
    ensure!(
        meta.is_file()
            && meta.uid() == rustix::process::geteuid().as_raw()
            && meta.nlink() == 1
            && meta.mode() & 0o077 == 0,
        "bootstrap config must be private"
    );
    let mut bytes = Vec::new();
    std::io::Read::by_ref(&mut file)
        .take(4097)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 4096, "bootstrap config exceeds limit");
    let config: Handoff = serde_json::from_slice(&bytes)?;
    std::fs::remove_file(config_path)?;
    // The provider cannot start until the one-use FD handoff is acknowledged.
    handoff(config)?;
    let prompt = File::open(&args[1]).context("open provider prompt")?;
    rustix::stdio::dup2_stdin(&prompt)?;
    Err(std::process::Command::new(&args[2])
        .args(&args[3..])
        .exec()
        .into())
}
fn run() -> Result<()> {
    let mut input = BufReader::new(io::stdin().lock());
    match std::env::args().nth(1).as_deref() {
        Some("handoff") => handoff(line(&mut input, 4096)?),
        Some("publisher") => {
            let config: Publisher = line(&mut input, 4096)?;
            let (root, mut stream) = accept(&config)?;
            println!("{}", json!({"event":"ready"}));
            io::stdout().flush()?;
            let operation: Operation = line(&mut input, FRAME)?;
            ensure!(
                process_start(config.sender_pid)? == config.sender_start,
                "handoff process exited or changed"
            );
            verify_groups(config.sender_pid)?;
            let result = copy(&root, operation)?;
            stream
                .write_all(b"A")
                .context("handoff peer disconnected")?;
            println!("{}", json!({"event":"result","result":result}));
            Ok(())
        }
        Some("rendezvous") => {
            let config: Publisher = line(&mut input, 4096)?;
            let (root, mut stream) = accept(&config)?;
            // This mode retains the descriptor but accepts no copy operation.
            stream.write_all(b"A")?;
            println!("{}", json!({"event":"ready"}));
            io::stdout().flush()?;
            let request: serde_json::Value = line(&mut input, 4096)?;
            ensure!(
                request == json!({"type":"close"}),
                "rendezvous accepts only close"
            );
            drop(root);
            Ok(())
        }
        Some("bootstrap") => bootstrap(&std::env::args_os().skip(2).collect::<Vec<_>>()),
        _ => bail!("internal helper requires a mode"),
    }
}
fn main() {
    // A disconnected or stalled controller cannot leave a publisher running
    // indefinitely. This is not a substitute for the coordinator's pause lease.
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(10));
        std::process::exit(1);
    });
    if let Err(error) = run() {
        eprintln!("copy helper: {error:#}");
        std::process::exit(1);
    }
}
