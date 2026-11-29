//! Authenticated post-drain evidence. Directory selection and secret storage
//! must be supplied by a trusted supervisor; same-UID hostile code is outside
//! the current job trust model. This module does not itself prove a drain.
use anyhow::{Context, Result, ensure};
use openssl::{hash::MessageDigest, pkey::PKey, sign::Signer};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};
use uuid::Uuid;

const MAX_RECEIPT: u64 = 4096;
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub session: Uuid,
    pub attempt: Uuid,
    pub container: String,
    pub generation: String,
    pub exec: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub identity: Identity,
    pub key: String,
    pub directory: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    version: u8,
    identity: Identity,
    outcome: String,
    mac: String,
}
fn mac(key: &[u8], message: &[u8]) -> Result<Vec<u8>> {
    let key = PKey::hmac(key)?;
    let mut signer = Signer::new(MessageDigest::sha256(), &key)?;
    signer.update(message)?;
    Ok(signer.sign_to_vec()?)
}
fn body(identity: &Identity) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&(1u8, identity, "drained"))?)
}
fn key(spec: &Spec) -> Result<Vec<u8>> {
    let raw = hex::decode(&spec.key).context("invalid receipt key")?;
    ensure!(raw.len() == 32, "invalid receipt key length");
    ensure!(
        spec.identity.container.len() <= 128
            && spec.identity.exec.len() <= 128
            && spec.identity.generation.len() <= 128,
        "receipt identity too large"
    );
    Ok(raw)
}
fn directory(spec: &Spec) -> Result<&Path> {
    let dir = Path::new(&spec.directory);
    ensure!(
        dir.is_absolute() && dir.canonicalize()? == dir,
        "receipt directory is not canonical"
    );
    Ok(dir)
}
/// Publish only after the caller has established ECHILD.
pub fn publish(spec: &Spec) -> Result<()> {
    let secret = key(spec)?;
    let dir = directory(spec)?;
    let receipt = Receipt {
        version: 1,
        identity: spec.identity.clone(),
        outcome: "drained".into(),
        mac: hex::encode(mac(&secret, &body(&spec.identity)?)?),
    };
    let data = serde_json::to_vec(&receipt)?;
    ensure!(data.len() <= MAX_RECEIPT as usize, "receipt too large");
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    tmp.write_all(&data)?;
    tmp.as_file().sync_all()?;
    match tmp.persist_noclobber(dir.join(format!("{}.json", spec.identity.session))) {
        Ok(_) => (),
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => return Ok(()),
        Err(error) => return Err(error.error.into()),
    }
    fs::File::open(dir)?.sync_all()?;
    Ok(())
}
/// Validate the expected journal identity and secret, never data-selected paths.
pub fn verify(spec: &Spec) -> Result<bool> {
    let secret = key(spec)?;
    let dir = directory(spec)?;
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(
            rustix::fs::OFlags::NOFOLLOW.bits() as i32 | rustix::fs::OFlags::NONBLOCK.bits() as i32,
        )
        .open(dir.join(format!("{}.json", spec.identity.session)))
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    verify_opened(file, spec, &secret)
}

/// Resolve a journal-selected relative path below a trusted directory handle.
pub(crate) fn verify_beneath(root: &fs::File, relative: &Path, spec: &Spec) -> Result<bool> {
    use rustix::fs::{self as unix, Mode, OFlags, ResolveFlags};
    let secret = key(spec)?;
    let fd = match unix::openat2(
        root,
        relative,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_XDEV,
    ) {
        Ok(fd) => fd,
        Err(rustix::io::Errno::NOENT) => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    verify_opened(fs::File::from(fd), spec, &secret)
}
fn verify_opened(file: fs::File, spec: &Spec, secret: &[u8]) -> Result<bool> {
    let meta = file.metadata()?;
    ensure!(
        meta.is_file() && meta.nlink() == 1 && meta.len() <= MAX_RECEIPT,
        "invalid receipt file"
    );
    let mut data = Vec::new();
    file.take(MAX_RECEIPT + 1).read_to_end(&mut data)?;
    ensure!(data.len() <= MAX_RECEIPT as usize, "receipt too large");
    let receipt: Receipt = serde_json::from_slice(&data)?;
    if receipt.version != 1 || receipt.outcome != "drained" || receipt.identity != spec.identity {
        return Ok(false);
    }
    let tag = match hex::decode(receipt.mac) {
        Ok(tag) => tag,
        Err(_) => return Ok(false),
    };
    let expected = mac(secret, &body(&spec.identity)?)?;
    Ok(tag.len() == expected.len() && openssl::memcmp::eq(&tag, &expected))
}
