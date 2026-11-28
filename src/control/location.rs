use anyhow::{Context, Result, ensure};
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

fn key(config: &Path) -> Result<String> {
    let absolute = std::path::absolute(config)?;
    let parent = absolute
        .parent()
        .context("configuration has no directory")?
        .canonicalize()?;
    let path = parent.join(
        absolute
            .file_name()
            .context("configuration has no file name")?,
    );
    Ok(crate::domain::sha256(path.as_os_str().as_encoded_bytes()))
}

fn private(dir: &Path) -> Result<()> {
    if let Some(parent) = dir.parent() {
        fs::create_dir_all(parent)?;
    }
    match DirBuilder::new().mode(0o700).create(dir) {
        Ok(()) => (),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => (),
        Err(err) => return Err(err.into()),
    }
    let meta = dir.symlink_metadata()?;
    ensure!(
        meta.is_dir()
            && meta.uid() == fs::metadata("/proc/self")?.uid()
            && meta.mode() & 0o077 == 0,
        "{} must be a private owner-only directory",
        dir.display()
    );
    Ok(())
}

pub(super) fn socket(config: &Path) -> Result<PathBuf> {
    let uid = fs::metadata("/proc/self")?.uid();
    let dir = PathBuf::from(format!("/tmp/verkstad-{uid}"));
    private(&dir)?;
    Ok(dir.join(format!("{}.sock", &key(config)?[..40])))
}

pub(super) fn lock(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(path.with_extension("lock"))?;
    file.try_lock()
        .context("another supervisor is using this configuration's control socket")?;
    Ok(file)
}

fn locator(config: &Path) -> Result<PathBuf> {
    let base = std::env::var_os("XDG_STATE_HOME")
        .filter(|v| Path::new(v).is_absolute())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|p| PathBuf::from(p).join(".local/state")))
        .unwrap_or(
            std::path::absolute(config)?
                .parent()
                .context("configuration has no directory")?
                .join(".verkstad-state"),
        );
    let dir = base.join("verkstad").join("instances");
    private(&dir)?;
    Ok(dir.join(key(config)?))
}

pub(crate) fn remember(config: &Path, database: &Path) -> Result<()> {
    let path = locator(config)?;
    let mut temp = tempfile::NamedTempFile::new_in(path.parent().context("invalid locator path")?)?;
    serde_json::to_writer(&mut temp, database)?;
    temp.flush()?;
    temp.as_file().sync_all()?;
    temp.persist(&path)?;
    File::open(path.parent().context("locator missing directory")?)?.sync_all()?;
    Ok(())
}

pub(crate) fn last_database(config: &Path) -> Result<PathBuf> {
    let path = locator(config)?;
    let db: PathBuf = serde_json::from_slice(
        &fs::read(path).context("no previous installation for this configuration")?,
    )?;
    ensure!(db.is_absolute(), "stored installation path is invalid");
    Ok(db)
}
