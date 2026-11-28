use anyhow::{Context, Result, ensure};
use std::{
    fs::{self, DirBuilder, OpenOptions},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};
use uuid::Uuid;

pub(crate) fn relative(path: &Path) -> Result<()> {
    ensure!(
        path.components().all(|p| matches!(p, Component::Normal(_))),
        "expected a workspace-relative path"
    );
    Ok(())
}

pub(super) fn name(s: &str) -> Result<()> {
    ensure!(
        Path::new(s).components().count() == 1 && !s.is_empty(),
        "expected a single filename"
    );
    relative(Path::new(s))
}

/// The supervisor calls these operations before launch or after confirming exit.
/// No job may concurrently rename ancestors while the workspace is being inspected.
pub(crate) fn directory(base: &Path, rel: &Path, create: bool) -> Result<PathBuf> {
    relative(rel)?;
    let mut path = base.to_owned();
    ensure!(
        base.is_absolute() && base.canonicalize()? == base && base.is_dir(),
        "expected a canonical workspace directory"
    );
    for part in rel.components() {
        path.push(part.as_os_str());
        if create {
            match DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => (),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
                Err(e) => {
                    return Err(e).with_context(|| format!("create directory {}", path.display()));
                }
            }
        }
        ensure!(
            fs::symlink_metadata(&path)
                .with_context(|| format!("inspect {}", path.display()))?
                .is_dir(),
            "not a plain directory: {}",
            path.display()
        );
    }
    Ok(path)
}

pub(crate) fn make_directories_writable(root: &Path) -> Result<()> {
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let meta = path.symlink_metadata()?;
        if !meta.is_dir() {
            continue;
        }
        let mode = meta.permissions().mode();
        if mode & 0o700 != 0o700 {
            fs::set_permissions(&path, fs::Permissions::from_mode(mode | 0o700))?;
        }
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                pending.push(entry.path());
            }
        }
    }
    Ok(())
}

fn checked(base: &Path, rel: &Path, create_parent: bool) -> Result<PathBuf> {
    relative(rel)?;
    let parent = directory(
        base,
        rel.parent().context("expected a file path")?,
        create_parent,
    )?;
    Ok(parent.join(rel.file_name().context("missing filename")?))
}

pub(crate) fn open(base: &Path, rel: &Path) -> Result<fs::File> {
    let path = checked(base, rel, false)?;
    let meta =
        fs::symlink_metadata(&path).with_context(|| format!("inspect {}", path.display()))?;
    ensure!(
        meta.is_file() && meta.nlink() == 1,
        "expected a regular unlinked file at {}",
        path.display()
    );
    fs::File::open(&path).with_context(|| format!("open {}", path.display()))
}

pub(crate) fn read(base: &Path, rel: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    io::Read::read_to_end(&mut open(base, rel)?, &mut bytes)?;
    Ok(bytes)
}

pub(crate) fn write(base: &Path, rel: &Path, bytes: &[u8]) -> Result<PathBuf> {
    let dest = checked(base, rel, true)?;
    match fs::symlink_metadata(&dest) {
        Ok(meta) => ensure!(
            meta.is_file() && meta.nlink() == 1,
            "refusing linked or non-file destination {}",
            dest.display()
        ),
        Err(err) if err.kind() == io::ErrorKind::NotFound => (),
        Err(err) => return Err(err.into()),
    }
    let parent = dest.parent().context("missing parent")?;
    let temporary = parent.join(format!(".verkstad-write-{}", Uuid::new_v4()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)?;
    let mut publish = || -> io::Result<()> {
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, &dest)?;
        fs::File::open(parent)?.sync_all()
    };
    if let Err(err) = publish() {
        let _ = fs::remove_file(&temporary);
        return Err(err).with_context(|| format!("write {}", dest.display()));
    }
    Ok(dest)
}

pub(super) fn seed(base: &Path, rel: &Path, bytes: &[u8]) -> Result<()> {
    let path = checked(base, rel, true)?;
    match fs::symlink_metadata(&path) {
        Ok(meta) => ensure!(
            meta.is_file() && meta.nlink() == 1,
            "unexpected seeded file type at {}",
            path.display()
        ),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            write(base, rel, bytes)?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

/// Inspect directory entries without following repository or provider-created links.
pub(super) fn walk(
    base: &Path,
    rel: &Path,
    visit: &mut impl FnMut(&Path, &fs::FileType) -> Result<()>,
) -> Result<()> {
    let mut pending = vec![rel.to_owned()];
    while let Some(dir) = pending.pop() {
        let path = directory(base, &dir, false)?;
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            let file = dir.join(entry.file_name());
            visit(&file, &kind)?;
            if kind.is_dir() && entry.file_name() != ".git" {
                pending.push(file);
            }
        }
    }
    Ok(())
}

/// Replaying the same attempt may reuse its bytes; a changed input needs a new attempt.
pub(super) fn immutable(base: &Path, rel: &Path, bytes: &[u8]) -> Result<PathBuf> {
    let path = checked(base, rel, true)?;
    match fs::symlink_metadata(&path) {
        Ok(_) => {
            ensure!(
                read(base, rel)? == bytes,
                "immutable attempt file differs at {}",
                rel.display()
            );
            Ok(path)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => write(base, rel, bytes),
        Err(e) => Err(e.into()),
    }
}
