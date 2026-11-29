//! Bounded regular-file/directory tree format for retained imports.
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rustix::fs::{self as unix, Mode, OFlags};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{Read, Write},
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::{Component, Path, PathBuf},
};

const LIMIT: u64 = 12 * 1024 * 1024;
const MAX_ENTRIES: usize = 4096;
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Entry {
    path: String,
    kind: String,
    data: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Tree {
    version: u8,
    entries: Vec<Entry>,
}

pub(crate) fn scan_source(path: &Path) -> Result<Vec<u8>> {
    let raw = std::path::absolute(path)?;
    ensure!(
        !raw.components().any(|c| matches!(c, Component::ParentDir)),
        "source path cannot contain .."
    );
    let absolute: PathBuf = raw.components().collect();
    ensure!(
        absolute.canonicalize()? == absolute,
        "source path contains a link or noncanonical component"
    );
    let root = File::from(unix::open(
        &absolute,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    scan(&root)
}
pub(super) fn scan(root: &File) -> Result<Vec<u8>> {
    let mut entries = Vec::new();
    let mut total = 0u64;
    walk(root, Path::new(""), &mut entries, &mut total)?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(serde_json::to_vec(&Tree {
        version: 1,
        entries,
    })?)
}
fn walk(root: &File, dir: &Path, entries: &mut Vec<Entry>, total: &mut u64) -> Result<()> {
    ensure!(
        dir.components().count() <= 64,
        "directory depth exceeds limit"
    );
    let current = if dir.as_os_str().is_empty() {
        root.try_clone()?
    } else {
        File::from(unix::openat2(
            root,
            dir,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
            super::copy::RESOLVE,
        )?)
    };
    let mut names = std::fs::read_dir(format!("/proc/self/fd/{}", current.as_raw_fd()))?
        .map(|entry| {
            entry?
                .file_name()
                .into_string()
                .map_err(|_| anyhow::anyhow!("non-UTF-8 filename"))
        })
        .collect::<Result<Vec<_>>>()?;
    names.sort();
    for name in names {
        ensure!(
            entries.len() < MAX_ENTRIES,
            "tree contains too many entries"
        );
        let relative = dir.join(&name);
        let file = File::from(
            unix::openat2(
                root,
                &relative,
                OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
                super::copy::RESOLVE,
            )
            .context("open tree entry without following links")?,
        );
        let meta = file.metadata()?;
        let path = relative.to_str().context("non-UTF-8 filename")?.to_owned();
        if meta.is_dir() {
            entries.push(Entry {
                path,
                kind: "directory".into(),
                data: String::new(),
            });
            walk(root, &relative, entries, total)?;
        } else if meta.is_file() && meta.nlink() == 1 {
            *total = total
                .checked_add(meta.len())
                .context("tree size overflow")?;
            ensure!(*total <= LIMIT, "tree exceeds size limit");
            let mut data = Vec::new();
            file.take(LIMIT + 1).read_to_end(&mut data)?;
            ensure!(
                data.len() as u64 == meta.len(),
                "tree file changed while reading"
            );
            entries.push(Entry {
                path,
                kind: "file".into(),
                data: STANDARD.encode(data),
            });
        } else {
            bail!("tree contains a link or unsupported entry");
        }
    }
    Ok(())
}
pub(super) fn validate(bytes: &[u8]) -> Result<Tree> {
    ensure!(
        bytes.len() <= 16 * 1024 * 1024,
        "tree archive exceeds limit"
    );
    let tree: Tree = serde_json::from_slice(bytes)?;
    ensure!(
        tree.version == 1 && tree.entries.len() <= MAX_ENTRIES,
        "invalid tree version or entry count"
    );
    let mut seen = BTreeSet::new();
    let mut dirs = BTreeSet::new();
    let mut total = 0u64;
    for e in &tree.entries {
        let path = Path::new(&e.path);
        let normalized: PathBuf = path.components().collect();
        ensure!(
            !e.path.is_empty()
                && !e.path.contains('\0')
                && normalized.to_str() == Some(e.path.as_str())
                && path.components().count() <= 64
                && path.components().all(|c| matches!(c, Component::Normal(_)))
                && path.to_str() == Some(e.path.as_str()),
            "invalid tree path"
        );
        ensure!(seen.insert(e.path.clone()), "duplicate tree path");
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            ensure!(
                dirs.contains(parent.to_str().context("invalid parent")?),
                "tree parent missing or unordered"
            );
        }
        match e.kind.as_str() {
            "directory" => {
                ensure!(e.data.is_empty(), "directory contains data");
                dirs.insert(e.path.clone());
            }
            "file" => {
                let data = STANDARD.decode(&e.data)?;
                total = total
                    .checked_add(data.len() as u64)
                    .context("tree size overflow")?;
                ensure!(total <= LIMIT, "tree exceeds size limit");
            }
            _ => bail!("unsupported tree entry"),
        }
    }
    // A canonical encoding makes the stored hash reproducible during recovery.
    ensure!(
        serde_json::to_vec(&tree)? == bytes,
        "tree archive is not canonical"
    );
    let mut sorted = tree
        .entries
        .iter()
        .map(|e| e.path.as_str())
        .collect::<Vec<_>>();
    let original = sorted.clone();
    sorted.sort();
    ensure!(sorted == original, "tree entries are not sorted");
    Ok(tree)
}
pub(super) fn materialize(root: &File, tree: &Tree) -> Result<()> {
    for e in &tree.entries {
        let path = PathBuf::from(&e.path);
        let parent = path.parent().context("tree parent missing")?;
        let dir = if parent.as_os_str().is_empty() {
            root.try_clone()?
        } else {
            File::from(unix::openat2(
                root,
                parent,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
                super::copy::RESOLVE,
            )?)
        };
        let leaf = path.file_name().context("tree name missing")?;
        if e.kind == "directory" {
            unix::mkdirat(&dir, leaf, Mode::RUSR | Mode::WUSR | Mode::XUSR)?;
        } else {
            let mut file = File::from(unix::openat(
                &dir,
                leaf,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?);
            file.write_all(&STANDARD.decode(&e.data)?)?;
            file.sync_all()?;
        }
        dir.sync_all()?;
    }
    root.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn rejects_invalid_archives_and_unsafe_source_entries() -> Result<()> {
        for path in ["../escape", "/absolute", "a//b", "a/./b", "a/../b", "a/"] {
            let bytes = serde_json::to_vec(&Tree {
                version: 1,
                entries: vec![Entry {
                    path: path.into(),
                    kind: "file".into(),
                    data: String::new(),
                }],
            })?;
            assert!(validate(&bytes).is_err(), "accepted {path}");
        }
        for kind in ["symlink", "fifo"] {
            let bytes = serde_json::to_vec(&Tree {
                version: 1,
                entries: vec![Entry {
                    path: "entry".into(),
                    kind: kind.into(),
                    data: String::new(),
                }],
            })?;
            assert!(validate(&bytes).is_err());
        }
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("file"), b"safe")?;
        symlink("file", dir.path().join("link"))?;
        assert!(scan_source(dir.path()).is_err());
        std::fs::remove_file(dir.path().join("link"))?;
        std::fs::hard_link(dir.path().join("file"), dir.path().join("hard"))?;
        assert!(scan_source(dir.path()).is_err());
        Ok(())
    }
}
