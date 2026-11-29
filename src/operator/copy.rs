//! Handle-relative access to retained workspace trees.
use anyhow::{Context, Result, ensure};
use rustix::fs::{self as unix, Mode, OFlags, RenameFlags, ResolveFlags};
use serde_json::{Value, json};
use std::{
    fs::File,
    io,
    path::{Component, Path},
};
use uuid::Uuid;

pub(super) const RESOLVE: ResolveFlags = ResolveFlags::BENEATH
    .union(ResolveFlags::NO_SYMLINKS)
    .union(ResolveFlags::NO_XDEV);

pub(super) fn remote_path(remote: &str) -> Result<&Path> {
    let path = Path::new(
        remote
            .strip_prefix("remote:")
            .context("remote operand must start with remote:")?,
    );
    let path = path
        .strip_prefix("/workspace")
        .context("issue copies are limited to /workspace/artifacts and /workspace/repos")?;
    let mut parts = path.components();
    ensure!(
        matches!(parts.next(), Some(Component::Normal(p)) if p == "artifacts" || p == "repos"),
        "issue copies are limited to /workspace/artifacts and /workspace/repos"
    );
    ensure!(
        parts.clone().next().is_some() && parts.all(|p| matches!(p, Component::Normal(_))),
        "expected a file path within the retained tree"
    );
    Ok(path)
}

pub(super) fn root(root: &Path, issue: Uuid) -> Result<File> {
    let root = File::open(root).context("open workspace root")?;
    Ok(File::from(
        unix::openat2(
            &root,
            issue.to_string(),
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
            RESOLVE,
        )
        .context("open issue workspace")?,
    ))
}

fn read_file(base: &File, path: &Path) -> Result<File> {
    let fd = File::from(
        unix::openat2(
            base,
            path,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
            RESOLVE,
        )
        .context("open retained source")?,
    );
    let meta = fd.metadata()?;
    use std::os::unix::fs::MetadataExt;
    ensure!(
        meta.is_file() && meta.nlink() == 1,
        "source must be a regular file without hard links"
    );
    Ok(fd)
}

/// Copy a regular file from or into a retained tree; destination must be new.
#[cfg(test)]
fn retained(root_path: &Path, issue: Uuid, source: &str, destination: &str) -> Result<Value> {
    retained_with_options(root_path, issue, source, destination, false)
}
pub(crate) fn retained_with_options(
    root_path: &Path,
    issue: Uuid,
    source: &str,
    destination: &str,
    overwrite: bool,
) -> Result<Value> {
    let source_remote = source.starts_with("remote:");
    let dest_remote = destination.starts_with("remote:");
    ensure!(
        source_remote != dest_remote,
        "exactly one operand must start with remote:"
    );
    let root = root(root_path, issue)?;
    if source_remote {
        let mut input = read_file(&root, remote_path(source)?)?;
        let destination = Path::new(destination);
        let parent = destination
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let mut staged = tempfile::NamedTempFile::new_in(parent)?;
        let bytes = io::copy(&mut input, &mut staged)?;
        staged.as_file().sync_all()?;
        if overwrite {
            use std::os::unix::fs::MetadataExt;
            match std::fs::symlink_metadata(destination) {
                Ok(meta) => ensure!(
                    meta.is_file() && meta.nlink() == 1,
                    "overwrite requires a regular file without links"
                ),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error.into()),
            }
            staged
                .persist(destination)
                .map_err(|e| e.error)
                .context("publish local regular-file replacement")?;
        } else {
            staged
                .persist_noclobber(destination)
                .map_err(|e| e.error)
                .context("publish local destination (must not exist)")?;
        }
        File::open(parent)?.sync_all()?;
        Ok(json!({"source":source,"destination":destination,"bytes":bytes}))
    } else {
        use std::os::unix::fs::OpenOptionsExt;
        let mut input = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(
                rustix::fs::OFlags::NOFOLLOW.bits() as i32
                    | rustix::fs::OFlags::NONBLOCK.bits() as i32,
            )
            .open(source)
            .context("open local source")?;
        let meta = input.metadata()?;
        use std::os::unix::fs::MetadataExt;
        ensure!(
            meta.is_file() && meta.nlink() == 1,
            "source must be a regular file without hard links"
        );
        let path = remote_path(destination)?;
        let parent = path.parent().context("missing destination parent")?;
        let name = path.file_name().context("missing destination filename")?;
        let dir = File::from(
            unix::openat2(
                &root,
                parent,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
                RESOLVE,
            )
            .context("open destination directory")?,
        );
        let temporary = format!(".verkstad-copy-{}", Uuid::new_v4());
        let mut output = File::from(unix::openat(
            &dir,
            temporary.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::RUSR | Mode::WUSR,
        )?);
        let result = (|| -> Result<u64> {
            let bytes = io::copy(&mut input, &mut output)?;
            output.sync_all()?;
            unix::renameat_with(&dir, temporary.as_str(), &dir, name, RenameFlags::NOREPLACE)
                .context("publish retained destination (must not exist)")?;
            dir.sync_all()?;
            Ok(bytes)
        })();
        if result.is_err() {
            let _ = unix::unlinkat(&dir, temporary.as_str(), unix::AtFlags::empty());
        }
        Ok(json!({"source":source,"destination":destination,"bytes":result?}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[test]
    fn retained_export_overwrite_replaces_files_but_not_links_or_directories() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let issue = Uuid::new_v4();
        let workspace = temp.path().join(issue.to_string());
        fs::create_dir_all(workspace.join("artifacts"))?;
        fs::write(workspace.join("artifacts/source"), b"new\0data")?;
        let target = temp.path().join("target");
        fs::write(&target, b"old")?;
        retained_with_options(
            temp.path(),
            issue,
            "remote:/workspace/artifacts/source",
            target.to_str().unwrap(),
            true,
        )?;
        assert_eq!(fs::read(&target)?, b"new\0data");
        let outside = temp.path().join("outside");
        fs::write(&outside, b"safe")?;
        let link = temp.path().join("link");
        symlink(&outside, &link)?;
        let hard = temp.path().join("hard");
        fs::hard_link(&outside, &hard)?;
        let dir = temp.path().join("directory");
        fs::create_dir(&dir)?;
        for destination in [&link, &hard, &dir] {
            assert!(
                retained_with_options(
                    temp.path(),
                    issue,
                    "remote:/workspace/artifacts/source",
                    destination.to_str().unwrap(),
                    true
                )
                .is_err()
            );
            assert_eq!(fs::read(&outside)?, b"safe");
        }
        Ok(())
    }

    #[test]
    fn retained_roundtrip_and_rejected_paths_preserve_destination() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let issue = Uuid::new_v4();
        let workspace = temp.path().join(issue.to_string());
        fs::create_dir_all(workspace.join("artifacts"))?;
        fs::create_dir_all(workspace.join("repos"))?;
        let input = temp.path().join("input.bin");
        let output = temp.path().join("output.bin");
        let contents = [0, 1, 2, 255, 0, 7];
        fs::write(&input, contents)?;
        retained(
            temp.path(),
            issue,
            input.to_str().unwrap(),
            "remote:/workspace/artifacts/input.bin",
        )?;
        retained(
            temp.path(),
            issue,
            "remote:/workspace/artifacts/input.bin",
            output.to_str().unwrap(),
        )?;
        assert_eq!(fs::read(&output)?, contents);
        assert!(
            retained(
                temp.path(),
                issue,
                input.to_str().unwrap(),
                "remote:/workspace/artifacts/input.bin"
            )
            .is_err()
        );
        assert!(
            retained(
                temp.path(),
                issue,
                "remote:/workspace/artifacts/input.bin",
                output.to_str().unwrap()
            )
            .is_err()
        );
        assert_eq!(fs::read(&output)?, contents);
        assert!(
            retained(
                temp.path(),
                issue,
                "remote:/workspace/artifacts/../jobs/prompt.txt",
                output.to_str().unwrap()
            )
            .is_err()
        );
        assert!(
            retained(
                temp.path(),
                issue,
                "remote:/workspace/jobs/prompt.txt",
                output.to_str().unwrap()
            )
            .is_err()
        );
        symlink(temp.path(), workspace.join("artifacts/link"))?;
        assert!(
            retained(
                temp.path(),
                issue,
                "remote:/workspace/artifacts/link/input.bin",
                temp.path().join("bad").to_str().unwrap()
            )
            .is_err()
        );
        fs::hard_link(
            workspace.join("artifacts/input.bin"),
            workspace.join("artifacts/linked.bin"),
        )?;
        assert!(
            retained(
                temp.path(),
                issue,
                "remote:/workspace/artifacts/linked.bin",
                temp.path().join("bad").to_str().unwrap()
            )
            .is_err()
        );
        symlink(&input, temp.path().join("input-link"))?;
        assert!(
            retained(
                temp.path(),
                issue,
                temp.path().join("input-link").to_str().unwrap(),
                "remote:/workspace/artifacts/new.bin"
            )
            .is_err()
        );
        assert!(!workspace.join("artifacts/new.bin").exists());
        Ok(())
    }
}
