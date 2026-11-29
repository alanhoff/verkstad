//! Journalled publication of an idle issue's staged regular file.
use super::{
    copy::{RESOLVE, remote_path, root},
    tree,
};
use crate::{runtime::maintenance, store::Store};
use anyhow::{Context, Result, ensure};
use rustix::fs::{self as unix, Mode, OFlags, RenameFlags};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::Path,
};
use uuid::Uuid;

fn parent(root_path: &Path, issue: Uuid, destination: &str) -> Result<(File, std::ffi::OsString)> {
    let relative = remote_path(destination)?;
    let parent = relative.parent().context("missing destination parent")?;
    let name = relative
        .file_name()
        .context("missing destination name")?
        .to_owned();
    let root = root(root_path, issue)?;
    let fd = unix::openat2(
        &root,
        parent,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
        RESOLVE,
    )?;
    Ok((File::from(fd), name))
}
fn temp_name(operation: Uuid) -> String {
    format!(".verkstad-copy-{operation}")
}

#[derive(Clone, Copy)]
pub(crate) struct PublishOptions {
    pub operation: Uuid,
    pub overwrite: bool,
    pub recursive: bool,
}

/// Called only by the serialized supervisor after verified inventory shows no issue containers.
#[cfg(test)]
pub(crate) async fn publish(
    store: &Store,
    root_path: &Path,
    issue: Uuid,
    destination: &str,
    staged: tempfile::NamedTempFile,
    inventory_idle: bool,
    operation: Uuid,
) -> Result<Value> {
    publish_with_options(
        store,
        root_path,
        issue,
        destination,
        staged,
        inventory_idle,
        PublishOptions {
            operation,
            overwrite: false,
            recursive: false,
        },
    )
    .await
}

pub(crate) async fn publish_with_options(
    store: &Store,
    root_path: &Path,
    issue: Uuid,
    destination: &str,
    mut staged: tempfile::NamedTempFile,
    inventory_idle: bool,
    options: PublishOptions,
) -> Result<Value> {
    let PublishOptions {
        operation,
        overwrite,
        recursive,
    } = options;
    let now = chrono::Utc::now().timestamp_millis();
    ensure!(inventory_idle, "workspace inventory is not confirmed idle");
    ensure!(
        !(recursive && overwrite),
        "recursive overwrite is not supported"
    );
    let tree_data = if recursive {
        staged.as_file_mut().seek(SeekFrom::Start(0))?;
        let mut data = Vec::new();
        staged.as_file_mut().read_to_end(&mut data)?;
        let parsed = tree::validate(&data)?;
        Some((data, parsed))
    } else {
        None
    };
    remote_path(destination)?;
    let _ = parent(root_path, issue, destination)?;
    let root_owned = root_path.to_owned();
    let dest = destination.to_owned();
    let expected = root_owned
        .join(issue.to_string())
        .to_string_lossy()
        .into_owned();
    let dest_for_db = dest.clone();
    store.transaction(move |tx| {
        let registered: String = tx.query_row("SELECT workspace_path FROM issues WHERE id=?", [issue.to_string()], |r| r.get(0))?;
        ensure!(registered == expected, "workspace path differs from registration");
        maintenance::reserve(tx, issue, operation, now)?;
        tx.execute("INSERT INTO workspace_imports(operation_id,issue_id,destination,phase,created_at_ms,kind) VALUES(?,?,?,'preparing',?,?)", rusqlite::params![operation.to_string(),issue.to_string(),dest_for_db,now,if recursive {"tree"} else {"file"}])?;
        Ok(())
    }).await?;
    let result = async {
        let (dir, leaf) = parent(&root_owned, issue, &dest)?;
        let tmp = temp_name(operation);
        let (bytes,meta,data) = if let Some((archive,tree)) = &tree_data {
            unix::mkdirat(&dir,tmp.as_str(),Mode::RUSR|Mode::WUSR|Mode::XUSR)?;
            let stage=File::from(unix::openat2(&dir,tmp.as_str(),OFlags::RDONLY|OFlags::DIRECTORY|OFlags::CLOEXEC,Mode::empty(),RESOLVE)?);
            tree::materialize(&stage,tree)?;
            ensure!(tree::scan(&stage)? == *archive,"staged tree differs from archive");
            dir.sync_all()?;
            (archive.len() as u64,stage.metadata()?,archive.clone())
        } else {
            let mut output=File::from(unix::openat(&dir,tmp.as_str(),OFlags::WRONLY|OFlags::CREATE|OFlags::EXCL|OFlags::NOFOLLOW|OFlags::CLOEXEC,Mode::RUSR|Mode::WUSR)?);
            staged.as_file_mut().seek(SeekFrom::Start(0))?;
            let bytes=io::copy(staged.as_file_mut(),&mut output)?; output.sync_all()?; dir.sync_all()?;
            let meta=output.metadata()?; staged.as_file_mut().seek(SeekFrom::Start(0))?;
            let mut data=Vec::new(); staged.as_file_mut().read_to_end(&mut data)?; (bytes,meta,data)
        };
        let device = i64::try_from(meta.dev())?;
        let inode = i64::try_from(meta.ino())?;
        let digest = hex::encode(Sha256::digest(&data));
        let digest_db = digest.clone();
        store.transaction(move |tx| {
            let changed = tx.execute("UPDATE workspace_imports SET phase='prepared',device=?,inode=?,bytes=?,digest=? WHERE operation_id=? AND phase='preparing'", rusqlite::params![device,inode,i64::try_from(bytes)?,digest_db,operation.to_string()])?;
            ensure!(changed == 1, "import journal changed");
            Ok(())
        }).await?;
        if overwrite {
            match unix::statat(&dir, &leaf, unix::AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => ensure!(unix::FileType::from_raw_mode(stat.st_mode) == unix::FileType::RegularFile && stat.st_nlink == 1, "overwrite requires a regular file without links"),
                Err(rustix::io::Errno::NOENT) => (),
                Err(error) => return Err(error.into()),
            }
            unix::renameat(&dir, tmp.as_str(), &dir, &leaf).context("publish regular-file replacement")?;
        } else {
            unix::renameat_with(&dir, tmp.as_str(), &dir, &leaf, RenameFlags::NOREPLACE).context("publish destination (must not exist)")?;
        }
        dir.sync_all()?;
        finish(store, issue, operation, "committed").await?;
        Ok::<_, anyhow::Error>(json!({"operation_id":operation,"issue_id":issue,"destination":dest,"bytes":bytes,"sha256":digest}))
    }.await;
    if result.is_err() {
        // Recovery is conservative: an ambiguous state retains the reservation.
        let _ = recover_one(store, &root_owned, issue, operation).await;
    }
    result
}

async fn finish(store: &Store, issue: Uuid, operation: Uuid, phase: &'static str) -> Result<()> {
    store.transaction(move |tx| {
        let changed = tx.execute("UPDATE workspace_imports SET phase=? WHERE operation_id=? AND issue_id=? AND phase IN ('preparing','prepared')", rusqlite::params![phase,operation.to_string(),issue.to_string()])?;
        ensure!(changed == 1, "import journal state changed");
        maintenance::release(tx, issue, operation)
    }).await
}

/// Reconcile an interrupted publication while its reservation still prevents new writers.
pub(crate) async fn recover_one(
    store: &Store,
    root_path: &Path,
    issue: Uuid,
    operation: Uuid,
) -> Result<()> {
    let reserved = store.call(move |db| Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM workspace_reservations WHERE issue_id=? AND operation_id=?)", rusqlite::params![issue.to_string(),operation.to_string()], |r| r.get::<_,bool>(0))?)).await?;
    ensure!(reserved, "import reservation is missing");
    type ImportRecord = (
        String,
        String,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<String>,
        String,
    );
    let (destination, phase, device, inode, bytes, digest, kind): ImportRecord = store.call(move |db| Ok(db.query_row("SELECT destination,phase,device,inode,bytes,digest,kind FROM workspace_imports WHERE issue_id=? AND operation_id=?", rusqlite::params![issue.to_string(),operation.to_string()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?)))?)).await?;
    let (dir, leaf) = parent(root_path, issue, &destination)?;
    let temp = temp_name(operation);
    let stat = |name: &std::ffi::OsStr| -> Result<Option<unix::Stat>> {
        match unix::statat(&dir, name, unix::AtFlags::SYMLINK_NOFOLLOW) {
            Ok(s) => Ok(Some(s)),
            Err(rustix::io::Errno::NOENT) => Ok(None),
            Err(e) => Err(e.into()),
        }
    };
    let tmp = stat(std::ffi::OsStr::new(&temp))?;
    if phase == "preparing" {
        ensure!(
            tmp.is_none(),
            "ambiguous unfinished import; reservation retained"
        );
        return finish(store, issue, operation, "aborted").await;
    }
    ensure!(phase == "prepared", "unexpected import recovery phase");
    let matches = |s: &unix::Stat| -> bool {
        Some(s.st_dev as i64) == device
            && Some(s.st_ino as i64) == inode
            && if kind == "tree" {
                unix::FileType::from_raw_mode(s.st_mode) == unix::FileType::Directory
            } else {
                s.st_nlink == 1
                    && unix::FileType::from_raw_mode(s.st_mode) == unix::FileType::RegularFile
            }
    };
    if kind == "tree" {
        let verify = |name: &std::ffi::OsStr| -> Result<()> {
            let fd = File::from(unix::openat2(
                &dir,
                name,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
                RESOLVE,
            )?);
            let data = tree::scan(&fd)?;
            ensure!(
                Some(i64::try_from(data.len())?) == bytes
                    && Some(hex::encode(Sha256::digest(&data))) == digest,
                "recovered tree differs; reservation retained"
            );
            Ok(())
        };
        if stat(&leaf)?.as_ref().is_some_and(matches) {
            verify(&leaf)?;
            dir.sync_all()?;
            return finish(store, issue, operation, "committed").await;
        }
        if tmp.as_ref().is_some_and(matches) {
            verify(std::ffi::OsStr::new(&temp))?;
            std::fs::remove_dir_all(format!("/proc/self/fd/{}/{}", dir.as_raw_fd(), temp))?;
            dir.sync_all()?;
            return finish(store, issue, operation, "aborted").await;
        }
        anyhow::bail!("ambiguous tree import outcome; reservation retained")
    }
    ensure!(kind == "file", "invalid import kind");
    if stat(&leaf)?.as_ref().is_some_and(matches) {
        let mut file = File::from(unix::openat2(
            &dir,
            &leaf,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::empty(),
            RESOLVE,
        )?);
        let meta = file.metadata()?;
        ensure!(
            Some(i64::try_from(meta.dev())?) == device
                && Some(i64::try_from(meta.ino())?) == inode
                && Some(i64::try_from(meta.len())?) == bytes,
            "recovered destination metadata differs; reservation retained"
        );
        let mut hash = Sha256::new();
        let mut buffer = [0u8; 8192];
        loop {
            let n = file.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            hash.update(&buffer[..n]);
        }
        ensure!(
            Some(hex::encode(hash.finalize())) == digest,
            "recovered destination digest differs; reservation retained"
        );
        dir.sync_all()?;
        return finish(store, issue, operation, "committed").await;
    }
    if tmp.as_ref().is_some_and(matches) {
        unix::unlinkat(&dir, temp.as_str(), unix::AtFlags::empty())?;
        dir.sync_all()?;
        return finish(store, issue, operation, "aborted").await;
    }
    anyhow::bail!("ambiguous import outcome; reservation retained")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink, path::PathBuf};

    async fn fixture() -> Result<(tempfile::TempDir, Store, PathBuf, Uuid)> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("workspaces");
        let db = tmp.path().join("db.sqlite");
        let store = Store::open(&db, &root).await?;
        store.record_config("fixture", "{}").await?;
        let issue = Uuid::new_v4();
        let workspace = root.join(issue.to_string());
        fs::create_dir_all(workspace.join("artifacts"))?;
        let path = workspace.to_string_lossy().to_string();
        store.transaction(move |tx| {
            tx.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?, 'fixture','url','wf','agent','fixture','waiting','{}',?,0,0)", rusqlite::params![issue.to_string(),path])?;
            Ok(())
        }).await?;
        Ok((tmp, store, root, issue))
    }

    fn staged(store: &Store, bytes: &[u8]) -> Result<tempfile::NamedTempFile> {
        maintenance::stage(bytes, &store.evidence_root, 1024)
    }

    #[tokio::test]
    async fn overwrite_replaces_regular_files_and_rejects_links_and_directories() -> Result<()> {
        let (tmp, store, root, issue) = fixture().await?;
        let artifacts = root.join(issue.to_string()).join("artifacts");
        fs::write(artifacts.join("file"), b"old")?;
        publish_with_options(
            &store,
            &root,
            issue,
            "remote:/workspace/artifacts/file",
            staged(&store, b"new\0bytes")?,
            true,
            PublishOptions {
                operation: Uuid::new_v4(),
                overwrite: true,
                recursive: false,
            },
        )
        .await?;
        assert_eq!(fs::read(artifacts.join("file"))?, b"new\0bytes");
        let outside = tmp.path().join("outside");
        fs::write(&outside, b"safe")?;
        symlink(&outside, artifacts.join("link"))?;
        fs::hard_link(&outside, artifacts.join("hard"))?;
        fs::create_dir(artifacts.join("directory"))?;
        for name in ["link", "hard", "directory"] {
            let destination = format!("remote:/workspace/artifacts/{name}");
            assert!(
                publish_with_options(
                    &store,
                    &root,
                    issue,
                    &destination,
                    staged(&store, b"attack")?,
                    true,
                    PublishOptions {
                        operation: Uuid::new_v4(),
                        overwrite: true,
                        recursive: false,
                    }
                )
                .await
                .is_err()
            );
            assert_eq!(fs::read(&outside)?, b"safe");
        }
        assert!(
            !store
                .call(move |db| maintenance::reserved(db, issue))
                .await?
        );
        store.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn publication_checks_inventory_reservation_and_preserves_existing_file() -> Result<()> {
        let (_tmp, store, root, issue) = fixture().await?;
        assert!(
            publish(
                &store,
                &root,
                issue,
                "remote:/workspace/artifacts/x",
                staged(&store, b"bad")?,
                false,
                Uuid::new_v4()
            )
            .await
            .is_err()
        );
        store
            .transaction(move |tx| {
                tx.execute(
                    "INSERT INTO active_issues(issue_id,admitted_at_ms) VALUES(?,0)",
                    [issue.to_string()],
                )?;
                Ok(())
            })
            .await?;
        assert!(
            publish(
                &store,
                &root,
                issue,
                "remote:/workspace/artifacts/x",
                staged(&store, b"busy")?,
                true,
                Uuid::new_v4()
            )
            .await
            .is_err()
        );
        store
            .transaction(move |tx| {
                tx.execute(
                    "DELETE FROM active_issues WHERE issue_id=?",
                    [issue.to_string()],
                )?;
                Ok(())
            })
            .await?;
        let bytes = b"\0binary\xff";
        let receipt = publish(
            &store,
            &root,
            issue,
            "remote:/workspace/artifacts/x",
            staged(&store, bytes)?,
            true,
            Uuid::new_v4(),
        )
        .await?;
        assert_eq!(receipt["bytes"], bytes.len());
        assert_eq!(
            fs::read(root.join(issue.to_string()).join("artifacts/x"))?,
            bytes
        );
        assert!(
            publish(
                &store,
                &root,
                issue,
                "remote:/workspace/artifacts/x",
                staged(&store, b"other")?,
                true,
                Uuid::new_v4()
            )
            .await
            .is_err()
        );
        assert_eq!(
            fs::read(root.join(issue.to_string()).join("artifacts/x"))?,
            bytes
        );
        assert!(
            !store
                .call(move |db| maintenance::reserved(db, issue))
                .await?
        );
        store.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn renamed_parent_is_resolved_fresh_and_link_rejected() -> Result<()> {
        let (tmp, store, root, issue) = fixture().await?;
        let artifacts = root.join(issue.to_string()).join("artifacts");
        fs::create_dir(artifacts.join("sub"))?;
        fs::rename(artifacts.join("sub"), tmp.path().join("moved"))?;
        symlink(tmp.path().join("moved"), artifacts.join("sub"))?;
        assert!(
            publish(
                &store,
                &root,
                issue,
                "remote:/workspace/artifacts/sub/x",
                staged(&store, b"bad")?,
                true,
                Uuid::new_v4()
            )
            .await
            .is_err()
        );
        assert!(!tmp.path().join("moved/x").exists());
        assert!(
            !store
                .call(move |db| maintenance::reserved(db, issue))
                .await?
        );
        store.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn recursive_import_rejects_existing_destination_and_invalid_archive() -> Result<()> {
        let (tmp, store, root, issue) = fixture().await?;
        let source = tmp.path().join("source");
        fs::create_dir_all(source.join("nested"))?;
        fs::write(source.join("nested/file"), b"new")?;
        let archive = tree::scan_source(&source)?;
        let destination = "remote:/workspace/artifacts/existing";
        let existing = root.join(issue.to_string()).join("artifacts/existing");
        fs::create_dir(&existing)?;
        fs::write(existing.join("sentinel"), b"old")?;
        for data in [
            archive.as_slice(),
            br#"{"version":1,"entries":[{"path":"../escape","kind":"file","data":""}]}"#,
        ] {
            let upload = maintenance::stage(data, &store.evidence_root, 16 * 1024 * 1024)?;
            assert!(
                publish_with_options(
                    &store,
                    &root,
                    issue,
                    destination,
                    upload,
                    true,
                    PublishOptions {
                        operation: Uuid::new_v4(),
                        overwrite: false,
                        recursive: true
                    }
                )
                .await
                .is_err()
            );
            assert_eq!(fs::read(existing.join("sentinel"))?, b"old");
            assert!(
                !store
                    .call(move |db| maintenance::reserved(db, issue))
                    .await?
            );
        }
        store.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn tree_recovery_before_and_after_publication() -> Result<()> {
        let (tmp, mut store, root, issue) = fixture().await?;
        for committed in [false, true] {
            let op = Uuid::new_v4();
            let dest = format!("remote:/workspace/artifacts/{op}");
            let (dir, leaf) = parent(&root, issue, &dest)?;
            let temp = temp_name(op);
            unix::mkdirat(&dir, temp.as_str(), Mode::RUSR | Mode::WUSR | Mode::XUSR)?;
            let stage = File::from(unix::openat2(
                &dir,
                temp.as_str(),
                OFlags::RDONLY | OFlags::DIRECTORY,
                Mode::empty(),
                RESOLVE,
            )?);
            fs::create_dir_all(format!("/proc/self/fd/{}/sub", stage.as_raw_fd()))?;
            fs::write(
                format!("/proc/self/fd/{}/sub/file", stage.as_raw_fd()),
                [0, 255, 1],
            )?;
            let data = tree::scan(&stage)?;
            let meta = stage.metadata()?;
            let dev = i64::try_from(meta.dev())?;
            let ino = i64::try_from(meta.ino())?;
            let bytes = i64::try_from(data.len())?;
            let digest = hex::encode(Sha256::digest(&data));
            store.transaction(move |tx| {
                maintenance::reserve(tx, issue, op, 1)?;
                tx.execute("INSERT INTO workspace_imports(operation_id,issue_id,destination,phase,device,inode,bytes,digest,created_at_ms,kind) VALUES(?,?,?,'prepared',?,?,?,?,1,'tree')", rusqlite::params![op.to_string(),issue.to_string(),dest,dev,ino,bytes,digest])?;
                Ok(())
            }).await?;
            if committed {
                unix::renameat_with(&dir, temp.as_str(), &dir, &leaf, RenameFlags::NOREPLACE)?;
            }
            store.close().await?;
            store = Store::open(&tmp.path().join("db.sqlite"), &root).await?;
            recover_one(&store, &root, issue, op).await?;
            let phase: String = store
                .call(move |db| {
                    Ok(db.query_row(
                        "SELECT phase FROM workspace_imports WHERE operation_id=?",
                        [op.to_string()],
                        |r| r.get(0),
                    )?)
                })
                .await?;
            assert_eq!(phase, if committed { "committed" } else { "aborted" });
            assert_eq!(
                root.join(issue.to_string())
                    .join("artifacts")
                    .join(op.to_string())
                    .exists(),
                committed
            );
        }
        store.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn recovery_distinguishes_prepared_and_published_inode() -> Result<()> {
        let (tmp, mut store, root, issue) = fixture().await?;
        for committed in [false, true] {
            let op = Uuid::new_v4();
            let dest = format!("remote:/workspace/artifacts/{}", op);
            let (dir, leaf) = parent(&root, issue, &dest)?;
            let temp = temp_name(op);
            let fd = File::from(unix::openat(
                &dir,
                temp.as_str(),
                OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY,
                Mode::RUSR | Mode::WUSR,
            )?);
            let metadata = fd.metadata()?;
            let dev = i64::try_from(metadata.dev())?;
            let ino = i64::try_from(metadata.ino())?;
            let saved_dest = dest.clone();
            store.transaction(move |tx| {
                maintenance::reserve(tx, issue, op, 1)?;
                tx.execute("INSERT INTO workspace_imports(operation_id,issue_id,destination,phase,device,inode,bytes,digest,created_at_ms) VALUES(?,?,?,'prepared',?,?,0,'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',1)", rusqlite::params![op.to_string(),issue.to_string(),saved_dest,dev,ino])?;
                Ok(())
            }).await?;
            if committed {
                unix::renameat_with(&dir, temp.as_str(), &dir, &leaf, RenameFlags::NOREPLACE)?;
            }
            store.close().await?;
            store = Store::open(&tmp.path().join("db.sqlite"), &root).await?;
            recover_one(&store, &root, issue, op).await?;
            assert!(
                !store
                    .call(move |db| maintenance::reserved(db, issue))
                    .await?
            );
            let state: String = store
                .call(move |db| {
                    Ok(db.query_row(
                        "SELECT phase FROM workspace_imports WHERE operation_id=?",
                        [op.to_string()],
                        |r| r.get(0),
                    )?)
                })
                .await?;
            assert_eq!(state, if committed { "committed" } else { "aborted" });
            assert_eq!(
                root.join(issue.to_string())
                    .join("artifacts")
                    .join(op.to_string())
                    .exists(),
                committed
            );
        }
        store.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn overwrite_recovery_distinguishes_before_and_after_atomic_rename() -> Result<()> {
        let (tmp, mut store, root, issue) = fixture().await?;
        for committed in [false, true] {
            let op = Uuid::new_v4();
            let destination = format!("remote:/workspace/artifacts/{op}");
            let (dir, leaf) = parent(&root, issue, &destination)?;
            fs::write(
                root.join(issue.to_string())
                    .join("artifacts")
                    .join(op.to_string()),
                b"old",
            )?;
            let name = temp_name(op);
            let file = File::from(unix::openat(
                &dir,
                name.as_str(),
                OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY,
                Mode::RUSR | Mode::WUSR,
            )?);
            let meta = file.metadata()?;
            let dev = i64::try_from(meta.dev())?;
            let ino = i64::try_from(meta.ino())?;
            let saved = destination.clone();
            store.transaction(move |tx| { maintenance::reserve(tx,issue,op,1)?; tx.execute("INSERT INTO workspace_imports(operation_id,issue_id,destination,phase,device,inode,bytes,digest,created_at_ms) VALUES(?,?,?,'prepared',?,?,0,'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',1)",rusqlite::params![op.to_string(),issue.to_string(),saved,dev,ino])?; Ok(()) }).await?;
            if committed {
                unix::renameat(&dir, name.as_str(), &dir, &leaf)?;
            }
            store.close().await?;
            store = Store::open(&tmp.path().join("db.sqlite"), &root).await?;
            recover_one(&store, &root, issue, op).await?;
            let data = fs::read(
                root.join(issue.to_string())
                    .join("artifacts")
                    .join(op.to_string()),
            )?;
            assert_eq!(
                data,
                if committed {
                    b"".as_slice()
                } else {
                    b"old".as_slice()
                }
            );
            let phase: String = store
                .call(move |db| {
                    Ok(db.query_row(
                        "SELECT phase FROM workspace_imports WHERE operation_id=?",
                        [op.to_string()],
                        |r| r.get(0),
                    )?)
                })
                .await?;
            assert_eq!(phase, if committed { "committed" } else { "aborted" });
        }
        store.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn uncertain_preparation_remains_fenced() -> Result<()> {
        let (_tmp, store, root, issue) = fixture().await?;
        let op = Uuid::new_v4();
        let destination = "remote:/workspace/artifacts/uncertain";
        let (dir, _) = parent(&root, issue, destination)?;
        let name = temp_name(op);
        let _file = unix::openat(
            &dir,
            name.as_str(),
            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY,
            Mode::RUSR | Mode::WUSR,
        )?;
        store.transaction(move |tx| {
            maintenance::reserve(tx, issue, op, 1)?;
            tx.execute("INSERT INTO workspace_imports(operation_id,issue_id,destination,phase,created_at_ms) VALUES(?,?,?,'preparing',1)", rusqlite::params![op.to_string(),issue.to_string(),destination])?;
            Ok(())
        }).await?;
        assert!(recover_one(&store, &root, issue, op).await.is_err());
        assert!(
            store
                .call(move |db| maintenance::reserved(db, issue))
                .await?
        );
        let receipt = crate::control::import_receipt(&store, op).await?;
        assert_eq!(receipt["phase"], "preparing");
        assert!(receipt["recovery"].as_str().unwrap().contains("cp-recover"));
        assert!(
            receipt["temporary_path"]
                .as_str()
                .unwrap()
                .ends_with(&temp_name(op))
        );
        // Explicit operator cleanup makes the formerly ambiguous state reconcilable.
        unix::unlinkat(&dir, name.as_str(), unix::AtFlags::empty())?;
        recover_one(&store, &root, issue, op).await?;
        assert!(
            !store
                .call(move |db| maintenance::reserved(db, issue))
                .await?
        );
        store.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn changed_published_bytes_remain_fenced_on_recovery() -> Result<()> {
        let (_tmp, store, root, issue) = fixture().await?;
        let operation = Uuid::new_v4();
        let destination = "remote:/workspace/artifacts/changed";
        let file_path = root.join(issue.to_string()).join("artifacts/changed");
        fs::write(&file_path, b"changed")?;
        let meta = fs::metadata(&file_path)?;
        let dev = i64::try_from(meta.dev())?;
        let ino = i64::try_from(meta.ino())?;
        store.transaction(move |tx| {
            maintenance::reserve(tx, issue, operation, 1)?;
            tx.execute("INSERT INTO workspace_imports(operation_id,issue_id,destination,phase,device,inode,bytes,digest,created_at_ms) VALUES(?,?,?,'prepared',?,?,0,'not-the-digest',1)", rusqlite::params![operation.to_string(),issue.to_string(),destination,dev,ino])?;
            Ok(())
        }).await?;
        assert!(recover_one(&store, &root, issue, operation).await.is_err());
        assert!(
            store
                .call(move |db| maintenance::reserved(db, issue))
                .await?
        );
        assert_eq!(fs::read(file_path)?, b"changed");
        store.close().await?;
        Ok(())
    }
}
