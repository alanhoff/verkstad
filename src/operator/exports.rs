//! Fenced, bounded snapshots for retained directory exports.
use super::{copy, tree};
use crate::{runtime::maintenance, store::Store};
use anyhow::{Context, Result, ensure};
use rustix::fs::{self as unix, Mode, OFlags, RenameFlags};
use std::{fs::File, path::Path};
use uuid::Uuid;

pub(crate) async fn snapshot(
    store: &Store,
    root: &Path,
    issue: Uuid,
    source: &str,
    idle: bool,
) -> Result<Vec<u8>> {
    ensure!(idle, "workspace inventory is not confirmed idle");
    let relative = copy::remote_path(source)?.to_owned();
    let expected = root.join(issue.to_string()).to_string_lossy().into_owned();
    let op = Uuid::new_v4();
    let now = chrono::Utc::now().timestamp_millis();
    store
        .transaction(move |tx| {
            let registered: String = tx.query_row(
                "SELECT workspace_path FROM issues WHERE id=?",
                [issue.to_string()],
                |r| r.get(0),
            )?;
            ensure!(
                registered == expected,
                "workspace path differs from registration"
            );
            maintenance::reserve(tx, issue, op, now)?;
            tx.execute(
                "INSERT INTO workspace_exports VALUES(?,?,?)",
                rusqlite::params![issue.to_string(), op.to_string(), now],
            )?;
            Ok(())
        })
        .await?;
    let result = (|| -> Result<Vec<u8>> {
        let root = copy::root(root, issue)?;
        let source = File::from(
            unix::openat2(
                &root,
                &relative,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
                copy::RESOLVE,
            )
            .context("open retained directory")?,
        );
        let bytes = tree::scan(&source)?;
        tree::validate(&bytes)?;
        let staged = maintenance::stage(&bytes[..], &store.evidence_root, 16 * 1024 * 1024)?;
        Ok(std::fs::read(staged.path())?)
    })();
    release(store, issue, op).await?;
    result
}

async fn release(store: &Store, issue: Uuid, op: Uuid) -> Result<()> {
    store
        .transaction(move |tx| {
            maintenance::release(tx, issue, op)?;
            ensure!(
                tx.execute(
                    "DELETE FROM workspace_exports WHERE issue_id=? AND operation_id=?",
                    rusqlite::params![issue.to_string(), op.to_string()]
                )? == 1,
                "export journal changed"
            );
            Ok(())
        })
        .await
}

/// A restarted supervisor has no remaining snapshot readers; the snapshot never writes the workspace.
pub(crate) async fn recover(store: &Store) -> Result<()> {
    store.transaction(|tx| {
        tx.execute("DELETE FROM workspace_reservations WHERE EXISTS (SELECT 1 FROM workspace_exports e WHERE e.issue_id=workspace_reservations.issue_id AND e.operation_id=workspace_reservations.operation_id)", [])?;
        tx.execute("DELETE FROM workspace_exports", [])?;
        Ok(())
    }).await
}

pub(crate) fn publish_local(bytes: &[u8], destination: &Path) -> Result<()> {
    let tree = tree::validate(bytes)?;
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let leaf = destination
        .file_name()
        .context("missing local destination name")?;
    let parent_fd = File::open(parent)?;
    let stage = tempfile::Builder::new()
        .prefix(".verkstad-export-")
        .tempdir_in(parent)?;
    let stage_fd = File::open(stage.path())?;
    tree::materialize(&stage_fd, &tree)?;
    ensure!(
        tree::scan(&stage_fd)? == bytes,
        "local staged tree differs from snapshot"
    );
    let temporary = stage.path().file_name().context("missing staging name")?;
    unix::renameat_with(
        &parent_fd,
        temporary,
        &parent_fd,
        leaf,
        RenameFlags::NOREPLACE,
    )
    .context("publish local directory (destination must not exist)")?;
    parent_fd.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[tokio::test]
    async fn snapshot_refuses_busy_uncertain_and_unsafe_sources_and_recovers_fence() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("workspaces");
        let db = temp.path().join("db.sqlite");
        let mut store = Store::open(&db, &root).await?;
        store.record_config("test", "{}").await?;
        let issue = Uuid::new_v4();
        let workspace = root.join(issue.to_string());
        fs::create_dir_all(workspace.join("artifacts/tree"))?;
        fs::write(workspace.join("artifacts/tree/file"), [0, 255])?;
        let path = workspace.to_string_lossy().to_string();
        store.transaction(move |tx| { tx.execute("INSERT INTO issues(id,identifier,url,workflow_id,owner_agent_id,config_revision,state,remote_snapshot_json,workspace_path,created_at_ms,updated_at_ms) VALUES(?,'fixture','url','wf','agent','test','waiting','{}',?,0,0)", rusqlite::params![issue.to_string(),path])?; Ok(()) }).await?;
        let source = "remote:/workspace/artifacts/tree";
        assert!(snapshot(&store, &root, issue, source, false).await.is_err());
        store
            .transaction(move |tx| {
                tx.execute("INSERT INTO active_issues VALUES(?,1)", [issue.to_string()])?;
                Ok(())
            })
            .await?;
        assert!(snapshot(&store, &root, issue, source, true).await.is_err());
        store
            .transaction(move |tx| {
                tx.execute(
                    "DELETE FROM active_issues WHERE issue_id=?",
                    [issue.to_string()],
                )?;
                Ok(())
            })
            .await?;
        store.transaction(move |tx| { tx.execute("INSERT INTO runtime_incidents(id,kind,detail,first_seen_ms,last_seen_ms) VALUES('test','inventory','test',1,1)", [])?; Ok(()) }).await?;
        assert!(snapshot(&store, &root, issue, source, true).await.is_err());
        store
            .transaction(|tx| {
                tx.execute("DELETE FROM runtime_incidents", [])?;
                Ok(())
            })
            .await?;
        symlink("file", workspace.join("artifacts/tree/link"))?;
        assert!(snapshot(&store, &root, issue, source, true).await.is_err());
        assert!(
            !store
                .call(move |db| maintenance::reserved(db, issue))
                .await?
        );
        fs::remove_file(workspace.join("artifacts/tree/link"))?;
        let bytes = snapshot(&store, &root, issue, source, true).await?;
        let target = temp.path().join("output");
        fs::create_dir(&target)?;
        fs::write(target.join("sentinel"), b"old")?;
        assert!(publish_local(&bytes, &target).is_err());
        assert_eq!(fs::read(target.join("sentinel"))?, b"old");
        assert!(publish_local(&bytes[..bytes.len() / 2], &temp.path().join("partial")).is_err());
        assert!(!temp.path().join("partial").exists());
        let op = Uuid::new_v4();
        store
            .transaction(move |tx| {
                maintenance::reserve(tx, issue, op, 1)?;
                tx.execute(
                    "INSERT INTO workspace_exports VALUES(?,?,1)",
                    rusqlite::params![issue.to_string(), op.to_string()],
                )?;
                Ok(())
            })
            .await?;
        store.close().await?;
        store = Store::open(&db, &root).await?;
        recover(&store).await?;
        assert!(
            !store
                .call(move |db| maintenance::reserved(db, issue))
                .await?
        );
        store.close().await?;
        Ok(())
    }
}
