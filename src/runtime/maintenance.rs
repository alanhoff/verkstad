//! Durable per-issue writer fences for operator maintenance.
use anyhow::{Result, ensure};
use rusqlite::{Connection, Transaction, params};
use uuid::Uuid;

/// Stage an entire input outside job mounts before acquiring a publication fence.
/// Incomplete or oversized input is discarded when the temporary file is dropped.
pub fn stage(
    mut input: impl std::io::Read,
    private_dir: &std::path::Path,
    limit: u64,
) -> Result<tempfile::NamedTempFile> {
    use std::os::unix::fs::MetadataExt;
    let meta = private_dir.symlink_metadata()?;
    ensure!(
        meta.is_dir()
            && meta.mode() & 0o077 == 0
            && meta.uid() == rustix::process::geteuid().as_raw(),
        "staging directory must be private to the supervisor user"
    );
    let mut output = tempfile::NamedTempFile::new_in(private_dir)?;
    let written = std::io::copy(
        &mut std::io::Read::take(&mut input, limit.saturating_add(1)),
        &mut output,
    )?;
    ensure!(written <= limit, "transfer exceeds staging limit");
    output.as_file().sync_all()?;
    Ok(output)
}

/// Reserve an idle issue in the same transaction that checks database-owned writers.
/// The caller must separately verify Docker inventory before acquiring the fence.
pub fn reserve(tx: &Transaction<'_>, issue: Uuid, operation: Uuid, now: i64) -> Result<()> {
    let id = issue.to_string();
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM issues WHERE id=?)",
        [&id],
        |r| r.get(0),
    )?;
    ensure!(exists, "unknown issue {issue}");
    for (description, sql) in [
        (
            "active admission",
            "SELECT EXISTS(SELECT 1 FROM active_issues WHERE issue_id=?)",
        ),
        (
            "workspace claim",
            "SELECT EXISTS(SELECT 1 FROM workspace_claims WHERE issue_id=?)",
        ),
        (
            "unfinished turn",
            "SELECT EXISTS(SELECT 1 FROM attempts WHERE issue_id=? AND state NOT IN ('succeeded','failed','cancelled'))",
        ),
        (
            "pending job cleanup",
            "SELECT EXISTS(SELECT 1 FROM job_cleanup j JOIN attempts a ON a.id=j.attempt_id WHERE a.issue_id=? AND j.cleaned_at_ms IS NULL)",
        ),
        (
            "pending sandbox setup",
            "SELECT EXISTS(SELECT 1 FROM sandbox_steps WHERE issue_id=? AND cleaned=0)",
        ),
        (
            "pending workspace cleanup",
            "SELECT EXISTS(SELECT 1 FROM workspace_cleanups WHERE issue_id=? AND started_ms IS NOT NULL AND completed_ms IS NULL)",
        ),
        (
            "uncertain Docker inventory",
            "SELECT EXISTS(SELECT 1 FROM runtime_incidents WHERE kind='inventory' AND resolved_ms IS NULL AND ? IS NOT NULL)",
        ),
    ] {
        let busy: bool = tx.query_row(sql, [&id], |r| r.get(0))?;
        ensure!(!busy, "issue {issue} is not idle: {description}");
    }
    tx.execute(
        "INSERT INTO workspace_reservations(issue_id,operation_id,created_at_ms) VALUES(?,?,?)",
        params![id, operation.to_string(), now],
    )?;
    Ok(())
}

/// Release only the caller's operation, after its result has been made durable.
pub fn release(tx: &Transaction<'_>, issue: Uuid, operation: Uuid) -> Result<()> {
    let changed = tx.execute(
        "DELETE FROM workspace_reservations WHERE issue_id=? AND operation_id=?",
        params![issue.to_string(), operation.to_string()],
    )?;
    ensure!(changed == 1, "workspace reservation ownership changed");
    Ok(())
}

/// Test whether a persistent fence exists before recovering a writer.
pub fn reserved(db: &Connection, issue: Uuid) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM workspace_reservations WHERE issue_id=?)",
        [issue.to_string()],
        |r| r.get(0),
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_rejects_large_and_interrupted_inputs_without_leaving_files() -> Result<()> {
        use std::io::{self, Read};
        struct Interrupted;
        impl Read for Interrupted {
            fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("interrupted"))
            }
        }
        let dir = tempfile::tempdir()?;
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))?;
        assert!(stage(&b"oversized"[..], dir.path(), 3).is_err());
        assert!(stage(Interrupted, dir.path(), 32).is_err());
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
        let file = stage(&b"\0binary\xff"[..], dir.path(), 32)?;
        assert_eq!(std::fs::read(file.path())?, b"\0binary\xff");
        Ok(())
    }

    #[test]
    fn reservation_refuses_active_or_uncertain_and_survives_reopen() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("db");
        let issue = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let mut db = Connection::open(&path)?;
        db.execute_batch("CREATE TABLE issues(id TEXT); CREATE TABLE active_issues(issue_id TEXT); CREATE TABLE workspace_claims(issue_id TEXT); CREATE TABLE attempts(id TEXT, issue_id TEXT, state TEXT); CREATE TABLE job_cleanup(attempt_id TEXT,cleaned_at_ms INTEGER); CREATE TABLE sandbox_steps(issue_id TEXT,cleaned INTEGER); CREATE TABLE workspace_cleanups(issue_id TEXT,started_ms INTEGER,completed_ms INTEGER); CREATE TABLE runtime_incidents(kind TEXT,resolved_ms INTEGER); CREATE TABLE workspace_reservations(issue_id TEXT PRIMARY KEY,operation_id TEXT UNIQUE,created_at_ms INTEGER);")?;
        db.execute("INSERT INTO issues VALUES(?)", [issue.to_string()])?;
        db.execute("INSERT INTO active_issues VALUES(?)", [issue.to_string()])?;
        assert!(reserve(&db.transaction()?, issue, operation, 1).is_err());
        db.execute("DELETE FROM active_issues", [])?;
        db.execute("INSERT INTO runtime_incidents VALUES('inventory',NULL)", [])?;
        assert!(reserve(&db.transaction()?, issue, operation, 1).is_err());
        db.execute("DELETE FROM runtime_incidents", [])?;
        let tx = db.transaction()?;
        reserve(&tx, issue, operation, 1)?;
        tx.commit()?;
        drop(db);
        let mut db = Connection::open(path)?;
        assert!(reserved(&db, issue)?);
        assert!(reserve(&db.transaction()?, issue, Uuid::new_v4(), 2).is_err());
        assert!(release(&db.transaction()?, issue, Uuid::new_v4()).is_err());
        let tx = db.transaction()?;
        release(&tx, issue, operation)?;
        tx.commit()?;
        assert!(!reserved(&db, issue)?);
        Ok(())
    }
}
