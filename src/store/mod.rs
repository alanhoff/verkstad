//! Serialized SQLite access for the supervisor and read-only operator commands.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior, params};
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};

const MIGRATIONS: &[&str] = &[
    include_str!("../../migrations/0001_initial.sql"),
    include_str!("../../migrations/0002_sandbox_steps.sql"),
    include_str!("../../migrations/0003_codex_bridge.sql"),
    include_str!("../../migrations/0004_codex_chatgpt.sql"),
    include_str!("../../migrations/0005_workspace_reservations.sql"),
    include_str!("../../migrations/0006_workspace_imports.sql"),
    include_str!("../../migrations/0007_shell_sessions.sql"),
    include_str!("../../migrations/0008_shell_arm_intent.sql"),
    include_str!("../../migrations/0009_shell_completion.sql"),
    include_str!("../../migrations/0010_shell_receipts.sql"),
    include_str!("../../migrations/0011_import_kind.sql"),
    include_str!("../../migrations/0012_workspace_exports.sql"),
    include_str!("../../migrations/0013_copy_pauses.sql"),
];
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

type DatabaseTask = Box<dyn FnOnce(&mut Connection) + Send>;

enum Command {
    Call(DatabaseTask),
    Close(oneshot::Sender<Result<()>>),
}

#[derive(Clone)]
pub struct Store {
    sender: mpsc::Sender<Command>,
    pub evidence_root: PathBuf,
}

#[derive(Debug, Serialize)]
pub struct SQLiteDiagnostics {
    pub sqlite_version: String,
    pub journal_mode: String,
    pub synchronous: i64,
    pub foreign_keys: bool,
    pub busy_timeout_ms: i64,
    pub schema_version: i64,
}

impl Store {
    pub async fn open(database: &Path, workspace_root: &Path) -> Result<Self> {
        Self::start(database.to_owned(), Some(workspace_root.to_owned())).await
    }

    pub async fn read_only(database: &Path) -> Result<Self> {
        Self::start(database.to_owned(), None).await
    }

    async fn start(database: PathBuf, workspaces: Option<PathBuf>) -> Result<Self> {
        let (sender, mut queue) = mpsc::channel(64);
        let (started, initialized) = oneshot::channel();
        thread::Builder::new()
            .name("verkstad-sqlite".into())
            .spawn(move || {
                let (mut conn, locks, path) = match initialize(&database, workspaces.as_deref()) {
                    Ok(ready) => ready,
                    Err(error) => {
                        let _ = started.send(Err(error));
                        return;
                    }
                };
                if started.send(Ok(path)).is_err() {
                    return;
                }
                let close_reply = loop {
                    match queue.blocking_recv() {
                        Some(Command::Call(task)) => task(&mut conn),
                        Some(Command::Close(reply)) => break Some(reply),
                        None => break None,
                    }
                };
                let mut closed = conn.close().map_err(|(_, err)| anyhow!(err));
                if let Some((workspace, database)) = locks {
                    // A concurrent child can briefly inherit file descriptions between fork and exec.
                    // Unlock explicitly before acknowledging a clean shutdown to a new writer.
                    let unlocked = database
                        .unlock()
                        .and(workspace.unlock())
                        .context("release supervisor locks");
                    closed = closed.and(unlocked);
                }
                if let Some(reply) = close_reply {
                    let _ = reply.send(closed);
                }
            })?;
        let evidence_root = initialized
            .await
            .context("database actor stopped during startup")??;
        Ok(Self {
            sender,
            evidence_root,
        })
    }

    pub async fn call<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let (reply, answer) = oneshot::channel();
        let task = Command::Call(Box::new(move |conn| {
            let _ = reply.send(f(conn));
        }));
        self.sender
            .send(task)
            .await
            .map_err(|_| anyhow!("database actor is closed"))?;
        answer
            .await
            .context("database actor stopped before replying")?
    }

    pub async fn transaction<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let result = f(&tx)?;
            tx.commit()?;
            Ok(result)
        })
        .await
    }

    pub async fn record_config(
        &self,
        effective_hash: &str,
        sanitized_json: &str,
    ) -> Result<String> {
        let hash = effective_hash.to_owned();
        let json = sanitized_json.to_owned();
        self.transaction(move |tx| record_config_tx(tx, &hash, &json))
            .await
    }

    pub async fn diagnostics(&self) -> Result<SQLiteDiagnostics> {
        self.call(|conn| sqlite_diagnostics(conn)).await
    }

    /// Complete previously enqueued commands and release both locks after closing SQLite.
    pub async fn close(self) -> Result<()> {
        let (reply, answer) = oneshot::channel();
        self.sender
            .send(Command::Close(reply))
            .await
            .map_err(|_| anyhow!("database actor is closed"))?;
        answer
            .await
            .context("database actor stopped during shutdown")?
    }
}

pub(crate) fn record_config_tx(tx: &Transaction<'_>, hash: &str, json: &str) -> Result<String> {
    tx.execute(
        "INSERT INTO config_revisions(id,effective_hash,sanitized_config_json,created_at_ms)
                 VALUES (?1,?1,?2,CAST(unixepoch('subsec')*1000 AS INTEGER))
                 ON CONFLICT(effective_hash) DO NOTHING",
        params![hash, json],
    )?;
    let (id, existing): (String, String) = tx.query_row(
        "SELECT id,sanitized_config_json FROM config_revisions WHERE effective_hash=?1",
        [&hash],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    ensure!(
        existing == json,
        "configuration hash is already bound to a different snapshot"
    );
    Ok(id)
}

fn private_directory(path: &Path) -> Result<()> {
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(path)
        .with_context(|| format!("create directory {}", path.display()))
}

fn writer_paths(database: &Path, workspaces: &Path) -> Result<(File, File, PathBuf)> {
    let directory = database
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    private_directory(directory)?;
    private_directory(workspaces)?;
    let root = workspaces.canonicalize()?;
    let parent = directory.canonicalize()?;
    let file_name = database
        .file_name()
        .context("database path requires a filename")?;
    let unresolved = parent.join(file_name);
    let path = match unresolved.canonicalize() {
        Ok(existing) => existing,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => unresolved,
        Err(err) => return Err(err.into()),
    };
    // Only direct children of the root are mounted as issue directories.
    ensure!(
        !path.starts_with(&root) || path.parent() == Some(root.as_path()),
        "database {} would be inside a mounted workspace",
        path.display()
    );
    let root_lock = File::open(&root)?;
    root_lock.try_lock().with_context(|| {
        format!(
            "cannot acquire supervisor workspace lock at {}",
            root.display()
        )
    })?;
    // SQLite owns the POSIX locks on the database inode. Closing a second file
    // descriptor for that inode could drop its locks elsewhere in this process.
    let db_lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path.with_added_extension("lock"))
        .with_context(|| format!("open supervisor database lock for {}", path.display()))?;
    db_lock.try_lock().with_context(|| {
        format!(
            "cannot acquire supervisor database lock at {}",
            path.display()
        )
    })?;
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
    {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err).with_context(|| format!("create database {}", path.display())),
    }
    let metadata = fs::metadata(&path)?;
    ensure!(
        metadata.is_file() && metadata.nlink() == 1,
        "database must be a regular file with exactly one filesystem link to keep SQLite WAL paths unambiguous"
    );
    Ok((root_lock, db_lock, path))
}

type Initialized = (Connection, Option<(File, File)>, PathBuf);

fn initialize(database: &Path, workspaces: Option<&Path>) -> Result<Initialized> {
    let (locks, path, flags) = match workspaces {
        Some(root) => {
            let (workspace_lock, db_lock, path) = writer_paths(database, root)?;
            (
                Some((workspace_lock, db_lock)),
                path,
                OpenFlags::SQLITE_OPEN_READ_WRITE,
            )
        }
        None => (
            None,
            database
                .canonicalize()
                .with_context(|| format!("open existing database {}", database.display()))?,
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        ),
    };
    let mut conn = Connection::open_with_flags(&path, flags | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.pragma_update(None, "foreign_keys", true)?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    if locks.is_some() {
        let initialized: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='schema_migrations')",
            [], |row| row.get(0),
        )?;
        if !initialized {
            let existing: i64 = conn.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
                [],
                |row| row.get(0),
            )?;
            ensure!(
                existing == 0,
                "database already contains objects without a Verkstad migration history"
            );
        }
        let mode: String = conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
        ensure!(
            mode.eq_ignore_ascii_case("wal"),
            "SQLite refused WAL journal mode"
        );
        migrate(&mut conn)?;
    } else {
        ensure!(
            verify_migrations(&conn)? == MIGRATIONS.len(),
            "database migration required before read-only inspection"
        );
    }
    let diag = sqlite_diagnostics(&conn)?;
    ensure!(
        diag.journal_mode == "wal"
            && diag.foreign_keys
            && diag.synchronous == 2
            && diag.busy_timeout_ms == 5000,
        "unexpected SQLite durability settings: {diag:?}"
    );
    let evidence_root = path.with_added_extension("evidence");
    if locks.is_some() {
        private_directory(&evidence_root)?;
    }
    Ok((conn, locks, evidence_root))
}

fn sqlite_diagnostics(conn: &Connection) -> Result<SQLiteDiagnostics> {
    Ok(SQLiteDiagnostics {
        sqlite_version: conn.query_row("SELECT sqlite_version()", [], |row| row.get(0))?,
        journal_mode: conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?,
        synchronous: conn.pragma_query_value(None, "synchronous", |row| row.get(0))?,
        foreign_keys: conn.pragma_query_value(None, "foreign_keys", |row| row.get(0))?,
        busy_timeout_ms: conn.pragma_query_value(None, "busy_timeout", |row| row.get(0))?,
        schema_version: conn.query_row("SELECT count(*) FROM schema_migrations", [], |row| {
            row.get(0)
        })?,
    })
}

fn verify_migrations(conn: &Connection) -> Result<usize> {
    let mut statement =
        conn.prepare("SELECT version,checksum FROM schema_migrations ORDER BY version")?;
    let mut rows = statement.query([])?;
    let mut applied = 0;
    while let Some(row) = rows.next()? {
        let version: i64 = row.get(0)?;
        let stored: String = row.get(1)?;
        let Some(sql) = MIGRATIONS.get(applied) else {
            bail!("database has an unsupported newer migration {version}");
        };
        ensure!(
            version == i64::try_from(applied + 1)?
                && stored == crate::domain::sha256(sql.as_bytes()),
            "database migration {version} does not match the expected ordered migration history"
        );
        applied += 1;
    }
    Ok(applied)
}

fn migrate(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
        version INTEGER PRIMARY KEY, checksum TEXT NOT NULL, applied_at_ms INTEGER NOT NULL
    ) STRICT;",
    )?;
    let applied = verify_migrations(&tx)?;
    for (index, sql) in MIGRATIONS.iter().enumerate().skip(applied) {
        let version = i64::try_from(index + 1)?;
        if version == 4 {
            let blocked: Option<String> = tx.query_row(
                "SELECT group_concat(a.id, ', ') FROM attempts a
                 WHERE a.codex_bridge_directory IS NOT NULL
                   AND (a.ended_at_ms IS NULL OR EXISTS (
                       SELECT 1 FROM job_cleanup c
                       WHERE c.attempt_id=a.id AND c.cleaned_at_ms IS NULL
                   ))",
                [],
                |row| row.get(0),
            )?;
            if let Some(attempts) = blocked {
                bail!(
                    "cannot upgrade: bridge attempts or their cleanup are unfinished: {attempts}. \
                     Run the previous Verkstad release with the old auth configuration and workflows: [], \
                     let it reconcile and clean up those turns, then stop it before retrying"
                );
            }
        }
        tx.execute_batch(sql)
            .with_context(|| format!("apply migration {version}"))?;
        tx.execute(
            "INSERT INTO schema_migrations(version,checksum,applied_at_ms)
             VALUES (?1,?2,CAST(unixepoch('subsec')*1000 AS INTEGER))",
            params![version, crate::domain::sha256(sql.as_bytes())],
        )?;
    }
    tx.commit()?;
    Ok(())
}
