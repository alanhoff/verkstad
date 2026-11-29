use super::*;
use crate::{
    observability::record_event,
    runtime::{coordinator::Coordinator, engine::ISSUE_LABEL, sandbox},
};
use rusqlite::Transaction;
use std::os::unix::fs::MetadataExt;

const TERMINAL: &str = "('done','cancelled')";

/// A new turn after a reopen changes the generation, so its caches are cleaned again.
const GENERATION: &str = "(SELECT COUNT(*) FROM attempts WHERE issue_id=i.id)";

fn eligibility(db: &Connection, id: Uuid) -> Result<(i64, PathBuf)> {
    let issue = id.to_string();
    let (state, generation, path, control): (String, i64, String, Option<String>) = db.query_row(
        &format!(
            "SELECT state,{GENERATION},workspace_path,control_intent FROM issues i WHERE id=?"
        ),
        [&issue],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    ensure!(
        matches!(state.as_str(), "done" | "cancelled") && control.is_none(),
        "issue {id} is {state} or has an outstanding operator control"
    );
    for (name, clause) in [
        ("active admission", "active_issues WHERE issue_id=?"),
        ("workspace claim", "workspace_claims WHERE issue_id=?"),
        (
            "unfinished job",
            "attempts WHERE issue_id=? AND state NOT IN ('succeeded','failed','cancelled')",
        ),
        (
            "operator reservation",
            "workspace_reservations WHERE issue_id=?",
        ),
        (
            "pending job cleanup",
            "job_cleanup j JOIN attempts a ON a.id=j.attempt_id WHERE a.issue_id=? AND j.cleaned_at_ms IS NULL",
        ),
        (
            "pending sandbox setup",
            "sandbox_steps WHERE issue_id=? AND cleaned=0",
        ),
        (
            "unreconciled engine inventory",
            "runtime_incidents WHERE resolved_ms IS NULL AND kind='inventory' AND ? IS NOT NULL",
        ),
    ] {
        let exists: bool = db.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM {clause})"),
            [&issue],
            |r| r.get(0),
        )?;
        ensure!(!exists, "cleanup blocked for issue {id} by {name}");
    }
    Ok((generation, PathBuf::from(path)))
}

fn start(tx: &Transaction<'_>, id: Uuid, root: &Path, now: i64) -> Result<(i64, bool)> {
    let (generation, path) = eligibility(tx, id)?;
    ensure!(
        path == root.join(id.to_string()),
        "workspace path does not match issue registration"
    );
    tx.execute("INSERT INTO workspace_cleanups(issue_id,generation,started_ms) VALUES(?,?,?) ON CONFLICT DO NOTHING",params![id.to_string(),generation,now])?;
    let done: bool = tx.query_row(
        "SELECT completed_ms IS NOT NULL FROM workspace_cleanups WHERE issue_id=? AND generation=?",
        params![id.to_string(), generation],
        |r| r.get(0),
    )?;
    if !done {
        record_event(
            tx,
            &id.to_string(),
            &format!("cleanup-start:{generation}:{id}"),
            "workspace_cleanup_started",
            &json!({"generation":generation}),
            now,
        )?;
    }
    Ok((generation, done))
}

fn mount_points() -> Result<Vec<PathBuf>> {
    use std::os::unix::ffi::OsStringExt;
    let data = fs::read("/proc/self/mountinfo")?;
    let mut points = Vec::new();
    for line in data.split(|b| *b == b'\n').filter(|s| !s.is_empty()) {
        let raw = line
            .split(|b| *b == b' ')
            .nth(4)
            .context("malformed Linux mount inventory")?;
        let mut decoded = Vec::new();
        let mut bytes = raw.iter().copied();
        while let Some(byte) = bytes.next() {
            if byte != b'\\' {
                decoded.push(byte);
                continue;
            }
            let mut value = 0u16;
            for _ in 0..3 {
                let digit = bytes.next().context("invalid mount point escape")?;
                ensure!((b'0'..=b'7').contains(&digit), "invalid mount point escape");
                value = value * 8 + u16::from(digit - b'0');
            }
            decoded.push(value.try_into()?);
        }
        points.push(PathBuf::from(std::ffi::OsString::from_vec(decoded)));
    }
    Ok(points)
}

fn remove_directory(root: &Path, rel: &Path, mounts: &[PathBuf]) -> Result<()> {
    let Some(parent) = rel.parent() else {
        anyhow::bail!("invalid cleanup cache")
    };
    if !root.join(parent).try_exists()? {
        return Ok(());
    }
    let checked = files::directory(root, parent, false)?;
    let path = checked.join(rel.file_name().context("missing cache name")?);
    match path.symlink_metadata() {
        Ok(meta) => {
            ensure!(
                meta.is_dir() && meta.dev() == fs::metadata(&checked)?.dev(),
                "cleanup cache is linked or mounted: {}",
                rel.display()
            );
            ensure!(
                !mounts.iter().any(|mount| mount.starts_with(&path)),
                "refusing to delete a mounted cache or its ancestors"
            );
            if rel.ends_with("home") {
                files::make_directories_writable(&path)?;
            }
            fs::remove_dir_all(&path)?;
            fs::File::open(checked)?.sync_all()?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

/// The service runs this command on the same serialized lane that owns admissions and inventory.
pub async fn cleanup(
    coord: &Coordinator,
    cfg: &LoadedConfig,
    env: &Environment,
    id: Uuid,
    now: i64,
) -> Result<Value> {
    let containers = coord.engine.list_owned(coord.installation).await?;
    let id_str = id.to_string();
    ensure!(
        !containers
            .iter()
            .any(|c| c.labels.get(ISSUE_LABEL) == Some(&id_str)),
        "issue {id} still owns a Docker container"
    );
    let result = perform(coord, cfg, id, now).await;
    if let Err(error) = &result {
        let mut message = json!(format!("{error:#}"));
        env.redact_document(&mut message, cfg);
        let delay = i64::try_from(cfg.main.transport.backoff_max_seconds)?.saturating_mul(1000);
        coord.store.transaction(move|tx|{
            tx.execute(&format!("UPDATE workspace_cleanups SET last_error=?,retry_ms=? WHERE issue_id=? AND completed_ms IS NULL AND generation=(SELECT {GENERATION} FROM issues i WHERE id=?)"),
            params![message.as_str(),now.saturating_add(delay),id.to_string(),id.to_string()])?;
            Ok(())
        }).await?;
    }
    result
}

async fn perform(coord: &Coordinator, cfg: &LoadedConfig, id: Uuid, now: i64) -> Result<Value> {
    let store = &coord.store;
    let root = cfg.main.storage.workspace_root.clone();
    let path = root.clone();
    let (generation, done) = store
        .transaction(move |tx| start(tx, id, &path, now))
        .await?;
    if !done {
        sandbox::cleanup_issue(coord, id).await?;
        let issue = id.to_string();
        let attempts: Vec<String> = store
            .call(move |db| {
                Ok(db
                    .prepare("SELECT id FROM attempts WHERE issue_id=? ORDER BY id")?
                    .query_map([issue], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?)
            })
            .await?;
        let public = PathBuf::from(id.to_string());
        let private = Path::new(".verkstad-private").join(&public);
        let mounts = mount_points()?;
        for key in ["state", "jobs", "home", "sandbox"] {
            remove_directory(&root, &private.join(key), &mounts)?;
        }
        remove_directory(&root, &public.join("state"), &mounts)?;
        // The evidence root keeps each turn's retained output.
        for attempt in attempts {
            let attempt: Uuid = attempt.parse()?;
            remove_directory(
                &root,
                &public.join("jobs").join(attempt.to_string()),
                &mounts,
            )?;
        }
        store.transaction(move|tx|{
            ensure!(eligibility(tx,id)?.0==generation,"issue reopened during cleanup");
            tx.execute("UPDATE workspace_cleanups SET completed_ms=?,last_error=NULL,retry_ms=NULL WHERE issue_id=? AND generation=?",params![now,id.to_string(),generation])?;
            record_event(tx,&id.to_string(),&format!("cleanup-end:{generation}:{id}"),"workspace_cleanup_completed",&json!({"generation":generation,"retained":["repos","artifacts","scratchpad","session archives","retained turn output"]}),now)?;
            Ok(())
        }).await?;
    }
    Ok(
        json!({"issue_id":id,"generation":generation,"state":"cleaned","previously_completed":done,
        "workspace":root.join(id.to_string()),"evidence_root":store.evidence_root}),
    )
}

/// Resume a confirmed intent. Opted-in installations also reclaim eligible terminal caches.
pub async fn maintain(
    coord: &Coordinator,
    cfg: &LoadedConfig,
    env: &Environment,
    now: i64,
) -> Result<()> {
    let automatic = !cfg.main.storage.retain_workspaces;
    let ids=coord.store.call(move|db|{
        let mut query=db.prepare(&format!("SELECT i.id FROM issues i LEFT JOIN workspace_cleanups c ON i.id=c.issue_id AND c.generation={GENERATION} WHERE i.state IN {TERMINAL} AND c.completed_ms IS NULL AND (?1 OR c.started_ms IS NOT NULL) AND (c.retry_ms IS NULL OR c.retry_ms<=?2) ORDER BY i.id"))?;
        let ids=query.query_map(params![automatic,now],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let mut eligible=Vec::new();
        for id in ids {let uuid=id.parse()?;if eligibility(db,uuid).is_ok(){eligible.push(id)}}
        Ok(eligible)
    }).await?;
    for id in ids {
        if let Err(error) = cleanup(coord, cfg, env, id.parse()?, now).await {
            eprintln!(
                "{}",
                json!({"event":"workspace_cleanup_deferred","issue_id":id,"detail":env.redact(&format!("{error:#}"))})
            );
        }
    }
    Ok(())
}
