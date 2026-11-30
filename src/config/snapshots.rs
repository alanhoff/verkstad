//! Effective configuration and per-revision assets used by live and recovered jobs.
use super::*;
use crate::store::{Store, record_config_tx};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

fn remember(tx: &Transaction<'_>, cfg: &LoadedConfig) -> Result<()> {
    record_config_tx(tx, &cfg.hash, &cfg.snapshot.to_string())?;
    let digests: &Value = &cfg.snapshot["asset_sha256"];
    for (path, bytes) in &cfg.assets {
        let key = path.to_str().context("non-UTF8 configuration asset path")?;
        let digest = sha256(bytes);
        ensure!(
            digests[key] == digest,
            "asset {} differs from its revision",
            path.display()
        );
        tx.execute(
            "INSERT INTO config_assets(sha256,content) VALUES(?,?) ON CONFLICT DO NOTHING",
            params![digest, bytes],
        )?;
    }
    Ok(())
}

pub(crate) async fn save(store: &Store, cfg: &LoadedConfig) -> Result<()> {
    let cfg = cfg.clone();
    store.transaction(move |tx| remember(tx, &cfg)).await
}

fn read(db: &Connection, hash: &str) -> Result<LoadedConfig> {
    let raw: String = db.query_row(
        "SELECT sanitized_config_json FROM config_revisions WHERE id=?",
        [hash],
        |r| r.get(0),
    )?;
    let snapshot: Value = serde_json::from_str(&raw)?;
    ensure!(
        sha256(&serde_json::to_vec(&snapshot)?) == hash,
        "stored configuration checksum differs from {hash}"
    );
    let mut config = snapshot["config"].clone();
    let mut profiles = snapshot["profiles"].clone();
    if profiles.is_null() {
        // Startup and pinned issues still read revisions written before profile files.
        let fields = config
            .as_object_mut()
            .context("invalid stored configuration")?;
        fields.remove("workspace_templates");
        profiles = fields
            .insert("profiles".into(), json!([]))
            .context("stored configuration lacks profiles")?;
    }
    // The retired mode is only decoded after verifying the original revision hash.
    for profile in profiles
        .as_object_mut()
        .context("invalid stored profiles")?
        .values_mut()
    {
        if profile["auth"]["kind"] == "bridge" {
            profile["auth"]["kind"] = json!("chatgpt");
        }
    }
    let profiles = serde_json::from_value(profiles)?;
    let main = serde_json::from_value(config)?;
    let roles = serde_json::from_value(snapshot["roles"].clone())?;
    let workflows = serde_json::from_value(snapshot["workflows"].clone())?;
    let mcp_servers = serde_json::from_value(snapshot["mcp_servers"].clone())?;
    let mut assets = BTreeMap::new();
    for (path, id) in snapshot["asset_sha256"]
        .as_object()
        .context("stored configuration lacks asset manifest")?
    {
        let id = id.as_str().context("invalid stored asset digest")?;
        let content: Option<Vec<u8>> = db
            .query_row(
                "SELECT content FROM config_assets WHERE sha256=?",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        let bytes = content.with_context(|| format!("missing asset {id} for revision {hash}"))?;
        ensure!(
            sha256(&bytes) == id,
            "immutable asset {path} for revision {hash} is unavailable"
        );
        assets.insert(path.into(), bytes);
    }
    Ok(LoadedConfig {
        main,
        profiles,
        roles,
        workflows,
        mcp_servers,
        assets,
        snapshot,
        hash: hash.into(),
    })
}

pub(crate) async fn revision(store: &Store, hash: &str) -> Result<LoadedConfig> {
    let hash = hash.to_owned();
    store.call(move |db| read(db, &hash)).await
}

pub(crate) async fn active(store: &Store) -> Result<Option<LoadedConfig>> {
    store
        .call(|db| {
            let hash: Option<String> = db
                .query_row(
                    "SELECT revision FROM active_config WHERE singleton=1",
                    [],
                    |r| r.get(0),
                )
                .optional()?;
            hash.map(|h| read(db, &h)).transpose()
        })
        .await
}

fn compatible(
    tx: &Transaction<'_>,
    old: &LoadedConfig,
    new: &LoadedConfig,
    restarting: bool,
) -> Result<()> {
    if restarting {
        let live: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM workspace_claims)
                OR EXISTS(SELECT 1 FROM attempts WHERE state NOT IN ('failed','succeeded','cancelled'))
                OR EXISTS(SELECT 1 FROM job_cleanup WHERE cleaned_at_ms IS NULL)",
            [],
            |r| r.get(0),
        )?;
        // With nothing live, a restart may move storage, the Docker host and the gateway.
        if !live {
            let mut restarted = old.clone();
            restarted.main.storage = new.main.storage.clone();
            restarted
                .main
                .runtime
                .docker_host
                .clone_from(&new.main.runtime.docker_host);
            restarted.main.gateway.clone_from(&new.main.gateway);
            return restarted.check_reload(new);
        }
    }
    old.check_reload(new)
}

pub(crate) async fn install(
    store: &Store,
    cfg: &LoadedConfig,
    source: &Path,
    checked: &[String],
    restarting: bool,
    now: i64,
) -> Result<()> {
    let cfg = cfg.clone();
    let source = source.to_string_lossy().into_owned();
    let enabled = serde_json::to_string(&cfg.workflows.keys().collect::<Vec<_>>())?;
    let checked = serde_json::to_string(checked)?;
    store.transaction(move|tx|{
        let old:Option<String>=tx.query_row("SELECT revision FROM active_config WHERE singleton=1",[],|r|r.get(0)).optional()?;
        if let Some(id) = &old && id != &cfg.hash {
            let prior = read(tx, id)?;
            compatible(tx, &prior, &cfg, restarting)?;
            if prior.snapshot["workflows"] != cfg.snapshot["workflows"] {
                // Re-selecting a prior revision must not reuse its intake watermark.
                tx.execute("DELETE FROM poll_checkpoints WHERE stream='issues' AND scope=?", [&cfg.hash])?;
            }
            if prior.main.storage.workspace_root != cfg.main.storage.workspace_root {
                let root = cfg.main.storage.workspace_root.to_str().context("workspace_root must have a UTF-8 path")?;
                tx.execute("UPDATE issues SET workspace_path=rtrim(?1,'/') || '/' || id", [root])?;
            }
        }
        remember(tx,&cfg)?;
        tx.execute("DELETE FROM source_findings WHERE workflow_id NOT IN (SELECT value FROM json_each(?1))
            OR workflow_id IN (SELECT value FROM json_each(?2))", params![enabled,checked])?;
        tx.execute("INSERT INTO active_config(singleton,revision,source_path,installed_at_ms) VALUES(1,?,?,?)
            ON CONFLICT(singleton) DO UPDATE SET revision=excluded.revision,source_path=excluded.source_path,installed_at_ms=excluded.installed_at_ms",params![cfg.hash,source,now])?;
        tx.execute("INSERT INTO config_reload_history(previous_revision,candidate_revision,installed,detail,recorded_at_ms) VALUES(?,?,1,?,?)",
            params![old,cfg.hash,if restarting{"supervisor startup"}else{"configuration reloaded"},now])?;
        Ok(())
    }).await
}

pub(crate) async fn rejected(
    store: &Store,
    candidate: Option<String>,
    detail: String,
    now: i64,
) -> Result<()> {
    store.transaction(move|tx|{
        tx.execute("INSERT INTO config_reload_history(previous_revision,candidate_revision,installed,detail,recorded_at_ms)
                    VALUES((SELECT revision FROM active_config WHERE singleton=1),?,0,?,?)",params![candidate,detail,now])?;
        Ok(())
    }).await
}
