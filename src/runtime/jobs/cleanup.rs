use super::*;
use crate::runtime::engine::{Identity, Phase};

/// A monitored job may import a credential before the rest of its launch document is valid.
pub(super) async fn track(store: &Store, a: &Attempt, provider: Provider) -> Result<()> {
    let id = a.id.clone();
    store
        .transaction(move |tx| {
            tx.execute(
                "INSERT INTO job_cleanup(attempt_id,provider) VALUES(?,?)
            ON CONFLICT(attempt_id) DO NOTHING",
                params![id, provider.name()],
            )?;
            Ok(())
        })
        .await
}

/// Entry points run this at startup and following normal terminal transitions.
pub async fn recover_cleanup(coord: &Coordinator, cfg: &LoadedConfig) -> Result<()> {
    let rows=coord.store.call(|conn|{
        let mut stm=conn.prepare("SELECT a.id,a.issue_id,p.provider,a.docker_id,a.image_digest,a.labels_json,
            CASE WHEN a.codex_auth_directory IS NOT NULL THEN COALESCE(j.launch_json->>'profile_home',a.session_id) END
            FROM job_cleanup p JOIN attempts a ON a.id=p.attempt_id
            LEFT JOIN job_runs j ON j.attempt_id=a.id
            WHERE p.cleaned_at_ms IS NULL AND a.state IN ('failed','succeeded','cancelled') ORDER BY a.ended_at_ms,a.id")?;
        Ok(stm.query_map([],|r|Ok((
            r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,Option<String>>(3)?,
            r.get::<_,Option<String>>(4)?,r.get::<_,Option<String>>(5)?,r.get::<_,Option<String>>(6)?)))?.collect::<rusqlite::Result<Vec<_>>>()?)
    }).await?;
    for (id, issue, provider, recorded, image, labels, chatgpt_session) in rows {
        let identity = Identity {
            installation: coord.installation,
            issue: issue.parse()?,
            attempt: id.parse()?,
        };
        // Looking up both name and labels establishes absence after a crash following removal.
        if let Some(c) = coord.engine.inspect(&identity, None).await? {
            let expected: BTreeMap<String, String> =
                serde_json::from_str(labels.as_deref().context("unbound terminal producer")?)?;
            ensure!(
                recorded.as_ref() == Some(&c.id)
                    && image.as_ref() == Some(&c.image_id)
                    && expected.iter().all(|(k, v)| c.labels.get(k) == Some(v))
                    && matches!(c.phase, Phase::Exited { .. }),
                "terminal cleanup found a conflicting container for {id}"
            );
            coord.engine.remove_exited(&identity, &c.id).await?;
        }
        let ws = Workspace::open(&cfg.main.storage.workspace_root, identity.issue)?;
        let provider = Provider::from_name(&provider).context("unknown provider in cleanup")?;
        if let Some(context) = chatgpt_session {
            ws.forget_chatgpt_link(&context)?;
        }
        ws.forget_credential(provider, identity.attempt)?;
        coord.store.transaction(move|tx|{
            tx.execute("UPDATE job_cleanup SET cleaned_at_ms=COALESCE(cleaned_at_ms,?) WHERE attempt_id=?",
                params![chrono::Utc::now().timestamp_millis(),id])?;
            Ok(())
        }).await?;
    }
    Ok(())
}
