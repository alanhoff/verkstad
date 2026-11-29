use super::*;
use crate::config::{SourceType, snapshots, write_defaults};

#[tokio::test]
async fn bridge_reserves_the_login_until_finalization_and_skips_queued_turns() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("verkstad.yaml");
    write_defaults(&path, SourceType::Csv, None, None)?;
    let mut cfg = LoadedConfig::load(&path)?;
    cfg.main.profiles.get_mut("codex").unwrap().auth = ProfileAuth::Bridge {};
    let bridge = BridgeDirectory::for_home(temp.path())?;
    let storage = &cfg.main.storage;
    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    snapshots::save(&store, &cfg).await?;
    let workflow = cfg.workflows["csv-delivery"].clone();
    let root = storage.workspace_root.clone();
    let revision = cfg.hash.clone();
    let issues = store
        .transaction(move |tx| {
            ["delivery-agent", "review-agent", "code-agent"]
                .into_iter()
                .enumerate()
                .map(|(i, agent)| {
                    let mut workflow = workflow.clone();
                    workflow.orchestrator = agent.into();
                    let id = i.to_string();
                    let issue = IssueSnapshot {
                        identifier: id.clone(),
                        url: "https://example.test/issue".into(),
                        title: "Test bridge reservation".into(),
                        body: String::new(),
                        status: "open".into(),
                        labels: Vec::new(),
                        priority: Some(u8::try_from(i + 1)?),
                    };
                    ingest_tx(tx, &root, &workflow, &revision, ("csv", &id), &issue, 0)?
                        .context("insert bridge reservation test issue")
                })
                .collect::<Result<Vec<_>>>()
        })
        .await?;

    let first = admit_with_bridge(&store, &cfg, 0, || Ok(bridge.clone()))
        .await?
        .unwrap();
    assert_eq!(first.issue_id, issues[0].to_string());
    assert_eq!(first.codex_bridge.as_ref(), Some(&bridge));
    let unrelated = admit_with_bridge(&store, &cfg, 0, || Ok(bridge.clone()))
        .await?
        .unwrap();
    assert_eq!(unrelated.issue_id, issues[2].to_string());
    assert!(unrelated.codex_bridge.is_none());
    store.close().await?;

    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    assert!(
        admit_with_bridge(&store, &cfg, 1, || Ok(bridge.clone()))
            .await?
            .is_none()
    );
    confirm_exit(&store, &first.id, &json!({"never_started":true}), 1).await?;
    assert!(
        admit_with_bridge(&store, &cfg, 1, || Ok(bridge.clone()))
            .await?
            .is_none()
    );
    finalize(
        &store,
        &first.id,
        Ended {
            succeeded: false,
            summary: "test turn did not start".into(),
            backoff: (60, 60),
        },
        1,
    )
    .await?;
    let queued = admit_with_bridge(&store, &cfg, 1, || Ok(bridge.clone()))
        .await?
        .unwrap();
    assert_eq!(queued.issue_id, issues[1].to_string());
    assert_eq!(queued.codex_bridge.as_ref(), Some(&bridge));
    store.close().await?;
    Ok(())
}
