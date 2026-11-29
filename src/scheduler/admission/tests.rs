use super::*;
use crate::config::{SourceType, snapshots, write_defaults};

#[tokio::test]
async fn chatgpt_reserves_the_login_until_finalization_and_skips_queued_turns() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("verkstad.yaml");
    write_defaults(&path, SourceType::Csv, None, None)?;
    let mut cfg = LoadedConfig::load(&path)?;
    cfg.main.profiles.get_mut("codex").unwrap().auth = ProfileAuth::Chatgpt {};
    let storage = &cfg.main.storage;
    let login = ChatgptDirectory::for_profile(&storage.database, "codex");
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
                        title: "Test ChatGPT reservation".into(),
                        body: String::new(),
                        status: "open".into(),
                        labels: Vec::new(),
                        priority: Some(u8::try_from(i + 1)?),
                    };
                    ingest_tx(tx, &root, &workflow, &revision, ("csv", &id), &issue, 0)?
                        .context("insert ChatGPT reservation test issue")
                })
                .collect::<Result<Vec<_>>>()
        })
        .await?;

    let first = admit_next(&store, &cfg, 0).await?.unwrap();
    assert_eq!(first.issue_id, issues[0].to_string());
    assert_eq!(first.codex_auth.as_ref(), Some(&login));
    let unrelated = admit_next(&store, &cfg, 0).await?.unwrap();
    assert_eq!(unrelated.issue_id, issues[2].to_string());
    assert!(unrelated.codex_auth.is_none());
    store.close().await?;

    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    assert!(admit_next(&store, &cfg, 1).await?.is_none());
    confirm_exit(&store, &first.id, &json!({"never_started":true}), 1).await?;
    assert!(admit_next(&store, &cfg, 1).await?.is_none());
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
    let queued = admit_next(&store, &cfg, 1).await?.unwrap();
    assert_eq!(queued.issue_id, issues[1].to_string());
    assert_eq!(queued.codex_auth.as_ref(), Some(&login));
    store.close().await?;
    Ok(())
}

#[tokio::test]
async fn durable_maintenance_reservation_blocks_admission_until_released() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("verkstad.yaml");
    write_defaults(&path, SourceType::Csv, None, None)?;
    let cfg = LoadedConfig::load(&path)?;
    let storage = &cfg.main.storage;
    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    snapshots::save(&store, &cfg).await?;
    let workflow = cfg.workflows["csv-delivery"].clone();
    let root = storage.workspace_root.clone();
    let revision = cfg.hash.clone();
    let issue = store
        .transaction(move |tx| {
            let snapshot = IssueSnapshot {
                identifier: "copy-test".into(),
                url: "https://example.test/issue".into(),
                title: "copy".into(),
                body: String::new(),
                status: "open".into(),
                labels: Vec::new(),
                priority: Some(1),
            };
            ingest_tx(
                tx,
                &root,
                &workflow,
                &revision,
                ("csv", "copy-test"),
                &snapshot,
                0,
            )?
            .context("insert fixture")
        })
        .await?;
    let operation = Uuid::new_v4();
    store
        .transaction(move |tx| crate::runtime::maintenance::reserve(tx, issue, operation, 0))
        .await?;
    assert!(admit_next(&store, &cfg, 0).await?.is_none());
    store.close().await?;
    let store = Store::open(&storage.database, &storage.workspace_root).await?;
    assert!(admit_next(&store, &cfg, 1).await?.is_none());
    store
        .transaction(move |tx| crate::runtime::maintenance::release(tx, issue, operation))
        .await?;
    assert_eq!(
        admit_next(&store, &cfg, 1).await?.unwrap().issue_id,
        issue.to_string()
    );
    store.close().await?;
    Ok(())
}
