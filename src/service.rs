mod settings;
use crate::config::{Environment, LoadedConfig};
use crate::control::{Admin, Commands, Socket};
use crate::runtime::{coordinator::Coordinator, jobs};
use crate::scheduler::{admission, waits};
use crate::store::Store;
use anyhow::{Context, Result};
use chrono::Utc;
use serde_json::{Value, json};
use settings::Sources;
use std::{path::Path, time::Duration};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval},
};

pub async fn run(path: &Path, env: &Environment) -> Result<()> {
    let socket = Socket::bind(path)?;
    let (store, cfg, sources) = settings::startup(path, env).await?;
    let listener = tokio::net::TcpListener::bind(&cfg.main.gateway.listen)
        .await
        .with_context(|| format!("bind gateway.listen {}", cfg.main.gateway.listen))?;
    let gateway_cfg = cfg.clone();
    let (send, recv) = mpsc::channel(16);
    let result = tokio::select! {
        res=supervise(path,&store,cfg,env,sources,recv)=>res,
        res=serve_controls(&socket,&store,env,send)=>res,
        res=crate::observability::event_log(&store,env)=>res,
        res=crate::gateway::serve(listener,store.clone(),env.clone(),gateway_cfg,path.to_owned())=>res,
    };
    store.close().await?;
    result
}

type CommandReceiver = mpsc::Receiver<(Admin, oneshot::Sender<Result<Value, String>>)>;

async fn supervise(
    path: &Path,
    store: &Store,
    mut cfg: LoadedConfig,
    env: &Environment,
    mut sources: Sources,
    mut commands: CommandReceiver,
) -> Result<()> {
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut coord = None;
    crate::operator::exports::recover(store).await?;
    let mut ticker = interval(Duration::from_secs(cfg.main.runtime.scheduler_tick_seconds));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut reconnect = Instant::now();
    let mut copy_pause_recovery = interval(Duration::from_secs(1));
    copy_pause_recovery.set_missed_tick_behavior(MissedTickBehavior::Skip);
    crate::runtime::shell_recovery::reconcile_receipts(store, &cfg.main.storage.workspace_root)
        .await?;
    let mut shell_recovery = interval(Duration::from_secs(30));
    shell_recovery.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _=term.recv()=>break,
            _=interrupt.recv()=>break,
            Some((cmd,reply))=commands.recv()=>{
                let now=Utc::now().timestamp_millis();
                let result=match cmd{
                    Admin::Reload => match settings::reload(path,store,env,&mut cfg,&mut sources).await {
                        Ok(report) => {
                            ticker=interval(Duration::from_secs(cfg.main.runtime.scheduler_tick_seconds));
                            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
                            Ok(report)
                        }
                        Err(error)=>Err(env.redact(&format!("{error:#}"))),
                    },
                    Admin::Cleanup(issue)=>match &coord{
                        Some(c)=>crate::operator::cleanup(c,&cfg,env,issue,now).await.map_err(|e|env.redact(&format!("{e:#}"))),
                        None=>Err("Docker inventory is unavailable for cleanup".into()),
                    },
                    Admin::RecoverImport(operation) => match &coord {
                        Some(c) => async {
                            let id = operation.to_string();
                            let (issue, phase): (String,String) = store.call(move |db| Ok(db.query_row("SELECT issue_id,phase FROM workspace_imports WHERE operation_id=?", [id], |r| Ok((r.get(0)?,r.get(1)?)))?)).await?;
                            if matches!(phase.as_str(), "committed" | "aborted") { return crate::control::import_receipt(store, operation).await; }
                            let issue = issue.parse()?;
                            anyhow::ensure!(import_inventory_idle(c, issue, now).await?, "workspace inventory is not idle");
                            crate::operator::imports::recover_one(store, &cfg.main.storage.workspace_root, issue, operation).await?;
                            crate::control::import_receipt(store, operation).await
                        }.await.map_err(|e| env.redact(&format!("{e:#}"))),
                        None => Err("Docker inventory is unavailable; recovery refused".into()),
                    },
                    Admin::Import { issue, operation, destination, staged, overwrite, recursive } => match &coord {
                        Some(c) => async {
                            let idle = import_inventory_idle(c, issue, now).await?;
                            crate::operator::imports::publish_with_options(store, &cfg.main.storage.workspace_root, issue, &destination, staged, idle, crate::operator::imports::PublishOptions { operation, overwrite, recursive }).await
                        }.await.map_err(|e| env.redact(&format!("{e:#}"))),
                        None => Err("Docker inventory is unavailable; retained import refused".into()),
                    },
                    Admin::ExportTree { issue, source } => match &coord {
                        Some(c) => async {
                            use base64::{Engine as _, engine::general_purpose::STANDARD};
                            let idle = import_inventory_idle(c, issue, now).await?;
                            let bytes = crate::operator::exports::snapshot(store, &cfg.main.storage.workspace_root, issue, &source, idle).await?;
                            Ok::<_, anyhow::Error>(json!({"archive":STANDARD.encode(bytes)}))
                        }.await.map_err(|e| env.redact(&format!("{e:#}"))),
                        None => Err("Docker inventory is unavailable; retained export refused".into()),
                    },
                };
                let _=reply.send(result);
            }
            _=tokio::time::sleep_until(reconnect),if coord.is_none()=>{
                coord = connect(store,&cfg,env).await?;
                reconnect=Instant::now()+Duration::from_secs(cfg.main.transport.backoff_initial_seconds);
            }
            _=shell_recovery.tick()=>{
                if let Err(error) = crate::runtime::shell_recovery::reconcile_receipts(store, &cfg.main.storage.workspace_root).await {
                    eprintln!("{}", json!({"event":"shell_receipt_error", "error":env.redact(&format!("{error:#}"))}));
                }
                if let Some(c) = &coord
                    && let Err(error) = crate::runtime::shell_recovery::reconcile(&c.engine, &c.store, c.installation).await
                {
                    eprintln!("{}", json!({"event":"shell_recovery_error", "error":env.redact(&format!("{error:#}"))}));
                }
            }
            _=copy_pause_recovery.tick()=>{
                if let Some(c)=&coord
                    && let Err(error) = crate::runtime::copy_pause::recover(c, Utc::now().timestamp_millis(), false).await {
                    eprintln!("{}", json!({"event":"copy_pause_recovery_error", "error":env.redact(&format!("{error:#}"))}));
                }
            }
            _=ticker.tick()=>{
                let result = async {
                    settings::check_due(store,env,&mut sources).await?;
                    if let Some(c)=&coord {
                        step(c,&cfg,env,&sources).await?;
                    }
                    Ok::<_, anyhow::Error>(())
                }.await;
                if let Err(err)=result {
                    eprintln!("{}",json!({"event":"scheduler_error","error":env.redact(&format!("{err:#}"))}));
                }
            }
        }
    }
    if let Some(c) = coord {
        // An interrupted turn loses its declared step.
        for attempt in admission::list_live(store).await? {
            if let Err(error) = jobs::interrupt(
                &c,
                &cfg,
                &attempt,
                "supervisor shutdown",
                Utc::now().timestamp_millis(),
            )
            .await
            {
                eprintln!(
                    "{}",
                    json!({"event":"shutdown_pending","attempt":attempt.id,"error":env.redact(&format!("{error:#}"))})
                );
            }
        }
        collect(&c, &cfg, env).await?;
    }
    Ok(())
}

async fn connect(
    store: &Store,
    cfg: &LoadedConfig,
    env: &Environment,
) -> Result<Option<Coordinator>> {
    let Some(coord) = Coordinator::connect(store, cfg, env).await? else {
        return Ok(None);
    };
    crate::runtime::copy_pause::recover(&coord, Utc::now().timestamp_millis(), true).await?;
    jobs::recover_cleanup(&coord, cfg).await?;
    recover_imports(&coord, cfg, env).await?;
    crate::runtime::shell_recovery::reconcile(&coord.engine, &coord.store, coord.installation)
        .await?;
    eprintln!(
        "{}",
        json!({"event":"supervisor_started","installation":coord.installation,"config":cfg.hash})
    );
    Ok(Some(coord))
}

async fn import_inventory_idle(coord: &Coordinator, issue: uuid::Uuid, now: i64) -> Result<bool> {
    let inventory = coord.inventory(now).await?;
    let containers = coord.engine.list_owned(coord.installation).await?;
    Ok(inventory.safe_to_admit
        && !containers
            .iter()
            .any(|c| c.labels.get(crate::runtime::engine::ISSUE_LABEL) == Some(&issue.to_string())))
}

async fn recover_imports(coord: &Coordinator, cfg: &LoadedConfig, env: &Environment) -> Result<()> {
    let pending: Vec<(String, String)> = coord.store.call(|db| {
        let mut statement = db.prepare("SELECT issue_id,operation_id FROM workspace_imports WHERE phase IN ('preparing','prepared') ORDER BY created_at_ms,operation_id")?;
        Ok(statement.query_map([], |r| Ok((r.get(0)?,r.get(1)?)))?.collect::<rusqlite::Result<_>>()?)
    }).await?;
    for (issue, operation) in pending {
        let issue = issue.parse()?;
        let operation = operation.parse()?;
        let result = async {
            anyhow::ensure!(
                import_inventory_idle(coord, issue, Utc::now().timestamp_millis()).await?,
                "workspace inventory is not idle"
            );
            crate::operator::imports::recover_one(
                &coord.store,
                &cfg.main.storage.workspace_root,
                issue,
                operation,
            )
            .await
        }
        .await;
        if let Err(error) = result {
            eprintln!(
                "{}",
                json!({"event":"import_recovery_deferred","issue_id":issue,"operation_id":operation,"error":env.redact(&format!("{error:#}"))})
            );
        }
    }
    Ok(())
}

// Issue controls remain available while the scheduler awaits external observations or processes a reload.
async fn serve_controls(
    socket: &Socket,
    store: &Store,
    env: &Environment,
    admin: Commands,
) -> Result<()> {
    let mut clients = JoinSet::new();
    let live_slots = std::sync::Arc::new(tokio::sync::Semaphore::new(8));
    loop {
        tokio::select! {
            stream=socket.accept(),if clients.len()<64=>{
                let stream=stream?;
                let store=store.clone();let sender=admin.clone();let env=env.clone();let live_slots=live_slots.clone();
                clients.spawn(async move{Socket::serve(stream,&store,&sender,&env,&live_slots).await});
            },
            Some(result)=clients.join_next()=>{
                if let Err(e)=result?{
                    eprintln!("{}",json!({"event":"control_error","error":env.redact(&format!("{e:#}"))}));
                }
            }
        }
    }
}

async fn collect(coordinator: &Coordinator, cfg: &LoadedConfig, env: &Environment) -> Result<()> {
    let now = Utc::now().timestamp_millis();
    for (attempt, container) in coordinator.inventory(now).await?.finalizing {
        jobs::finish(coordinator, cfg, env, &attempt, &container, now).await?;
    }
    Ok(())
}

/// One scheduler pass: reconcile, finish, stop, observe, wake, then start turns.
async fn step(
    coordinator: &Coordinator,
    cfg: &LoadedConfig,
    env: &Environment,
    sources: &Sources,
) -> Result<()> {
    let now = Utc::now().timestamp_millis();
    jobs::recover_local_failures(coordinator, cfg, now).await?;
    let inventory = coordinator.inventory(now).await?;
    for (attempt, container) in inventory.finalizing {
        // A turn whose output cannot be collected stays finalizing without stalling other issues.
        if let Err(error) = jobs::finish(coordinator, cfg, env, &attempt, &container, now).await {
            eprintln!(
                "{}",
                json!({"event":"scheduler_error","attempt":attempt.id,"error":env.redact(&format!("{error:#}"))})
            );
        }
    }
    crate::operator::maintain(coordinator, cfg, env, now).await?;
    jobs::stop_due(coordinator, cfg, now).await?;
    futures_util::future::join_all(sources.iter().filter(|(_, source)| !source.held).map(
        |(workflow, source)| async move {
            if let Err(error) = source.source.poll(&coordinator.store, cfg, now).await {
                eprintln!(
                    "{}",
                    json!({"event":"source_observation_error","workflow":workflow,
                "error":env.redact(&format!("{error:#}"))})
                );
            }
        },
    ))
    .await;
    waits::tick(&coordinator.store, now).await?;
    if !inventory.safe_to_admit {
        return Ok(());
    }
    // Recover recorded turns before admitting new ones.
    for attempt in inventory
        .missing_intents
        .into_iter()
        .chain(inventory.created.into_iter().map(|(a, _)| a))
    {
        if sources
            .get(&attempt.workflow_id)
            .is_some_and(|source| !source.held)
        {
            jobs::launch(coordinator, cfg, env, &attempt, now).await?;
        } else {
            jobs::interrupt(
                coordinator,
                cfg,
                &attempt,
                "workflow disabled or source on hold",
                now,
            )
            .await?;
        }
    }
    for _ in 0..cfg.main.runtime.max_active_issues {
        let Some(attempt) = admission::admit_next(&coordinator.store, cfg, now).await? else {
            break;
        };
        jobs::launch(coordinator, cfg, env, &attempt, now).await?;
    }
    Ok(())
}
