use super::{Container, Engine, bind, host_config, validate_image};
use crate::{
    config::{
        Config, Profile, ProfileAuth, Provider,
        chatgpt::{
            AUTH_ENV, CONTAINER_DIRECTORY, CREDENTIAL, ChatgptDirectory, FILE_STORAGE,
            profiles_root, validate_login,
        },
    },
    domain::sha256,
    runtime::workspace::files,
    store::Store,
};
use anyhow::{Context, Result, anyhow, ensure};
use bollard::{
    errors::Error,
    models::{ContainerCreateBody, HostConfigLogConfig},
    query_parameters::{
        AttachContainerOptionsBuilder, CreateContainerOptionsBuilder, RemoveContainerOptionsBuilder,
    },
};
use futures_util::{FutureExt, TryStreamExt};
use rustix::process::{getegid, geteuid};
use std::{
    collections::HashMap,
    fs::{self, DirBuilder},
    io::{Read, Write},
    os::unix::fs::DirBuilderExt,
    path::Path,
};
use tokio::signal::unix::{SignalKind, signal};
use uuid::Uuid;

const LOGIN_LABEL: &str = "verkstad.profile-login";

pub(crate) async fn profile_login(
    cfg: &crate::config::LoadedConfig,
    profile_id: &str,
) -> Result<()> {
    let profile = cfg
        .profiles
        .get(profile_id)
        .with_context(|| format!("unknown profile {profile_id}"))?;
    ensure!(
        profile.provider == Provider::Codex && matches!(profile.auth, ProfileAuth::Chatgpt {}),
        "profile {profile_id} must use the Codex provider with auth.kind: chatgpt"
    );
    ensure!(
        geteuid().as_raw() != 0 && getegid().as_raw() != 0,
        "run profile login as the supervisor's non-root user"
    );
    let storage = &cfg.main.storage;
    let store = Store::open(&storage.database, &storage.workspace_root)
        .await
        .context("profile login requires exclusive access; stop the supervisor first")?;
    let signed_in = login(&cfg.main, &store, profile_id, profile).await;
    let closed = store.close().await;
    signed_in.and(closed)
}

async fn login(cfg: &Config, store: &Store, profile_id: &str, profile: &Profile) -> Result<()> {
    let id = profile_id.to_owned();
    let unfinished: Option<String> = store
        .call(move |conn| {
            Ok(conn.query_row(
                "SELECT group_concat(id, ', ') FROM attempts
                 WHERE profile_id=? AND ended_at_ms IS NULL",
                [id],
                |row| row.get(0),
            )?)
        })
        .await?;
    if let Some(attempts) = unfinished {
        anyhow::bail!(
            "profile {profile_id} still has unfinished turns: {attempts}; let the supervisor reconcile them before signing in"
        );
    }

    let uid = geteuid().as_raw();
    let database = &cfg.storage.database;
    let root = profiles_root(database);
    let parent = root
        .parent()
        .context("credential storage requires a parent directory")?;
    let component = root
        .file_name()
        .context("credential storage requires a directory name")?;
    files::directory(parent, Path::new(component), true)?;
    ChatgptDirectory(root.clone()).open_directory(uid)?;

    let engine = Engine::connect(&cfg.runtime.docker_host).await?;
    let scope = sha256(database.as_os_str().as_encoded_bytes());
    for container in engine
        .list_labeled(vec![format!("{LOGIN_LABEL}={scope}")])
        .await?
    {
        engine.remove_login_container(&container, &scope).await?;
    }
    for entry in fs::read_dir(&root)? {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_prefix(".login-"))
            .is_some_and(|suffix| Uuid::parse_str(suffix).is_ok())
        {
            fs::remove_dir_all(entry.path()).context("remove stale profile login staging")?;
        }
    }

    let image = engine.provider_image(&profile.image).await?;
    ensure!(
        image.provider == Provider::Codex.name(),
        "profile login requires a Codex image"
    );
    validate_image(&image.id)?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let attempt = Uuid::new_v4();
    let staging = ChatgptDirectory(root.join(format!(".login-{attempt}")));
    DirBuilder::new().mode(0o700).create(&staging.0)?;
    let name = format!("verkstad-login-{attempt}");
    let signed_in = tokio::select! {
        biased;
        _ = interrupt.recv() => Err(anyhow!("profile login cancelled")),
        _ = terminate.recv() => Err(anyhow!("profile login cancelled")),
        result = engine.device_login(profile, &image.id, &staging.0, &name, &scope) => result,
    };
    // Look up by name even on failure: Docker may have created it before losing the reply.
    if let Some(container) = engine.lookup(&name).await? {
        engine.remove_login_container(&container, &scope).await?;
    }
    let credentials = signed_in.and_then(|()| {
        let mut bytes = Vec::new();
        staging.open_credential(uid)?.read_to_end(&mut bytes)?;
        let document = serde_json::from_slice(&bytes).context("invalid staged Codex auth.json")?;
        validate_login(&document)?;
        Ok(bytes)
    });
    let discarded = fs::remove_dir_all(&staging.0).context("discard profile login staging");
    let credentials = credentials?;
    discarded?;

    let login = ChatgptDirectory(files::directory(&root, Path::new(profile_id), true)?);
    login.open_directory(uid)?;
    ensure!(
        interrupt.recv().now_or_never().is_none() && terminate.recv().now_or_never().is_none(),
        "profile login cancelled"
    );
    files::write(&login.0, Path::new(CREDENTIAL), &credentials)?;
    Ok(())
}

impl Engine {
    async fn device_login(
        &self,
        profile: &Profile,
        image: &str,
        staging: &Path,
        name: &str,
        scope: &str,
    ) -> Result<()> {
        let mount = bind(staging, CONTAINER_DIRECTORY, false)?;
        let mut host = host_config(vec![mount], None, None);
        host.log_config = Some(HostConfigLogConfig {
            typ: Some("none".into()),
            ..Default::default()
        });
        let mut env = vec![format!("CODEX_HOME={CONTAINER_DIRECTORY}")];
        env.extend(AUTH_ENV.map(|key| format!("{key}=")));
        let body = ContainerCreateBody {
            image: Some(image.into()),
            entrypoint: Some(vec![profile.executable.clone()]),
            cmd: Some(
                ["-c", FILE_STORAGE, "login", "--device-auth"]
                    .map(str::to_owned)
                    .to_vec(),
            ),
            user: Some(format!("{}:{}", geteuid().as_raw(), getegid().as_raw())),
            working_dir: Some(CONTAINER_DIRECTORY.into()),
            env: Some(env),
            labels: Some(HashMap::from([(LOGIN_LABEL.into(), scope.into())])),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            tty: Some(false),
            host_config: Some(host),
            ..Default::default()
        };
        let options = CreateContainerOptionsBuilder::new().name(name).build();
        let container = self
            .docker
            .create_container(Some(options), body)
            .await
            .context("create profile login container")?;
        let options = AttachContainerOptionsBuilder::new()
            .stdout(true)
            .stderr(true)
            .stream(true)
            .build();
        let mut attached = self
            .docker
            .attach_container(&container.id, Some(options))
            .await
            .context("attach profile login container")?;
        self.docker
            .start_container(&container.id, None)
            .await
            .context("start profile login container")?;
        let mut terminal = std::io::stderr();
        while let Some(frame) = attached
            .output
            .try_next()
            .await
            .context("read device login output")?
        {
            terminal.write_all(frame.as_ref())?;
            terminal.flush()?;
        }
        let exit = self
            .docker
            .wait_container(&container.id, None)
            .try_next()
            .await
            .context("wait for Codex device login")?
            .context("Docker did not report the login exit")?;
        ensure!(
            exit.status_code == 0,
            "Codex device login exited with code {}",
            exit.status_code
        );
        Ok(())
    }

    async fn remove_login_container(&self, container: &Container, scope: &str) -> Result<()> {
        ensure!(
            container
                .labels
                .get(LOGIN_LABEL)
                .is_some_and(|value| value == scope),
            "refusing to remove an unrelated profile login container"
        );
        let options = RemoveContainerOptionsBuilder::new().force(true).build();
        match self
            .docker
            .remove_container(&container.id, Some(options))
            .await
        {
            Ok(())
            | Err(Error::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(()),
            Err(error) => Err(error).context("remove profile login container"),
        }
    }
}
