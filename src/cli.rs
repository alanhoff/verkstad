use crate::config::{Environment, LoadedConfig, SourceType};
use crate::{config, integrations, store::Store};
use anyhow::{Context, Result, anyhow};
use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(
    name = "verkstad",
    version,
    about = "Coordinate local agent jobs for issues"
)]
pub struct Cli {
    /// Main YAML configuration (defaults to the Verkstad file in your XDG config directory).
    #[arg(long, global = true, value_name = "PATH")]
    config: Option<PathBuf>,
    /// Read environment references from this file (defaults to .env beside the main YAML).
    #[arg(long, global = true, value_name = "PATH")]
    env_file: Option<PathBuf>,
    /// Write machine-readable command output.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Generate an installation's configuration and templates.
    Init {
        /// Work source to configure.
        #[arg(long, value_enum)]
        source: SourceType,
    },
    /// Inspect configuration and role definitions.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Manage a configured provider profile.
    Profile {
        #[command(subcommand)]
        command: ProfileCommand,
    },
    /// Check sources, storage, images and provider CLIs.
    Doctor {
        /// Repair missing structure in the configured work sources.
        #[arg(long)]
        fix: bool,
        /// Restrict provider checks to one configured profile.
        #[arg(long)]
        profile: Option<String>,
    },
    /// Recover and supervise local jobs until a termination signal.
    Run,
    /// Pause an issue and stop its running turn.
    Pause { issue: String },
    /// Return a paused issue to the ready queue.
    Resume { issue: String },
    /// Cancel future work and stop the running turn.
    Cancel { issue: String },
    /// Display a turn's retained stdout, stderr and outcome.
    Logs {
        attempt: String,
        /// Show only the last N lines of each retained provider stream.
        #[arg(long)]
        tail: Option<usize>,
        /// Follow output until the turn ends.
        #[arg(long)]
        follow: bool,
    },
    /// Open a fresh interactive shell in a running turn.
    Shell { attempt: String },
    /// Check whether a shell session's cleanup has been confirmed.
    ShellReceipt { session: uuid::Uuid },
    /// Copy files to or from a turn or retained issue workspace.
    Cp {
        #[arg(long, conflicts_with = "turn", required_unless_present = "turn")]
        issue: Option<String>,
        #[arg(long, conflicts_with = "issue", required_unless_present = "issue")]
        turn: Option<String>,
        #[arg(short, long)]
        recursive: bool,
        #[arg(long)]
        overwrite: bool,
        source: String,
        destination: String,
    },
    /// Inspect a retained import's durable receipt.
    CpReceipt { operation: uuid::Uuid },
    /// Retry reconciliation of an interrupted retained import.
    CpRecover { operation: uuid::Uuid },
    /// List an issue's turns, newest first.
    Turns {
        issue: String,
        #[arg(long, value_parser = ["launch_intent", "created", "running", "stopping", "unknown", "finalizing", "succeeded", "failed", "cancelled"])]
        state: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: u32,
        #[arg(long)]
        before: Option<String>,
    },
    /// Reclaim a finished issue's caches.
    Cleanup {
        issue: String,
        #[arg(long, required = true)]
        confirm: bool,
    },
    /// Show issues, their running turns and installation health.
    Status {
        issue: Option<String>,
        #[arg(long, value_parser = ["ready", "running", "waiting", "paused", "done", "cancelled"])]
        state: Option<String>,
    },
}

#[derive(Subcommand)]
enum ConfigCommand {
    /// Validate YAML, role assets, filters and environment references.
    Validate,
    /// Install changed configuration in the running supervisor.
    Reload,
}

#[derive(Subcommand)]
enum ProfileCommand {
    /// Sign a Codex ChatGPT profile in using a device code.
    Login { profile: String },
}

fn default_config_path() -> Result<PathBuf> {
    let absolute_env_path = |name| {
        std::env::var_os(name)
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
    };
    let config_home = absolute_env_path("XDG_CONFIG_HOME")
        .or_else(|| absolute_env_path("HOME").map(|home| home.join(".config")))
        .context("set XDG_CONFIG_HOME or HOME to an absolute path or pass --config PATH")?;
    Ok(config_home.join("verkstad/verkstad.local.yaml"))
}

impl Cli {
    pub async fn execute(self) -> Result<()> {
        let config_path = self.config.clone().map_or_else(default_config_path, Ok)?;
        let env = match self.env_file.as_deref() {
            Some(path) => Environment::load(path),
            None => Environment::load_if_present(&config_path.with_file_name(".env")),
        }?;
        self.dispatch(&config_path, &env)
            .await
            .map_err(|error| anyhow!("{}", env.redact(&format!("{error:#}"))))
    }

    async fn dispatch(self, config_path: &Path, env: &Environment) -> Result<()> {
        if let Command::Init { source } = self.command {
            let team = integrations::discover_init_team(source, env).await?;
            config::write_defaults(
                config_path,
                source,
                team.as_ref(),
                env.get("GITHUB_REPOSITORY"),
            )?;
            let loaded = LoadedConfig::load(config_path)?;
            return self.output(
                &format!("Created {} with {} workflow(s) and {} agent(s)", config_path.display(), loaded.workflows.len(), loaded.roles.len()),
                json!({"config": config_path, "hash": loaded.hash, "agents": loaded.roles.keys().collect::<Vec<_>>(),
                    "workflows": loaded.workflows.keys().collect::<Vec<_>>(), "team": team.map(|t| t.key)}),
            );
        }
        if let Command::Run = self.command {
            return crate::service::run(config_path, env).await;
        }
        if let Command::Config {
            command: ConfigCommand::Reload,
        } = self.command
        {
            let report = crate::control::reload(config_path).await?;
            return self.output(
                &format!(
                    "Installed configuration {}",
                    report["revision"].as_str().unwrap_or_default()
                ),
                report,
            );
        }
        use crate::scheduler::waits::Control;
        let control = match &self.command {
            Command::Pause { issue } => Some((issue, Control::Pause)),
            Command::Resume { issue } => Some((issue, Control::Resume)),
            Command::Cancel { issue } => Some((issue, Control::Cancel)),
            _ => None,
        };
        if let Some((issue, control)) = control {
            let issue = crate::operator::resolve_issue(config_path, issue).await?;
            let outcome = crate::control::send(config_path, issue, control).await?;
            return self.output(
                &format!(
                    "{} {}{}",
                    outcome.issue_id,
                    outcome.state,
                    outcome
                        .control_intent
                        .as_ref()
                        .map(|c| format!(" (pending {c})"))
                        .unwrap_or_default()
                ),
                serde_json::to_value(outcome)?,
            );
        }
        if let Command::Cleanup { issue, confirm } = &self.command {
            anyhow::ensure!(*confirm, "cleanup requires --confirm");
            let issue = crate::operator::resolve_issue(config_path, issue).await?;
            let report = crate::control::cleanup(config_path, issue).await?;
            return self.output(
                &format!("Cleaned workspace caches for {}", report["issue_id"]),
                report,
            );
        }
        match &self.command {
            Command::Cp {
                issue,
                turn,
                recursive,
                overwrite,
                source,
                destination,
            } => {
                anyhow::ensure!(turn.is_none(), "live turn copy is not yet available");
                anyhow::ensure!(
                    !(*recursive && *overwrite),
                    "recursive overwrite is not supported"
                );
                let issue = crate::operator::resolve_issue(
                    config_path,
                    issue.as_deref().context("issue is required")?,
                )
                .await?;
                let report = if source.starts_with("remote:") {
                    if *recursive {
                        crate::control::export_tree(
                            config_path,
                            issue,
                            source,
                            Path::new(destination),
                        )
                        .await?
                    } else {
                        crate::operator::retained_copy(
                            config_path,
                            issue,
                            source,
                            destination,
                            *overwrite,
                        )
                        .await?
                    }
                } else {
                    crate::control::import(
                        config_path,
                        issue,
                        Path::new(source),
                        destination,
                        *overwrite,
                        *recursive,
                    )
                    .await?
                };
                let description = if *recursive {
                    format!("Copied directory ({} encoded bytes)", report["bytes"])
                } else {
                    format!("Copied {} bytes", report["bytes"])
                };
                return self.output(&description, report);
            }
            Command::CpReceipt { operation } => {
                let report = crate::control::receipt(config_path, *operation).await?;
                return self.output(
                    &format!(
                        "Import {}: {}\n{}",
                        operation,
                        report["phase"].as_str().unwrap_or("unknown"),
                        report["recovery"].as_str().unwrap_or("")
                    ),
                    report,
                );
            }
            Command::CpRecover { operation } => {
                let report = crate::control::recover_import(config_path, *operation).await?;
                return self.output(
                    &format!(
                        "Import {}: {}",
                        operation,
                        report["phase"].as_str().unwrap_or("unknown")
                    ),
                    report,
                );
            }
            Command::ShellReceipt { session } => {
                let report = crate::control::shell_receipt(config_path, *session).await?;
                return self.output(
                    &format!(
                        "Shell {} cleanup: {}",
                        session,
                        report["cleanup"].as_str().unwrap_or("unconfirmed")
                    ),
                    report,
                );
            }
            Command::Shell { attempt } => {
                use std::io::IsTerminal;
                anyhow::ensure!(!self.json, "shell does not support --json");
                anyhow::ensure!(
                    std::io::stdin().is_terminal() && std::io::stdout().is_terminal(),
                    "shell requires an interactive input and output terminal"
                );
                let attempt = crate::operator::resolve_turn(config_path, attempt).await?;
                return crate::control::shell(config_path, attempt).await;
            }
            Command::Logs {
                attempt,
                tail,
                follow,
            } => {
                let attempt = crate::operator::resolve_turn(config_path, attempt).await?;
                let mut report = crate::operator::logs(config_path, env, attempt).await?;
                if let Some(tail) = tail {
                    crate::operator::tail_logs(&mut report, *tail);
                }
                if *follow {
                    if !matches!(
                        report["state"].as_str(),
                        Some("succeeded" | "failed" | "cancelled")
                    ) {
                        return crate::control::follow(
                            config_path,
                            attempt,
                            tail.unwrap_or(20),
                            self.json,
                        )
                        .await;
                    }
                    let events = crate::operator::retained_log_events(&report)?;
                    for event in events {
                        if self.json {
                            println!("{}", serde_json::to_string(&event)?);
                        } else if event["event"] == "output" {
                            print!(
                                "[{}] {}",
                                event["stream"].as_str().unwrap_or(""),
                                event["data"].as_str().unwrap_or("")
                            );
                            if !event["data"].as_str().unwrap_or("").ends_with('\n') {
                                println!();
                            }
                        } else {
                            println!(
                                "Turn {}: {}",
                                event["turn"].as_str().unwrap_or(""),
                                event["state"].as_str().unwrap_or("")
                            );
                        }
                    }
                    return Ok(());
                }
                return self.output(&crate::operator::display_logs(&report), report);
            }
            Command::Turns {
                issue,
                state,
                limit,
                before,
            } => {
                let issue = crate::operator::resolve_issue(config_path, issue).await?;
                let before = match before {
                    Some(value) => Some(crate::operator::resolve_turn(config_path, value).await?),
                    None => None,
                };
                let report =
                    crate::operator::turns(config_path, env, issue, state.clone(), *limit, before)
                        .await?;
                let message = report["turns"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|turn| {
                        format!(
                            "{}  {}  {}  {} ms",
                            turn["id"].as_str().unwrap_or(""),
                            turn["agent_id"].as_str().unwrap_or(""),
                            turn["state"].as_str().unwrap_or(""),
                            turn["duration_ms"]
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                return self.output(&message, report);
            }
            Command::Status { issue, state } => {
                let selected = match issue {
                    Some(value) => Some(crate::operator::resolve_issue(config_path, value).await?),
                    None => None,
                };
                let mut report = crate::operator::status(config_path, env, selected).await?;
                if let Some(state) = state
                    && let Some(issues) = report["issues"].as_array_mut()
                {
                    issues.retain(|issue| issue["state"].as_str() == Some(state));
                }
                let display = if !self.json {
                    match crate::status::terminal_width() {
                        Some(width) if selected.is_none() => crate::status::overview(
                            &report,
                            width,
                            &crate::operator::turn_prefixes(config_path).await?,
                        ),
                        Some(width) => crate::status::wrap(&crate::status::display(&report), width),
                        None => crate::status::display(&report),
                    }
                } else {
                    String::new()
                };
                return self.output(&display, report);
            }
            _ => {}
        }
        let loaded = LoadedConfig::load(config_path)?;
        match self.command {
            Command::Config {
                command: ConfigCommand::Validate,
            } => self.output(
                &format!(
                    "Configuration valid ({} workflows, {} agents, {})",
                    loaded.workflows.len(),
                    loaded.roles.len(),
                    loaded.hash
                ),
                loaded.validation_report(env)?,
            ),
            Command::Doctor { fix, ref profile } => {
                self.doctor(&loaded, env, fix, profile.as_deref()).await
            }
            Command::Profile {
                command: ProfileCommand::Login { ref profile },
            } => {
                crate::runtime::engine::profile_login(&loaded.main, profile).await?;
                self.output(
                    &format!("Saved ChatGPT login for profile {profile}"),
                    json!({"profile":profile,"auth":"chatgpt"}),
                )
            }
            _ => unreachable!(),
        }
    }

    async fn doctor(
        &self,
        loaded: &LoadedConfig,
        env: &Environment,
        fix: bool,
        profile: Option<&str>,
    ) -> Result<()> {
        use std::fmt::Write as _;
        let mut sources = Vec::new();
        let mut source_message = String::new();
        let mut source_failed = false;
        for (id, workflow) in &loaded.workflows {
            let mut repairs = Vec::new();
            let mut repair_error = None;
            let check = match integrations::open(workflow, env, &loaded.main.transport) {
                Ok(source) => {
                    let initial = source.check().await;
                    if fix {
                        match source.fix().await {
                            Ok(done) => {
                                repairs =
                                    done.into_iter().map(|repair| env.redact(&repair)).collect();
                                for repair in &repairs {
                                    eprintln!("{id}: {repair}");
                                }
                            }
                            Err(error) => {
                                let detail = env.redact(&format!("{error:#}"));
                                eprintln!("{id}: repair failed: {detail}");
                                repair_error = Some(detail);
                            }
                        }
                        source.check().await
                    } else {
                        initial
                    }
                }
                Err(error) => Err(error),
            };
            let mut findings = check.unwrap_or_else(|error| {
                vec![integrations::Finding {
                    problem: format!("source check failed: {error:#}"),
                    fixable: false,
                }]
            });
            if let Some(error) = &repair_error
                && findings.is_empty()
            {
                findings.push(integrations::Finding {
                    problem: format!("source repair failed: {error}"),
                    fixable: false,
                });
            }
            source_failed |= !findings.is_empty();
            if findings.is_empty() {
                writeln!(source_message, "{id}: source ready")?;
            }
            for finding in &mut findings {
                finding.problem = env.redact(&finding.problem);
                let repair = if finding.fixable {
                    "fixable"
                } else {
                    "not fixable"
                };
                writeln!(source_message, "{id}: {} ({repair})", finding.problem)?;
            }
            sources.push(json!({"workflow":id,"findings":findings,"repairs":repairs,"repair_error":repair_error}));
        }
        if source_failed {
            self.output(source_message.trim_end(), json!({"sources":sources}))?;
            anyhow::bail!("source checks failed");
        }

        let other = async {
            loaded.validate_environment(env)?;
            let storage = &loaded.main.storage;
            let store = Store::open(&storage.database, &storage.workspace_root).await?;
            let diagnostics = store.diagnostics().await?;
            store
                .record_config(&loaded.hash, &serde_json::to_string(&loaded.snapshot)?)
                .await?;
            store.close().await?;
            let engine =
                crate::runtime::engine::Engine::connect(&loaded.main.runtime.docker_host)
                    .await?;
            let mut images = std::collections::BTreeMap::new();
            for (name, settings) in &loaded.main.profiles {
                if profile.is_none_or(|p| p == name) {
                    images.insert(
                        name,
                        crate::runtime::doctor::probe(
                            &engine,
                            &loaded.main.runtime.docker_host,
                            settings,
                            name,
                            &storage.database,
                        )
                        .await?,
                    );
                }
            }
            anyhow::ensure!(!images.is_empty(), "no matching configured profile");
            let mut message = format!(
                "SQLite {} at {} (journal {}, synchronous {}, foreign keys {}, busy timeout {} ms, migration {})",
                diagnostics.sqlite_version,
                storage.database.display(),
                diagnostics.journal_mode,
                diagnostics.synchronous,
                diagnostics.foreign_keys,
                diagnostics.busy_timeout_ms,
                diagnostics.schema_version
            );
            for (name, probe) in &images {
                message.push_str(&format!("\n{name}  {probe}"));
            }
            Ok::<_, anyhow::Error>((message,
                json!({"database":storage.database,"sqlite":diagnostics,"config_hash":loaded.hash,"images":images})))
        }.await;
        match other {
            Ok((message, mut report)) => {
                report["sources"] = json!(sources);
                source_message.push_str(&message);
                self.output(&source_message, report)
            }
            Err(error) => {
                self.output(
                    source_message.trim_end(),
                    json!({
                        "sources":sources,"error":env.redact(&format!("{error:#}")),
                    }),
                )?;
                Err(error)
            }
        }
    }

    fn output(&self, message: &str, value: Value) -> Result<()> {
        if self.json {
            println!("{}", serde_json::to_string_pretty(&value)?);
        } else if !matches!(&self.command, Command::Logs { .. })
            && let Some(width) = crate::status::terminal_width()
        {
            println!("{}", crate::status::wrap(message, width));
        } else {
            println!("{message}");
        }
        Ok(())
    }
}
