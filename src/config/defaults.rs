use super::source::linear::Field;
use super::{
    AgentFile, Config, Filter, Operand, Predicate, RepositoryHint, SourceType, Workflow,
    WorkflowSource,
};
use anyhow::{Context, Result, ensure};
use std::{
    fs,
    io::{self, Write},
    path::Path,
};

pub struct InitTeam {
    pub key: String,
    pub working: Option<String>,
    pub blocked: Option<String>,
    pub scheduled: Option<String>,
    pub done: Option<String>,
}

const SAMPLE: &str = include_str!("../../config/verkstad.yaml");
const LINEAR_SKILL: &str = "agents/skills/linear-issue/SKILL.md";

const AGENT_FILES: &[(&str, &str)] = &[
    (
        "agents/orchestrator.yaml",
        include_str!("../../config/agents/orchestrator.yaml"),
    ),
    (
        "agents/researcher.yaml",
        include_str!("../../config/agents/researcher.yaml"),
    ),
    (
        "agents/worker.yaml",
        include_str!("../../config/agents/worker.yaml"),
    ),
    (
        "agents/reviewer.yaml",
        include_str!("../../config/agents/reviewer.yaml"),
    ),
];

const FILES: &[(&str, &str)] = &[
    (
        "profiles/codex.yaml",
        include_str!("../../config/profiles/codex.yaml"),
    ),
    (
        "profiles/claude.yaml",
        include_str!("../../config/profiles/claude.yaml"),
    ),
    (
        "profiles/workspace.md",
        include_str!("../../config/profiles/workspace.md"),
    ),
    (
        "agents/prompts/delivery.md",
        include_str!("../../config/agents/prompts/delivery.md"),
    ),
    (
        "agents/prompts/research.md",
        include_str!("../../config/agents/prompts/research.md"),
    ),
    (
        "agents/prompts/code-change.md",
        include_str!("../../config/agents/prompts/code-change.md"),
    ),
    (
        "agents/skills/github-delivery/SKILL.md",
        include_str!("../../config/agents/skills/github-delivery/SKILL.md"),
    ),
    (
        "agents/skills/independent-review/SKILL.md",
        include_str!("../../config/agents/skills/independent-review/SKILL.md"),
    ),
];

pub fn write_defaults(
    path: &Path,
    source: SourceType,
    team: Option<&InitTeam>,
    repo: Option<&str>,
) -> Result<()> {
    let base = path.parent().context("config path requires a file name")?;
    fs::create_dir_all(base)?;
    let base = fs::canonicalize(if base.as_os_str().is_empty() {
        Path::new(".")
    } else {
        base
    })?;
    let path = base.join(
        path.file_name()
            .context("config path requires a file name")?,
    );
    let mut config: Config = serde_saphyr::from_str(SAMPLE)?;
    let (workflow_path, sample) = match source {
        SourceType::Linear => (
            "workflows/linear.yaml",
            include_str!("../../config/workflows/linear.yaml"),
        ),
        SourceType::GithubIssues => (
            "workflows/github-issues.yaml",
            include_str!("../../config/workflows/github-issues.yaml"),
        ),
        SourceType::GithubPrs => (
            "workflows/github-prs.yaml",
            include_str!("../../config/workflows/github-prs.yaml"),
        ),
        SourceType::Csv => (
            "workflows/csv.yaml",
            include_str!("../../config/workflows/csv.yaml"),
        ),
    };
    config.workflows = vec![Path::new(".").join(workflow_path)];
    let mut workflow: Workflow = serde_saphyr::from_str(sample)?;
    if let Some(team) = team {
        ensure!(
            !team.key.trim().is_empty(),
            "discovered team has an empty key"
        );
        let WorkflowSource::Linear { config, filter } = &mut workflow.source else {
            anyhow::bail!("only Linear init accepts a team");
        };
        let mapping = &mut config.teams[0];
        mapping.key.clone_from(&team.key);
        for (field, discovered) in [
            (&mut mapping.statuses.blocked, &team.blocked),
            (&mut mapping.statuses.working, &team.working),
            (&mut mapping.statuses.scheduled, &team.scheduled),
            (&mut mapping.statuses.done, &team.done),
        ] {
            if let Some(name) = discovered {
                field.clone_from(name);
            }
        }
        if let Some(Filter::All { all }) = filter {
            for node in all {
                if let Filter::Predicate(Predicate::In {
                    field: Field::TeamKey,
                    values,
                }) = node
                {
                    *values = vec![Operand::Text(team.key.clone())];
                }
            }
        }
    }
    if let Some(repo) = repo {
        super::validate::repository(repo)?;
        if let WorkflowSource::GithubIssues { config, .. }
        | WorkflowSource::GithubPrs { config, .. } = &mut workflow.source
        {
            config.repository = repo.to_owned();
        }
        config.repository_hints.push(RepositoryHint {
            repository: repo.to_owned(),
            base_branch: None,
        });
    }
    if source != SourceType::Linear {
        config.mcp_servers.remove("linear");
    }
    let mut files: Vec<_> = FILES
        .iter()
        .map(|(name, data)| (base.join(name), (*data).to_owned()))
        .collect();
    for (name, sample) in AGENT_FILES {
        let content = if source == SourceType::Linear {
            (*sample).to_owned()
        } else {
            let mut agent: AgentFile = serde_saphyr::from_str(sample)?;
            agent.role.mcp_servers.retain(|name| name != "linear");
            agent
                .role
                .skills
                .retain(|path| !path.ends_with("linear-issue"));
            serde_saphyr::to_string(&agent)?
        };
        files.push((base.join(name), content));
    }
    if source == SourceType::Linear {
        files.push((
            base.join(LINEAR_SKILL),
            include_str!("../../config/agents/skills/linear-issue/SKILL.md").to_owned(),
        ));
    }
    files.push((
        base.join(workflow_path),
        serde_saphyr::to_string(&workflow)?,
    ));
    ensure!(
        files.iter().all(|(asset, _)| !asset.starts_with(&path)),
        "configuration file collides with a bundled asset"
    );
    ensure!(
        fs::symlink_metadata(&path).is_err_and(|e| e.kind() == io::ErrorKind::NotFound),
        "refusing to overwrite {}",
        path.display()
    );
    files.push((path, serde_saphyr::to_string(&config)?));
    // Publish the config last. After interruption already-published assets can be reused.
    let mut missing = Vec::new();
    for (dest, content) in files {
        for ancestor in dest.ancestors().skip(1).take_while(|p| *p != base) {
            match fs::symlink_metadata(ancestor) {
                Ok(metadata) => ensure!(
                    metadata.is_dir(),
                    "expected a directory at {}",
                    ancestor.display()
                ),
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e.into()),
            }
        }
        match fs::symlink_metadata(&dest) {
            Ok(metadata) => ensure!(
                metadata.is_file() && fs::read(&dest)? == content.as_bytes(),
                "refusing to overwrite {}",
                dest.display()
            ),
            Err(e) if e.kind() == io::ErrorKind::NotFound => missing.push((dest, content)),
            Err(e) => return Err(e.into()),
        }
    }
    for (dest, content) in missing {
        let parent = dest.parent().context("missing directory")?;
        fs::create_dir_all(parent)?;
        let temp = parent.join(format!(".verkstad-init-{}", uuid::Uuid::new_v4()));
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)?;
        let mut publish = || -> io::Result<()> {
            file.write_all(content.as_bytes())?;
            file.sync_all()?;
            fs::hard_link(&temp, &dest)?;
            fs::File::open(parent)?.sync_all()
        };
        let published = publish();
        let cleaned = fs::remove_file(&temp);
        published.with_context(|| format!("create {}", dest.display()))?;
        cleaned?;
    }
    Ok(())
}
