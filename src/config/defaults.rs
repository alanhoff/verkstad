use super::source::linear::Field;
use super::{
    Config, Filter, Operand, Predicate, RepositoryHint, RoleFile, SourceType, Workflow,
    WorkflowSource,
};
use anyhow::{Context, Result, ensure};
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

pub struct InitTeam {
    pub key: String,
    pub working: Option<String>,
    pub blocked: Option<String>,
    pub scheduled: Option<String>,
    pub done: Option<String>,
}

const SAMPLE: &str = include_str!("../../config/verkstad.yaml");
const SAMPLE_ROLES: &str = include_str!("../../config/agents/core.yaml");
const LINEAR_SKILL: &str = "templates/skills/linear-issue/SKILL.md";

const FILES: &[(&str, &str)] = &[
    (
        "agents/prompts/delivery.md",
        include_str!("../../config/agents/prompts/delivery.md"),
    ),
    (
        "agents/prompts/code-change.md",
        include_str!("../../config/agents/prompts/code-change.md"),
    ),
    (
        "templates/AGENTS.md",
        include_str!("../../config/templates/AGENTS.md"),
    ),
    (
        "templates/skills/github-delivery/SKILL.md",
        include_str!("../../config/templates/skills/github-delivery/SKILL.md"),
    ),
    (
        "templates/skills/independent-review/SKILL.md",
        include_str!("../../config/templates/skills/independent-review/SKILL.md"),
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
    let yaml = serde_saphyr::to_string(&config)?;
    let workflow_yaml = serde_saphyr::to_string(&workflow)?;
    let mut files: Vec<(PathBuf, &str)> = FILES
        .iter()
        .map(|(name, data)| (base.join(name), *data))
        .collect();
    let roles_yaml;
    if source == SourceType::Linear {
        files.push((base.join("agents/core.yaml"), SAMPLE_ROLES));
        files.push((
            base.join(LINEAR_SKILL),
            include_str!("../../config/templates/skills/linear-issue/SKILL.md"),
        ));
    } else {
        let mut roles: RoleFile = serde_saphyr::from_str(SAMPLE_ROLES)?;
        roles.mcp_servers.remove("linear");
        for role in roles.roles.values_mut() {
            role.mcp_servers.retain(|name| name != "linear");
            role.skills.retain(|path| !path.ends_with("linear-issue"));
        }
        roles_yaml = serde_saphyr::to_string(&roles)?;
        files.push((base.join("agents/core.yaml"), roles_yaml.as_str()));
    }
    files.push((base.join(workflow_path), workflow_yaml.as_str()));
    ensure!(
        files.iter().all(|(asset, _)| !asset.starts_with(&path)),
        "configuration file collides with a bundled asset"
    );
    ensure!(
        fs::symlink_metadata(&path).is_err_and(|e| e.kind() == io::ErrorKind::NotFound),
        "refusing to overwrite {}",
        path.display()
    );
    files.push((path, yaml.as_str()));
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
