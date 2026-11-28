use super::{Finding, Mapped, Question, Source, state};
use crate::{
    config::{
        Filter, LoadedConfig, Operand, Predicate, Workflow, WorkflowSource, source::csv::Csv,
    },
    domain::{IssueSnapshot, Status},
    store::Store,
};
use anyhow::{Context, Result, ensure};
use chrono::Utc;
use futures_util::future::BoxFuture;
use rusqlite::{OptionalExtension, params};
use serde_json::json;
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io,
    path::Path,
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicI64, Ordering},
    },
};
use uuid::Uuid;

const REQUIRED_COLUMNS: [&str; 5] = ["id", "title", "status", "question", "answer"];
const REPLY: &str = "To answer, fill in this row's `answer` cell.";
static FILE_LOCK: Mutex<()> = Mutex::new(());

fn lock_file() -> Result<MutexGuard<'static, ()>> {
    FILE_LOCK
        .lock()
        .map_err(|_| anyhow::anyhow!("CSV file lock is poisoned"))
}

pub(super) struct CsvSource {
    workflow: Workflow,
    next_poll: AtomicI64,
}

impl CsvSource {
    pub fn new(workflow: Workflow) -> Self {
        Self {
            workflow,
            next_poll: AtomicI64::new(0),
        }
    }

    fn settings(&self) -> (&Csv, Option<&Filter<String>>) {
        let WorkflowSource::Csv { config, filter } = &self.workflow.source else {
            unreachable!("not a CSV workflow")
        };
        (config, filter.as_ref())
    }

    fn edit(path: &Path, source_id: &str, values: &[(&str, &str)]) -> Result<()> {
        let _lock = lock_file()?;
        let prefix = format!("{}#", path.display());
        let id = source_id
            .strip_prefix(&prefix)
            .context("issue is not in the active CSV file")?;
        let mut table = Table::read(path)?;
        let findings = table.findings(None)?;
        ensure!(
            findings.is_empty(),
            "{}; run verkstad doctor --fix",
            problems(&findings)
        );
        let id_column = table.index("id")?;
        let columns = values
            .iter()
            .map(|(name, value)| Ok((table.index(name)?, *value)))
            .collect::<Result<Vec<_>>>()?;
        let row = table
            .rows
            .iter_mut()
            .find(|row| row[id_column] == id)
            .with_context(|| format!("CSV row {id} is missing"))?;
        for (column, value) in columns {
            row[column] = value.to_owned();
        }
        table.write(path)
    }
}

fn problems(findings: &[Finding]) -> String {
    findings
        .iter()
        .map(|finding| finding.problem.as_str())
        .collect::<Vec<_>>()
        .join("; ")
}

struct Table {
    header: Vec<String>,
    rows: Vec<Vec<String>>,
}

impl Table {
    fn read(path: &Path) -> Result<Self> {
        let file = File::open(path).with_context(|| format!("open CSV {}", path.display()))?;
        let mut reader = ::csv::Reader::from_reader(file);
        let header = reader.headers()?.iter().map(str::to_owned).collect();
        let rows = reader
            .records()
            .map(|record| Ok(record?.iter().map(str::to_owned).collect()))
            .collect::<Result<_>>()?;
        Ok(Self { header, rows })
    }

    fn write(&self, path: &Path) -> Result<()> {
        let parent = path.parent().context("CSV path requires a directory")?;
        let mut temp = tempfile::NamedTempFile::new_in(parent)?;
        if let Ok(metadata) = fs::metadata(path) {
            temp.as_file().set_permissions(metadata.permissions())?;
        }
        {
            let mut writer = ::csv::Writer::from_writer(&mut temp);
            writer.write_record(&self.header)?;
            for row in &self.rows {
                writer.write_record(row)?;
            }
            writer.flush()?;
        }
        temp.persist(path)
            .with_context(|| format!("replace CSV {}", path.display()))?;
        Ok(())
    }

    fn column(&self, name: &str) -> Option<usize> {
        self.header.iter().position(|column| column == name)
    }

    fn index(&self, name: &str) -> Result<usize> {
        self.column(name)
            .with_context(|| format!("CSV is missing column {name}"))
    }

    fn findings(&self, filter: Option<&Filter<String>>) -> Result<Vec<Finding>> {
        let mut findings = Vec::new();
        for column in REQUIRED_COLUMNS {
            if self.column(column).is_none() {
                findings.push(Finding {
                    problem: format!("CSV is missing column {column}"),
                    fixable: matches!(column, "status" | "question" | "answer"),
                });
            }
        }
        if let Some(id) = self.column("id") {
            let mut ids = BTreeSet::new();
            for row in &self.rows {
                if row[id].trim().is_empty() || !ids.insert(&row[id]) {
                    findings.push(Finding {
                        problem: "CSV row IDs must be non-empty and unique".into(),
                        fixable: false,
                    });
                    break;
                }
            }
        }
        if let Some(filter) = filter {
            let mut missing = BTreeSet::new();
            filter.validate(|predicate| {
                let name = predicate.field();
                if self.column(name).is_none() && !REQUIRED_COLUMNS.contains(&name.as_str()) {
                    missing.insert(name.clone());
                }
                Ok(())
            })?;
            findings.extend(missing.into_iter().map(|name| Finding {
                problem: format!("CSV filter references missing column {name}"),
                fixable: false,
            }));
        }
        Ok(findings)
    }

    fn matches(&self, row: &[String], filter: &Filter<String>) -> bool {
        filter.matches(&|predicate| {
            let Some(column) = self.column(predicate.field()) else {
                return false;
            };
            let cell = &row[column];
            let equal = |value: &Operand| matches!(value, Operand::Text(value) if value == cell);
            match predicate {
                Predicate::Eq { value, .. } => equal(value),
                Predicate::In { values, .. } => values.iter().any(equal),
                Predicate::IsNull { value, .. } => cell.is_empty() == *value,
                _ => false,
            }
        })
    }
}

impl Source for CsvSource {
    fn check(&self) -> BoxFuture<'_, Result<Vec<Finding>>> {
        Box::pin(async move {
            let (config, filter) = self.settings();
            let path = config.path.clone();
            let filter = filter.cloned();
            tokio::task::spawn_blocking(move || {
                let _lock = lock_file()?;
                let table = match Table::read(&path) {
                    Ok(table) => table,
                    Err(error)
                        if error
                            .downcast_ref::<io::Error>()
                            .is_some_and(|error| error.kind() == io::ErrorKind::NotFound) =>
                    {
                        return Ok(vec![Finding {
                            problem: format!("CSV file {} is missing", path.display()),
                            fixable: true,
                        }]);
                    }
                    Err(error)
                        if error
                            .downcast_ref::<::csv::Error>()
                            .is_some_and(|error| !error.is_io_error()) =>
                    {
                        return Ok(vec![Finding {
                            problem: format!("invalid CSV: {error:#}"),
                            fixable: false,
                        }]);
                    }
                    Err(error) => return Err(error),
                };
                let mut findings = table.findings(filter.as_ref())?;
                if let Err(error) = File::options().write(true).open(&path) {
                    findings.push(Finding {
                        problem: format!("CSV file {} is not writable: {error}", path.display()),
                        fixable: false,
                    });
                }
                Ok(findings)
            })
            .await?
        })
    }

    fn fix(&self) -> BoxFuture<'_, Result<Vec<String>>> {
        Box::pin(async move {
            let path = self.settings().0.path.clone();
            tokio::task::spawn_blocking(move || {
                let _lock = lock_file()?;
                let mut table = match Table::read(&path) {
                    Ok(table) => table,
                    Err(error)
                        if error
                            .downcast_ref::<io::Error>()
                            .is_some_and(|e| e.kind() == io::ErrorKind::NotFound) =>
                    {
                        let parent = path.parent().context("CSV path requires a directory")?;
                        fs::create_dir_all(parent)?;
                        Table {
                            header: REQUIRED_COLUMNS.map(str::to_owned).into(),
                            rows: Vec::new(),
                        }
                        .write(&path)?;
                        return Ok(vec![format!("created CSV file {}", path.display())]);
                    }
                    Err(error) => return Err(error),
                };
                let mut repairs = Vec::new();
                for column in ["status", "question", "answer"] {
                    if table.column(column).is_none() {
                        table.header.push(column.into());
                        for row in &mut table.rows {
                            row.push(String::new());
                        }
                        repairs.push(format!("added CSV column {column}"));
                    }
                }
                if !repairs.is_empty() {
                    table.write(&path)?;
                }
                Ok(repairs)
            })
            .await?
        })
    }

    fn poll<'a>(
        &'a self,
        store: &'a Store,
        cfg: &'a LoadedConfig,
        now: i64,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if now < self.next_poll.load(Ordering::Relaxed) {
                return Ok(());
            }
            let (config, filter) = self.settings();
            let delay = i64::try_from(config.poll_seconds.saturating_mul(1000)).unwrap_or(i64::MAX);
            self.next_poll
                .store(now.saturating_add(delay), Ordering::Relaxed);
            let path = config.path.clone();
            let table = tokio::task::spawn_blocking(move || {
                let _lock = lock_file()?;
                Table::read(&path)
            })
            .await??;
            let findings = table.findings(filter)?;
            ensure!(
                findings.is_empty(),
                "{}; run verkstad doctor --fix",
                problems(&findings)
            );
            let id = table.index("id")?;
            let title = table.index("title")?;
            let status = table.index("status")?;
            let answer = table.index("answer")?;
            let body = table.column("body");
            let url = url::Url::from_file_path(&config.path)
                .map_err(|()| anyhow::anyhow!("invalid absolute CSV path"))?;
            let prefix = format!("{}#", config.path.display());
            for row in &table.rows {
                let closed = row[status] == Status::Done.as_str();
                let source_id = format!("{prefix}{}", row[id]);
                let matching = cfg.workflows.values().filter(|workflow| {
                    matches!(&workflow.source, WorkflowSource::Csv { config: other, filter }
                        if other.path == config.path && filter.as_ref().is_none_or(|filter| table.matches(row, filter)))
                }).collect();
                let mut text = body.map(|col| row[col].clone()).unwrap_or_default();
                for (name, value) in table.header.iter().zip(row) {
                    if name != "body" && !REQUIRED_COLUMNS.contains(&name.as_str()) {
                        if !text.is_empty() {
                            text.push('\n');
                        }
                        text.push_str(&format!("{name}: {value}"));
                    }
                }
                let mut url = url.clone();
                url.set_fragment(Some(&row[id]));
                let snapshot = IssueSnapshot {
                    identifier: format!("{}:{}", self.workflow.id, row[id]),
                    url: url.into(),
                    title: row[title].clone(),
                    body: text,
                    status: row[status].clone(),
                    labels: Vec::new(),
                    priority: None,
                };
                state::apply_issue(
                    store,
                    cfg,
                    &self.workflow,
                    state::Observation {
                        source_id: source_id.clone(),
                        snapshot,
                        updated_at_ms: now,
                        closed,
                        details: json!({"row_id":row[id]}),
                    },
                    matching,
                    now,
                )
                .await?;

                if !row[answer].is_empty() {
                    let remote = source_id.clone();
                    let workflow = self.workflow.id.clone();
                    let question: Option<String> = store.call(move |db| {
                        Ok(db.query_row(
                            "SELECT i.block_comment_id FROM issues i JOIN issue_sources s ON s.issue_id=i.id
                             WHERE s.source='csv' AND s.source_id=? AND i.workflow_id=? AND i.block_comment_id IS NOT NULL AND i.block_since_ms<?",
                            params![remote, workflow, now], |r| r.get(0),
                        ).optional()?)
                    }).await?;
                    if let Some(question) = question {
                        state::apply_comment(
                            store,
                            &self.workflow,
                            state::Comment {
                                source_id,
                                id: format!("{question}:answer"),
                                parent_id: Some(question),
                                body: row[answer].clone(),
                                created_at_ms: now,
                                updated_at_ms: now,
                                archived: false,
                            },
                            now,
                        )
                        .await?;
                    }
                }
            }
            Ok(())
        })
    }

    fn set_status<'a>(&'a self, issue: &'a Mapped, status: Status) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let path = self.settings().0.path.clone();
            let source_id = issue.source_id.clone();
            tokio::task::spawn_blocking(move || {
                Self::edit(&path, &source_id, &[("status", status.as_str())])
            })
            .await?
        })
    }

    fn ask<'a>(&'a self, issue: &'a Mapped, question: &'a str) -> BoxFuture<'a, Result<Question>> {
        Box::pin(async move {
            let path = self.settings().0.path.clone();
            let source_id = issue.source_id.clone();
            let text = format!("{question}\n\n{REPLY}");
            tokio::task::spawn_blocking(move || {
                Self::edit(&path, &source_id, &[("question", &text), ("answer", "")])?;
                Ok(Question {
                    comment_id: Uuid::new_v4().to_string(),
                    posted_at_ms: Utc::now().timestamp_millis(),
                    needle: None,
                })
            })
            .await?
        })
    }
}
