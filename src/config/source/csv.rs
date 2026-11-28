use crate::config::{Operand, Predicate};
use anyhow::{Result, ensure};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Csv {
    pub path: PathBuf,
    pub poll_seconds: u64,
}

impl Csv {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(!self.path.as_os_str().is_empty(), "CSV requires a path");
        ensure!(self.poll_seconds > 0, "CSV poll_seconds must be positive");
        Ok(())
    }
}

pub(crate) fn validate_filter(predicate: &Predicate<String>) -> Result<()> {
    ensure!(
        !predicate.field().trim().is_empty(),
        "CSV filter column is blank"
    );
    let values = match predicate {
        Predicate::Eq { value, .. } => std::slice::from_ref(value),
        Predicate::In { values, .. } => values,
        Predicate::IsNull { .. } => return Ok(()),
        _ => anyhow::bail!("CSV filters support eq, in and is_null"),
    };
    ensure!(
        values.iter().all(|value| matches!(value, Operand::Text(_))),
        "CSV filter values must be strings"
    );
    Ok(())
}
