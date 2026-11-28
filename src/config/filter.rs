use anyhow::{Result, ensure};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum Filter<F> {
    All { all: Vec<Filter<F>> },
    Any { any: Vec<Filter<F>> },
    Predicate(Predicate<F>),
    Empty {},
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Predicate<F> {
    Eq { field: F, value: Operand },
    In { field: F, values: Vec<Operand> },
    Gte { field: F, value: Operand },
    Lte { field: F, value: Operand },
    IsNull { field: F, value: bool },
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum Operand {
    Number(i64),
    Bool(bool),
    Text(String),
}

impl<F> Predicate<F> {
    pub(crate) fn field(&self) -> &F {
        match self {
            Self::Eq { field, .. }
            | Self::In { field, .. }
            | Self::Gte { field, .. }
            | Self::Lte { field, .. }
            | Self::IsNull { field, .. } => field,
        }
    }
}

impl<F> Filter<F> {
    pub(crate) fn matches(&self, compare: &impl Fn(&Predicate<F>) -> bool) -> bool {
        match self {
            Self::Empty {} => true,
            Self::All { all } => all.iter().all(|child| child.matches(compare)),
            Self::Any { any } => any.is_empty() || any.iter().any(|child| child.matches(compare)),
            Self::Predicate(predicate) => compare(predicate),
        }
    }

    pub(crate) fn validate(
        &self,
        mut predicate: impl FnMut(&Predicate<F>) -> Result<()>,
    ) -> Result<()> {
        self.validate_node(true, &mut predicate)
    }

    fn validate_node(
        &self,
        at_root: bool,
        check: &mut impl FnMut(&Predicate<F>) -> Result<()>,
    ) -> Result<()> {
        match self {
            Self::All { all: children } | Self::Any { any: children } => {
                ensure!(at_root || !children.is_empty(), "empty nested filter group");
                for child in children {
                    child.validate_node(false, check)?;
                }
            }
            Self::Empty {} => ensure!(at_root, "empty nested filter"),
            Self::Predicate(predicate) => {
                if let Predicate::In { values, .. } = predicate {
                    ensure!(!values.is_empty(), "in requires at least one value");
                }
                check(predicate)?;
            }
        }
        Ok(())
    }
}
