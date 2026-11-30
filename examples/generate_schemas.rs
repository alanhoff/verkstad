use std::{fs, path::Path};

use anyhow::Result;
use schemars::{Schema, schema_for};
use verkstad::config::{AgentFile, Config, ProfileFile, RoleFile, Workflow};

fn documents() -> [(&'static str, Schema); 5] {
    [
        ("verkstad-config", schema_for!(Config)),
        ("agent-file", schema_for!(AgentFile)),
        ("profile-file", schema_for!(ProfileFile)),
        ("role-file", schema_for!(RoleFile)),
        ("workflow", schema_for!(Workflow)),
    ]
}

fn main() -> Result<()> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("schemas");
    fs::create_dir_all(&dir)?;
    for (name, schema) in documents() {
        let json = serde_json::to_string_pretty(&schema)?;
        fs::write(dir.join(format!("{name}.schema.json")), format!("{json}\n"))?;
    }
    Ok(())
}
