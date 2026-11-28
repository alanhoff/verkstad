use super::compile;
use crate::config::source::linear::Field;
use anyhow::Result;
use serde_json::json;

#[test]
fn filters_preserve_label_membership_and_null_semantics() -> Result<()> {
    let f: crate::config::Filter<Field> = serde_saphyr::from_str(
        r#"all:
  - {field: team_key, op: eq, value: ENG}
  - {field: label_name, op: eq, value: alpha}
  - {field: tag, op: eq, value: beta}
  - any:
      - {field: label_id, op: in, values: ["11111111-1111-4111-8111-111111111111"]}
      - {field: assignee_id, op: is_null, value: true}"#,
    )?;
    assert_eq!(
        compile(&f),
        json!({"and":[
            {"team":{"key":{"eq":"ENG"}}},{"labels":{"some":{"name":{"eq":"alpha"}}}},{"labels":{"some":{"name":{"eq":"beta"}}}},
            {"or":[{"labels":{"some":{"id":{"in":["11111111-1111-4111-8111-111111111111"]}}}},{"assignee":{"null":true}}]}
        ]})
    );
    Ok(())
}
