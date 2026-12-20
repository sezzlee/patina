use patina_contracts::v1::validate_workflow_output_schema;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::{CatalogError, Definition, ResultBudget};

pub const NAME: &str = "delegate";
pub const TASK_BYTES: usize = 8192;
const MAX_REFERENCES: usize = 8;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Task {
    pub task: String,
    #[serde(default)]
    pub references: Vec<String>,
    pub output_schema: Option<Map<String, Value>>,
}

#[must_use]
pub fn parse(input: &Value) -> Option<Task> {
    let request = Task::deserialize(input).ok()?;
    if request.task.trim().is_empty()
        || request.task.len() > TASK_BYTES
        || request.task.contains('\0')
        || request.references.len() > MAX_REFERENCES
        || request
            .references
            .iter()
            .any(|id| id.is_empty() || id.len() > 256)
        || input.get("outputSchema").is_some_and(Value::is_null)
    {
        return None;
    }
    if let Some(schema) = &request.output_schema {
        validate_workflow_output_schema(schema).ok()?;
    }
    Some(request)
}

/// # Errors
/// Returns an error if the built-in schema or result budget is invalid.
pub fn definition() -> Result<Definition, CatalogError> {
    let schema = json!({
        "type":"object", "additionalProperties":false, "required":["task"],
        "properties":{
            "task":{"type":"string","minLength":1,"maxLength":TASK_BYTES,"description":"Self-contained task, up to 8192 UTF-8 bytes."},
            "references":{"type":"array","maxItems":MAX_REFERENCES,"uniqueItems":true,
                "items":{"type":"string","minLength":1,"maxLength":256},
                "description":"IDs of successful text tool calls from earlier turns of this run to share (32 KiB total)."},
            "outputSchema":{"type":"object","description":"Optional JSON Schema for the answer."}
        }
    });
    Definition::new(
        NAME.into(),
        "Optionally ask one isolated, read-only agent to complete a task. It sees only the task and specified results, not this conversation. Waits for a final answer (up to 16 KiB).".into(),
        schema.as_object().ok_or(CatalogError::Schema)?.clone(),
        false,
        ResultBudget::new(16 * 1024, 128)?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delegate_bounds_utf8_and_uses_workflow_schema_rules() {
        let definition = definition().unwrap();
        let task = json!({"task":"é".repeat(4096), "outputSchema":{"type":"integer"}});
        assert!(definition.accepts(&task));
        assert!(parse(&task).is_some());
        for invalid in [
            json!({"task":"é".repeat(4097)}),
            json!({"task":" "}),
            json!({"task":"read","references":vec!["id";9]}),
            json!({"task":"read","outputSchema":{"$ref":"https://example.com/schema"}}),
            json!({"task":"read","outputSchema":null}),
        ] {
            assert!(parse(&invalid).is_none());
        }
    }
}
