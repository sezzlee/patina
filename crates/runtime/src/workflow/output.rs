use patina_contracts::v1::{
    MAX_WORKFLOW_INVOCATION_OUTPUT_BYTES, storable_value, validate_workflow_output_schema,
};
use serde_json::{Map, Value};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
#[error("invalid workflow invocation output")]
pub struct InvalidWorkflowOutput;

struct Offline;

impl jsonschema::Retrieve for Offline {
    fn retrieve(
        &self,
        _: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Err("external workflow schemas are not supported".into())
    }
}

pub fn read_workflow_invocation_output(
    text: &str,
    schema: Option<&Map<String, Value>>,
) -> Result<Value, InvalidWorkflowOutput> {
    if text.len() > MAX_WORKFLOW_INVOCATION_OUTPUT_BYTES {
        return Err(InvalidWorkflowOutput);
    }
    let Some(schema) = schema else {
        return Ok(Value::String(text.into()));
    };
    validate_workflow_output_schema(schema).map_err(|_| InvalidWorkflowOutput)?;
    let value = serde_json::from_str(text).map_err(|_| InvalidWorkflowOutput)?;
    let validator = output_validator(schema).map_err(|_| InvalidWorkflowOutput)?;
    if !storable_value(&value) || !validator.is_valid(&value) {
        return Err(InvalidWorkflowOutput);
    }
    Ok(value)
}

pub fn output_validator(
    schema: &Map<String, Value>,
) -> Result<jsonschema::Validator, jsonschema::ValidationError<'static>> {
    jsonschema::options()
        .with_pattern_options(jsonschema::PatternOptions::regex())
        .with_retriever(Offline)
        .build(&Value::Object(schema.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validator_itself_refuses_external_retrieval() -> Result<(), Box<dyn std::error::Error>> {
        let schema =
            serde_json::from_value(serde_json::json!({"$ref":"https://example.invalid/answer"}))?;
        let error = output_validator(&schema).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("external workflow schemas are not supported"),
            "{error}"
        );
        Ok(())
    }
}
