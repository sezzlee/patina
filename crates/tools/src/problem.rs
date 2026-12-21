use crate::{CatalogError, Definition, ResultBudget};
use patina_contracts::v1::ProblemCategory;
use serde::Deserialize;
use serde_json::{Value, json};

pub const NAME: &str = "report_problem";
const MAX_BYTES: usize = 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub category: ProblemCategory,
    pub message: String,
}

#[must_use]
pub fn parse(input: &Value) -> Option<Report> {
    let report = Report::deserialize(input).ok()?;
    (!report.message.trim().is_empty()
        && report.message.len() <= MAX_BYTES
        && !report.message.contains('\0'))
    .then_some(report)
}

/// # Errors
/// Returns an error if the built-in schema or result budget is invalid.
pub fn definition() -> Result<Definition, CatalogError> {
    let schema = json!({
        "type":"object", "additionalProperties":false, "required":["category","message"],
        "properties":{
            "category":{"type":"string","enum":["missing_input","credential_failure","tool_silent_failure","environment","other"]},
            "message":{"type":"string","minLength":1,"maxLength":MAX_BYTES,"description":"Brief description without secrets, up to 1024 UTF-8 bytes. The application and operators can read it."}
        }
    });
    Definition::new(
        NAME.into(),
        "Report a problem to the application without ending this run.".into(),
        schema.as_object().ok_or(CatalogError::Schema)?.clone(),
        false,
        ResultBudget::new(128, 128)?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn report_problem_validates_category_and_utf8_bytes() {
        definition().unwrap();
        let input = |message: &str| json!({"category":"environment","message":message});
        assert!(parse(&input(&"é".repeat(512))).is_some());
        for invalid in [
            input(&"é".repeat(513)),
            input("  "),
            input("\0"),
            json!({"category":"unknown","message":"missing"}),
        ] {
            assert!(parse(&invalid).is_none());
        }
    }
}
