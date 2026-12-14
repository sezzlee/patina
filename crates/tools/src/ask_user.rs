use crate::{CatalogError, Definition, ResultBudget};
use patina_contracts::v1::Question;
use serde::Deserialize;
use serde_json::{Value, json};

pub const NAME: &str = "ask_user";
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    questions: Vec<Question>,
}

#[must_use]
pub fn parse(input: &Value) -> Option<Vec<Question>> {
    let questions = Batch::deserialize(input).ok()?.questions;
    let valid =
        |text: &str, limit| !text.trim().is_empty() && text.len() <= limit && !text.contains('\0');
    ((1..=4).contains(&questions.len())
        && questions.iter().all(|item| match item {
            Question::Text { question } => valid(question, 2048),
            Question::Choice {
                question, options, ..
            } => {
                valid(question, 2048)
                    && (2..=4).contains(&options.len())
                    && options.iter().enumerate().all(|(index, option)| {
                        valid(&option.id, 64)
                            && valid(&option.label, 256)
                            && !options[..index].iter().any(|prior| prior.id == option.id)
                    })
            }
        }))
    .then_some(questions)
}

pub fn definition() -> Result<Definition, CatalogError> {
    let question = json!({"type": "string", "minLength": 1, "maxLength": 2048});
    let option = json!({
        "type": "object", "required": ["id", "label"], "additionalProperties": false,
        "properties": {
            "id": {"type": "string", "minLength": 1, "maxLength": 64},
            "label": {"type": "string", "minLength": 1, "maxLength": 256}
        }
    });
    let text = json!({
        "type": "object", "additionalProperties": false, "required": ["kind", "question"],
        "properties": {"kind": {"const": "text"}, "question": question}
    });
    let choice = json!({
        "type": "object", "additionalProperties": false,
        "required": ["kind", "question", "options", "multiple"],
        "properties": {
            "kind": {"const": "choice"}, "question": question, "multiple": {"type": "boolean"},
            "options": {"type": "array", "minItems": 2, "maxItems": 4, "items": option}
        }
    });
    let schema = json!({
        "type": "object", "required": ["questions"], "additionalProperties": false,
        "properties": {"questions": {
            "type": "array", "minItems": 1, "maxItems": 4, "items": {"oneOf": [text, choice]}
        }}
    });
    Definition::new(
        NAME.into(),
        "Ask the user for missing information. Answers come back in order. A reply is not permission to perform a write.".into(),
        schema.as_object().ok_or(CatalogError::Schema)?.clone(),
        false,
        ResultBudget::new(128 * 1024, 128)?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_batches_before_opening_any_inputs() {
        let text = json!({"kind":"text","question":"Where?"});
        let choice = |ids: &[&str]| {
            json!({
                "kind":"choice","question":"Which?","multiple":true,
                "options":ids.iter().map(|id| json!({"id":id,"label":id})).collect::<Vec<_>>()
            })
        };
        for questions in [
            json!([]),
            json!(vec![&text; 5]),
            json!([text,{"kind":"url","question":"Where?"}]),
            json!([{"kind":"text","question":" "}]),
            json!([{"kind":"text","question":"Hi","schema":{}}]),
            json!([choice(&["one"])]),
            json!([choice(&["one", "one"])]),
            json!([choice(&["one", "two", "three", "four", "five"])]),
        ] {
            assert!(parse(&json!({"questions":questions})).is_none());
        }
        let batch = json!({"questions":[text,text,text,choice(&["one","two","three","four"])]});
        assert_eq!(parse(&batch).unwrap().len(), 4);
    }
}
