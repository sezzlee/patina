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
    let valid_question = |question: &str, header: Option<&str>| {
        valid(question, 2048)
            && header.is_none_or(|h| {
                !h.trim().is_empty() && h.chars().count() <= 12 && !h.contains('\0')
            })
    };
    ((1..=4).contains(&questions.len())
        && questions.iter().all(|item| match item {
            Question::Text { question, header } => valid_question(question, header.as_deref()),
            Question::Choice {
                question,
                header,
                options,
                ..
            } => {
                valid_question(question, header.as_deref())
                    && (2..=5).contains(&options.len())
                    && options.iter().filter(|o| o.recommended).count() <= 1
                    && options.iter().enumerate().all(|(index, option)| {
                        valid(&option.id, 64)
                            && valid(&option.label, 256)
                            && option.description.as_deref().is_none_or(|d| valid(d, 512))
                            && !options[..index].iter().any(|prior| prior.id == option.id)
                    })
            }
        }))
    .then_some(questions)
}

pub fn definition() -> Result<Definition, CatalogError> {
    let header = json!({"type": "string", "minLength": 1, "maxLength": 12,
        "description": "Short heading for the question."});
    let question = json!({"type": "string", "minLength": 1, "maxLength": 2048});
    let option = json!({
        "type": "object", "required": ["id", "label"], "additionalProperties": false,
        "properties": {
            "id": {"type": "string", "minLength": 1, "maxLength": 64},
            "label": {"type": "string", "minLength": 1, "maxLength": 256},
            "description": {"type": "string", "minLength": 1, "maxLength": 512,
                "description": "Explain this option in at most 512 UTF-8 bytes."},
            "recommended": {"type": "boolean",
                "description": "Suggest at most one option per question. It is never preselected."}
        }
    });
    let text = json!({
        "type": "object", "additionalProperties": false, "required": ["kind", "question"],
        "properties": {"kind": {"const": "text"}, "question": question, "header": header}
    });
    let choice = json!({
        "type": "object", "additionalProperties": false,
        "required": ["kind", "question", "options", "multiple"],
        "properties": {
            "kind": {"const": "choice"}, "question": question, "header": header, "multiple": {"type": "boolean"},
            "allowOther": {"type": "boolean",
                "description": "Enable only when a free-text alternative makes sense."},
            "options": {"type": "array", "minItems": 2, "maxItems": 5, "items": option}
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
        let mut rich = choice(&["one", "two", "three", "four", "five"]);
        rich["header"] = json!("ü".repeat(12));
        rich["allowOther"] = json!(true);
        rich["options"][4]["description"] = json!("ü".repeat(256));
        rich["options"][4]["recommended"] = json!(true);
        let mut two_recommendations = rich.clone();
        two_recommendations["options"][0]["recommended"] = json!(true);
        let mut too_long = rich.clone();
        too_long["options"][0]["description"] = json!("ü".repeat(257));
        for questions in [
            json!([]),
            json!(vec![&text; 5]),
            json!([text,{"kind":"url","question":"Where?"}]),
            json!([{"kind":"text","question":" "}]),
            json!([{"kind":"text","question":"Hi","schema":{}}]),
            json!([choice(&["one"])]),
            json!([choice(&["one", "one"])]),
            json!([choice(&["one", "two", "three", "four", "five", "six"])]),
            json!([text, two_recommendations]),
            json!([too_long]),
            json!([{"kind":"text","question":"Where?","header":"a".repeat(13)}]),
            json!([{"kind":"text","question":"Where?","allowOther":true}]),
        ] {
            assert!(parse(&json!({"questions":questions})).is_none());
        }
        let batch = json!({"questions":[text,text,{"kind":"text","header":"City","question":"Where?"},rich]});
        assert!(definition().unwrap().accepts(&batch));
        assert_eq!(json!(parse(&batch).unwrap()), batch["questions"]);
    }
}
