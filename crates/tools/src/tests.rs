use serde_json::json;

use super::*;

fn definition(name: &str) -> Result<Definition, CatalogError> {
    let schema = json!({
        "type": "object",
        "properties": {"path": {"type": "string"}, "limit": {"type": "integer"}},
        "required": ["path"],
        "additionalProperties": false
    });
    Definition::new(
        name.into(),
        "Read an example.".into(),
        schema.as_object().unwrap().clone(),
        false,
        ResultBudget::new(64, 64).unwrap(),
    )
}

#[test]
fn catalog_validates_the_schema_it_advertises() {
    let catalog = Catalog::new([definition("read_file").unwrap()]).unwrap();
    let definition = catalog.get("read_file").unwrap();
    assert!(definition.accepts(&json!({"path": "example"})));
    assert!(definition.accepts(&json!({"path": "example", "limit": 3})));
    for invalid in [
        json!(null),
        json!({}),
        json!({"path": 7}),
        json!({"path": "example", "limit": "3"}),
        json!({"path": "example", "extra": true}),
    ] {
        assert!(!definition.accepts(&invalid));
    }
    let tools = catalog.provider_tools();
    assert_eq!(tools[0].name, "read_file");
    assert_eq!(tools[0].input_schema["additionalProperties"], false);
    assert!(Catalog::default().provider_tools().is_empty());
}

#[test]
fn catalog_rejects_invalid_and_duplicate_names() {
    for name in ["", "Read", "7read", "read-file", "café", &"a".repeat(65)] {
        assert!(matches!(definition(name), Err(CatalogError::Name)));
    }
    assert!(definition(&"a".repeat(64)).is_ok());
    assert!(matches!(
        Catalog::new([
            definition("read_file").unwrap(),
            definition("read_file").unwrap()
        ]),
        Err(CatalogError::Duplicate)
    ));
}

#[test]
fn result_budgets_preserve_utf8_and_count_escaped_event_bytes() {
    let budget = ResultBudget::new(22, 22).unwrap();
    let model = budget.model_text(&"😀".repeat(12));
    assert_eq!(model, format!("😀😀{TRUNCATED}"));
    assert!(model.len() <= 22);
    let public = budget.event_text(&"\n\u{001f}".repeat(12));
    assert!(public.ends_with(TRUNCATED));
    assert!(serde_json::to_vec(&public).unwrap().len() <= 22);
    assert_eq!(budget.event_text("safe"), "safe");
    assert!(matches!(
        ResultBudget::new(1, 22),
        Err(CatalogError::Budget)
    ));
    assert!(matches!(
        ResultBudget::new(22, 1),
        Err(CatalogError::Budget)
    ));
}

#[test]
fn every_tool_constant_is_a_published_builtin() {
    use patina_contracts::v1::{ToolDeclaration, ToolEventName, builtin_tool};
    for name in [
        crate::box_tools::READ,
        crate::box_tools::GREP,
        crate::box_tools::GLOB,
        crate::box_tools::WRITE,
        crate::box_tools::EDIT,
        crate::box_tools::BASH,
        crate::box_tools::JOB_STATUS,
        crate::box_tools::JOB_WAIT,
        crate::box_tools::JOB_STOP,
        crate::team::NAME,
        crate::ask_user::NAME,
        crate::delegate::NAME,
        crate::children::NAME,
        crate::problem::NAME,
        crate::plans::READ,
        crate::plans::AMEND,
        crate::plans::START,
        crate::mcp::discovery::SEARCH,
        crate::mcp::discovery::CALL,
    ] {
        assert!(
            builtin_tool(name).is_some(),
            "{name} is not in BUILTIN_TOOLS"
        );
    }
    let call = builtin_tool(crate::mcp::discovery::CALL).unwrap();
    assert_eq!(call.event_name, ToolEventName::Target);
    assert_eq!(
        builtin_tool(crate::mcp::discovery::SEARCH)
            .unwrap()
            .declared,
        ToolDeclaration::Always
    );
}
