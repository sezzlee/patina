use super::workflow_definition;
use patina_contracts::ApplicationId;
use serde_json::json;
use uuid::Uuid;

#[test]
fn user_catalog_mixed_page_preserves_the_byte_budget_and_replays() {
    let text = json!({"tools":[{"ref":"a","description":"private".repeat(15)},
        {"ref":"b","description":"İstanbul 東京"}]})
    .to_string();
    let budget = text.len();
    let stored = super::deferred_page(text, &["a"].into()).unwrap();
    assert_eq!(stored.len(), budget);
    let replay: serde_json::Value =
        serde_json::from_str(stored.strip_prefix(super::PRIVATE_PAGE).unwrap()).unwrap();
    assert_eq!(replay["tools"][0], json!({"gatewayRef":"a"}));
    assert_eq!(replay["tools"][1]["description"], "İstanbul 東京");
}

#[test]
fn sibling_steps_get_distinct_references_even_for_identical_pins() {
    let app = ApplicationId(Uuid::now_v7());
    let snapshot = Uuid::now_v7();
    let target = json!({"name":"quote","digest":"same","identity":{"type":"inline","digest":"same"},
        "body":{"inputSchema":{},"outputSchema":{}}});
    let reference = |session| {
        workflow_definition(app, session, snapshot, 0, &target)
            .unwrap()
            .remote()
            .unwrap()
            .reference
            .clone()
    };
    let left = Some(Uuid::now_v7());
    assert_ne!(reference(left), reference(Some(Uuid::now_v7())));
    assert_ne!(reference(left), reference(None));
}
