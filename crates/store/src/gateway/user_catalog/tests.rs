use super::*;
use patina_contracts::ApplicationId;
use serde_json::json;

#[test]
fn user_catalog_reference_rejects_foreign_scope_and_changed_definitions() {
    let scope = ActorScope {
        application_id: ApplicationId(uuid::Uuid::nil()),
        tenant_id: "tenant",
        actor_id: "actor",
    };
    let original = json!({"name":"records.get","description":"read-sentinel","inputSchema":{"type":"object","additionalProperties":false},
        "sourceId":"records","connectionId":"one","authorizationRevision":"v1","effect":"read"});
    let bind = |scope, registration, value| {
        BoundTool::bind(scope, registration, serde_json::from_value(value).unwrap())
            .unwrap()
            .reference
    };
    let expected = "bc57590804447b50027b54bb20b52c7967353cd3837638d140aaab1d59c11315";
    assert_eq!(bind(scope, 7, original.clone()), expected);
    for other in [
        ActorScope {
            actor_id: "other",
            ..scope
        },
        ActorScope {
            tenant_id: "other",
            ..scope
        },
        ActorScope {
            application_id: ApplicationId(uuid::Uuid::now_v7()),
            ..scope
        },
    ] {
        assert_ne!(bind(other, 7, original.clone()), expected);
    }
    assert_ne!(bind(scope, 8, original.clone()), expected);
    for (field, value) in [
        ("sourceId", json!("other")),
        ("connectionId", json!("two")),
        ("authorizationRevision", json!("v2")),
        ("description", json!("other")),
        ("name", json!("records.new")),
        ("effect", json!("write")),
        ("inputSchema", json!({"type":"object"})),
        ("outputSchema", json!({"type":"object"})),
    ] {
        let mut changed = original.clone();
        changed[field] = value;
        assert_ne!(bind(scope, 7, changed), expected, "{field}");
    }
}

#[test]
fn user_catalog_rules_deny_first_and_separate_writes_from_anchored_reads() {
    let rules: CatalogRules = serde_json::from_value(json!({
        "deny":[{"exact":"records.secret"},{"prefix":"admin."}],
        "read":[{"prefix":"records."},{"exact":"admin.get"}],
        "write":[{"exact":"records.set"},{"exact":"records.secret"}]
    }))
    .unwrap();
    assert!(rules.allows("records.get", false));
    assert!(rules.allows("records.set", true));
    for (name, write) in [
        ("records.get", true),
        ("xrecords.get", false),
        ("records.secret", false),
        ("records.secret", true),
        ("admin.get", false),
        ("records.set.other", true),
    ] {
        assert!(!rules.allows(name, write));
    }
    for write in [true, false] {
        assert!(!CatalogRules::default().allows("records.get", write));
    }
}
