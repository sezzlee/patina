use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use super::*;

fn submission() -> Value {
    json!({
        "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"agent","id":"review","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":"review-2","revision":3}}},"prompt":["Review"]}}},
        "limits":{"maxInvocations":1000,"maxParallel":64},"deadlineAt":"2026-12-13T00:00:00Z"
    })
}

fn round_trip<T: DeserializeOwned + Serialize>(wire: &Value) -> Result<(), serde_json::Error> {
    let parsed: T = serde_json::from_value(wire.clone())?;
    assert_eq!(serde_json::to_value(parsed)?, *wire);
    Ok(())
}

#[test]
fn submission_defaults_and_strict_profile_selection() -> Result<(), Box<dyn std::error::Error>> {
    let mut wire = submission();
    let request: SubmitWorkflowRequest = serde_json::from_value(wire.clone())?;
    request.validate()?;
    wire["input"] = Value::Null;
    wire["limits"]["maxAttempts"] = json!(2);
    wire["definition"]["definition"]["root"]["gateway"] = json!(false);
    wire["definition"]["definition"]["root"]["onFailure"] = json!("fail");
    assert_eq!(serde_json::to_value(&request)?, wire);
    for id in ["", "-leading", "UPPER", "a_b", &"a".repeat(64)] {
        wire["definition"]["definition"]["root"]["agent"]["definition"]["profile"]["id"] =
            json!(id);
        let parsed: SubmitWorkflowRequest = serde_json::from_value(wire.clone())?;
        assert_eq!(parsed.validate().unwrap_err().path, "definition.root.agent");
    }
    for (field, value) in [
        ("profileRevision", json!(0)),
        ("profileRevision", Value::Null),
        ("routeId", json!("old")),
        ("label", Value::Null),
    ] {
        let mut invalid = submission();
        invalid["definition"]["definition"]["root"][field] = value;
        assert!(serde_json::from_value::<SubmitWorkflowRequest>(invalid).is_err());
    }
    Ok(())
}

#[test]
fn submission_serialization_omits_gateway_token() -> Result<(), serde_json::Error> {
    let token = "abcdefghijklmnop";
    let mut wire = submission();
    wire["gatewayScopeId"] = json!("99000000-0000-4000-8000-000000000001");
    wire["toolGateway"] = json!({
        "mode": "fenced-v1", "token": token, "grantGeneration": 1, "productFence": 2
    });
    let request: SubmitWorkflowRequest = serde_json::from_value(wire)?;
    assert!(request.tool_gateway.is_some());
    let serialized = serde_json::to_value(&request)?;
    assert!(serialized.get("toolGateway").is_none());
    assert!(!serialized.to_string().contains(token));
    Ok(())
}

#[test]
fn submission_digest_binds_content_and_fence_but_not_the_replaceable_token()
-> Result<(), Box<dyn std::error::Error>> {
    let mut wire = submission();
    let digest = |wire: &Value| -> Result<_, serde_json::Error> {
        workflow_digest(&serde_json::from_value(wire.clone())?)
    };
    wire["input"] = json!(1);
    let integer = digest(&wire)?;
    wire["input"] = json!(1.0);
    assert_ne!(digest(&wire)?, integer);
    wire["input"] = serde_json::from_str(r#"{"b":[{"z":2,"a":1}],"a":9007199254740993}"#)?;
    let plain = digest(&wire)?;
    wire["input"] = serde_json::from_str(r#"{"a":9007199254740993,"b":[{"a":1,"z":2}]}"#)?;
    wire["limits"]["maxAttempts"] = json!(2);
    assert_eq!(digest(&wire)?, plain);
    wire["input"]["a"] = json!(9_007_199_254_740_992_u64);
    assert_ne!(digest(&wire)?, plain);
    let no_grant = digest(&wire)?;
    wire["gatewayScopeId"] = json!("99000000-0000-4000-8000-000000000001");
    wire["toolGateway"] =
        json!({"mode":"fenced-v1","token":"abcdefghijklmnop","grantGeneration":1,"productFence":2});
    let fenced = digest(&wire)?;
    assert_ne!(fenced, no_grant);
    wire["toolGateway"]["token"] = json!("1234567890123456");
    assert_eq!(digest(&wire)?, fenced);
    wire["toolGateway"]["catalogDigest"] = json!("a".repeat(64));
    assert_ne!(digest(&wire)?, fenced);
    let pinned = digest(&wire)?;
    wire["gatewayScopeId"] = json!("99000000-0000-4000-8000-000000000002");
    assert_ne!(digest(&wire)?, pinned);
    let fenced = digest(&wire)?;
    for field in ["productFence", "grantGeneration"] {
        let mut changed = wire.clone();
        changed["toolGateway"][field] = json!(3);
        assert_ne!(digest(&changed)?, fenced);
    }
    let request = serde_json::from_value(wire)?;
    assert!(!serialize_workflow_digest(&request)?.contains("1234567890123456"));
    Ok(())
}

#[test]
fn submission_rejects_out_of_bounds_limits_input_and_gateway() -> Result<(), serde_json::Error> {
    for (field, maximum) in [
        ("maxAttempts", 5),
        ("maxParallel", 64),
        ("maxInvocations", 1000),
    ] {
        for value in [0, maximum + 1] {
            let mut wire = submission();
            wire["limits"][field] = json!(value);
            let request: SubmitWorkflowRequest = serde_json::from_value(wire)?;
            assert_eq!(
                request.validate().unwrap_err().path,
                format!("limits.{field}")
            );
        }
    }
    let mut wire = submission();
    wire["definition"]["definition"]["root"]["gateway"] = json!(true);
    let request: SubmitWorkflowRequest = serde_json::from_value(wire.clone())?;
    assert_eq!(request.validate().unwrap_err().path, "toolGateway");
    wire["gatewayScopeId"] = json!("99000000-0000-4000-8000-000000000001");
    wire["toolGateway"] =
        json!({"mode":"fenced-v1","token":"short","grantGeneration":1,"productFence":2});
    let request: SubmitWorkflowRequest = serde_json::from_value(wire)?;
    assert_eq!(request.validate().unwrap_err().path, "toolGateway.token");
    assert!(validate_workflow_input(&json!("é".repeat(131_071))).is_ok());
    assert!(validate_workflow_input(&json!("é".repeat(131_072))).is_err());
    Ok(())
}

#[test]
fn workflow_input_limit_counts_json_string_quotes() {
    assert!(validate_workflow_input(&Value::String("x".repeat(262_142))).is_ok());
    assert_eq!(
        validate_workflow_input(&Value::String("x".repeat(262_143)))
            .unwrap_err()
            .path,
        "input"
    );
}

#[test]
fn workflow_schema_limit_counts_canonical_numbers() -> Result<(), Box<dyn std::error::Error>> {
    let mut schema =
        serde_json::from_value::<serde_json::Map<String, Value>>(json!({"const":1.0,"title":""}))?;
    let padding = 65_536 - r#"{"const":1,"title":""}"#.len();
    schema.insert("title".into(), Value::String("x".repeat(padding)));
    validate_workflow_output_schema(&schema)?;
    schema.insert("title".into(), Value::String("x".repeat(padding + 1)));
    assert!(validate_workflow_output_schema(&schema).is_err());
    Ok(())
}

#[test]
fn dependency_names_do_not_hide_schemas_or_turn_property_lists_into_schemas()
-> Result<(), Box<dyn std::error::Error>> {
    for name in ["default", "enum", "const", "examples"] {
        let schema = serde_json::from_value(json!({
            "$schema":"http://json-schema.org/draft-07/schema#",
            "dependencies":{(name):{"properties":{"name":{"pattern":"^x$"}}}}
        }))?;
        assert_eq!(
            validate_workflow_output_schema(&schema).unwrap_err().path,
            "outputSchema"
        );
    }
    let schema = serde_json::from_value(json!({
        "definitions":{"x":{"dependencies":{"default":{"type":"integer"},"pattern":["$ref","const"]}}},
        "$ref":"#/definitions/x/dependencies/default"
    }))?;
    validate_workflow_output_schema(&schema)?;
    Ok(())
}

#[test]
fn output_schema_distinguishes_keywords_from_names_and_data()
-> Result<(), Box<dyn std::error::Error>> {
    let mut wire = submission();
    wire["definition"]["definition"]["root"]["outputSchema"] = json!({"properties":{"pattern":{"enum":[{"pattern":"text"}]}},"$defs":{"patternProperties":{"type":"string"}}});
    serde_json::from_value::<SubmitWorkflowRequest>(wire.clone())?.validate()?;
    for schema in [
        json!({"properties":{"code":{"pattern":"x"}}}),
        json!({"allOf":[{"patternProperties":{}}]}),
        json!({"$defs":{"nested":{"items":{"pattern":"x"}}}}),
        json!({"title":"x".repeat(65536)}),
    ] {
        wire["definition"]["definition"]["root"]["outputSchema"] = schema;
        let request: SubmitWorkflowRequest = serde_json::from_value(wire.clone())?;
        assert_eq!(
            request.validate().unwrap_err().path,
            "definition.root.outputSchema"
        );
    }
    Ok(())
}

#[test]
fn output_schema_references_cannot_reach_uninspected_data() -> Result<(), serde_json::Error> {
    for schema in [
        json!({"examples":[{"pattern":"(a+)+$"}],"$ref":"#/examples/0"}),
        json!({"$defs":{"x":{"pattern":"x"}},"$ref":"#/$defs/x"}),
        json!({"$defs":{"x":{"const":{"pattern":"x"}}},"$ref":"#/$defs/x/const"}),
        json!({"$defs":{"x":{"dependencies":{"default":{"const":{"pattern":"x"}}}}},"$ref":"#/$defs/x/dependencies/default/const"}),
        json!({"$defs":{"x":{"dependencies":{"foo":{}}}},"$ref":"#/$defs/x/dependencies"}),
        json!({"$defs":{"x":{"default":{"pattern":"x"}}},"$ref":"#/$defs/x%2Fdefault"}),
        json!({"enum":[{"pattern":"x"}],"$dynamicRef":"#/enum/0"}),
        json!({"$ref":"https://example.invalid/x"}),
        json!({"$dynamicAnchor":"x"}),
        json!({"$recursiveRef":"#"}),
    ] {
        let fields = serde_json::from_value(schema)?;
        assert_eq!(
            validate_workflow_output_schema(&fields).unwrap_err().path,
            "outputSchema"
        );
    }
    Ok(())
}

#[test]
fn definition_enforces_node_expression_and_byte_bounds() -> Result<(), serde_json::Error> {
    let check = |root: Value| -> Result<_, serde_json::Error> {
        Ok(serde_json::from_value::<WorkflowDefinition>(
            json!({"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":root}),
        )?
        .validate())
    };
    let mut root = json!({"kind":"value","id":"leaf","value":{"kind":"literal","value":null}});
    let mut expression = root["value"].clone();
    for index in 0..=16 {
        root = json!({"kind":"sequence","id":format!("s{index}"),"steps":[root]});
        expression = json!({"kind":"not","of":expression});
        if index == 15 {
            assert!(check(root.clone())?.is_ok());
        }
    }
    assert!(check(root)?.is_err());
    assert!(check(json!({"kind":"value","id":"out","value":expression}))?.is_err());
    let groups: Vec<_> = (0..4).map(|group| {
        let steps: Vec<_> = (0..64).map(|index| json!({"kind":"value","id":format!("node{group}_{index}"),"value":{"kind":"literal","value":0}})).collect();
        json!({"id":format!("group{group}"),"kind":"sequence","steps":steps})
    }).collect();
    assert!(check(json!({"kind":"parallel","id":"root","branches":groups}))?.is_err());
    assert_eq!(
        check(
            json!({"kind":"value","id":"out","value":{"kind":"literal","value":"x".repeat(262_144)}})
        )?
        .unwrap_err()
        .path,
        "definition"
    );
    Ok(())
}

#[test]
fn status_invocations_and_events_keep_required_nullable_fields_and_tags()
-> Result<(), serde_json::Error> {
    let id = "019ae9fe-1111-7777-8888-123456789012";
    let time = "2026-12-13T00:00:00Z";
    let mut workflow = json!({"executionPolicyVersion":"root-ledger-v2","id":id,"deadlineAt":time,"createdAt":time,"updatedAt":time,"lastEventSeq":1,
        "invocations":{"pending":0,"running":0,"succeeded":1,"failed":0},"usage":{"inputTokens":null,"outputTokens":42},"status":"succeeded","result":null});
    round_trip::<Workflow>(&workflow)?;
    workflow["status"] = json!("running");
    assert!(serde_json::from_value::<Workflow>(workflow).is_err());
    let mut page = json!({"invocations":[{"path":"main/read","ordinal":1,"nodeId":"read","profileId":"worker","profileRevision":2,
        "status":"failed","attempts":1,"label":null,"phase":null,"runId":id,"pendingInputs":[],"failure":{"code":"provider_timeout","message":"timeout"}}],"nextAfter":null});
    round_trip::<ListWorkflowInvocationsResponse>(&page)?;
    page["invocations"][0]["profileId"] = json!("INVALID");
    assert!(serde_json::from_value::<ListWorkflowInvocationsResponse>(page).is_err());
    round_trip::<ListWorkflowEventsResponse>(&json!({"events":[
        {"v":1,"workflowId":id,"seq":1,"at":time,"type":"workflow.started"},
        {"v":1,"workflowId":id,"seq":2,"at":time,"type":"invocation.started","path":"read","attempt":1,"runId":id},
        {"v":1,"workflowId":id,"seq":3,"at":time,"type":"invocation.failed","path":"read","attempt":1,"code":"output_invalid"},
        {"v":1,"workflowId":id,"seq":4,"at":time,"type":"workflow.failed","failure":{"path":"read","code":"invocation_failed","message":"failed"}}
    ]}))?;
    let query: WorkflowPageQuery = serde_json::from_value(json!({}))?;
    assert_eq!((query.after, query.limit), (0, 200));
    for limit in [0, 1, 500, 501] {
        assert_eq!(
            WorkflowPageQuery { limit, ..query }.validate().is_ok(),
            (1..=500).contains(&limit)
        );
    }
    Ok(())
}
