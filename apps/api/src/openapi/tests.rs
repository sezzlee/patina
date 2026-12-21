use std::{collections::BTreeSet, fs, path::Path};

use patina_contracts::{
    RunId,
    v1::{AllocationPolicy, RunEvent, SessionFile, SubmitRunRequest},
};
use serde_json::{Value, json};

use super::document;

const ID: &str = "019b0000-0000-7000-8000-000000000001";
const TIMESTAMP: &str = "2026-12-07T01:02:03.000Z";

#[test]
fn openapi_fixture_strict_request() -> Result<(), Box<dyn std::error::Error>> {
    let doc = serde_json::to_value(document()?)?;
    let schema = &doc["components"]["schemas"]["AllocationPolicy"];
    assert_eq!(doc["openapi"], "3.1.0");
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(schema["properties"]["maxAttemptCharge"]["minimum"], 1);
    let mut value = json!({
        "revision": 1, "ceiling": 100, "maxAttemptCharge": 10, "inputTokenRate": 1,
        "outputTokenRate": 1, "declaredProviderOvershoot": 0, "revoked": false
    });
    serde_json::from_value::<AllocationPolicy>(value.clone())?;
    value["futureKey"] = json!(true);
    assert!(serde_json::from_value::<AllocationPolicy>(value).is_err());
    let schemas = &doc["components"]["schemas"];
    assert_eq!(schemas["SubmitRunRequest"]["additionalProperties"], false);
    assert_eq!(schemas["RunInputText"]["additionalProperties"], false);
    assert!(
        serde_json::from_value::<SubmitRunRequest>(json!({
            "input": {"kind":"text","text":"hello","futureKey":true}
        }))
        .is_err()
    );
    assert_eq!(
        schemas["SubmitRunRequest"]["properties"]["limits"],
        json!({"$ref":"#/components/schemas/RunLimits"})
    );
    assert!(
        serde_json::from_value::<SubmitRunRequest>(json!({
            "input":{"kind":"text","text":"hello"},"limits":null
        }))
        .is_err()
    );
    Ok(())
}

#[test]
fn openapi_fixture_nullable_response_and_uuid() -> Result<(), Box<dyn std::error::Error>> {
    let doc = serde_json::to_value(document()?)?;
    let schemas = &doc["components"]["schemas"];
    let file = &schemas["SessionFile"];
    assert_eq!(schemas["RunId"]["type"], "string");
    assert_eq!(schemas["RunId"]["format"], "uuid");
    assert!(
        file["required"]
            .as_array()
            .is_some_and(|fields| fields.contains(&json!("runId")))
    );
    assert!(
        file["properties"]["runId"]["oneOf"]
            .as_array()
            .is_some_and(|branches| {
                branches.contains(&json!({"type": "null"}))
                    && branches.contains(&json!({"$ref": "#/components/schemas/RunId"}))
            })
    );
    assert_ne!(file["additionalProperties"], false);
    let mut value = json!({
        "path": "note.txt", "size": 3, "sha256": "a".repeat(64), "origin": "application",
        "runId": null, "updatedAt": TIMESTAMP, "futureKey": true
    });
    let parsed: SessionFile = serde_json::from_value(value.clone())?;
    assert!(serde_json::to_value(parsed)?["runId"].is_null());
    value
        .as_object_mut()
        .expect("fixture object")
        .remove("runId");
    assert!(serde_json::from_value::<SessionFile>(value).is_err());
    Ok(())
}

#[test]
fn openapi_fixture_terminal_discriminator() -> Result<(), Box<dyn std::error::Error>> {
    let doc = serde_json::to_value(document()?)?;
    let schemas = &doc["components"]["schemas"];
    let union = &schemas["RunEvent"];
    assert_eq!(union["discriminator"]["propertyName"], "type");
    let cases = [
        json!({"workflowId":ID,"toolCallId":ID}),
        json!({"workflowId":ID,"toolCallId":ID,"status":"succeeded"}),
        json!({"messageId": ID, "sequence": 1}),
        json!({"messageId": ID, "sequence": 1, "step": 3}),
        json!({"kind": "unchanged_round", "action": "stop", "step": 5}),
        json!({"result": {"kind": "text", "text": "ok"}, "contextTrimmed": {"turnsDropped": 1, "toolResultsShortened": 0}}),
        json!({"failure": {"code": "provider_error", "message": "provider failed"}}),
        json!({}),
        json!({"toolCallId": ID, "reservedCredits": 0}),
        json!({"toolCallId": ID, "executionNodeId": ID}),
        json!({"toolCallId": ID, "status": "succeeded", "durationMs": 1, "costCredits": 0}),
    ];
    let id: RunId = serde_json::from_value(json!(ID))?;
    let events = [
        ("workflow.call.started", "RunEventWorkflowCallStarted"),
        ("workflow.call.completed", "RunEventWorkflowCallCompleted"),
        ("message.queued", "RunEventMessageQueued"),
        ("message.applied", "RunEventMessageApplied"),
        ("anomaly.detected", "RunEventAnomalyDetected"),
        ("run.succeeded", "RunEventRunSucceeded"),
        ("run.failed", "RunEventRunFailed"),
        ("run.cancelled", "RunEventRunCancelled"),
        ("subagent.started", "RunEventSubagentStarted"),
        ("subagent.started", "RunEventSubagentStarted"),
        ("subagent.finished", "RunEventSubagentFinished"),
    ];
    for ((tag, name), payload) in events.into_iter().zip(cases) {
        let reference = format!("#/components/schemas/{name}");
        assert_eq!(union["discriminator"]["mapping"][tag], reference);
        assert!(
            union["oneOf"]
                .as_array()
                .is_some_and(|branches| { branches.contains(&json!({"$ref": reference})) })
        );
        assert_eq!(schemas[name]["properties"]["type"]["enum"], json!([tag]));
        assert_ne!(schemas[name]["additionalProperties"], false);
        let wire = serde_json::to_value(RunEvent::from_payload(
            id,
            1,
            TIMESTAMP.into(),
            tag,
            payload.clone(),
        )?)?;
        assert_eq!(wire["type"], tag);
        assert_eq!(wire["runId"], ID);
        for field in [
            "reservedCredits",
            "executionNodeId",
            "costCredits",
            "messageId",
            "sequence",
            "step",
            "kind",
            "action",
            "contextTrimmed",
        ] {
            assert_eq!(wire.get(field), payload.get(field));
        }
        for required in schemas[name]["required"]
            .as_array()
            .expect("required event fields")
        {
            assert!(wire.get(required.as_str().expect("field name")).is_some());
        }
    }
    let mapping = union["discriminator"]["mapping"]
        .as_object()
        .expect("event mapping");
    assert_eq!(mapping.len(), 32);
    assert_eq!(
        mapping["problem.reported"],
        "#/components/schemas/RunEventProblemReported"
    );
    assert_eq!(
        mapping["context.compacted"],
        "#/components/schemas/RunEventContextCompacted"
    );
    for (name, field) in [
        ("RunEventTextDelta", "partId"),
        ("RunEventCitation", "sourceId"),
        ("RunEventContextCompacted", "phase"),
        ("RunEventToolRequested", "toolCallId"),
        ("RunEventMcpProgress", "toolCallId"),
        ("RunEventInputRequested", "inputId"),
        ("RunEventInputResolved", "resolution"),
        ("RunEventRunStarted", "profileId"),
        ("RunEventUsageReported", "profileRevision"),
    ] {
        let properties = schemas[name]["properties"].as_object().expect(name);
        assert!(properties.contains_key(field));
        assert!(!properties.contains_key("contextTrimmed"));
    }
    Ok(())
}

#[test]
fn openapi_workflow_agent_accepts_its_tag_and_uses_wire_field_names()
-> Result<(), Box<dyn std::error::Error>> {
    let spec = serde_json::to_value(document()?)?;
    let schemas = &spec["components"]["schemas"];
    assert_eq!(
        schemas["SubmitWorkflowRequest"]["properties"]["toolGateway"]["$ref"],
        "#/components/schemas/FencedGrant"
    );
    let nodes = schemas["WorkflowNode"]["oneOf"]
        .as_array()
        .expect("node union");
    for (kind, field) in [
        ("agent", "agent"),
        ("tool", "maxOutputBytes"),
        ("map", "maxItems"),
        ("repeat", "maxRounds"),
        ("if", "whenTrue"),
        ("if", "whenFalse"),
    ] {
        assert!(
            nodes
                .iter()
                .any(|node| node["properties"]["kind"]["enum"][0] == kind
                    && node["properties"].get(field).is_some()),
            "{kind}.{field}"
        );
    }
    let events = schemas["WorkflowEventBody"]["oneOf"]
        .as_array()
        .expect("event union");
    for kind in [
        "input.requested",
        "input.resolved",
        "invocation.started",
        "invocation.succeeded",
    ] {
        let required = events
            .iter()
            .find(|event| event["properties"]["type"]["enum"][0] == kind)
            .expect("workflow event")["required"]
            .as_array()
            .expect("required fields");
        for field in [
            "path",
            "runId",
            if kind.starts_with("input.") {
                "inputId"
            } else {
                "attempt"
            },
        ] {
            assert!(required.iter().any(|name| name == field), "{kind}.{field}");
        }
    }
    Ok(())
}

#[test]
fn openapi_v1_route_parity() -> Result<(), Box<dyn std::error::Error>> {
    let spec = serde_json::to_value(document()?)?;
    let mut actual = BTreeSet::new();
    let mut ids = BTreeSet::new();
    for (path, item) in spec["paths"].as_object().expect("OpenAPI paths") {
        for (method, operation) in item.as_object().expect("OpenAPI path item") {
            if let Some(id) = operation.get("operationId").and_then(Value::as_str) {
                assert!(ids.insert(id), "duplicate operation ID {id}");
                actual.insert((method.as_str(), path.as_str()));
            }
        }
    }
    let inventory = crate::v1_route_inventory();
    let expected: BTreeSet<_> = inventory.iter().copied().collect();
    assert_eq!(
        inventory.len(),
        expected.len(),
        "duplicate route registration"
    );
    assert!(actual.remove(&("get", "/.well-known/patina-jwks.json")));
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
fn openapi_plan_publication_requires_the_actor_and_a_write_key_only_on_publish()
-> Result<(), Box<dyn std::error::Error>> {
    let spec = serde_json::to_value(document()?)?;
    let publication =
        &spec["paths"]["/v1/executions/{root_id}/plans/{plan_id}/publication"]["post"];
    let receipt =
        &spec["paths"]["/v1/executions/{root_id}/plans/{plan_id}/publications/{receipt_id}"]["get"];
    for (operation, write) in [(publication, true), (receipt, false)] {
        assert_eq!(operation["security"], json!([{"applicationKey":[]}]));
        let headers: Vec<_> = operation["parameters"]
            .as_array()
            .expect("parameters")
            .iter()
            .filter(|p| p["in"] == "header" && p["required"] == true)
            .map(|p| p["name"].as_str().expect("header name"))
            .collect();
        assert!(headers.contains(&"Patina-Actor") && headers.contains(&"Patina-Tenant"));
        assert_eq!(headers.contains(&"Idempotency-Key"), write);
    }
    Ok(())
}

#[test]
fn openapi_v1_operation_contracts() -> Result<(), Box<dyn std::error::Error>> {
    let spec = serde_json::to_value(document()?)?;
    let paths = &spec["paths"];
    let preview = &paths["/v1/executions/{root_id}/plans/{plan_id}/publication/preview"]["post"];
    assert_eq!(preview["security"], json!([{"applicationKey":[]}]));
    let headers: Vec<_> = preview["parameters"]
        .as_array()
        .expect("parameters")
        .iter()
        .filter(|p| p["in"] == "header" && p["required"] == true)
        .map(|p| &p["name"])
        .collect();
    assert_eq!(headers, ["Patina-Tenant", "Patina-Actor"]);
    assert_eq!(
        preview["requestBody"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/PreviewPlanPublication"
    );
    assert_eq!(
        preview["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/PlanPublicationPreview"
    );
    let allocation = &paths["/v1/workspaces/{tenant_id}/allocation"]["put"];
    assert_eq!(
        allocation["security"],
        json!([{"accountingKey":[]},{"allocationKey":[]}])
    );
    let reconcile = &paths["/v1/workspaces/{tenant_id}/runs/{run_id}/accounting"]["put"];
    assert_eq!(reconcile["security"], json!([{"accountingKey":[]}]));
    assert!(reconcile["responses"]["204"].get("content").is_none());
    assert_eq!(
        reconcile["responses"]["409"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/ErrorResponse"
    );

    let files = &paths["/v1/sessions/{session_id}/files"];
    assert_eq!(files["put"]["security"], json!([{"applicationKey":[]}]));
    let parameters = files["put"]["parameters"]
        .as_array()
        .expect("file parameters");
    for header in ["Patina-Tenant", "Patina-Actor"] {
        assert!(
            parameters
                .iter()
                .any(|p| p["in"] == "header" && p["name"] == header && p["required"] == true)
        );
    }
    let upload = &files["put"]["requestBody"]["content"]["application/octet-stream"]["schema"];
    let download = &paths["/v1/sessions/{session_id}/files/content"]["get"]["responses"]["200"]["content"]
        ["application/octet-stream"]["schema"];
    assert_eq!(upload["format"], "binary");
    assert_eq!(download, upload);

    for (path, component) in [
        ("/v1/runs/{run_id}/events", "RunEvent"),
        ("/v1/runs/{run_id}/ui-stream", "UiStreamChunk"),
    ] {
        let stream = &paths[path]["get"]["responses"]["200"]["content"]["text/event-stream"];
        assert_eq!(stream["schema"]["type"], "string");
        assert_eq!(
            stream["x-sse-data-schema"]["$ref"],
            format!("#/components/schemas/{component}")
        );
    }

    let schemas = &spec["components"]["schemas"];
    let chunk = &schemas["UiStreamChunkStart"]["properties"];
    assert_eq!(chunk["messageId"]["format"], "uuid");
    assert_eq!(
        chunk["messageMetadata"]["$ref"],
        "#/components/schemas/UiMessageMetadata"
    );
    assert_eq!(
        schemas["UiStreamChunk"]["discriminator"]["propertyName"],
        "type"
    );
    assert_references(&spec, &spec);
    Ok(())
}

pub(crate) fn assert_references(root: &Value, value: &Value) {
    match value {
        Value::Object(fields) => {
            if let Some(reference) = fields.get("$ref").and_then(Value::as_str)
                && let Some(pointer) = reference.strip_prefix('#')
            {
                assert!(root.pointer(pointer).is_some(), "unresolved {reference}");
            }
            for child in fields.values() {
                assert_references(root, child);
            }
        }
        Value::Array(items) => {
            for child in items {
                assert_references(root, child);
            }
        }
        _ => {}
    }
}

#[test]
fn openapi_v1_document_is_current() -> Result<(), Box<dyn std::error::Error>> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../openapi.json");
    let checked_in: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(path).expect("generate openapi.json with export-openapi"),
    )?;
    let exported = serde_json::to_value(document()?)?;
    assert!(
        checked_in == exported,
        "openapi.json has drifted. Regenerate it with export-openapi."
    );
    Ok(())
}

#[test]
fn openapi_plan_events_match_run_and_workflow_wire_fixtures()
-> Result<(), Box<dyn std::error::Error>> {
    use patina_contracts::v1::WorkflowEventBody;
    let spec = serde_json::to_value(document()?)?;
    let schemas = &spec["components"]["schemas"];
    let mapping = &schemas["RunEvent"]["discriminator"]["mapping"];
    let workflow = schemas["WorkflowEventBody"]["oneOf"]
        .as_array()
        .ok_or("workflow union")?;
    for (tag, fields) in [
        ("plan.created", json!({})),
        (
            "plan.amended",
            json!({"previousRevision":1,"affectedStepIds":["read"],"reservedBefore":1,"reservedAfter":2}),
        ),
        (
            "plan.stage.started",
            json!({"stageId":"research","groupId":ID,"stepIds":["read"]}),
        ),
        (
            "plan.step.completed",
            json!({"stepId":"read","outcome":"failed","failureCode":"provider_error"}),
        ),
        ("plan.completed", json!({"lastSuccessfulRevision":2})),
        ("plan.abandoned", json!({"reason":"unstarted_stages"})),
        ("plan.cancelled", json!({"reason":"owner_cancelled"})),
        (
            "plan.needs_attention",
            json!({"stepId":"read","operationId":ID}),
        ),
    ] {
        let mut payload =
            json!({"ownerNodeId":ID,"planId":ID,"revision":if tag=="plan.created"{1}else{2}});
        payload
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let event = RunEvent::from_payload(
            RunId(ID.parse()?),
            4,
            TIMESTAMP.into(),
            tag,
            payload.clone(),
        )?;
        assert!(!event.is_terminal());
        let mut wire = payload;
        wire["type"] = json!(tag);
        wire["runId"] = json!(ID);
        let mut run = wire.clone();
        run["seq"] = json!(4);
        run["at"] = json!(TIMESTAMP);
        run["v"] = json!(1);
        assert_eq!(serde_json::to_value(event)?, run);
        wire["path"] = json!("/step");
        let body: WorkflowEventBody = serde_json::from_value(wire.clone())?;
        assert_eq!(serde_json::to_value(body)?, wire);
        let reference = mapping[tag].as_str().ok_or("missing event")?;
        let variant = workflow
            .iter()
            .find(|v| v["properties"]["type"]["enum"][0] == tag)
            .ok_or("missing workflow event")?;
        for (schema, value) in [
            (
                &spec.pointer(&reference[1..]).ok_or("missing branch")?["properties"],
                run,
            ),
            (&variant["properties"], wire),
        ] {
            for key in value.as_object().unwrap().keys() {
                assert!(schema.get(key).is_some(), "{tag}.{key}");
            }
            assert!(schema.get("task").is_none());
        }
    }
    Ok(())
}
