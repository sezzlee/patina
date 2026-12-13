use patina_contracts::RunId;
use serde_json::json;
use uuid::Uuid;

use super::*;

const RUN_ID: RunId = RunId(Uuid::from_u128(1));
const ID: &str = "00000000-0000-0000-0000-000000000001";

fn projected(kind: &str, payload: Value) -> String {
    let event = RunEvent::from_payload(RUN_ID, 1, "2026-01-02T03:04:05.006Z".into(), kind, payload)
        .unwrap();
    String::from_utf8(project(&event).unwrap()).unwrap()
}

#[test]
fn start_and_text_use_stable_run_and_part_ids() {
    assert_eq!(
        String::from_utf8(start(ID).unwrap()).unwrap(),
        format!(
            "data: {{\"type\":\"start\",\"messageId\":\"{ID}\",\"messageMetadata\":{{\"patina\":{{\"v\":1,\"runId\":\"{ID}\"}}}}}}\n\n"
        )
    );
    for (kind, payload, expected) in [
        ("run.started", json!({}), r#"{"type":"start-step"}"#),
        (
            "text.started",
            json!({"partId":"p1"}),
            r#"{"type":"text-start","id":"p1"}"#,
        ),
        (
            "text.delta",
            json!({"partId":"p1","delta":"Hé\n\""}),
            r#"{"type":"text-delta","id":"p1","delta":"Hé\n\""}"#,
        ),
        (
            "text.completed",
            json!({"partId":"p1"}),
            r#"{"type":"text-end","id":"p1"}"#,
        ),
    ] {
        assert_eq!(projected(kind, payload), format!("data: {expected}\n\n"));
    }
}

#[test]
fn tool_chunks_keep_ids_and_typescript_json_bytes() {
    assert_eq!(
        projected(
            "tool.requested",
            json!({
                "toolCallId": "call-1", "name": "lookup",
                "input": {"zz": [1.0, 1e-7, 9_007_199_254_740_993_u64], "b": 2, "10": 10, "2": 2, "aa": 3}
            }),
        ),
        concat!(
            "data: ",
            r#"{"type":"tool-input-available","toolCallId":"call-1","toolName":"lookup","input":{"2":2,"10":10,"b":2,"aa":3,"zz":[1,1e-7,9007199254740992]},"providerExecuted":true,"dynamic":true}"#,
            "\n\n"
        )
    );
    for (outcome, output, expected) in [
        (
            "succeeded",
            Some(json!({"found":true})),
            r#"{"type":"tool-output-available","toolCallId":"call-1","output":{"found":true},"providerExecuted":true,"dynamic":true}"#,
        ),
        (
            "succeeded",
            None,
            r#"{"type":"tool-output-available","toolCallId":"call-1","output":null,"providerExecuted":true,"dynamic":true}"#,
        ),
        (
            "succeeded",
            Some(Value::Null),
            r#"{"type":"tool-output-available","toolCallId":"call-1","output":null,"providerExecuted":true,"dynamic":true}"#,
        ),
        (
            "rejected",
            None,
            r#"{"type":"tool-output-denied","toolCallId":"call-1"}"#,
        ),
        (
            "failed",
            None,
            r#"{"type":"tool-output-error","toolCallId":"call-1","errorText":"The tool failed.","providerExecuted":true,"dynamic":true}"#,
        ),
        (
            "uncertain",
            None,
            r#"{"type":"tool-output-error","toolCallId":"call-1","errorText":"It is not known whether the tool took effect.","providerExecuted":true,"dynamic":true}"#,
        ),
    ] {
        let mut payload = json!({"toolCallId":"call-1","outcome":outcome});
        if let Some(output) = output {
            payload["output"] = output;
        }
        assert_eq!(
            projected("tool.completed", payload),
            format!("data: {expected}\n\n"),
        );
    }
}

#[test]
fn usage_snapshots_carry_only_the_current_observation() {
    let prefix = format!(
        "data: {{\"type\":\"message-metadata\",\"messageMetadata\":{{\"patina\":{{\"v\":1,\"runId\":\"{ID}\","
    );
    let source = r#""source":{"adapterId":"fake","protocolRevision":"v1"},"basis":"run_cumulative","epoch":0"#;
    let interim = format!(
        r#"{{{source},"sourceSequence":1,"finality":"interim","inputTotalTokens":12,"inputUncachedTokens":null,"cacheReadTokens":null,"cacheWriteTokens":null,"outputTotalTokens":3,"reasoningTokens":null,"type":"measured","coverage":"partial"}}"#
    );
    let final_observation = format!(
        r#"{{{source},"finality":"final","type":"unavailable","coverage":"unknown","reason":"missing"}}"#
    );
    for (input_tokens, output_tokens, observation) in [
        (Some(12), Some(3), Some(interim)),
        (None, None, Some(final_observation)),
        (Some(12), None, None),
    ] {
        let tokens = format!(
            r#""inputTokens":{},"outputTokens":{}"#,
            json!(input_tokens),
            json!(output_tokens)
        );
        let mut usage = json!({"inputTokens":input_tokens,"outputTokens":output_tokens});
        let mut snapshot = tokens.clone();
        if let Some(observation) = observation {
            usage["observation"] = serde_json::from_str(&observation).unwrap();
            snapshot.push_str(",\"observation\":");
            snapshot.push_str(&observation);
        }
        let expected =
            format!("{prefix}\"usage\":{{{tokens}}},\"usageSnapshot\":[{{{snapshot}}}]}}}}}}\n\n");
        assert_eq!(
            projected("usage.reported", json!({"usage":usage})),
            expected
        );
    }
}

#[test]
fn projects_success_failure_cancellation_and_attention() {
    let prefix = format!(
        "data: {{\"type\":\"message-metadata\",\"messageMetadata\":{{\"patina\":{{\"v\":1,\"runId\":\"{ID}\","
    );
    assert_eq!(
        projected(
            "run.succeeded",
            json!({"result":{"kind":"text","text":"hi"}})
        ),
        "data: {\"type\":\"finish-step\"}\n\ndata: {\"type\":\"finish\",\"finishReason\":\"stop\"}\n\n"
    );
    assert_eq!(
        projected(
            "run.failed",
            json!({"failure":{"code":"provider_timeout","message":"Timed out."}})
        ),
        format!(
            "{prefix}\"failure\":{{\"code\":\"provider_timeout\",\"message\":\"Timed out.\"}}}}}}}}\n\ndata: {{\"type\":\"error\",\"errorText\":\"Timed out.\"}}\n\n"
        )
    );
    assert_eq!(
        projected("run.cancelled", json!({})),
        "data: {\"type\":\"abort\",\"reason\":\"cancelled\"}\n\n"
    );
    assert_eq!(
        projected("status.changed", json!({"status":"needs_attention"})),
        format!(
            "{prefix}\"status\":\"needs_attention\"}}}}}}\n\ndata: {{\"type\":\"abort\",\"reason\":\"needs_attention\"}}\n\n"
        )
    );
}

#[test]
fn ordinary_status_and_approval_events_are_silent() {
    for (kind, payload) in [
        ("status.changed", json!({"status":"running"})),
        (
            "approval.requested",
            json!({
                "approvalId": ID, "toolCallId": "call-1", "kind": "command",
                "command": "ls", "cwd": null, "reason": null, "expiresAt": "2026-01-02T04:00:00Z"
            }),
        ),
        (
            "approval.resolved",
            json!({"approvalId":ID,"decision":"approved"}),
        ),
        (
            "mcp.input.requested",
            json!({"inputId":ID,"toolCallId":"call-1","server":"docs","kind":"form",
                   "expiresAt":"2026-01-02T04:00:00Z"}),
        ),
        (
            "mcp.input.resolved",
            json!({"inputId":ID,"decision":"decline"}),
        ),
        (
            "mcp.progress",
            json!({"toolCallId":"call-1","progress":1,"total":2,"message":"halfway"}),
        ),
    ] {
        assert_eq!(projected(kind, payload), "");
    }
}

#[test]
fn citation_event_projects_to_source_url_chunk() {
    assert_eq!(
        projected(
            "citation",
            json!({
                "partId": "response",
                "sourceId": "src-1",
                "url": "https://example.com/a",
                "title": "Example A",
                "citedText": "Quoted snippet"
            }),
        ),
        "data: {\"type\":\"source-url\",\"sourceId\":\"src-1\",\"url\":\"https://example.com/a\",\"title\":\"Example A\"}\n\n"
    );
    assert_eq!(
        projected(
            "citation",
            json!({
                "partId": "response",
                "sourceId": "src-2",
                "url": "https://example.com/b"
            }),
        ),
        "data: {\"type\":\"source-url\",\"sourceId\":\"src-2\",\"url\":\"https://example.com/b\"}\n\n"
    );
}
