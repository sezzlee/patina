use patina_contracts::v1::{
    ErrorCode, RaiseWorkCapRequest, ReconcileWorkRequest, SubmitWorkRequest,
    TenantWorkDeletionReceipt, WorkCapReceipt, WorkDeletionReceipt, WorkDigestRequest,
    WorkDirectiveRequest, WorkSnapshot, WorkWait, serialize_work_digest, work_digest,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

#[expect(
    clippy::unwrap_used,
    reason = "invalid checked-in JSON must fail the test"
)]
fn fixtures() -> Value {
    serde_json::from_str(include_str!("fixtures/work-v1.json")).unwrap()
}

#[expect(
    clippy::unwrap_used,
    reason = "accepted fixture decoding and encoding are test assertions"
)]
fn round_trip<T: DeserializeOwned + Serialize>(wire: &Value) -> T {
    let model = serde_json::from_value::<T>(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&model).unwrap(), *wire);
    model
}

fn hex(bytes: [u8; 32]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut hex = String::with_capacity(64);
    for byte in bytes {
        hex.push(char::from(DIGITS[usize::from(byte >> 4)]));
        hex.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    hex
}

#[test]
fn work_digest_matches_typescript() {
    for case in fixtures()["digestCases"].as_array().unwrap() {
        let kind = case["kind"].as_str().unwrap();
        let wire = &case["request"];
        let digest = match kind {
            "submit" => {
                let request = round_trip::<SubmitWorkRequest>(wire);
                if let Some(expected) = case["canonical"].as_str() {
                    assert_eq!(
                        serialize_work_digest(WorkDigestRequest::Submit(&request)).unwrap(),
                        expected
                    );
                }
                work_digest(WorkDigestRequest::Submit(&request))
            }
            "directive" => work_digest(WorkDigestRequest::Directive(&round_trip(wire))),
            "raiseCap" => work_digest(WorkDigestRequest::RaiseCap(&round_trip(wire))),
            _ => panic!("unrecognized fixture kind {kind}"),
        };
        assert_eq!(hex(digest.unwrap()), case["digest"], "{}", case["name"]);
    }
}

#[test]
fn work_wire_matches_typescript() {
    let wire = fixtures();
    round_trip::<WorkSnapshot>(&wire["snapshot"]);
    for status in ["open", "completed", "cancelled", "expired"] {
        let mut snapshot = wire["snapshot"].clone();
        snapshot["status"] = json!(status);
        round_trip::<WorkSnapshot>(&snapshot);
    }
    for wait in wire["waits"].as_array().unwrap() {
        round_trip::<WorkWait>(wait);
    }
    let mut future_response = wire["snapshot"].clone();
    future_response["futureField"] = json!(true);
    assert_eq!(
        serde_json::to_value(serde_json::from_value::<WorkSnapshot>(future_response).unwrap())
            .unwrap(),
        wire["snapshot"]
    );
    round_trip::<WorkCapReceipt>(&wire["capReceipt"]);
    round_trip::<WorkDeletionReceipt>(&wire["deletionReceipt"]);
    round_trip::<TenantWorkDeletionReceipt>(&wire["tenantDeletionReceipt"]);
    round_trip::<ReconcileWorkRequest>(&json!({"digest": wire["digestCases"][0]["digest"]}));
    for kind in ["needs_input", "attention"] {
        let mut directive = wire["digestCases"][2]["request"].clone();
        directive["kind"] = json!(kind);
        round_trip::<WorkDirectiveRequest>(&directive);
    }
    for (code, wire) in [
        (ErrorCode::NotFound, "not_found"),
        (ErrorCode::IdempotencyConflict, "idempotency_conflict"),
        (ErrorCode::Conflict, "conflict"),
        (ErrorCode::InvalidRequest, "invalid_request"),
        (ErrorCode::UnsupportedCapability, "unsupported_capability"),
        (ErrorCode::Forbidden, "forbidden"),
    ] {
        assert_eq!(serde_json::to_value(code).unwrap(), wire);
    }
}

fn reject_unknown<T: DeserializeOwned>(wire: &Value, paths: &[&str]) {
    for path in paths {
        let mut input = wire.clone();
        let Some(object) = input.pointer_mut(path) else {
            panic!("fixture is missing {path}");
        };
        object["unexpected"] = json!(true);
        assert!(serde_json::from_value::<T>(input).is_err(), "{path}");
    }
}

#[test]
fn work_requests_reject_unknown_fields_at_every_strict_object() {
    let cases = &fixtures()["digestCases"];
    reject_unknown::<SubmitWorkRequest>(
        &cases[1]["request"],
        &[
            "",
            "/policy",
            "/policy/tools",
            "/policy/tools/gateway",
            "/segment",
            "/segment/input",
            "/segment/input/images/0",
            "/segment/instructions",
            "/segment/limits",
            "/segment/gateway",
        ],
    );
    let mut full_shell = cases[1]["request"].clone();
    full_shell["policy"] = json!({
        "version": 1,
        "tools": {
            "native": "full",
            "gateway": {"mode": "all"},
            "webSearch": {"mode": "cached", "domains": ["example.com"]}
        },
        "network": {"packageSources": true}
    });
    round_trip::<SubmitWorkRequest>(&full_shell);
    reject_unknown::<SubmitWorkRequest>(
        &full_shell,
        &[
            "/policy/tools/gateway",
            "/policy/tools/webSearch",
            "/policy/network",
        ],
    );
    for index in [2, 3, 4] {
        reject_unknown::<WorkDirectiveRequest>(
            &cases[index]["request"],
            &["", "/boundary", "/checkpoint"],
        );
    }
    for index in [3, 4] {
        reject_unknown::<WorkDirectiveRequest>(
            &cases[index]["request"],
            &["/continuation", "/segment"],
        );
    }
    reject_unknown::<RaiseWorkCapRequest>(&cases[5]["request"], &[""]);
    reject_unknown::<ReconcileWorkRequest>(&json!({"digest": cases[0]["digest"]}), &[""]);
}

#[test]
fn work_requests_enforce_typescript_bounds_and_omission() {
    let cases = &fixtures()["digestCases"];
    let submit = &cases[1]["request"];
    for (path, value) in [
        ("/controller", json!("🦀".repeat(257))),
        ("/controller", json!("has\0nul")),
        ("/cap", json!(0)),
        ("/cap", json!(1_000_000_000_001_u64)),
        ("/cap", json!(1.5)),
        ("/routeId", json!("Invalid Route")),
        ("/deadlineAt", json!("2026-02-29T03:04:05Z")),
        ("/deadlineAt", json!("2026-12-06T03:04:60Z")),
        ("/deadlineAt", json!("2026-12-06T03:04:05+00:00")),
        ("/policy", Value::Null),
        ("/policy/version", json!(2)),
        ("/segment/gateway/productFence", json!(2_147_483_648_u64)),
        ("/segment/limits", Value::Null),
        ("/segment/outputSchema", json!([])),
        ("/segment/input/images", json!([])),
    ] {
        let mut invalid = submit.clone();
        *invalid.pointer_mut(path).unwrap() = value;
        assert!(
            serde_json::from_value::<SubmitWorkRequest>(invalid).is_err(),
            "{path}"
        );
    }
    let scientific: RaiseWorkCapRequest =
        serde_json::from_str(r#"{"expectedVersion":2.0,"cap":1e3}"#).unwrap();
    assert_eq!(scientific.cap, 1000);
    let mut invalid_directive = cases[2]["request"].clone();
    invalid_directive["boundary"]["runId"] = json!("019abc00000070008000000000000002");
    assert!(serde_json::from_value::<WorkDirectiveRequest>(invalid_directive).is_err());
    assert!(
        serde_json::from_value::<ReconcileWorkRequest>(json!({"digest": "A".repeat(64)})).is_err()
    );
}
