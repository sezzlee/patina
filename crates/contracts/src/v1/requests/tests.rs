use super::*;

mod gateway_wire;
mod single_step;

#[test]
fn submission_digest_vectors() -> Result<(), Box<dyn std::error::Error>> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Vector {
        request: SubmitRunRequest,
        profile_id: ProfileId,
        profile_revision: i32,
        value: String,
    }
    let vectors: Vec<Vector> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/submission-digest.json"
    ))?;
    assert!(!vectors.is_empty());
    for mut vector in vectors {
        vector.request.validate()?;
        let actual = vector
            .request
            .digest(&vector.profile_id, vector.profile_revision)?;
        assert_eq!(
            actual,
            SubmissionDigest {
                version: DigestVersion::LimitAwareV1,
                value: vector.value
            }
            .bytes()?
        );
    }
    Ok(())
}

#[test]
fn mcp_servers_require_nonempty_unique_selections_without_a_fixed_cap() {
    for (count, duplicate, valid) in [(0, false, false), (2, true, false), (65, false, true)] {
        let servers: Vec<_> = (1..=count).map(|n| serde_json::json!({
            "serverId": uuid::Uuid::from_u128(if duplicate { 1 } else { n }),
            "authMode": "caller_bearer", "bearer": {"token": "caller-bearer"}, "tools": {"mode": "all"}
        })).collect();
        let mut request: SubmitRunRequest = serde_json::from_value(serde_json::json!({
            "input": {"kind":"text","text":"hello"}, "mcpServers": servers
        }))
        .unwrap();
        assert_eq!(request.validate().is_ok(), valid, "{count}");
    }
}

#[test]
fn mcp_server_digests_are_stable_and_leave_out_the_bearer() -> Result<(), Box<dyn std::error::Error>>
{
    let request = |first: &str, second: &str| {
        serde_json::from_value::<SubmitRunRequest>(serde_json::json!({
            "input": {"kind": "text", "text": "hello"},
            "mcpServers": [
                {"serverId": "01a2b3c4-0000-7000-8000-000000000001", "authMode": "caller_bearer",
                 "bearer": {"token": first, "expiresAt": "2026-12-09T00:00:00Z"},
                 "tools": {"mode": "allowlist", "tools": ["search", "fetch"]}},
                {"serverId": "01a2b3c4-0000-7000-8000-000000000002", "authMode": "caller_bearer",
                 "bearer": {"token": second}, "tools": {"mode": "all"}}
            ]
        }))
    };
    let digest = |value: &str| {
        SubmissionDigest {
            version: DigestVersion::LimitAwareV1,
            value: value.into(),
        }
        .bytes()
    };
    let profile = ProfileId("sample".into());
    let mut original = request("first-bearer", "second-bearer")?;
    original.validate()?;
    let digests = original.digest(&profile, 1)?;
    assert_eq!(
        digests,
        digest("9560e8fa1d1ffde163745b966078851a358bad3f8d70d4a118b908611292ec81")?
    );
    let rotated = request("rotated", "rotated")?.digest(&profile, 1)?;
    assert_eq!(rotated, digests);
    Ok(())
}

#[test]
fn mcp_connection_digests_are_stable() -> Result<(), Box<dyn std::error::Error>> {
    let mut request: SubmitRunRequest = serde_json::from_value(serde_json::json!({
        "input": {"kind": "text", "text": "hello"},
        "mcpServers": [
            {"serverId": "01a2b3c4-0000-7000-8000-000000000001", "authMode": "oauth_connection",
             "connectionId": "01a2b3c4-0000-7000-8000-0000000000c1", "tools": {"mode": "all"}},
            {"serverId": "01a2b3c4-0000-7000-8000-000000000002", "authMode": "caller_bearer",
             "bearer": {"token": "bearer"}, "tools": {"mode": "all"}}
        ]
    }))?;
    request.validate()?;
    let digests = request.digest(&ProfileId("sample".into()), 1)?;
    assert_eq!(
        digests,
        SubmissionDigest {
            version: DigestVersion::LimitAwareV1,
            value: "377772b954b882f600bece32cc2a1f384f12b153f740cf513b8704f90d32271c".into(),
        }
        .bytes()?
    );
    Ok(())
}

#[test]
fn mcp_attachment_digests_are_stable() -> Result<(), Box<dyn std::error::Error>> {
    let mut request: SubmitRunRequest = serde_json::from_value(serde_json::json!({
        "input": {"kind": "text", "text": "hello"},
        "mcpServers": [{"serverId": "01a2b3c4-0000-7000-8000-000000000001",
            "authMode": "caller_bearer", "bearer": {"token": "bearer"}, "tools": {"mode": "all"},
            "resources": [{"uri": "docs://guide"}],
            "prompt": {"name": "triage", "arguments": {"issue": "#42"}}}]
    }))?;
    request.validate()?;
    let digests = request.digest(&ProfileId("sample".into()), 1)?;
    assert_eq!(
        digests,
        SubmissionDigest {
            version: DigestVersion::LimitAwareV1,
            value: "acb642d7e484549833bfe524e8392b045465fe3488e71ec7339d6a45cb3c43ae".into(),
        }
        .bytes()?
    );
    Ok(())
}

#[test]
fn an_mcp_selection_carries_exactly_the_credential_its_mode_names() {
    let bearer = serde_json::json!({"token": "bearer"});
    let connection = "01a2b3c4-0000-7000-8000-0000000000c1";
    for (mode, bearer, connection, valid) in [
        ("caller_bearer", Some(&bearer), None, true),
        ("caller_bearer", None, Some(connection), false),
        ("caller_bearer", Some(&bearer), Some(connection), false),
        ("oauth_connection", None, Some(connection), true),
        ("oauth_connection", Some(&bearer), None, false),
        ("oauth_connection", Some(&bearer), Some(connection), false),
        ("oauth_connection", None, None, false),
    ] {
        let mut selection = serde_json::json!({"serverId": "01a2b3c4-0000-7000-8000-000000000001",
            "authMode": mode, "tools": {"mode": "all"}});
        if let Some(bearer) = bearer {
            selection["bearer"] = bearer.clone();
        }
        if let Some(connection) = connection {
            selection["connectionId"] = connection.into();
        }
        let request = serde_json::from_value::<SubmitRunRequest>(serde_json::json!({
            "input": {"kind": "text", "text": "hello"}, "mcpServers": [selection]}));
        let accepted = request.is_ok_and(|mut request| request.validate().is_ok());
        assert_eq!(accepted, valid, "{mode} {bearer:?} {connection:?}");
    }
}

#[test]
fn mcp_attachments_are_bounded_and_bound_to_the_digest() -> Result<(), Box<dyn std::error::Error>> {
    let submit = |extra: serde_json::Value| -> Result<SubmitRunRequest, serde_json::Error> {
        let mut selection = serde_json::json!({"serverId": "01a2b3c4-0000-7000-8000-000000000001",
            "authMode": "caller_bearer", "bearer": {"token": "bearer"}, "tools": {"mode": "all"}});
        if let (Some(selection), Some(extra)) = (selection.as_object_mut(), extra.as_object()) {
            selection.extend(extra.clone());
        }
        serde_json::from_value(serde_json::json!({
            "input": {"kind": "text", "text": "hello"}, "mcpServers": [selection]}))
    };
    let profile = ProfileId("sample".into());
    let plain = submit(serde_json::json!({}))?.digest(&profile, 1)?;
    let attached = serde_json::json!({"resources": [{"uri": "docs://guide"}],
        "prompt": {"name": "triage", "arguments": {"issue": "#42"}}});
    let mut request = submit(attached.clone())?;
    request.validate()?;
    let with = request.digest(&profile, 1)?;
    assert_ne!(with, plain);
    let other = serde_json::json!({"resources": [{"uri": "docs://guide"}],
        "prompt": {"name": "triage", "arguments": {"issue": "#43"}}});
    assert_ne!(submit(other)?.digest(&profile, 1)?, with);
    let nine: Vec<_> = (0..9)
        .map(|i| serde_json::json!({"uri": format!("docs://{i}")}))
        .collect();
    for invalid in [
        serde_json::json!({"resources": nine}),
        serde_json::json!({"resources": [{"uri": ""}]}),
        serde_json::json!({"resources": [{"uri": "docs://\n"}]}),
        serde_json::json!({"prompt": {"name": ""}}),
        serde_json::json!({"prompt": {"name": "p", "arguments": {"a": "x".repeat(17 * 1024)}}}),
    ] {
        assert!(submit(invalid.clone())?.validate().is_err(), "{invalid}");
    }
    assert!(submit(serde_json::json!({"prompt": {"name": "p", "arguments": {"a": 1}}})).is_err());
    Ok(())
}

#[test]
fn mcp_tool_names_refuse_nul_and_duplicates() -> Result<(), Box<dyn std::error::Error>> {
    for tools in [
        serde_json::json!(["\0"]),
        serde_json::json!(["search", "search"]),
        serde_json::json!([""]),
    ] {
        let mut request: SubmitRunRequest = serde_json::from_value(serde_json::json!({
            "input": {"kind": "text", "text": "hello"},
            "mcpServers": [{"serverId": "01a2b3c4-0000-7000-8000-000000000001",
                "authMode": "caller_bearer", "bearer": {"token": "bearer"},
                "tools": {"mode": "allowlist", "tools": tools}}]
        }))?;
        assert!(request.validate().is_err(), "{tools}");
    }
    Ok(())
}

#[test]
fn strict_gateway_tools_require_a_catalog_digest() -> Result<(), Box<dyn std::error::Error>> {
    let mut body = serde_json::json!({"input":{"kind":"text","text":"read"}});
    for grant in [
        None,
        Some(serde_json::json!({
            "mode":"fenced-v1","token":"0123456789abcdef","productFence":1,"grantGeneration":1
        })),
    ] {
        if let Some(grant) = grant {
            body["toolGateway"] = grant;
        }
        let mut request: SubmitRunRequest = serde_json::from_value(body.clone())?;
        request.validate()?;
        request.require_gateway_tools = Some(false);
        request.validate()?;
        request.require_gateway_tools = Some(true);
        assert_eq!(request.validate().unwrap_err().0, "requireGatewayTools");
    }
    Ok(())
}

#[test]
fn run_requests_enforce_strict_fields_and_types() -> Result<(), Box<dyn std::error::Error>> {
    for invalid in [
        r#"{"input":{"kind":"text","text":"hello"},"requireGatewayTools":null}"#,
        r#"{"input":{"kind":"text","text":"hello"},"requireGatewayTools":"true"}"#,
        r#"{"input":{"kind":"text","text":"hello"},"limits":null}"#,
        r#"{"input":{"kind":"text","text":"hello"},"limits":{"deadlineMs":0}}"#,
        r#"{"input":{"kind":"text","text":"hello"},"limits":{"deadlineMs":9007199254740992}}"#,
        r#"{"input":{"kind":"text","text":"hello"},"limits":{"deadlineMs":1.5}}"#,
        r#"{"input":{"kind":"text","text":"hello"},"limits":{"extra":1}}"#,
        r#"{"input":{"kind":"text","text":"hello"},"instructions":{"system":null}}"#,
    ] {
        assert!(serde_json::from_str::<SubmitRunRequest>(invalid).is_err());
    }
    for invalid in [
        r#"{"input":{"kind":"text","text":"hello"},"outputSchema":{"text":"\u0000"}}"#,
        r#"{"input":{"kind":"text","text":"hello"},"weight":5}"#,
        r#"{"input":{"kind":"text","text":"hello","images":[]}}"#,
        r#"{"input":{"kind":"text","text":"hello","images":[{"mediaType":"image/gif","data":"iVBORw0KGgo="}]}}"#,
    ] {
        assert!(
            serde_json::from_str::<SubmitRunRequest>(invalid)?
                .validate()
                .is_err()
        );
    }
    let mut valid: SubmitRunRequest = serde_json::from_str(
        r#"{
      "input":{"kind":"text","text":"hello","images":[{"mediaType":"image/png","data":"iVBORw0KGgo="}]},
      "limits":{"deadlineMs":1e3},"weight":4
    }"#,
    )?;
    valid.validate()?;
    Ok(())
}

#[test]
fn web_search_off_is_valid_without_domains_only() {
    let policy = |web_search: serde_json::Value| {
        serde_json::from_value::<ExecutionPolicy>(serde_json::json!({
            "version": 1,
            "tools": {
                "native": "none",
                "gateway": {"mode": "all"},
                "webSearch": web_search,
            },
        }))
        .unwrap()
    };

    let off = policy(serde_json::json!({"mode": "off"}));
    assert!(off.validate().is_ok());
    assert_eq!(
        serde_json::to_value(&off).unwrap()["tools"]["webSearch"],
        serde_json::json!({"mode": "off"})
    );

    for invalid in [
        serde_json::json!({"mode": "off", "domains": ["example.com"]}),
        serde_json::json!({"mode": "off", "domains": []}),
    ] {
        let err = policy(invalid).validate().unwrap_err();
        assert_eq!(err.0, "policy.tools.webSearch.domains");
    }

    for valid in [
        serde_json::json!({"mode": "cached"}),
        serde_json::json!({"mode": "cached", "domains": ["example.com"]}),
        serde_json::json!({"mode": "live"}),
        serde_json::json!({"mode": "live", "domains": ["docs.example.com"]}),
    ] {
        assert!(policy(valid).validate().is_ok());
    }
}

#[test]
fn mcp_auth_mode_validation_matches_credential_shape() {
    let server_id = uuid::Uuid::now_v7();
    let connection_id = uuid::Uuid::now_v7();
    let selection = |value: serde_json::Value| -> Result<(), InvalidField> {
        let mut request: SubmitRunRequest = serde_json::from_value(serde_json::json!({
            "input": {"kind": "text", "text": "hello"},
            "mcpServers": [value],
        }))
        .unwrap();
        request.validate()
    };

    for mode in ["none", "application_secret"] {
        assert!(
            selection(serde_json::json!({
                "serverId": server_id,
                "authMode": mode,
                "tools": {"mode": "all"},
            }))
            .is_ok()
        );
        assert_eq!(
            selection(serde_json::json!({
                "serverId": server_id,
                "authMode": mode,
                "bearer": {"token": "secret"},
                "tools": {"mode": "all"},
            }))
            .unwrap_err()
            .0,
            "mcpServers"
        );
        assert_eq!(
            selection(serde_json::json!({
                "serverId": server_id,
                "authMode": mode,
                "connectionId": connection_id,
                "tools": {"mode": "all"},
            }))
            .unwrap_err()
            .0,
            "mcpServers"
        );
    }
    assert!(
        selection(serde_json::json!({
            "serverId": server_id,
            "authMode": "caller_bearer",
            "bearer": {"token": "tok"},
            "tools": {"mode": "all"},
        }))
        .is_ok()
    );
    assert!(
        selection(serde_json::json!({
            "serverId": server_id,
            "authMode": "oauth_connection",
            "connectionId": connection_id,
            "tools": {"mode": "all"},
        }))
        .is_ok()
    );
}
