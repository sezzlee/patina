use super::*;

fn tool(description: &str) -> Value {
    json!({"name":"records.get","description":description,"inputSchema":{"type":"object"},
        "annotations":{"readOnlyHint":true},
        "_meta":{"patina/gateway":{"sourceId":"s","connectionId":"c","authorizationRevision":"1"}}})
}

fn page(digest: &str, tools: Vec<Value>, next: Option<&str>) -> Page {
    Page {
        meta: json!({"patina/gateway":{"catalogDigest":digest}}),
        tools,
        next_cursor: next.map(str::to_owned),
        ttl_ms: None,
    }
}

pub(super) fn offer(description: &str) -> (String, Vec<GatewayCatalogTool>) {
    let tools = vec![project(tool(description)).unwrap()];
    (gateway_catalog_digest(&tools).unwrap(), tools)
}

#[test]
fn mcp_round_trip_keeps_gateway_identity_and_never_promotes_a_read_hint() {
    let (digest, _) = offer("private");
    let response:rmcp::model::ServerJsonRpcMessage=serde_json::from_value(json!({
        "jsonrpc":"2.0","id":1,"result":{"tools":[tool("private")],"_meta":{"patina/gateway":{"catalogDigest":digest}}}
    })).unwrap();
    let result = serde_json::to_value(response).unwrap()["result"].take();
    let page: Page = serde_json::from_value(result).unwrap();
    let mut listing = Listing::default();
    assert_eq!(
        listing.append(page, &digest, ListingMode::Admission),
        Ok(None)
    );
    let catalog = verify(listing.tools, &digest).unwrap();
    assert!(catalog.definitions()[0].write);
    assert_eq!(catalog.definitions()[0].digest, digest);
    let projected = CatalogTools::decode(catalog.encoded(), &digest).unwrap();
    let tool = projected.find("s", "records.get").unwrap();
    assert_eq!(tool.input_schema["type"], "object");
    assert_eq!(tool.connection_id, "c");
    assert!(projected.find("other", "records.get").is_none());
    assert!(projected.find("s", "other").is_none());
    assert!(matches!(
        CatalogTools::decode(catalog.encoded(), &"0".repeat(64)),
        Err(Refusal::Mismatch)
    ));
}

#[test]
fn different_content_cannot_reuse_a_digest_or_confirm_a_stale_hit() {
    let (digest, _) = offer("one");
    let mut confirmation = page(&digest, vec![], None);
    confirmation.meta["patina/gateway"]["confirmed"] = json!(true);
    assert_eq!(
        Listing::default().append(confirmation, &digest, ListingMode::Confirm),
        Ok(None)
    );
    for invalid in [
        "f".repeat(63),
        "0".repeat(65),
        "A".repeat(64),
        "g".repeat(64),
    ] {
        let mut confirmation = page(&invalid, vec![], None);
        confirmation.meta["patina/gateway"]["confirmed"] = json!(true);
        assert_eq!(
            Listing::default().append(confirmation, &invalid, ListingMode::Confirm),
            Err(Refusal::Mismatch)
        );
    }
    for meta in [json!({}), json!({"patina/gateway":{"catalogDigest":"bad"}})] {
        let invalid = || Page {
            meta: meta.clone(),
            ..page(&digest, vec![], None)
        };
        assert_eq!(
            Listing::default().append(invalid(), &digest, ListingMode::Admission),
            Err(Refusal::Mismatch)
        );
        assert_eq!(
            Listing::default().append(invalid(), &digest, ListingMode::Refresh),
            Err(Refusal::ListingFailed)
        );
    }
    let (changed, tools) = offer("two");
    assert!(matches!(verify(tools, &digest), Err(Refusal::Mismatch)));
    for (reported, tools) in [(&changed, vec![]), (&digest, vec![tool("two")])] {
        let mut confirmation = page(reported, tools, None);
        confirmation.meta["patina/gateway"]["confirmed"] = json!(true);
        assert_eq!(
            Listing::default().append(confirmation, &digest, ListingMode::Confirm),
            Err(Refusal::Mismatch)
        );
    }
}

#[test]
fn inconsistent_pages_duplicate_names_and_cursor_cycles_reject_the_listing() {
    for (digest, tools, cursor, reason) in [
        ("changed", vec![], None, Refusal::Mismatch),
        ("same", vec![tool("other")], None, Refusal::ListingFailed),
        ("same", vec![], Some("next"), Refusal::ListingFailed),
        ("same", vec![json!(42)], None, Refusal::ListingFailed),
    ] {
        let mut listing = Listing::default();
        listing
            .append(
                page("same", vec![tool("one")], Some("next")),
                "same",
                ListingMode::Admission,
            )
            .unwrap();
        assert_eq!(
            listing.append(page(digest, tools, cursor), "same", ListingMode::Admission),
            Err(reason)
        );
    }
}

#[test]
fn invalid_schemas_reject_even_a_matching_digest() {
    for (field, schema) in [
        (
            "inputSchema",
            json!({"type":"object","properties":{"n":{"type":"bogus"}}}),
        ),
        (
            "inputSchema",
            json!({"type":"object","$ref":"https://example.invalid"}),
        ),
        (
            "outputSchema",
            json!({"properties":{"n":{"$ref":"file:other"}}}),
        ),
    ] {
        let mut raw = tool("test");
        raw[field] = schema;
        let tools = vec![project(raw).unwrap()];
        let digest = gateway_catalog_digest(&tools).unwrap();
        assert!(matches!(
            verify(tools, &digest),
            Err(Refusal::ListingFailed)
        ));
    }
}

#[test]
fn discovery_rejects_overflow_instead_of_truncating() {
    for tools in [
        vec![tool("small"); 129],
        vec![tool(&"x".repeat(EXTERNAL_TOOL_BYTES))],
    ] {
        assert_eq!(
            Listing::default().append(page("v", tools, None), "v", ListingMode::Admission),
            Err(Refusal::LimitExceeded)
        );
    }
    let mut listing = Listing::default();
    for i in 1..=8 {
        let next = i.to_string();
        let result = listing.append(page("v", vec![], Some(&next)), "v", ListingMode::Admission);
        assert_eq!(
            result,
            if i == 8 {
                Err(Refusal::LimitExceeded)
            } else {
                Ok(Some(next))
            }
        );
    }
    let mut tools = Vec::new();
    for i in 0..128 {
        let mut item = project(tool(&"x".repeat(4096))).unwrap();
        item.name = format!("tool-{i}");
        tools.push(item);
    }
    assert!(matches!(verify(tools, "v"), Err(Refusal::LimitExceeded)));
}

#[tokio::test]
async fn cancelled_discovery_keeps_validation_bounded_until_compilation_finishes() {
    let (started, ready) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let task = tokio::spawn(validate(move || {
        started.send(()).unwrap();
        let _ = wait.recv();
        Ok(())
    }));
    ready.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(VALIDATIONS.try_acquire_many(4).is_err());
    release.send(()).unwrap();
    let _finished = VALIDATIONS.acquire_many(4).await.unwrap();
}
