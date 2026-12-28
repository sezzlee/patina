use super::*;

#[tokio::test]
async fn read_discloses_only_eligible_definitions_and_leaves_no_metadata_in_events_or_checkpoints()
-> TestResult {
    let case = Case::new(false).await?;
    let provider = case.call(false).await?;
    case.check_call(false);
    let page: Value = serde_json::from_str(&provider.responses.lock().unwrap()[0][0].2)?;
    assert_eq!(page["tools"].as_array().unwrap().len(), 2);
    assert_eq!(page["tools"][0]["ref"], case.reference(false));
    assert_eq!(page["tools"][0]["description"], "read-sentinel");
    assert_eq!(page["tools"][1]["ref"], case.reference(true));
    assert_eq!(page["next_cursor"], Value::Null);
    let id = case.claim.fence.run_id;
    let events = case.f.events(id).await?;
    let payloads:Vec<String>=query_scalar("SELECT payload::text FROM run_step WHERE application_id=$1 AND run_id=$2 UNION ALL SELECT item::text FROM session_history_item WHERE application_id=$1 AND run_id=$2")
        .bind(case.f.app.0).bind(id.0).fetch_all(&case.f.pool).await?;
    assert!(!payloads.is_empty());
    let stored = format!("{events:?}{payloads:?}");
    assert!(!stored.contains("records.") && !stored.contains("-sentinel"));
    let prompts = provider.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 3);
    assert!(
        prompts
            .windows(2)
            .all(|p| p[1].wire.starts_with(&p[0].wire))
    );
    Ok(())
}

#[tokio::test]
async fn adding_a_tool_keeps_the_prompt_prefix_and_only_the_pinned_read_can_run() -> TestResult {
    let case = Case::with_offer(false, Some(READ)).await?;
    let gateway = case.prepare(&case.claim).await?;
    {
        let mut script = case.script.lock().unwrap();
        assert_eq!((script.confirmations, script.listed), (1, 1));
        script.after_call = Some(OFFER);
    }
    let read = json!({"ref":case.reference(false),"arguments_json":"{}"});
    let provider = ProviderScript::new(
        &Catalog::default().with_discovery(true)?,
        [
            Ok(turn(&[("find", "search_tools", json!({}))])),
            Ok(turn(&[("first", "call_tool", read.clone())])),
            Ok(turn(&[("again", "search_tools", json!({}))])),
            Ok(turn(&[
                (
                    "new",
                    "call_tool",
                    json!({"ref":case.reference(true),"arguments_json":"{}"}),
                ),
                ("second", "call_tool", read),
            ])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    case.run(&case.claim, &gateway, &provider).await?;
    assert_eq!(
        case.f.snapshot(case.claim.fence.run_id).await?.status,
        "succeeded"
    );
    let responses = provider.responses.lock().unwrap();
    let page: Value = serde_json::from_str(&responses[0][0].2)?;
    assert_eq!(page["tools"].as_array().unwrap().len(), 1);
    assert_eq!(page["tools"][0]["ref"], case.reference(false));
    assert_eq!(responses[0][0].2, responses[2][0].2);
    assert_eq!(responses[3][0].2, crate::gateway::UNAVAILABLE);
    let prompts = provider.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 5);
    for pair in prompts.windows(2) {
        assert!(pair[1].wire.starts_with(&pair[0].wire));
        assert!(pair[1].messages.starts_with(&pair[0].messages));
    }
    let script = case.script.lock().unwrap();
    assert_eq!(script.calls.len(), 2);
    for ((params, signed), digest) in script.calls.iter().zip([READ, OFFER]) {
        assert_eq!(params["name"], "records.get");
        assert_eq!(params["arguments"], json!({}));
        assert!(signed.is_none());
        let metadata = &params["_meta"]["patina/gateway"];
        assert_eq!(metadata["catalogDigest"], digest);
        assert_eq!(metadata["definitionDigest"], READ);
    }
    assert_eq!(script.listed, 3);
    Ok(())
}

#[tokio::test]
async fn removing_or_revising_a_read_redacts_replay_and_keeps_the_pinned_write() -> TestResult {
    for digest in [WRITE, REVISED_READ] {
        let case = Case::new(false).await?;
        let gateway = case.prepare(&case.claim).await?;
        case.script.lock().unwrap().after_call = Some(digest);
        let read = json!({"ref":case.reference(false),"arguments_json":"{}"});
        let provider = ProviderScript::new(
            &Catalog::default().with_discovery(true)?,
            [
                Ok(turn(&[("find", "search_tools", json!({}))])),
                Ok(turn(&[("first", "call_tool", read.clone())])),
                Ok(turn(&[
                    ("stale", "call_tool", read),
                    (
                        "live",
                        "call_tool",
                        json!({"ref":case.reference(true),"arguments_json":"{}"}),
                    ),
                ])),
                Ok(Message::assistant().with_text("done")),
            ],
        );
        case.run(&case.claim, &gateway, &provider).await?;
        assert_eq!(
            case.f.snapshot(case.claim.fence.run_id).await?.status,
            "succeeded"
        );
        let prompts = provider.prompts.lock().unwrap();
        assert!(String::from_utf8_lossy(&prompts[1].wire).contains("read-sentinel"));
        for prompt in &prompts[2..] {
            let wire = String::from_utf8_lossy(&prompt.wire);
            assert!(!wire.contains("read-sentinel"));
            assert!(wire.contains("write-sentinel"));
        }
        assert_eq!(
            provider.responses.lock().unwrap()[2][0].2,
            crate::gateway::UNAVAILABLE
        );
        let script = case.script.lock().unwrap();
        let [(read, None), (write, Some(claims))] = script.calls.as_slice() else {
            panic!("expected one read followed by one signed write");
        };
        assert_eq!(read["name"], "records.get");
        assert_eq!(read["_meta"]["patina/gateway"]["catalogDigest"], OFFER);
        assert_eq!(write["name"], "records.set-private-731");
        let metadata = &write["_meta"]["patina/gateway"];
        assert_eq!(metadata["catalogDigest"], digest);
        assert_eq!(metadata["definitionDigest"], WRITE);
        assert_eq!(claims["metadata"], *metadata);
    }
    Ok(())
}

#[tokio::test]
async fn provider_retry_rebuilds_a_revoked_page_under_the_same_decision() -> TestResult {
    use patina_providers::{ApiKey, ApiKeyProvider, build_worker_api_key_provider_at};

    let case = Case::new(false).await?;
    let search = oi_kit_provider_types::formats::openai_responses::responses_api_to_message(
        &serde_json::from_value(json!({
            "id":"resp_search","object":"response","model":"scripted","status":"completed",
            "output":[
                {"type":"reasoning","id":"rs_1","summary":[],"encrypted_content":"opaque-retry"},
                {"type":"function_call","id":"fc_1","call_id":"find","name":"search_tools","arguments":"{}"}
            ]
        }))?,
    ).unwrap();
    let history = ProviderScript::new(
        &Catalog::default().with_discovery(true)?,
        [Ok(search), Ok(Message::assistant().with_text("done"))],
    );
    let gateway = case.prepare(&case.claim).await?;
    case.run(&case.claim, &gateway, &history).await?;
    query("UPDATE application SET root_max_model_attempts=2,root_max_model_turns=1 WHERE id=$1")
        .bind(case.f.app.0)
        .execute(&case.f.pool)
        .await?;
    Case::admit(&case.f, case.claim.session_id, "retry", OFFER).await?;
    let claim = case.f.claim().await?;
    let gateway = case.prepare(&claim).await?;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&requests);
    let script = Arc::clone(&case.script);
    let server = Server::start(move |_, body| {
        let mut captured = captured.lock().unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();
        let rejected = request["input"].as_array().unwrap().iter().any(|item| item["type"] == "reasoning");
        captured.push(request);
        if rejected {
            script.lock().unwrap().offer = Some(WRITE);
            response(StatusCode::BAD_REQUEST, "application/json",
                r#"{"error":{"type":"invalid_request_error","message":"encrypted content could not be verified"}}"#)
        } else {
            crate::tests::subscription::success_response()
        }
    }).await;
    let provider = build_worker_api_key_provider_at(
        ApiKeyProvider::OpenAi,
        &server.base,
        ApiKey::new("fixture"),
    )?;
    case.run(&claim, &gateway, provider.as_ref()).await?;
    assert_eq!(
        case.f.snapshot(claim.fence.run_id).await?.status,
        "succeeded"
    );
    let attempts: Vec<(Uuid, i64, String)> = sqlx::query_as(
        "SELECT decision_id,provider_attempt_number,state FROM execution_charge
         WHERE application_id=$1 AND run_id=$2 AND provider_attempt_number IS NOT NULL
         ORDER BY provider_attempt_number",
    )
    .bind(case.f.app.0)
    .bind(claim.fence.run_id.0)
    .fetch_all(&case.f.pool)
    .await?;
    let decision = attempts[0].0;
    assert_eq!(
        attempts,
        [
            (decision, 1, "void".into()),
            (decision, 2, "measured".into())
        ]
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let first = requests[0]["input"].as_array().unwrap();
    assert!(
        first
            .iter()
            .any(|item| item["type"] == "reasoning" && item["encrypted_content"] == "opaque-retry")
    );
    assert!(requests[0].to_string().contains("read-sentinel"));
    let accepted = &requests[1]["input"];
    assert!(
        accepted
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["type"] != "reasoning")
    );
    let wire = accepted.to_string();
    assert!(!wire.contains("opaque-retry"));
    assert!(!wire.contains("read-sentinel"));
    assert!(wire.contains("write-sentinel"));
    assert!(wire.contains("fc_1"));
    Ok(())
}

#[tokio::test]
async fn mismatched_content_is_refused_and_only_racing_listings_are_retried() -> TestResult {
    for (offer, races, pairs) in [(OTHER, 0, 1), (READ, 4, 3), (READ, 1, 2)] {
        let case = Case::new(false).await?;
        {
            let mut script = case.script.lock().unwrap();
            script.offer = Some(offer);
            script.races = races;
        }
        let result = Gateways::default()
            .prepare(&case.f.pool, case.claim.fence, None)
            .await;
        if races == 1 {
            let gateway = result
                .map_err(|_| "retry failed")?
                .ok_or("missing gateway")?;
            let catalog = gateway.catalog().map_err(|_| "catalog")?;
            assert_eq!(
                catalog
                    .deferred()
                    .map(|(_, t)| t.reference.clone())
                    .collect::<Vec<_>>(),
                [case.reference(false)]
            );
        } else {
            assert!(
                matches!(result, Err(RunError::Failed(failure)) if matches!(failure.code, patina_contracts::v1::FailureCode::ToolGatewayUnavailable))
            );
        }
        let script = case.script.lock().unwrap();
        assert_eq!((script.confirmations, script.listed), (pairs, pairs + 1));
        assert!(script.calls.is_empty());
    }
    Ok(())
}
