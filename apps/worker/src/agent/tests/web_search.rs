use super::*;

#[test]
fn native_search_skip_rules() {
    let live = EffectiveWebSearch::Enabled {
        mode: EffectiveSearchMode::Live,
        domains: Vec::new(),
    };
    let cached_domains = EffectiveWebSearch::Enabled {
        mode: EffectiveSearchMode::Cached,
        domains: vec!["example.com".to_owned()],
    };

    assert_eq!(
        native_web_search_param(&EffectiveWebSearch::Off, "openai", "gpt-5.4", false),
        None
    );
    assert_eq!(
        native_web_search_param(&cached_domains, "openai", "gpt-5.4", true),
        Some(WebSearchParam {
            mode: WebSearchMode::Cached,
            allowed_domains: vec!["example.com".to_owned()],
            max_uses: None,
        })
    );
    assert!(native_web_search_param(&cached_domains, "chatgpt_codex", "gpt-5.4", false).is_some());
    for provider in [
        "anthropic",
        "claude",
        "google",
        "gemini",
        "antigravity",
        patina_providers::OPENAI_COMPATIBLE_PROVIDER_NAME,
    ] {
        assert_eq!(
            native_web_search_param(&cached_domains, provider, "any-model", false),
            None,
            "{provider} has no cached search, so a cached cap turns native search off"
        );
    }
    assert_eq!(
        native_web_search_param(
            &live,
            patina_providers::OPENAI_COMPATIBLE_PROVIDER_NAME,
            "any-model",
            false
        ),
        None
    );
    assert!(native_web_search_param(&live, "claude", "claude-sonnet-4-5", true).is_some());

    for provider in ["google", "gemini", "antigravity"] {
        assert_eq!(
            native_web_search_param(&cached_domains, provider, "gemini-3-pro", false),
            None
        );
        assert!(native_web_search_param(&live, provider, "gemini-2.5-pro", false).is_some());
        assert_eq!(
            native_web_search_param(&live, provider, "gemini-2.5-pro", true),
            None
        );
        assert_eq!(
            native_web_search_param(&live, provider, "models/gemini-2.5-flash", true),
            None
        );
        assert_eq!(
            native_web_search_param(&live, provider, "gemini-2.0-flash", true),
            None
        );
        assert!(native_web_search_param(&live, provider, "gemini-3-pro", true).is_some());
        assert!(native_web_search_param(&live, provider, "gemini-4-pro", true).is_some());
    }
}

#[tokio::test]
async fn gatewayless_turn_keeps_search_results_and_refuses_stale_references() -> TestResult {
    use crate::tests::tool_calls::{enqueue_gateway_write, pin_gateway_tool, turn};
    let fixture = Fixture::new(None).await?;
    let claim = enqueue_gateway_write(&fixture, "https://fixture.example/mcp").await?;
    pin_gateway_tool(
        &fixture,
        &claim,
        patina_store::gateway::catalog::Effect::Read,
    )
    .await?;
    let gateways = crate::gateway::Gateways::default();
    let gateway = gateways
        .prepare(
            &fixture.pool,
            claim.fence,
            Instant::now() + Duration::from_secs(30),
        )
        .await
        .map_err(|_| "gateway preparation failed")?
        .ok_or("missing gateway")?;
    let worker = fixture.worker();
    let provider = RecordingProvider::new(
        "openai",
        [
            (vec![turn(&[("search", "search_tools", json!({}))])], None),
            (vec![Message::assistant().with_text("found")], None),
        ],
    );
    run_with_platform(&worker, &claim, Some(&gateway), &provider, false).await;
    let prior = provider.recorded();
    let page: Value = serde_json::from_str(
        &prior[1].last_content().unwrap().content[0]
            .as_tool_response_text()
            .unwrap(),
    )?;
    let reference = page["tools"][0]["ref"]
        .as_str()
        .ok_or("missing reference")?;
    fixture
        .submit_input(claim.session_id, 60_000, "next", "use it")
        .await?;
    let next = fixture.claim().await?;
    assert!(!next.gateway_requested);
    let provider = RecordingProvider::new(
        "openai",
        [
            (
                vec![turn(&[(
                    "stale",
                    "call_tool",
                    json!({"ref":reference,"arguments_json":"{}"}),
                )])],
                None,
            ),
            (vec![Message::assistant().with_text("unavailable")], None),
        ],
    );
    run_with_platform(&worker, &next, None, &provider, false).await;
    let requests = provider.recorded();
    assert!(requests[0].messages.starts_with(&prior[1].messages));
    assert!(requests[0].wire.starts_with(&prior[1].wire));
    assert!(
        requests[1].last_content().unwrap().content[0]
            .as_tool_response_text()
            .unwrap()
            .contains("Tool unavailable")
    );
    Ok(())
}

#[tokio::test]
async fn schema_only_calls_record_no_native_search() -> TestResult {
    for (provider, key, model) in [
        ("anthropic", "anthropic", "claude-sonnet-4-6"),
        ("google", "gemini", "gemini-2.5-flash"),
    ] {
        for disabled in [true, false] {
            let f = Fixture::new(None).await?;
            sqlx::query("UPDATE provider_key SET provider=$2 WHERE name=$1")
                .bind(&f.profile.0)
                .bind(key)
                .execute(&f.pool)
                .await?;
            f.neutral(json!({"model":model})).await?;
            let off = web_search_policy(&json!({"mode":"off"}));
            let id = f
                .enqueue_with_policy(60000, disabled.then_some(&off))
                .await?;
            let mut run = f.claim().await?;
            run.output_schema = Some(json!({"type":"object"}));
            let api = RecordingProvider::new(
                provider,
                [(
                    vec![Message::assistant().with_text("{}")],
                    Some(usage_with_finish(Some("STOP"))),
                )],
            );
            run_agent(&f.worker(), &run, &api).await;
            assert_eq!(
                f.snapshot(id).await?.status,
                "succeeded",
                "{provider}, off={disabled}"
            );
            assert_eq!(api.recorded().len(), 1);
            assert!(sqlx::query_scalar::<_,bool>("SELECT coalesce(web_search_requests,0)=0 FROM operator_model_call WHERE application_id=$1 AND run_id=$2")
                .bind(f.app.0).bind(id.0).fetch_one(&f.pool).await?);
        }
    }
    Ok(())
}

#[tokio::test]
async fn anthropic_search_prefix_survives_the_next_turn() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let session = fixture.session().await?;
    let worker = fixture.worker();
    let provider = RecordingProvider::new(
        "anthropic",
        ["first", "second"].map(|text| {
            (
                vec![Message::assistant().with_text(text)],
                Some(usage_with_finish(Some("stop"))),
            )
        }),
    );
    fixture.submit(session, 60_000).await?;
    run_with_platform(&worker, &fixture.claim().await?, None, &provider, false).await;
    fixture
        .submit_input(session, 60_000, "metered", "continue")
        .await?;
    run_with_platform(&worker, &fixture.claim().await?, None, &provider, false).await;
    let requests = provider.recorded();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].config.web_search().unwrap().max_uses, Some(1));
    assert!(requests[1].wire.starts_with(&requests[0].wire));
    Ok(())
}

#[tokio::test]
async fn web_search_enabled_by_default_and_disabled_when_off() -> TestResult {
    let fixture = Fixture::new(None).await?;

    let default_run = fixture.enqueue(10_000).await?;
    let default_claim = fixture.claim().await?;
    let default_provider = RecordingProvider::new(
        "openai",
        [(
            vec![Message::assistant().with_text("default live")],
            Some(usage_with_finish(Some("stop"))),
        )],
    );
    run_agent(&fixture.worker(), &default_claim, &default_provider).await;
    assert_eq!(fixture.snapshot(default_run).await?.status, "succeeded");
    let default_requests = default_provider.recorded();
    assert_eq!(default_requests.len(), 1);
    assert_eq!(
        default_requests[0].config.web_search(),
        Some(WebSearchParam {
            mode: WebSearchMode::Live,
            allowed_domains: Vec::new(),
            max_uses: None,
        })
    );

    let off_policy = web_search_policy(&json!({ "mode": "off" }));
    let off_run = fixture
        .enqueue_with_policy(10_000, Some(&off_policy))
        .await?;
    let off_claim = fixture.claim().await?;
    let off_provider = RecordingProvider::new(
        "openai",
        [(
            vec![Message::assistant().with_text("search off")],
            Some(usage_with_finish(Some("stop"))),
        )],
    );
    run_agent(&fixture.worker(), &off_claim, &off_provider).await;
    assert_eq!(fixture.snapshot(off_run).await?.status, "succeeded");
    let off_requests = off_provider.recorded();
    assert_eq!(off_requests.len(), 1);
    assert_eq!(off_requests[0].config.web_search(), None);
    Ok(())
}

#[tokio::test]
async fn pause_turn_continues_without_user_message() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(10_000).await?;
    let claim = fixture.claim().await?;
    let paused_turn = Message::assistant()
        .with_content(MessageContentBlock::ServerToolUse(ServerToolUseContent {
            id: "srvtoolu_1".to_owned(),
            name: "web_search".to_owned(),
            input: json!({ "query": "status" }),
            raw: Some(json!({
                "type": "server_tool_use",
                "id": "srvtoolu_1",
                "name": "web_search",
                "input": { "query": "status" }
            })),
        }))
        .with_content(MessageContentBlock::ServerToolResult(
            ServerToolResultContent {
                tool_use_id: "srvtoolu_1".to_owned(),
                name: "web_search".to_owned(),
                is_error: false,
                raw: json!({
                    "type": "web_search_tool_result",
                    "tool_use_id": "srvtoolu_1",
                    "content": []
                }),
            },
        ));
    let provider = RecordingProvider::new(
        "anthropic",
        [
            (
                vec![paused_turn],
                Some(usage_with_finish(Some("pause_turn"))),
            ),
            (
                vec![Message::assistant().with_text("resumed answer")],
                Some(usage_with_finish(Some("end_turn"))),
            ),
        ],
    );
    run_agent(&fixture.worker(), &claim, &provider).await;

    let row = fixture.snapshot(run_id).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(
        row.result,
        Some(json!({ "kind": "text", "text": "resumed answer" }))
    );
    let requests = provider.recorded();
    assert_eq!(requests.len(), 2);
    let conversation: Vec<_> = requests[1]
        .messages
        .iter()
        .filter(|m| !super::resources::is_observation(m))
        .collect();
    assert_eq!(conversation.len(), 2);
    assert_eq!(conversation[0].role, Role::User);
    assert_eq!(conversation[1].role, Role::Assistant);
    assert!(matches!(
        conversation[1].content.first(),
        Some(MessageContentBlock::ServerToolUse(_))
    ));

    Ok(())
}

#[tokio::test]
async fn citations_emitted_as_events_and_included_in_run_result() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(10_000).await?;
    let claim = fixture.claim().await?;
    let duplicate = WebCitationContent {
        url: "https://example.com/a".to_owned(),
        title: Some("Doc A".to_owned()),
        cited_text: Some("snippet A".to_owned()),
        start_index: Some(0),
        end_index: Some(9),
        encrypted_index: Some("enc-1".to_owned()),
    };
    let minimal = WebCitationContent {
        url: "https://example.com/b".to_owned(),
        title: None,
        cited_text: None,
        start_index: None,
        end_index: None,
        encrypted_index: None,
    };
    let assistant = Message::assistant()
        .with_text("Grounded answer.")
        .with_content(MessageContentBlock::WebCitation(duplicate.clone()))
        .with_content(MessageContentBlock::WebCitation(duplicate))
        .with_content(MessageContentBlock::WebCitation(minimal));
    let provider = RecordingProvider::new(
        "openai",
        [(vec![assistant], Some(usage_with_finish(Some("stop"))))],
    );
    run_agent(&fixture.worker(), &claim, &provider).await;

    let row = fixture.snapshot(run_id).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(
        row.result,
        Some(json!({
            "kind": "text",
            "text": "Grounded answer.",
            "citations": [
                { "url": "https://example.com/a", "title": "Doc A", "citedText": "snippet A" },
                { "url": "https://example.com/b" }
            ]
        }))
    );
    let events = fixture.events(run_id).await?;
    let text_completed = events
        .iter()
        .position(|(_, kind, _)| kind == "text.completed")
        .ok_or("missing text.completed event")?;
    let citations: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, (_, kind, _))| kind == "citation")
        .collect();
    assert_eq!(citations.len(), 2);
    assert_eq!(
        (citations[0].0, citations[1].0),
        (text_completed + 1, text_completed + 2)
    );
    assert_eq!(
        citations[0].1.2,
        json!({
            "partId": events[text_completed].2["partId"],
            "sourceId": "src-1",
            "url": "https://example.com/a",
            "title": "Doc A",
            "citedText": "snippet A"
        })
    );
    assert_eq!(
        citations[1].1.2,
        json!({ "partId": events[text_completed].2["partId"], "sourceId": "src-2", "url": "https://example.com/b" })
    );
    for (_, (seq, kind, payload)) in citations {
        assert!(
            RunEvent::from_payload(
                run_id,
                *seq,
                "2026-12-09T00:00:00Z".to_owned(),
                kind,
                payload.clone(),
            )
            .is_ok()
        );
    }
    Ok(())
}
