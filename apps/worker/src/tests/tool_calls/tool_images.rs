use super::*;

struct MultimodalProvider {
    steps: Mutex<VecDeque<Message>>,
    recorded: Mutex<Vec<Vec<Message>>>,
}

impl MultimodalProvider {
    fn new(steps: impl IntoIterator<Item = Message>) -> Self {
        Self {
            steps: Mutex::new(steps.into_iter().collect()),
            recorded: Mutex::default(),
        }
    }
}

#[async_trait]
impl Provider for MultimodalProvider {
    fn get_name(&self) -> &'static str {
        "openai"
    }

    async fn stream(
        &self,
        _: &ModelConfig,
        _: &str,
        messages: &[Message],
        _: &[Tool],
    ) -> Result<MessageStream, ProviderError> {
        self.recorded.lock().unwrap().push(messages.to_vec());
        let next = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model step");
        Ok(Box::pin(stream::iter([Ok((
            Some(next),
            Some(ProviderUsage::new(
                "fixture".into(),
                Usage::new(Some(1), Some(1), Some(2)),
            )),
        ))])))
    }
}

async fn enqueue_multimodal_run(
    fixture: &Fixture,
    session_id: SessionId,
    user_image_b64: &str,
) -> TestResult<RunId> {
    let admission = RunAdmission {
        application_id: fixture.app,
        session_id,
        idempotency_key: "tool-image-pipeline",
        request_digest: &[9; 32],
        include_receipt: false,
        input: &json!({
            "kind": "text",
            "text": "inspect the page",
            "images": [{ "data": user_image_b64, "mediaType": "image/png" }],
        }),
        instructions: None,
        output_schema: None,
        deadline_ms: Some(15_000),
        max_output_tokens: 128,
        model: None,
        weight: 1,
        unsupported_limit: None,
        options: patina_store::runs::RunOptions::default(),
    };
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &admission).await? else {
        return Err("could not enqueue multimodal tool test run".into());
    };
    Ok(accepted.run.id)
}

fn assert_multimodal_tool_turn(tool_turn: &Message, expected_image_b64: &str) {
    use rmcp::model::ContentBlock;

    let MessageContentBlock::ToolResponse(ok_response) = &tool_turn.content[0] else {
        panic!("expected succeeded tool response");
    };
    assert_eq!(ok_response.id, "img-ok");
    let ok_result = ok_response.tool_result.as_ref().unwrap();
    assert!(!ok_result.is_error.unwrap_or_default());
    assert_eq!(ok_result.content.len(), 2);
    assert_eq!(ok_result.content[0].as_text().unwrap().text, "page caption");
    let ContentBlock::Image(sent_image) = &ok_result.content[1] else {
        panic!("expected image block in succeeded tool response");
    };
    assert_eq!(sent_image.data, expected_image_b64);
    assert_eq!(sent_image.mime_type, "image/jpeg");

    let MessageContentBlock::ToolResponse(failed_response) = &tool_turn.content[1] else {
        panic!("expected failed tool response");
    };
    assert_eq!(failed_response.id, "img-fail");
    let failed_result = failed_response.tool_result.as_ref().unwrap();
    assert_eq!(failed_result.is_error, Some(true));
    assert!(
        failed_result
            .content
            .iter()
            .all(|block| !matches!(block, ContentBlock::Image(_)))
    );
}

#[tokio::test]
async fn tool_image_reaches_provider_omits_events_and_strips_on_commit() -> TestResult {
    use patina_store::session_history::load_history;

    let tool_image_b64 = "V09SS0VSX1RPT0xfSU1BR0VfUEFZTE9BRA==".repeat(4);
    let failed_image_b64 = "RkFJTEVEX1RPT0xfSU1BR0VfUEFZTE9BRA==".to_owned();
    let user_image_b64 = "VVNFUl9VUExPQURFRF9JTUFHRV9QQVlMT0FE";

    let debug = format!(
        "{:?}",
        ToolImage {
            data: tool_image_b64.clone(),
            mime_type: "image/jpeg".to_owned(),
        }
    );
    assert!(debug.contains("image/jpeg"));
    assert!(debug.contains(&tool_image_b64.len().to_string()));
    assert!(!debug.contains(&tool_image_b64));

    let fixture = Fixture::new(None).await?;
    let session_id = fixture.session().await?;
    let run_id = enqueue_multimodal_run(&fixture, session_id, user_image_b64).await?;
    let claim = fixture.claim().await?;
    let catalog = bounded_catalog(false, 64);
    let tools = ImageTools {
        image_data: tool_image_b64.clone(),
        failed_image_data: failed_image_b64.clone(),
    };
    let provider = MultimodalProvider::new([
        turn(&[
            ("img-ok", "test_tool", json!({"argument": "ok"})),
            ("img-fail", "test_tool", json!({"argument": "fail"})),
        ]),
        Message::assistant().with_text("read the page image"),
    ]);
    fixture
        .worker()
        .supervise(&claim, &CancellationToken::new(), |agent| {
            let (provider, catalog, tools) = (&provider, &catalog, &tools);
            async move {
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                    .await
            }
        })
        .await;

    assert_eq!(fixture.snapshot(run_id).await?.status, "succeeded");
    let recorded = provider.recorded.lock().unwrap().clone();
    assert_eq!(recorded.len(), 2);
    let tool_turn = recorded[1]
        .iter()
        .rev()
        .find(|m| !crate::agent::resources::is_observation(m))
        .ok_or("missing tool response message")?;
    assert_multimodal_tool_turn(tool_turn, &tool_image_b64);

    let events = fixture.events(run_id).await?;
    let completed: Vec<_> = events
        .iter()
        .filter(|(_, kind, _)| kind == "tool.completed")
        .collect();
    assert_eq!(completed.len(), 2);
    assert_eq!(completed[0].2["outcome"], "succeeded");
    assert_eq!(completed[0].2["output"], "[redacted]");
    assert_eq!(completed[1].2["outcome"], "failed");
    assert_eq!(completed[1].2["output"], "[redacted]");
    let serialized_events = serde_json::to_string(&events)?;
    assert!(!serialized_events.contains(&tool_image_b64));
    assert!(!serialized_events.contains(&failed_image_b64));
    assert!(!serialized_events.contains("image/jpeg"));

    let history = load_history(&fixture.pool, fixture.app, session_id)
        .await?
        .ok_or("missing committed session history")?;
    let history_items: Vec<_> = history.items.iter().map(|item| &item.item).collect();
    let history_json = serde_json::to_string(&history_items)?;
    assert!(!history_json.contains(&tool_image_b64));
    assert!(!history_json.contains(&failed_image_b64));
    assert!(history_json.contains(
        "[page image omitted from saved session history; call web_fetch again if you need to re-inspect the page]"
    ));
    assert!(history_json.contains("page caption"));
    assert!(history_json.contains("read the page image"));
    assert!(history_json.contains(user_image_b64));
    Ok(())
}

#[tokio::test]
async fn tool_image_degrades_to_text_when_context_budget_cannot_fit_image() -> TestResult {
    use rmcp::model::ContentBlock;

    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(15_000).await?;
    let claim = fixture.claim().await?;
    let catalog = bounded_catalog(false, 64);
    let tools = ImageTools {
        image_data: "T1ZFUl9CVURHRVRfSU1BR0U=".to_owned(),
        failed_image_data: String::new(),
    };
    let provider = MultimodalProvider::new([
        turn(&[("img-tight", "test_tool", json!({"argument": "ok"}))]),
        Message::assistant().with_text("continued without image"),
    ]);
    fixture
        .worker()
        .supervise(&claim, &CancellationToken::new(), |mut agent| {
            let (provider, catalog, tools) = (&provider, &catalog, &tools);
            async move {
                agent.test_context_limit = Some(6_144);
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                    .await
            }
        })
        .await;

    let row = fixture.snapshot(run_id).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(
        row.result,
        Some(json!({ "kind": "text", "text": "continued without image" }))
    );

    let recorded = provider.recorded.lock().unwrap().clone();
    assert_eq!(recorded.len(), 2);
    let tool_turn = recorded[1]
        .iter()
        .rev()
        .find(|m| !crate::agent::resources::is_observation(m))
        .ok_or("missing tool response message")?;
    let MessageContentBlock::ToolResponse(response) = &tool_turn.content[0] else {
        panic!("expected tool response");
    };
    assert_eq!(response.id, "img-tight");
    let result = response.tool_result.as_ref().unwrap();
    assert!(!result.is_error.unwrap_or_default());
    assert!(
        result
            .content
            .iter()
            .all(|block| !matches!(block, ContentBlock::Image(_)))
    );
    let text = tool_turn.content[0].as_tool_response_text().unwrap();
    assert!(text.contains("page caption"));
    assert!(text.contains(
        "The page image could not be attached because it exceeds the remaining context budget."
    ));
    Ok(())
}
