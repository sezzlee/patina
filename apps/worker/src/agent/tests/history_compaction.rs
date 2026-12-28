use super::*;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Exercise the same run across model calls, commit, and next-run replay"
)]
async fn context_compaction_retries_with_parent_prefix_and_commits_sanitized_replay() -> TestResult
{
    let fixture = Fixture::new(None).await?;
    fixture.neutral(json!({})).await?;
    fixture.enqueue(60_000).await?;
    let old = fixture
        .claim()
        .await
        .map_err(|_| "could not claim summary test seed run")?;
    let session = old.session_id;
    let mut retained = Message::assistant().with_text("recent work from another model");
    retained.metadata.responses_output = Some(vec![json!({"encrypted_content": "old opaque"})]);
    let ledger = HistoryTurn {
        session_id: session,
        base_seq: 0,
        provider: "anthropic".into(),
        model: "another-model".into(),
        items: encode_history(
            [
                Message::user().with_text("older context".repeat(23_000)),
                retained,
            ]
            .into_iter(),
        )
        .map_err(|_| "encode test history")?,
        compaction: None,
    };
    let finished = patina_store::execution::finish_run(
        &fixture.pool,
        old.fence,
        Finished::SucceededWithHistory(
            RunResult::Text {
                text: "recent work".into(),
                citations: Vec::new(),
            },
            ledger,
        ),
    )
    .await?;
    assert_eq!(finished, patina_store::execution::FinishState::Finished);
    assert!(matches!(
        fixture
            .submit_input(session, 60_000, "compaction", "follow up")
            .await?,
        patina_store::runs::AcceptRunOutcome::Accepted(_)
    ));
    let mut claim = fixture
        .claim()
        .await
        .map_err(|_| "could not claim summary test compaction run")?;
    let caps = &mut claim.pinned.as_mut().unwrap().capabilities;
    caps.context_window = Some(70_000);
    caps.max_output_tokens = Some(96);
    let provider = RecordingProvider::new(
        "openai",
        [
            (
                vec![
                    Message::assistant()
                        .with_tool_request("unused", Ok(CallToolRequestParams::new("web_fetch"))),
                ],
                Some(usage_with_finish(Some("tool_calls"))),
            ),
            (
                vec![
                    Message::assistant()
                        .with_text("Source A, price cap 10, uncertain tax, outstanding quote"),
                ],
                Some(usage_with_finish(Some("stop"))),
            ),
            (
                vec![Message::assistant().with_text("answer after compaction")],
                Some(usage_with_finish(Some("stop"))),
            ),
        ],
    );
    let worker = fixture.worker();
    let schema = serde_json::Map::from_iter([("type".into(), json!("object"))]);
    let definition = Definition::new(
        "test_tool".into(),
        "A tool for the test".into(),
        schema,
        false,
        patina_tools::ResultBudget::new(1_024, 1_024)?,
    )?;
    let catalog = Catalog::new([definition])?;
    worker
        .supervise(&claim, &CancellationToken::new(), |agent| {
            let provider = &provider;
            let catalog = &catalog;
            async move {
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), catalog, &NoTools)
                    .await
            }
        })
        .await;
    let row = fixture.snapshot(claim.fence.run_id).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!((row.input_tokens, row.output_tokens), (Some(24), Some(12)));
    let requests = provider.recorded();
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|r| r.config.max_tokens == Some(96)));
    assert_eq!(requests[0].tools, ["test_tool"]);
    assert!(requests[1].wire.starts_with(&requests[0].wire));
    assert!(!requests[2].wire.starts_with(&requests[0].wire));
    assert_eq!(requests[2].tools, ["test_tool"]);
    assert!(requests[2].messages[0].metadata.compaction_summary);
    let request = requests[0].messages.last().unwrap().content[0]
        .as_text()
        .unwrap();
    for fact in ["sources", "constraints", "uncertainty", "outstanding"] {
        assert!(request.contains(fact));
    }
    assert!(
        requests[2].messages[0].content[0]
            .as_text()
            .unwrap()
            .contains("Source A, price cap 10, uncertain tax, outstanding quote")
    );
    assert_eq!(
        requests[2].messages[1].content[0].as_text(),
        Some("recent work from another model")
    );
    let messages = &requests[2].messages;
    assert!(crate::agent::resources::is_observation(
        messages.last().unwrap()
    ));
    let last = &messages[messages.len() - 2];
    assert_eq!(last.role, rmcp::model::Role::User);
    assert_eq!(last.content[0].as_text(), Some("follow up"));
    let events = fixture.events(claim.fence.run_id).await?;
    assert!(!events.iter().any(|(_, kind, _)| kind.starts_with("tool.")));
    assert!(events.iter().any(
        |(_, kind, payload)| kind == "context.compacted" && payload["strategy"] == "summarized"
    ));
    let deltas: String = events
        .iter()
        .filter(|(_, kind, _)| kind == "text.delta")
        .filter_map(|(_, _, payload)| payload["delta"].as_str())
        .collect();
    assert_eq!(deltas, "answer after compaction");
    let history = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, 5);
    assert_eq!(history.items.len(), 5);
    assert_eq!(
        history.items[0].item["message"]["metadata"]["compactionSummary"],
        true
    );
    assert!(
        history.items[1].item["message"]["metadata"]
            .get("responsesOutput")
            .is_none()
    );

    assert!(matches!(
        fixture
            .submit_input(session, 60_000, "compaction-replay", "continue")
            .await?,
        patina_store::runs::AcceptRunOutcome::Accepted(_)
    ));
    let mut next = fixture
        .claim()
        .await
        .map_err(|_| "could not claim summary test replay run")?;
    next.pinned.clone_from(&claim.pinned);
    let follow_up = RecordingProvider::new(
        "openai",
        [(vec![Message::assistant().with_text("continued")], None)],
    );
    worker
        .supervise(&next, &CancellationToken::new(), |agent| {
            let provider = &follow_up;
            let tools = &catalog;
            async move {
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), tools, &NoTools)
                    .await
            }
        })
        .await;
    let replay = follow_up.recorded();
    assert!(replay[0].wire.starts_with(&requests[2].wire));
    assert_eq!(replay[0].messages.len(), 7);
    assert!(replay[0].messages[0].metadata.compaction_summary);
    assert_eq!(
        replay[0].messages[4].content[0].as_text(),
        Some("answer after compaction")
    );
    Ok(())
}

#[tokio::test]
async fn skill_load_is_recorded_and_compaction_recalls_the_current_pin() -> TestResult {
    use patina_store::skills::{SkillOwner, skill_usage};

    let fixture = Fixture::new(None).await?;
    let objects = std::sync::Arc::new(crate::tests::MemoryObjects::default());
    let skill = publish_invoice_skill(
        &fixture,
        &objects,
        "---\nname: invoice\ndescription: Read invoices.\n---\nCheck the VAT line first.",
    )
    .await?;
    let session = fixture.session().await?;
    let prompt = "Please review these invoices. ".repeat(600);
    assert!(matches!(
        fixture
            .submit_input(session, 60_000, "load", &prompt)
            .await?,
        patina_store::runs::AcceptRunOutcome::Accepted(_)
    ));
    let claim = fixture.claim().await?;

    let load = |path: Option<&str>| {
        let mut call = CallToolRequestParams::new("skill");
        let mut arguments = json!({ "name": "invoice" });
        if let Some(path) = path {
            arguments["path"] = json!(path);
        }
        call.arguments = arguments.as_object().cloned();
        call
    };
    let provider = RecordingProvider::new(
        "openai",
        [
            (
                vec![
                    Message::assistant()
                        .with_tool_request("call-1", Ok(load(None)))
                        .with_tool_request("call-2", Ok(load(Some("references/missing.md")))),
                ],
                Some(usage_with_finish(Some("tool_calls"))),
            ),
            (
                vec![Message::assistant().with_text("followed the skill")],
                Some(usage_with_finish(Some("stop"))),
            ),
        ],
    );
    let worker = fixture.worker().with_object_store(Some(
        objects.clone() as patina_object_store::SharedObjectStore
    ));
    run_with_platform(&worker, &claim, None, &provider, false).await;

    assert_eq!(
        fixture.snapshot(claim.fence.run_id).await?.status,
        "succeeded"
    );
    let recorded = provider.recorded();
    assert!(recorded[0].tools.iter().any(|name| name == "skill"));
    let fed_back = format!("{:?}", recorded[1].messages);
    assert!(fed_back.contains("Check the VAT line first."));
    assert!(fed_back.contains("has no file references/missing.md"));

    let versions = skill_usage(&fixture.pool, SkillOwner::Application(fixture.app), skill)
        .await?
        .ok_or("missing skill usage")?;
    assert_eq!(versions[0].loaded_runs, 1);
    assert!(versions[0].last_loaded_at.is_some());

    publish_invoice_skill(
        &fixture,
        &objects,
        "---\nname: invoice\ndescription: Read invoices.\n---\nCheck the total first.",
    )
    .await?;
    assert!(matches!(
        fixture
            .submit_input(session, 60_000, "compact", "Continue")
            .await?,
        patina_store::runs::AcceptRunOutcome::Accepted(_)
    ));
    let next = fixture.claim().await?;
    let provider = compact_invoice_history(&worker, &next).await;
    assert_eq!(
        fixture.snapshot(next.fence.run_id).await?.status,
        "succeeded"
    );
    let requests = provider.recorded();
    // Ledger summaries omit transient resource observations.
    let retained: Vec<_> = recorded[1]
        .messages
        .iter()
        .filter(|m| !super::resources::is_observation(m))
        .cloned()
        .collect();
    assert!(requests[0].messages.starts_with(&retained));
    assert!(format!("{:?}", requests[0].messages).contains("Check the VAT line first."));
    let summary = requests[1]
        .messages
        .iter()
        .find(|message| message.metadata.compaction_summary)
        .and_then(|message| message.content.first())
        .and_then(MessageContentBlock::as_text)
        .ok_or("missing compaction summary")?;
    assert!(summary.contains("Skills loaded earlier in this conversation: invoice (v2)."));
    Ok(())
}

async fn compact_invoice_history(
    worker: &crate::worker::Worker,
    next: &ClaimedRun,
) -> RecordingProvider {
    let provider = RecordingProvider::new(
        "openai",
        [
            (
                vec![Message::assistant().with_text("The invoice review started.")],
                Some(usage_with_finish(Some("stop"))),
            ),
            (
                vec![Message::assistant().with_text("Review complete.")],
                Some(usage_with_finish(Some("stop"))),
            ),
        ],
    );
    worker
        .supervise(next, &CancellationToken::new(), |mut agent| {
            let provider = &provider;
            async move {
                agent.test_context_limit = Some(8_192);
                agent
                    .execute_for_box(ModelSource::ApiKey(provider), None, RemoteTools::default())
                    .await
            }
        })
        .await;
    provider
}
