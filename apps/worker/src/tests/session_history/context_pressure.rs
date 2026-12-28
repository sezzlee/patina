use super::*;

#[tokio::test]
async fn context_limit_trims_request_and_preserves_committed_history() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (session, old) = context_history(&fixture, &"old".repeat(400)).await?;
    let next = context_claim(&fixture, session).await?;
    let provider = FakeProvider::recording([
        Script::ContextLengthExceeded {
            reports_usage: true,
        },
        Script::Text,
    ]);
    execute_with_context_limit(&fixture, &next, &provider, 1_536).await;

    let requests = provider.requests.unwrap().into_inner()?;
    assert_eq!(requests.len(), 2);
    assert_summary_requested(&requests[0]);
    assert_omitted(&requests[1]);
    assert_context_trimmed(&fixture, &next, "run.succeeded").await?;
    assert_context_success(&fixture, &next, session, &old, 2).await
}

#[tokio::test]
async fn context_terminal_event_omits_trim_counts_on_untrimmed_run() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (session, old) = context_history(&fixture, "old").await?;
    query(
        "UPDATE profile_revision SET settings = settings || '{\"contextLimit\": 1}'::jsonb
            WHERE profile_id = $1 AND revision = 1",
    )
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    let next = context_claim(&fixture, session).await?;
    let provider = FakeProvider::recording([Script::Text]);
    execute(
        &fixture.worker(),
        &next,
        &CancellationToken::new(),
        &provider,
    )
    .await;
    let requests = provider.requests.unwrap().into_inner()?;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].len(), 5);
    assert_eq!(requests[0][0].content[0].as_text(), Some("old"));
    assert_context_success(&fixture, &next, session, &old, 1).await?;
    let events = fixture.events(next.fence.run_id).await?;
    assert!(
        events
            .iter()
            .all(|(_, _, payload)| payload.get("contextTrimmed").is_none())
    );
    Ok(())
}

#[tokio::test]
async fn context_refusal_retries_with_less_history_and_records_reported_usage() -> TestResult {
    for reports_usage in [false, true] {
        let fixture = Fixture::new(None).await?;
        let (session, old) = context_history(&fixture, &"old".repeat(45)).await?;
        let next = context_claim(&fixture, session).await?;
        let provider = FakeProvider::recording([
            Script::ContextLengthExceeded { reports_usage },
            Script::Text,
        ]);
        execute_with_context_limit(&fixture, &next, &provider, 2_048).await;

        let requests = provider.requests.unwrap().into_inner()?;
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].len(), 5);
        assert_eq!(
            requests[0]
                .iter()
                .filter(|message| crate::agent::resources::is_observation(message))
                .count(),
            2
        );
        assert_omitted(&requests[1]);
        assert_context_success(&fixture, &next, session, &old, 1 + i32::from(reports_usage))
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn context_second_refusal_fails_with_usage_and_without_text() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (session, old) = context_history(&fixture, &"old".repeat(45)).await?;
    let next = context_claim(&fixture, session).await?;
    let provider = FakeProvider::recording([
        Script::ContextLengthExceeded {
            reports_usage: true,
        },
        Script::ContextLengthExceeded {
            reports_usage: true,
        },
    ]);
    execute_with_context_limit(&fixture, &next, &provider, 2_048).await;

    let requests = provider.requests.unwrap().into_inner()?;
    assert_eq!(requests.len(), 2);
    assert_omitted(&requests[1]);
    let row = fixture.snapshot(next.fence.run_id).await?;
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
    assert_eq!((row.input_tokens, row.output_tokens), (Some(22), Some(6)));
    let events = fixture.events(next.fence.run_id).await?;
    assert!(!events.iter().any(|event| event.1.starts_with("text.")));
    assert!(
        events
            .iter()
            .any(|(_, kind, payload)| kind == "context.compacted"
                && payload["phase"] == "overflow"
                && payload["strategy"] == "dropped")
    );
    let history = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, old.head_seq);
    assert!(
        history
            .items
            .iter()
            .map(|item| &item.item)
            .eq(old.items.iter().map(|item| &item.item))
    );
    Ok(())
}

fn assert_summary_requested(messages: &[Message]) {
    assert!(
        messages.last().unwrap().content[0]
            .as_text()
            .unwrap()
            .contains("Summarize the conversation for continuation")
    );
}

#[tokio::test]
async fn context_oversize_current_turn_fails_before_calling_provider() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (session, old) = context_history(&fixture, "old").await?;
    assert!(matches!(
        fixture
            .submit_input(session, 10_000, "oversize", &"long".repeat(200))
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let next = fixture.claim().await?;
    let provider = FakeProvider::recording([]);
    execute_with_context_limit(&fixture, &next, &provider, 1_536).await;
    assert!(provider.requests.unwrap().into_inner()?.is_empty());
    let row = fixture.snapshot(next.fence.run_id).await?;
    assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
    let history = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, old.head_seq);
    Ok(())
}

async fn assert_context_trimmed(
    fixture: &Fixture,
    run: &ClaimedRun,
    terminal_kind: &str,
) -> TestResult {
    let events = fixture.events(run.fence.run_id).await?;
    let mut marked = events
        .iter()
        .filter(|(_, _, payload)| payload.get("contextTrimmed").is_some());
    let (seq, kind, payload) = marked.next().ok_or("missing context trim counts")?;
    assert_eq!(kind, terminal_kind);
    assert!(marked.next().is_none());
    assert_eq!(*seq, events.last().ok_or("missing terminal event")?.0);
    let expected = json!({"turnsDropped": 1, "toolResultsShortened": 0});
    assert_eq!(payload["contextTrimmed"], expected);
    let wire = serde_json::to_value(RunEvent::from_payload(
        run.fence.run_id,
        *seq,
        "2026-01-02T03:04:05.006Z".into(),
        kind,
        payload.clone(),
    )?)?;
    assert_eq!(wire["contextTrimmed"], expected);
    Ok(())
}

async fn execute_with_context_limit(
    fixture: &Fixture,
    run: &ClaimedRun,
    provider: &FakeProvider,
    limit: usize,
) {
    fixture
        .worker()
        .supervise(run, &CancellationToken::new(), |mut agent| async move {
            agent.test_context_limit = Some(limit);
            agent
                .execute(crate::agent::ModelSource::ApiKey(provider))
                .await
        })
        .await;
}

fn assert_omitted(messages: &[Message]) {
    let messages: Vec<_> = messages
        .iter()
        .filter(|m| !crate::agent::resources::is_observation(m))
        .collect();
    assert_eq!(messages.len(), 2);
    assert_eq!(
        messages[0].content[0].as_text(),
        Some("Earlier conversation was omitted.")
    );
    assert_eq!(messages[1].content[0].as_text(), Some("follow-up"));
}

async fn assert_context_success(
    fixture: &Fixture,
    run: &ClaimedRun,
    session: SessionId,
    old: &patina_store::session_history::SessionHistory,
    reported_calls: i32,
) -> TestResult {
    let row = fixture.snapshot(run.fence.run_id).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(
        (row.input_tokens, row.output_tokens),
        (Some(11 * reported_calls), Some(3 * reported_calls))
    );
    let events = fixture.events(run.fence.run_id).await?;
    assert_eq!(
        events
            .iter()
            .filter(|event| event.1 == "usage.reported")
            .count(),
        usize::try_from(reported_calls)?
            + usize::from(
                events
                    .iter()
                    .any(|(_, k, p)| k == "context.compacted" && p["phase"] == "before_call")
            )
    );
    super::streamed_text::assert_parts(&events, &["final answer"]);
    assert!(
        !events
            .iter()
            .any(|event| event.2.to_string().contains("discarded"))
    );
    let history = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, old.head_seq + 3);
    let stored: Vec<Value> = query_scalar("SELECT item FROM session_history_item WHERE application_id=$1 AND session_id=$2 ORDER BY seq")
        .bind(fixture.app.0).bind(session.0).fetch_all(&fixture.pool).await?;
    assert!(
        stored
            .iter()
            .take(old.items.len())
            .eq(old.items.iter().map(|item| &item.item))
    );
    let replay: Vec<_> = history
        .items
        .iter()
        .map(|item| &item.item["message"]["content"][0]["text"])
        .filter(|v| {
            !v.as_str()
                .is_some_and(|s| s.starts_with("Resources at decision."))
        })
        .collect();
    assert_eq!(replay[replay.len() - 2..], ["follow-up", "final answer"]);
    if events
        .iter()
        .any(|(_, _, payload)| payload.get("contextTrimmed").is_some())
    {
        assert_eq!(replay.len(), 3);
        assert_eq!(replay[0], "Earlier conversation was omitted.");
    } else {
        assert_eq!(
            replay.len(),
            old.items
                .iter()
                .filter(|i| !i.item["message"]["content"][0]["text"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("Resources at decision.")))
                .count()
                + 2
        );
    }
    Ok(())
}
