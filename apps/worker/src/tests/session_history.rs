// file-length-exemption: History tests compare stored turns with the requests a fresh worker replays under context limits.
use patina_contracts::v1::{RunEvent, RunResult};
use patina_store::{
    retention::{delete_expired_runs, delete_pending_session_batch, purge_expired_run_events},
    session_history::{HistoryTurn, load_history, load_history_within},
    sessions::{RequestSessionDeletionOutcome, request_session_deletion},
};

use super::*;

fn completed(run: &ClaimedRun, base_seq: i64, text: &str) -> Finished {
    let stored = |mut message: Message| {
        message.created = 0;
        json!({"version": 1, "message": message})
    };
    Finished::SucceededWithHistory(
        RunResult::Text {
            text: text.into(),
            citations: Vec::new(),
        },
        HistoryTurn {
            compaction: None,
            session_id: run.session_id,
            base_seq,
            provider: "test".into(),
            model: "scripted".into(),
            items: vec![
                stored(Message::user().with_text("one")),
                stored(Message::assistant().with_text(text)),
            ],
        },
    )
}

fn compacted(run: &ClaimedRun, base_seq: i64, handoff: &str) -> Finished {
    let Finished::SucceededWithHistory(result, mut turn) = completed(run, base_seq, "answer")
    else {
        panic!("expected successful history turn");
    };
    let mut summary = Message::user().with_text(handoff);
    summary.created = 0;
    summary.metadata.compaction_summary = true;
    turn.compaction = Some(vec![
        turn.items[0].clone(),
        json!({"version": 1, "message": summary}),
        turn.items[1].clone(),
    ]);
    Finished::SucceededWithHistory(result, turn)
}

#[tokio::test]
async fn session_cleanup_batches_remove_only_the_marked_session() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let pool = &fixture.pool;
    let app = fixture.app;
    let with_files = fixture.session().await?;
    let target = fixture.session().await?;
    let other = fixture.session().await?;
    let mut runs = Vec::new();
    for (session, key, seq) in [(target, "one", 0), (target, "two", 2), (other, "one", 0)] {
        assert!(matches!(
            fixture.submit_input(session, 10_000, key, "input").await?,
            AcceptRunOutcome::Accepted(_)
        ));
        let claim = fixture.claim().await?;
        assert_eq!(claim.session_id, session);
        assert_eq!(
            finish_run(pool, claim.fence, completed(&claim, seq, "done")).await?,
            FinishState::Finished
        );
        runs.push(claim.fence.run_id);
    }
    let [first, second, kept] = runs[..] else {
        panic!("expected three runs");
    };
    let events_before = fixture.events(first).await?;
    let second_events = fixture.events(second).await?;
    let kept_events = fixture.events(kept).await?;
    assert!(events_before.len() > 1);
    assert!(!kept_events.is_empty());

    query(
        "INSERT INTO session_file (application_id, session_id, path, object_key, size, sha256, origin)
         VALUES ($1, $2, 'fixture.txt', 'fixture-object', 0, $3, 'application')",
    )
    .bind(app.0)
    .bind(with_files.0)
    .bind([0_u8; 32].as_slice())
    .execute(pool)
    .await?;
    for session in [with_files, target] {
        assert_eq!(
            request_session_deletion(pool, fixture.scope(), session).await?,
            RequestSessionDeletionOutcome::Accepted
        );
    }

    assert!(delete_pending_session_batch(pool, Some(app), 1, 1).await?);
    assert_eq!(fixture.events(first).await?.len(), events_before.len() - 1);
    assert_eq!(fixture.events(second).await?, second_events);
    assert_eq!(load_history(pool, app, target).await?.unwrap().head_seq, 4);

    while delete_pending_session_batch(pool, Some(app), 1, 1).await? {}
    assert!(load_history(pool, app, target).await?.is_none());
    for run in [first, second] {
        assert!(fixture.snapshot(run).await.is_err());
        assert!(fixture.events(run).await?.is_empty());
    }

    let remaining: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM session_history WHERE application_id = $1 AND session_id = $2),
                (SELECT count(*) FROM session_history_turn WHERE application_id = $1 AND session_id = $2),
                (SELECT count(*) FROM session_history_item WHERE application_id = $1 AND session_id = $2),
                (SELECT COALESCE(sum(count), 0) FROM deleted_run_quota WHERE application_id = $1)",
    )
    .bind(app.0)
    .bind(target.0)
    .fetch_one(pool)
    .await?;
    assert_eq!(remaining, (0, 0, 0, 2));
    assert!(fixture.snapshot(kept).await.is_ok());
    assert_eq!(fixture.events(kept).await?, kept_events);
    assert_eq!(
        load_history(pool, app, other).await?.unwrap().items.len(),
        2
    );
    let file_remains: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM session_file WHERE application_id = $1 AND session_id = $2)",
    )
    .bind(app.0)
    .bind(with_files.0)
    .fetch_one(pool)
    .await?;
    assert!(file_remains);
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "One scripted takeover checks both the in-flight retry and the next session turn."
)]
async fn steer_survives_takeover_and_arrivals_during_replay_extend_the_prefix() -> TestResult {
    use patina_contracts::v1::SendRunMessageRequest;
    use patina_store::run_messages::{EnqueueOutcome, enqueue};
    let fixture = Fixture::new(None).await?;
    let session = fixture.session().await?;
    let AcceptRunOutcome::Accepted(accepted) = fixture.submit(session, 60_000).await? else {
        panic!("run rejected")
    };
    let run = accepted.run.id;
    let send = async |key: &str, text: &str| -> TestResult {
        let outcome = enqueue(
            &fixture.pool,
            fixture.scope(),
            run,
            key,
            &SendRunMessageRequest { text: text.into() },
        )
        .await?;
        assert!(matches!(outcome, EnqueueOutcome::Accepted(_)));
        Ok(())
    };
    send("first", "  first\nα\u{301}").await?;
    let first = fixture.claim().await?;
    let worker = fixture.worker();
    let interrupt = CancellationToken::new();
    let provider = FakeProvider::recording([Script::Slow]);
    let mut attempt = Box::pin(execute(&worker, &first, &interrupt, &provider));
    tokio::select! {
        () = &mut attempt => return Err("worker finished before takeover".into()),
        () = provider.started.notified() => {}
    }
    send("second", "second").await?;
    send("third", "third").await?;
    drop(attempt);
    assert_eq!(
        patina_store::execution::release_for_recovery(&fixture.pool, first.fence).await?,
        LeaseState::Active
    );
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let retry = fixture.claim().await?;
    assert!(retry.resumed);
    let draft = Script::Stream(Box::pin(stream::iter([Ok((
        Some(Message::assistant().with_text("draft")),
        None,
    ))])));
    let next = FakeProvider::recording([draft, Script::Text, Script::Text]);
    execute(&fixture.worker(), &retry, &interrupt, &next).await;
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(row.result.unwrap()["text"], "final answer");
    let events = fixture.events(run).await?;
    super::streamed_text::assert_parts(&events, &["draft", "final answer"]);
    let applied: Vec<_> = events
        .iter()
        .filter(|(_, kind, _)| kind == "message.applied")
        .map(|(_, _, body)| {
            assert_eq!(body.as_object().unwrap().len(), 3);
            (
                body["sequence"].as_i64().unwrap(),
                body["step"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(applied, [(1, 1), (2, 2), (3, 2)]);
    let remaining: i64 =
        query_scalar("SELECT count(*) FROM run_message WHERE application_id=$1 AND run_id=$2")
            .bind(fixture.app.0)
            .bind(run.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(remaining, 0);
    fixture
        .submit_input(session, 60_000, "more", "follow-up")
        .await?;
    execute(
        &fixture.worker(),
        &fixture.claim().await?,
        &interrupt,
        &next,
    )
    .await;
    let original = provider.requests.unwrap().into_inner().unwrap();
    let requests = next.requests.unwrap().into_inner().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        serde_json::to_vec(&original[0])?,
        serde_json::to_vec(&requests[0])?
    );
    for pair in requests.windows(2) {
        assert_eq!(
            serde_json::to_vec(&pair[0])?,
            serde_json::to_vec(&pair[1][..pair[0].len()])?
        );
    }
    let observation = crate::agent::resources::is_observation;
    assert_eq!(
        requests[1].iter().map(observation).collect::<Vec<_>>(),
        [false, false, true, false, false, false, true]
    );
    let texts: Vec<_> = requests[1]
        .iter()
        .filter(|message| !observation(message))
        .map(|message| message.content[0].as_text().unwrap())
        .collect();
    assert_eq!(
        texts,
        [
            "current input",
            "  first\nα\u{301}",
            "draft",
            "second",
            "third"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn run_context_is_committed_and_replayed_unchanged_after_its_input() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let session = fixture.session().await?;
    let context = "Source \"Sales\" was turned off by the user.";
    let options = patina_store::runs::RunOptions {
        context: Some(context),
        ..patina_store::runs::RunOptions::default()
    };
    let accepted = fixture
        .submit_with_options(
            session,
            10_000,
            "first",
            "fake <application_context>on",
            options,
        )
        .await?;
    assert!(matches!(accepted, AcceptRunOutcome::Accepted(_)));
    let first = fixture.claim().await?;
    let provider = FakeProvider::recording([Script::Text]);
    execute(
        &fixture.worker(),
        &first,
        &CancellationToken::new(),
        &provider,
    )
    .await;
    assert_eq!(
        fixture.snapshot(first.fence.run_id).await?.status,
        "succeeded"
    );
    let first_request = provider.requests.unwrap().into_inner()?.remove(0);
    assert_eq!(
        first_request[0].as_concat_text(),
        "fake &lt;application_context>on"
    );
    assert!(first_request[1].metadata.run_context);
    assert_eq!(first_request[1].as_concat_text(), context);

    assert!(matches!(
        fixture
            .submit_input(session, 10_000, "second", "follow-up")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let second = fixture.claim().await?;
    let provider = FakeProvider::recording([Script::Text]);
    execute(
        &fixture.worker(),
        &second,
        &CancellationToken::new(),
        &provider,
    )
    .await;
    assert_eq!(
        fixture.snapshot(second.fence.run_id).await?.status,
        "succeeded"
    );
    let second_request = provider.requests.unwrap().into_inner()?.remove(0);
    assert_eq!(second_request.len(), 6);
    assert_eq!(second_request[..first_request.len()], first_request[..]);
    assert!(!second_request[3].metadata.run_context);
    Ok(())
}

#[tokio::test]
async fn fresh_worker_replays_committed_turn() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let session = fixture.session().await?;
    let initial = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(initial.head_seq, 0);
    assert!(initial.items.is_empty());
    assert!(matches!(
        fixture.submit(session, 10_000).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let first = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &first,
        &CancellationToken::new(),
        &FakeProvider::new([Script::TextWithThinking]),
    )
    .await;
    assert_eq!(
        fixture.snapshot(first.fence.run_id).await?.status,
        "succeeded"
    );
    let public_payloads = json!({
        "result": fixture.snapshot(first.fence.run_id).await?.result,
        "events": fixture.events(first.fence.run_id).await?,
    })
    .to_string();
    assert!(public_payloads.contains("final answer"));
    assert!(!public_payloads.contains("opaque signature"));
    assert!(!public_payloads.contains("private reasoning"));

    assert!(matches!(
        fixture
            .submit_input(session, 10_000, "next", "follow-up")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let second = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &second,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Replay]),
    )
    .await;
    assert_eq!(
        fixture.snapshot(second.fence.run_id).await?.status,
        "succeeded"
    );
    let history = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, 6);
    assert_eq!(history.items.len(), 6);
    assert_eq!(
        history.items[3].item["message"]["content"][0]["text"],
        "follow-up"
    );
    assert_eq!(
        history.items[5].item["message"]["content"][0]["text"],
        "second answer"
    );
    Ok(())
}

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

async fn context_history(
    fixture: &Fixture,
    text: &str,
) -> TestResult<(SessionId, patina_store::session_history::SessionHistory)> {
    let session = fixture.session().await?;
    assert!(matches!(
        fixture.submit_input(session, 10_000, "first", text).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let first = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &first,
        &CancellationToken::new(),
        &FakeProvider::recording([Script::TextWithThinking]),
    )
    .await;
    let old = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(old.head_seq, 3);
    Ok((session, old))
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

async fn context_claim(fixture: &Fixture, session: SessionId) -> TestResult<ClaimedRun> {
    assert!(matches!(
        fixture
            .submit_input(session, 10_000, "context-next", "follow-up")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    fixture.claim().await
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

#[tokio::test]
async fn failed_run_replays_completed_tool_exchange_and_ending() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(10_000).await?;
    let run = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &run,
        &CancellationToken::new(),
        &FakeProvider::new([
            Script::Tool,
            Script::ContextLengthExceeded {
                reports_usage: true,
            },
            Script::ContextLengthExceeded {
                reports_usage: true,
            },
        ]),
    )
    .await;
    assert_eq!(fixture.snapshot(run_id).await?.status, "failed");
    let next = context_claim(&fixture, run.session_id).await?;
    let provider = FakeProvider::recording([Script::Text]);
    execute(
        &fixture.worker(),
        &next,
        &CancellationToken::new(),
        &provider,
    )
    .await;
    let messages = provider.requests.unwrap().into_inner()?.remove(0);
    assert_eq!(
        messages[1].content[1].as_tool_request().unwrap().id,
        "call-one"
    );
    assert_eq!(
        messages[2].content[0].as_tool_response().unwrap().id,
        "call-one"
    );
    assert_eq!(
        messages[2].content[0].as_tool_response_text().as_deref(),
        Some("Result omitted: the provider rejected the request that contained it.")
    );
    assert_eq!(
        messages[3].as_concat_text(),
        "This turn ended without an answer: the run failed."
    );
    assert_eq!(messages[4].as_concat_text(), "follow-up");
    Ok(())
}

#[tokio::test]
async fn invalid_fence_or_expired_lease_discards_history() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(10_000).await?;
    let run = fixture.claim().await?;
    let wrong_fence = RunFence {
        fence: run.fence.fence + 1,
        ..run.fence
    };
    assert_eq!(
        finish_run(
            &fixture.pool,
            wrong_fence,
            compacted(&run, 0, "uncommitted summary")
        )
        .await?,
        FinishState::FenceLost
    );
    assert_empty_history(&fixture, run.session_id).await?;
    query(
        "UPDATE run SET lease_expires_at = now() - interval '1 second'
           WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        finish_run(&fixture.pool, run.fence, completed(&run, 0, "answer")).await?,
        FinishState::FenceLost
    );
    assert_empty_history(&fixture, run.session_id).await?;
    assert_eq!(fixture.snapshot(run_id).await?.status, "running");
    Ok(())
}

#[tokio::test]
async fn session_history_compaction_commit_retries_match_the_summary_digest() -> TestResult {
    let fixture = Fixture::new(None).await?;
    fixture.enqueue(10_000).await?;
    let run = fixture.claim().await?;
    for _ in 0..2 {
        assert_eq!(
            finish_run(&fixture.pool, run.fence, compacted(&run, 0, "summary")).await?,
            FinishState::Finished
        );
    }
    let replay = load_history(&fixture.pool, fixture.app, run.session_id)
        .await?
        .unwrap();
    assert_eq!(replay.head_seq, 2);
    assert_eq!(replay.items.len(), 3);
    assert_eq!(
        replay.items[1].item["message"]["content"][0]["text"],
        "summary"
    );
    assert_eq!(
        finish_run(
            &fixture.pool,
            run.fence,
            compacted(&run, 0, "different summary")
        )
        .await?,
        FinishState::HistoryMismatch
    );
    Ok(())
}

#[tokio::test]
async fn retry_verifies_digest_and_stale_head_fails_run() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(10_000).await?;
    let first = fixture.claim().await?;
    for _ in 0..2 {
        assert_eq!(
            finish_run(&fixture.pool, first.fence, completed(&first, 0, "answer")).await?,
            FinishState::Finished
        );
    }
    assert_eq!(
        finish_run(
            &fixture.pool,
            first.fence,
            completed(&first, 0, "different")
        )
        .await?,
        FinishState::HistoryMismatch
    );
    assert_eq!(
        fixture
            .events(run_id)
            .await?
            .iter()
            .filter(|event| event.1 == "run.succeeded")
            .count(),
        1
    );
    assert!(matches!(
        fixture
            .submit_input(first.session_id, 10_000, "next", "follow-up")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let second = fixture.claim().await?;
    assert_eq!(
        finish_run(&fixture.pool, second.fence, completed(&second, 0, "stale")).await?,
        FinishState::Finished
    );
    let failed = fixture.snapshot(second.fence.run_id).await?;
    assert_eq!(failed.status, "failed");
    assert_eq!(failed.failure_code.as_deref(), Some("internal"));
    let history = load_history(&fixture.pool, fixture.app, first.session_id)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, 2);
    assert_eq!(history.items.len(), 2);
    assert_eq!(
        history.items[1].item["message"]["content"][0]["text"],
        "answer"
    );
    Ok(())
}

#[tokio::test]
async fn retention_preserves_history_and_session_deletion_cascades() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(10_000).await?;
    let run = fixture.claim().await?;
    assert_eq!(
        finish_run(&fixture.pool, run.fence, completed(&run, 0, "answer")).await?,
        FinishState::Finished
    );
    let other = Fixture::new(None).await?;
    assert!(
        load_history(&fixture.pool, other.app, run.session_id)
            .await?
            .is_none()
    );
    query(
        "UPDATE run SET finished_at = now() - interval '100 years'
           WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        purge_expired_run_events(&fixture.pool, Some(fixture.app), 10).await?,
        1
    );
    assert!(fixture.events(run_id).await?.is_empty());
    assert_eq!(
        delete_expired_runs(&fixture.pool, Some(fixture.app), 10).await?,
        1
    );
    assert_eq!(
        finish_run(&fixture.pool, run.fence, completed(&run, 0, "changed")).await?,
        FinishState::HistoryMismatch
    );
    assert_eq!(
        finish_run(&fixture.pool, run.fence, completed(&run, 0, "answer")).await?,
        FinishState::Finished
    );
    let history = load_history(&fixture.pool, fixture.app, run.session_id)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, 2);
    assert_eq!(history.items.len(), 2);
    assert_eq!(
        history.items[1].item["message"]["content"][0]["text"],
        "answer"
    );

    query("DELETE FROM session WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.session_id.0)
        .execute(&fixture.pool)
        .await?;
    assert!(
        load_history(&fixture.pool, fixture.app, run.session_id)
            .await?
            .is_none()
    );
    let rows: (i64, i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM session_history WHERE (application_id, session_id) = ($1, $2)),
                (SELECT count(*) FROM session_history_turn WHERE (application_id, session_id) = ($1, $2)),
                (SELECT count(*) FROM session_history_item WHERE (application_id, session_id) = ($1, $2))",
    )
    .bind(fixture.app.0)
    .bind(run.session_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(rows, (0, 0, 0));
    assert_eq!(
        finish_run(&fixture.pool, run.fence, completed(&run, 0, "answer")).await?,
        FinishState::FenceLost
    );
    Ok(())
}

async fn assert_empty_history(fixture: &Fixture, session: SessionId) -> TestResult {
    let history = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, 0);
    assert!(history.items.is_empty());
    Ok(())
}

#[tokio::test]
async fn history_load_keeps_the_newest_turns_within_its_bound() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (session, _) = context_history(&fixture, "first question").await?;
    let next = context_claim(&fixture, session).await?;
    execute(
        &fixture.worker(),
        &next,
        &CancellationToken::new(),
        &FakeProvider::recording([Script::Text]),
    )
    .await;
    let full = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(
        (full.head_seq, full.items.len(), full.turns_omitted),
        (6, 6, 0)
    );

    let bounded = load_history_within(&fixture.pool, fixture.app, session, 1)
        .await?
        .unwrap();
    assert_eq!(bounded.head_seq, 6);
    assert_eq!(bounded.turns_omitted, 1);
    assert_eq!(bounded.items.len(), 3);
    assert!(bounded.items.iter().all(|item| item.turn_first_seq == 4));
    Ok(())
}
