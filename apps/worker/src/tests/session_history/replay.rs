use super::*;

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
