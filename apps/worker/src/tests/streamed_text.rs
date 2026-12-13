use chrono::{DateTime, Utc};
use futures_util::TryStreamExt as _;
use oi_kit_provider_types::formats::openai_responses::responses_api_to_streaming_message;
use tokio::time::sleep;

use super::*;

pub(super) fn assert_parts(events: &[(i32, String, Value)], expected: &[&str]) {
    let mut parts = Vec::new();
    let mut active = None;
    for (_, kind, payload) in events {
        match kind.as_str() {
            "text.started" => {
                let id = payload["partId"].as_str().unwrap();
                assert!(active.replace(id).is_none());
                assert!(parts.iter().all(|(previous, _)| *previous != id));
                parts.push((id, String::new()));
            }
            "text.delta" => {
                assert_eq!(active, payload["partId"].as_str());
                parts
                    .last_mut()
                    .unwrap()
                    .1
                    .push_str(payload["delta"].as_str().unwrap());
            }
            "text.completed" => assert_eq!(active.take(), payload["partId"].as_str()),
            _ => {}
        }
    }
    assert!(active.is_none());
    assert_eq!(
        parts
            .iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        expected
    );
}

#[tokio::test]
async fn broken_stream_without_usage_charges_the_partial_output() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query(
        "INSERT INTO credit_allocation (application_id, tenant_id, revision, ceiling,
            max_attempt_charge, input_token_rate, output_token_rate, declared_provider_overshoot, revoked)
         VALUES ($1, 'tenant', 1, 10000, 10, 0, 1, 0, false)",
    )
    .bind(fixture.app.0)
    .execute(&fixture.pool)
    .await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    let chunks = stream::iter([
        Ok((Some(Message::assistant().with_text("partial answer")), None)),
        Err(ProviderError::NetworkError("stream dropped".into())),
    ]);
    execute(
        &fixture.worker(4),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Stream(Box::pin(chunks))]),
    )
    .await;
    assert_eq!(fixture.snapshot(run).await?.status, "failed");
    let (held, committed, call_bound): (i64, i64, i64) = query_as(
        "SELECT b.held, b.committed, h.held
         FROM model_call_credit h JOIN credit_budget b USING (application_id, tenant_id, period_start)
         WHERE (h.application_id, h.run_id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(held, 0);
    assert!(
        (2..call_bound).contains(&committed),
        "committed {committed} of {call_bound}"
    );
    Ok(())
}

#[tokio::test]
async fn crashed_model_call_does_not_leave_credit_held_after_recovery() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query(
        "INSERT INTO credit_allocation (application_id, tenant_id, revision, ceiling,
            max_attempt_charge, input_token_rate, output_token_rate, declared_provider_overshoot, revoked)
         VALUES ($1, 'tenant', 1, 100000, 10, 1, 1, 0, false)",
    )
    .bind(fixture.app.0)
    .execute(&fixture.pool)
    .await?;
    let run = fixture.enqueue(120_000).await?;
    let first = fixture.claim().await?;
    let worker = fixture.worker(4);
    let stop = CancellationToken::new();
    let provider = FakeProvider::new([Script::SlowText]);
    let mut attempt = Box::pin(execute(&worker, &first, &stop, &provider));
    timeout(super::DB_TIMEOUT, async {
        tokio::select! {
            () = &mut attempt => Err("worker finished before the simulated crash"),
            () = provider.started.notified() => Ok(()),
        }
    })
    .await??;
    drop(attempt);
    let abandoned: (i64, bool, bool) = query_as(
        "SELECT h.held, c.finished_at IS NULL, c.recovery_estimated_input_tokens > 0
         FROM model_call_credit h JOIN operator_model_call c
           ON (c.application_id, c.id) = (h.application_id, h.call_id)
         WHERE (h.application_id, h.run_id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(abandoned.0 > 0 && abandoned.1 && abandoned.2);

    query("UPDATE run SET lease_expires_at = now() - interval '1 second' WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let retry = fixture.claim().await?;
    assert!(retry.resumed);
    execute(&worker, &retry, &stop, &FakeProvider::new([Script::Text])).await;
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");

    patina_store::retention::delete_expired_runs(&fixture.pool, Some(fixture.app), 20).await?;
    let (held, committed, within_ceiling): (i64, i64, bool) = query_as(
        "SELECT held, committed, held + committed <= ceiling
         FROM credit_budget WHERE (application_id, tenant_id) = ($1, 'tenant')",
    )
    .bind(fixture.app.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(within_ceiling && committed > 0);
    assert_eq!(held, 0, "the crashed attempt can no longer report usage");
    Ok(())
}

#[tokio::test]
async fn recovery_finishes_the_part_of_a_committed_response_that_was_already_streaming()
-> TestResult {
    use patina_store::execution::release_for_recovery;

    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(60_000).await?;
    let first = fixture.claim().await?;
    let worker = fixture.worker(4);
    let stop = CancellationToken::new();
    let prefix = "é".repeat(2100);
    let suffix = " and the buffered ending";
    let response = stream::iter([
        Ok((Some(Message::assistant().with_text(&prefix)), None)),
        Ok((Some(Message::assistant().with_text(suffix)), None)),
    ]);
    let provider = FakeProvider::new([Script::Stream(Box::pin(response))]);
    let mut attempt = Box::pin(execute(&worker, &first, &stop, &provider));
    // Poll the worker to the next I/O boundary, then check the durable state before advancing it.
    timeout(super::DB_TIMEOUT, async {
        loop {
            if futures_util::poll!(&mut attempt).is_ready() {
                return Err("worker finished before the simulated crash".into());
            }
            let committed: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM run_step
                 WHERE (application_id, run_id) = ($1, $2) AND kind = 'model_response')",
            )
            .bind(fixture.app.0)
            .bind(run.0)
            .fetch_one(&fixture.pool)
            .await?;
            if committed {
                return Ok::<_, Box<dyn Error>>(());
            }
        }
    })
    .await??;
    drop(attempt);
    let prior = fixture.events(run).await?;
    let published: Vec<_> = prior
        .iter()
        .filter(|(_, kind, _)| kind.starts_with("text."))
        .collect();
    assert_eq!(published.len(), 2);
    assert_eq!(published[0].1, "text.started");
    assert_eq!(published[1].1, "text.delta");
    assert_eq!(published[1].2["delta"], prefix);

    assert_eq!(
        release_for_recovery(&fixture.pool, first.fence).await?,
        LeaseState::Active
    );
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let next = fixture.claim().await?;
    assert!(next.resumed);
    execute(&worker, &next, &stop, &FakeProvider::new([])).await;
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    let events = fixture.events(run).await?;
    assert_parts(&events, &[&format!("{prefix}{suffix}")]);
    assert_eq!(
        events
            .iter()
            .filter(|(_, kind, _)| kind == "text.delta")
            .count(),
        2
    );
    Ok(())
}

#[tokio::test]
async fn streamed_text_coalesces_slow_chunks_before_terminal() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    query("UPDATE run SET output_schema = '{\"type\":\"string\"}' WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
    let claimed = fixture.claim().await?;
    let chunks = stream::unfold(0, |index| async move {
        if index % 8 == 0 && index != 0 {
            sleep(Duration::from_millis(360)).await;
        }
        (index < 32).then(|| {
            let token = if matches!(index, 0 | 31) { "\"" } else { "x" };
            (
                Ok((Some(Message::assistant().with_text(token)), None)),
                index + 1,
            )
        })
    });
    execute(
        &fixture.worker(4),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Stream(Box::pin(chunks))]),
    )
    .await;

    let row = fixture.snapshot(run).await?;
    assert_eq!(row.status, "succeeded");
    let text = row
        .result
        .as_ref()
        .and_then(|result| result["text"].as_str())
        .ok_or("missing text")?;
    assert_eq!(text, json!("x".repeat(30)).to_string());
    assert_parts(&fixture.events(run).await?, &[text]);
    let timeline: Vec<(String, DateTime<Utc>)> = query_as(
        "SELECT type, created_at FROM run_event WHERE (application_id, run_id) = ($1, $2)
         AND type IN ('text.delta', 'text.completed') ORDER BY seq",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_all(&fixture.pool)
    .await?;
    let (completion, deltas) = timeline.split_last().ok_or("missing text events")?;
    assert_eq!(completion.0, "text.completed");
    assert!((3..=8).contains(&deltas.len()), "{timeline:?}");
    assert!(
        (completion.1 - deltas[0].1).num_milliseconds() >= 600,
        "{timeline:?}"
    );
    assert!(
        deltas
            .windows(2)
            .all(|w| (w[1].1 - w[0].1).num_milliseconds() >= 150),
        "{timeline:?}"
    );
    Ok(())
}

#[tokio::test]
async fn streamed_text_finalized_responses_extend_or_replace_a_sent_prefix() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let prefix = "é".repeat(2048);
    let extension = format!("{prefix} and more");
    for (finalized, expected) in [
        (extension.as_str(), vec![extension.as_str()]),
        ("Corrected", vec![prefix.as_str(), "Corrected"]),
    ] {
        let run = fixture.enqueue(10_000).await?;
        let claimed = fixture.claim().await?;
        let lines = stream::iter(
            [
                json!({
                    "type":"response.output_text.delta","sequence_number":1,
                    "item_id":"msg_1","output_index":0,"content_index":0,"delta":prefix
                }),
                json!({
                    "type":"response.completed","sequence_number":2,
                    "response":{
                        "id":"resp_1","object":"response","status":"completed","model":"scripted",
                        "output":[{
                            "type":"message","id":"msg_1","status":"completed","role":"assistant",
                            "content":[{"type":"output_text","text":finalized,"annotations":[]}]
                        }]
                    }
                }),
            ]
            .map(|event| Ok(format!("data: {event}"))),
        );
        let responses =
            responses_api_to_streaming_message(lines).map_err(ProviderError::stream_decode_error);
        execute(
            &fixture.worker(4),
            &claimed,
            &CancellationToken::new(),
            &FakeProvider::new([Script::Stream(Box::pin(responses))]),
        )
        .await;
        let row = fixture.snapshot(run).await?;
        assert_eq!(row.result, Some(json!({"kind":"text","text":finalized})));
        let events = fixture.events(run).await?;
        assert_parts(&events, &expected);
        let deltas: Vec<_> = events
            .iter()
            .filter(|event| event.1 == "text.delta")
            .map(|event| event.2["delta"].as_str().unwrap())
            .collect();
        assert_eq!(
            deltas,
            [
                prefix.as_str(),
                finalized.strip_prefix(&prefix).unwrap_or(finalized)
            ]
        );
    }
    Ok(())
}

#[tokio::test]
async fn streamed_text_pause_continues_the_same_part() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    let pause = stream::iter([Ok((
        Some(Message::assistant().with_text("First. ")),
        Some(
            ProviderUsage::new("scripted".to_owned(), Usage::default())
                .with_finish_reasons(vec!["pause_turn".to_owned()]),
        ),
    ))]);
    execute(
        &fixture.worker(4),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Stream(Box::pin(pause)), Script::Text]),
    )
    .await;
    let row = fixture.snapshot(run).await?;
    assert_eq!(
        row.result,
        Some(json!({"kind":"text","text":"First. final answer"}))
    );
    assert_parts(&fixture.events(run).await?, &["First. final answer"]);
    Ok(())
}

#[tokio::test]
async fn streamed_text_success_preserves_unretained_delivery_and_events() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    query("UPDATE run SET retention = 'none' WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
    let claimed = fixture.claim().await?;
    let chunks = stream::iter([Ok((
        Some(Message::assistant().with_text("a".repeat(4096))),
        None,
    ))]);
    execute(
        &fixture.worker(4),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Stream(Box::pin(chunks))]),
    )
    .await;
    let events = fixture.events(run).await?;
    assert_eq!(
        events
            .iter()
            .map(|event| event.1.as_str())
            .collect::<Vec<_>>(),
        [
            "status.changed",
            "run.started",
            "usage.reported",
            "text.started",
            "text.delta",
            "text.completed",
            "run.succeeded"
        ]
    );
    assert_eq!(events[3].2, json!({"partId":"response"}));
    assert_eq!(events[4].2, json!({"partId":"response","delta":""}));
    assert_eq!(events[5].2, events[3].2);
    assert_eq!(
        events[6].2["result"],
        json!({"kind":"text","text":"","redacted":{"textBytes":4096,"citationCount":0}})
    );
    let result: Value =
        query_scalar("SELECT delivery_result FROM run WHERE (application_id, id) = ($1, $2)")
            .bind(fixture.app.0)
            .bind(run.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(result, json!({"kind":"text","text":"a".repeat(4096)}));
    Ok(())
}

#[tokio::test]
async fn streamed_text_event_write_respects_cancel_requests_and_lost_fences() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    let before = fixture.events(run).await?;
    let payload = json!({"partId":"part","delta":"late"});
    let stale = RunFence {
        fence: claimed.fence.fence - 1,
        ..claimed.fence
    };
    assert_eq!(
        append_run_event(&fixture.pool, stale, "text.delta", &payload).await?,
        LeaseState::FenceLost
    );
    request_run_cancel(&fixture.pool, fixture.scope(), run).await?;
    assert_eq!(
        append_run_event(&fixture.pool, claimed.fence, "text.delta", &payload).await?,
        LeaseState::CancelRequested
    );
    assert_eq!(fixture.events(run).await?, before);
    Ok(())
}
