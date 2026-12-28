use patina_contracts::v1::{FailureCode, RunFailure};
use serde_json::Value;

use super::{
    ACTOR, ApplicationId, FinishState, Finished, Fixture, LeaseState, Request, RunFence, RunId,
    StatusCode, TENANT, TIMEOUT, TestResult, append_run_event, application, call, collect, finish,
    json, next_event, open, query, queued_run, recover_expired_runs, running_run, timeout,
};
use axum::http::request::Builder;
use http_body_util::BodyExt as _;
use patina_store::execution::finish_run;

fn request(fixture: &Fixture, run_id: RunId, query: &str) -> Builder {
    fixture.request("GET", &format!("/v1/runs/{}/ui-stream{query}", run_id.0))
}

async fn append(fixture: &Fixture, fence: RunFence, kind: &str, payload: &Value) -> TestResult {
    assert_eq!(
        append_run_event(&fixture.pool, fence, kind, payload).await?,
        LeaseState::Active
    );
    Ok(())
}

#[tokio::test]
async fn context_compacted_replays_on_v1_wire_and_ui_stream() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    let payload = json!({
        "phase": "overflow", "strategy": "summarized",
        "estimatedTokensBefore": 125_000, "estimatedTokensAfter": 20_900,
        "toolResultsCleared": 0
    });
    append(&fixture, fence, "context.compacted", &payload).await?;
    finish(&fixture, fence).await?;
    let response = open(&fixture, super::request(&fixture, fence.run_id, "")).await?;
    let body = collect(response).await?;
    let wire = std::str::from_utf8(&body)?
        .split("\n\n")
        .find(|chunk| chunk.lines().any(|line| line == "event: context.compacted"))
        .and_then(|chunk| chunk.lines().find_map(|line| line.strip_prefix("data: ")))
        .ok_or("missing context.compacted event")?;
    let wire: Value = serde_json::from_str(wire)?;
    for (key, value) in payload.as_object().unwrap() {
        assert_eq!(&wire[key], value);
    }
    let response = open(&fixture, request(&fixture, fence.run_id, "")).await?;
    let body = collect(response).await?;
    let ui = std::str::from_utf8(&body)?
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|chunk| {
            chunk["messageMetadata"]["patina"]
                .get("contextCompacted")
                .is_some()
        })
        .ok_or("missing UI context compaction metadata")?;
    assert_eq!(ui["type"], "message-metadata");
    assert_eq!(ui["messageMetadata"]["patina"]["contextCompacted"], payload);
    Ok(())
}

#[tokio::test]
async fn finished_ui_replays_complete_chunks_even_with_cursors() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    for (kind, payload) in [
        ("text.started", json!({"partId":"p1"})),
        ("text.delta", json!({"partId":"p1","delta":"Hel"})),
        ("text.delta", json!({"partId":"p1","delta":"lo"})),
        ("text.completed", json!({"partId":"p1"})),
        (
            "tool.requested",
            json!({"toolCallId":"call-1","name":"lookup","input":{"id":7,"query":"x","a":1}}),
        ),
        (
            "tool.completed",
            json!({"toolCallId":"call-1","outcome":"succeeded","output":{"found":true}}),
        ),
        (
            "usage.reported",
            json!({"usage":{"inputTokens":12,"outputTokens":null}}),
        ),
        ("text.started", json!({"partId":"p2"})),
        ("text.delta", json!({"partId":"p2","delta":"World"})),
        ("text.completed", json!({"partId":"p2"})),
    ] {
        append(&fixture, fence, kind, &payload).await?;
    }
    finish(&fixture, fence).await?;

    let response = open(&fixture, request(&fixture, fence.run_id, "")).await?;
    let headers = response.headers();
    assert_eq!(headers["content-type"], "text/event-stream; charset=utf-8");
    assert_eq!(headers["cache-control"], "no-cache, no-transform");
    assert_eq!(headers["connection"], "keep-alive");
    assert_eq!(headers["x-accel-buffering"], "no");
    assert_eq!(headers["x-vercel-ai-ui-message-stream"], "v1");

    let first = collect(response).await?;
    let run_id = fence.run_id.0.to_string();
    let replay = request(&fixture, fence.run_id, "?after=invalid").header("last-event-id", "9");
    let uppercase_id = run_id.to_uppercase();
    let uppercase_path = fixture.request("GET", &format!("/v1/runs/{uppercase_id}/ui-stream"));
    for (body, id) in [
        (first, &run_id),
        (collect(open(&fixture, replay).await?).await?, &run_id),
        (
            collect(open(&fixture, uppercase_path).await?).await?,
            &uppercase_id,
        ),
    ] {
        let chunks = std::str::from_utf8(&body)?
            .strip_suffix("data: [DONE]\n\n")
            .ok_or("missing stream terminator")?
            .split_terminator("\n\n")
            .map(|frame| -> TestResult<Value> {
                Ok(serde_json::from_str(
                    frame.strip_prefix("data: ").ok_or("missing data prefix")?,
                )?)
            })
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            Value::Array(chunks),
            json!([
                {"type":"start","messageId":id,"messageMetadata":{"patina":{"v":1,"runId":id}}},
                {"type":"start-step"},
                {"type":"text-start","id":"p1"},
                {"type":"text-delta","id":"p1","delta":"Hel"},
                {"type":"text-delta","id":"p1","delta":"lo"},
                {"type":"text-end","id":"p1"},
                {"type":"tool-input-available","toolCallId":"call-1","toolName":"lookup","input":{"a":1,"id":7,"query":"x"},"providerExecuted":true,"dynamic":true},
                {"type":"tool-output-available","toolCallId":"call-1","output":{"found":true},"providerExecuted":true,"dynamic":true},
                {"type":"message-metadata","messageMetadata":{"patina":{"v":1,"runId":run_id,"usage":{"inputTokens":12,"outputTokens":null},"usageSnapshot":[{"inputTokens":12,"outputTokens":null}]}}},
                {"type":"text-start","id":"p2"}, {"type":"text-delta","id":"p2","delta":"World"}, {"type":"text-end","id":"p2"},
                {"type":"finish-step"}, {"type":"finish","finishReason":"stop"}
            ])
        );
    }
    Ok(())
}

#[tokio::test]
async fn usage_reports_replay_as_single_entry_snapshots() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    let interim = json!({
        "inputTokens": 12, "outputTokens": 3,
        "observation": {
            "source": {"adapterId":"patina","protocolRevision":"test"},
            "basis":"run_cumulative", "epoch":0, "finality":"interim", "type":"measured",
            "coverage":"partial", "inputTotalTokens":12, "inputUncachedTokens":null,
            "cacheReadTokens":null, "cacheWriteTokens":null, "outputTotalTokens":3,
            "reasoningTokens":null
        }
    });
    let final_usage = json!({
        "inputTokens":null, "outputTokens":null,
        "observation": {
            "source":{"adapterId":"patina","protocolRevision":"test"},
            "basis":"run_cumulative", "epoch":1, "finality":"final", "type":"unavailable",
            "coverage":"unknown", "reason":"counter_reset"
        }
    });
    for usage in [&interim, &final_usage] {
        append(&fixture, fence, "usage.reported", &json!({"usage":usage})).await?;
    }
    finish(&fixture, fence).await?;
    let body = collect(open(&fixture, request(&fixture, fence.run_id, "")).await?).await?;
    let snapshots: Vec<_> = std::str::from_utf8(&body)?
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter(|data| data.starts_with("{\"type\":\"message-metadata\""))
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(|data| data["messageMetadata"]["patina"]["usageSnapshot"].clone())
        .collect();
    assert_eq!(snapshots, [json!([interim]), json!([final_usage])]);
    Ok(())
}

#[tokio::test]
async fn ui_follows_new_events_until_the_run_finishes() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    let mut body = open(&fixture, request(&fixture, fence.run_id, ""))
        .await?
        .into_body();
    assert!(
        next_event(&mut body)
            .await?
            .starts_with(b"data: {\"type\":\"start\",")
    );
    assert_eq!(
        next_event(&mut body).await?.as_ref(),
        b"data: {\"type\":\"start-step\"}\n\n"
    );
    append(&fixture, fence, "text.started", &json!({"partId":"live"})).await?;
    append(
        &fixture,
        fence,
        "text.delta",
        &json!({"partId":"live","delta":"hi"}),
    )
    .await?;
    assert_eq!(
        next_event(&mut body).await?.as_ref(),
        b"data: {\"type\":\"text-start\",\"id\":\"live\"}\n\n"
    );
    assert_eq!(
        next_event(&mut body).await?.as_ref(),
        b"data: {\"type\":\"text-delta\",\"id\":\"live\",\"delta\":\"hi\"}\n\n"
    );
    finish(&fixture, fence).await?;
    let rest = collect(axum::response::Response::new(body)).await?;
    assert_eq!(
        rest.as_ref(),
        b"data: {\"type\":\"finish-step\"}\n\ndata: {\"type\":\"finish\",\"finishReason\":\"stop\"}\n\ndata: [DONE]\n\n"
    );
    Ok(())
}

#[tokio::test]
async fn failed_cancelled_and_parked_runs_end_with_their_ui_outcomes() -> TestResult {
    for (outcome, tail) in [
        (
            Some(Finished::Failed(RunFailure {
                code: FailureCode::ProviderTimeout,
                message: "Timed out.".into(),
                reason: None,
            })),
            concat!(
                "data: {\"type\":\"message-metadata\",\"messageMetadata\":{\"patina\":{\"v\":1,\"runId\":\"RUN_ID\",\"failure\":{\"code\":\"provider_timeout\",\"message\":\"Timed out.\"}}}}\n\n",
                "data: {\"type\":\"error\",\"errorText\":\"Timed out.\"}\n\n",
            ),
        ),
        (
            Some(Finished::Cancelled),
            "data: {\"type\":\"abort\",\"reason\":\"cancelled\"}\n\n",
        ),
        (
            None,
            concat!(
                "data: {\"type\":\"message-metadata\",\"messageMetadata\":{\"patina\":{\"v\":1,\"runId\":\"RUN_ID\",\"status\":\"needs_attention\"}}}\n\n",
                "data: {\"type\":\"abort\",\"reason\":\"needs_attention\"}\n\n",
            ),
        ),
    ] {
        let fixture = Fixture::new().await?;
        let fence = running_run(&fixture).await?;
        if let Some(outcome) = outcome {
            assert_eq!(
                finish_run(&fixture.pool, fence, outcome).await?,
                FinishState::Finished
            );
        } else {
            // A started run without a pending mutation is requeued, so leave one pending to park it.
            query(
                "UPDATE run SET lease_expires_at = clock_timestamp() - interval '1 second', step_mutation_pending = true
                 WHERE application_id = $1 AND id = $2",
            )
            .bind(fixture.app)
            .bind(fence.run_id.0)
            .execute(&fixture.pool)
            .await?;
            assert_eq!(
                recover_expired_runs(&fixture.pool, Some(ApplicationId(fixture.app))).await?,
                1
            );
        }
        let body = collect(open(&fixture, request(&fixture, fence.run_id, "")).await?).await?;
        let expected = format!(
            "data: {{\"type\":\"start-step\"}}\n\n{}data: [DONE]\n\n",
            tail.replace("RUN_ID", &fence.run_id.0.to_string())
        );
        assert!(body.ends_with(expected.as_bytes()));
    }
    Ok(())
}

#[tokio::test]
async fn ui_hides_another_scopes_run() -> TestResult {
    let fixture = Fixture::new().await?;
    let run_id = queued_run(&fixture).await?;
    let (_, other_key) = application(&fixture.pool).await?;
    for (key, tenant, actor) in [
        (&other_key, TENANT, ACTOR),
        (&fixture.key, "other-tenant", ACTOR),
        (&fixture.key, TENANT, "other-actor"),
    ] {
        let request = Request::get(format!("/v1/runs/{}/ui-stream", run_id.0))
            .header("authorization", format!("Bearer {key}"))
            .header("patina-tenant", tenant)
            .header("patina-actor", actor);
        call(&fixture.router, request, None).await?.assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The run was not found.",
        );
    }
    Ok(())
}

#[tokio::test]
async fn ui_rejects_a_purged_ledger() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    finish(&fixture, fence).await?;
    let mut tx = fixture.pool.begin().await?;
    query("DELETE FROM run_event WHERE application_id = $1 AND run_id = $2")
        .bind(fixture.app)
        .bind(fence.run_id.0)
        .execute(&mut *tx)
        .await?;
    query(
        "UPDATE run SET events_purged_at = clock_timestamp() WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app)
    .bind(fence.run_id.0)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    call(&fixture.router, request(&fixture, fence.run_id, ""), None)
        .await?
        .assert_error(
            StatusCode::GONE,
            "cursor_expired",
            "The events of this run are no longer stored; read the run for its outcome.",
        );
    Ok(())
}

#[tokio::test]
async fn partial_purge_cuts_the_ui_stream_before_done() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    let mut body = open(&fixture, request(&fixture, fence.run_id, ""))
        .await?
        .into_body();
    assert!(
        next_event(&mut body)
            .await?
            .starts_with(b"data: {\"type\":\"start\",")
    );
    finish(&fixture, fence).await?;
    let mut tx = fixture.pool.begin().await?;
    query("DELETE FROM run_event WHERE application_id = $1 AND run_id = $2 AND seq = 2")
        .bind(fixture.app)
        .bind(fence.run_id.0)
        .execute(&mut *tx)
        .await?;
    query(
        "UPDATE run SET events_purged_at = clock_timestamp() WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app)
    .bind(fence.run_id.0)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    assert!(matches!(
        timeout(TIMEOUT, body.frame()).await?,
        Some(Err(_))
    ));
    Ok(())
}

#[tokio::test]
async fn a_removed_run_cuts_the_ui_stream_before_done() -> TestResult {
    let fixture = Fixture::new().await?;
    let run_id = queued_run(&fixture).await?;
    let mut body = open(&fixture, request(&fixture, run_id, ""))
        .await?
        .into_body();
    assert!(
        next_event(&mut body)
            .await?
            .starts_with(b"data: {\"type\":\"start\",")
    );
    query("DELETE FROM run WHERE application_id = $1 AND id = $2")
        .bind(fixture.app)
        .bind(run_id.0)
        .execute(&fixture.pool)
        .await?;
    assert!(matches!(
        timeout(TIMEOUT, body.frame()).await?,
        Some(Err(_))
    ));
    Ok(())
}

#[tokio::test]
async fn a_missing_tail_cuts_the_ui_stream_even_while_the_run_is_active() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    append(&fixture, fence, "text.started", &json!({"partId":"lost"})).await?;
    query("DELETE FROM run_event WHERE application_id = $1 AND run_id = $2 AND seq = 3")
        .bind(fixture.app)
        .bind(fence.run_id.0)
        .execute(&fixture.pool)
        .await?;
    let mut body = open(&fixture, request(&fixture, fence.run_id, ""))
        .await?
        .into_body();
    assert!(
        next_event(&mut body)
            .await?
            .starts_with(b"data: {\"type\":\"start\",")
    );
    assert_eq!(
        next_event(&mut body).await?.as_ref(),
        b"data: {\"type\":\"start-step\"}\n\n"
    );
    assert!(matches!(
        timeout(TIMEOUT, body.frame()).await?,
        Some(Err(_))
    ));
    Ok(())
}
