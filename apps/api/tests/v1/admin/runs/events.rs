use axum::body::{Body, to_bytes};
use patina_store::execution::append_run_event;
use tower::ServiceExt as _;

use super::*;

#[tokio::test]
async fn purged_admin_event_history_expires_only_a_cursor_that_missed_events() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = submit_in_new_session(&fixture).await?;
    let cancelled = call(&router, request("POST", &cancel_path(id)), None).await?;
    assert_eq!(cancelled.status, StatusCode::ACCEPTED);
    let path = format!("{RUNS}/{id}/events/page");
    let mut tx = fixture.pool.begin().await?;
    query("DELETE FROM run_event WHERE application_id = $1 AND run_id = $2")
        .bind(fixture.app)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    query(
        "UPDATE run SET events_purged_at = clock_timestamp() WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app)
    .bind(id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let detail = call(&router, request("GET", &format!("{RUNS}/{id}")), None).await?;
    assert_eq!(detail.json["eventsPurged"], true);
    assert_eq!(detail.json["lastEventSeq"], 2);
    assert!(detail.json["lastEventType"].is_null());
    assert!(detail.json["lastEventAt"].is_null());
    call(&router, request("GET", &format!("{path}?after=1")), None)
        .await?
        .assert_error(
            StatusCode::GONE,
            "cursor_expired",
            "The events of this run are no longer stored; read the run for its outcome.",
        );
    let caught_up = call(&router, request("GET", &format!("{path}?after=2")), None).await?;
    assert_eq!(caught_up.json, json!({"events": [], "nextAfter": null}));
    Ok(())
}

#[tokio::test]
async fn admin_run_event_page_exposes_agent_controls_without_changing_the_public_event()
-> TestResult {
    use patina_store::run_control::{ControlKind, ControlWrite, record};

    let fixture = Fixture::new().await?;
    let id = submit_in_new_session(&fixture).await?;
    let fence = claim(&fixture, id).await?;
    let evidence = json!({"detectorVersion": 1, "firstObservation": 1, "lastObservation": 3});
    assert!(matches!(
        record(&fixture.pool, fence, ControlKind::LoopWarned, 4, &evidence).await?,
        ControlWrite::Recorded
    ));
    let reply = call(
        &admin(&fixture),
        request("GET", &format!("{RUNS}/{id}/events/page")),
        None,
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK);
    let event = &reply.json["events"][1];
    assert_eq!(event["type"], "run.started");
    assert_eq!(
        event["payload"]["agentControls"],
        json!([{
            "reason": "loop_warned",
            "boundary": 4,
            "evidence": evidence,
        }])
    );
    let public = patina_store::events::list_run_events(
        &fixture.pool,
        fence.application_id,
        fence.run_id,
        0,
        10,
    )
    .await?;
    assert_eq!(public.len(), 3);
    assert!(public[1].payload.get("agentControls").is_none());
    assert_eq!(
        public[2].payload,
        json!({"kind":"unchanged_round","action":"warn","step":3})
    );
    Ok(())
}

#[tokio::test]
async fn run_event_page_and_sse_replay_full_payload_in_ledger_order() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let id = submit_in_new_session(&fixture).await?;
    let fence = claim(&fixture, id).await?;
    let payload =
        json!({"partId": "text-1", "delta": "private output", "additional": {"raw": true}});
    append_run_event(&fixture.pool, fence, "text.delta", &payload).await?;
    finish_run(
        &fixture.pool,
        fence,
        Finished::Succeeded(RunResult::Text {
            text: "private result".into(),
            citations: Vec::new(),
        }),
    )
    .await?;

    let path = format!("{RUNS}/{id}/events");
    let first = call(
        &router,
        request("GET", &format!("{path}/page?limit=2")),
        None,
    )
    .await?;
    assert_eq!(first.status, StatusCode::OK, "{}", first.json);
    assert_eq!(first.json["events"][0]["seq"], 1);
    assert_eq!(first.json["events"][1]["seq"], 2);
    assert_eq!(first.json["nextAfter"], 2);
    let second = call(
        &router,
        request("GET", &format!("{path}/page?after=2")),
        None,
    )
    .await?;
    assert_eq!(second.status, StatusCode::OK, "{}", second.json);
    assert_eq!(second.headers["cache-control"], "no-store");
    assert_eq!(second.json["events"][0]["seq"], 3);
    assert_eq!(second.json["events"][0]["payload"], payload);
    assert_eq!(second.json["events"][1]["type"], "run.succeeded");
    assert_eq!(second.json["events"][1]["seq"], 4);
    assert!(second.json["nextAfter"].is_null());

    let response = router
        .clone()
        .oneshot(
            request("GET", &path)
                .header("Last-Event-ID", "2")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/event-stream; charset=utf-8"
    );
    let body =
        tokio::time::timeout(crate::DB_TIMEOUT, to_bytes(response.into_body(), 64_000)).await??;
    let stream = std::str::from_utf8(&body)?;
    let frames = stream
        .trim_end_matches('\n')
        .split("\n\n")
        .collect::<Vec<_>>();
    assert_eq!(frames.len(), 2);
    for (frame, expected) in frames
        .into_iter()
        .zip(second.json["events"].as_array().ok_or("missing events")?)
    {
        let mut lines = frame.lines();
        assert_eq!(
            lines.next(),
            Some(format!("id: {}", expected["seq"]).as_str())
        );
        let kind = expected["type"].as_str().ok_or("missing event type")?;
        assert_eq!(lines.next(), Some(format!("event: {kind}").as_str()));
        let data = lines
            .next()
            .and_then(|line| line.strip_prefix("data: "))
            .ok_or("missing SSE data")?;
        assert_eq!(serde_json::from_str::<Value>(data)?, *expected);
    }

    let missing = call(
        &router,
        request("GET", &format!("{RUNS}/{}/events/page", Uuid::now_v7())),
        None,
    )
    .await?;
    missing.assert_error(StatusCode::NOT_FOUND, "not_found", "The run was not found.");
    Ok(())
}
