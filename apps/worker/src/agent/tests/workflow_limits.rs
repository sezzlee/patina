use super::*;

#[test]
fn workflow_note_shows_only_applicable_limits() {
    let turn = patina_store::workflows::WorkflowTurn {
        attempt: 2,
        max_attempts: 4,
    };
    assert_eq!(
        workflow_note(&turn, Duration::ZERO),
        "Workflow attempt 2/4; time remaining: 0 ms."
    );
}

#[tokio::test]
async fn workflow_exhaustion_parks_then_expires_once_without_a_charge() -> TestResult {
    let (fixture, claim, id) = workflow_fixture().await?;
    assert_eq!(
        patina_store::limit_waits::park(
            &fixture.pool,
            claim.fence,
            patina_contracts::v1::LimitReason::ModelCalls,
            None
        )
        .await?,
        patina_store::mcp_tasks::Parked::Parked
    );
    let run = claim.fence.run_id;
    let waiting = fixture.events(run).await?.pop().ok_or("missing wait")?.2;
    assert_eq!(waiting["status"], "waiting");
    assert_eq!(waiting["waitReason"], "limit");
    assert_eq!(waiting["limit"]["reason"], "model_calls");
    let tick = |seconds| {
        patina_store::workflows::advance_due_workflows(
            &fixture.pool,
            Some(fixture.app),
            chrono::Utc::now() + chrono::TimeDelta::seconds(seconds),
            1,
            Duration::from_secs(1),
        )
    };
    for seconds in [5, 7] {
        assert_eq!(tick(seconds).await?, 1);
        let state:(String, bool, i32, i64) = sqlx::query_as(
            "SELECT w.status::text, w.paused_budget IS NULL, i.attempts,
                    (SELECT count(*) FROM operator_model_call c WHERE (c.application_id,c.run_id)=(i.application_id,i.run_id))
                 FROM workflow w JOIN workflow_invocation i ON (w.application_id,w.id)=(i.application_id,i.workflow_id)
                 WHERE w.application_id=$1 AND w.id=$2 AND i.run_id=$3")
            .bind(fixture.app.0).bind(id.0).bind(run.0).fetch_one(&fixture.pool).await?;
        assert_eq!(state, ("running".into(), true, 1, 0));
    }
    sqlx::query(
        "UPDATE run r SET limit_wait_at=now()-make_interval(hours=>a.attention_timeout_hours+1)
            FROM application a WHERE a.id=r.application_id AND (r.application_id,r.id)=($1,$2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        patina_store::limit_waits::maintain(&fixture.pool, Some(fixture.app), 1).await?,
        1
    );
    assert_eq!(
        fixture.snapshot(run).await?.failure_code.as_deref(),
        Some("limit_wait_expired")
    );
    assert_eq!(tick(10).await?, 1);
    assert_eq!(tick(12).await?, 0);
    let failures: Vec<String> = sqlx::query_scalar(
        "SELECT payload->'failure'->>'code' FROM workflow_event
             WHERE application_id=$1 AND workflow_id=$2 AND type='workflow.failed'",
    )
    .bind(fixture.app.0)
    .bind(id.0)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(failures, ["limit_wait_expired"]);
    let attempts: i32 = sqlx::query_scalar(
        "SELECT attempts FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2",
    )
    .bind(fixture.app.0)
    .bind(id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(attempts, 1);
    Ok(())
}

#[tokio::test]
async fn workflow_appends_fresh_limits_without_publishing_them_in_session_history() -> TestResult {
    let (fixture, claim, id) = workflow_fixture().await?;
    let mut call = CallToolRequestParams::new("report_problem");
    call.arguments = json!({"category":"missing_input","message":"No title"})
        .as_object()
        .cloned();
    let provider = RecordingProvider::new(
        "openai",
        [
            (
                vec![
                    Message::assistant()
                        .with_tool_request("problem", Ok(call.clone()))
                        .with_tool_request("again", Ok(call)),
                ],
                Some(usage_with_finish(Some("tool_calls"))),
            ),
            (
                vec![Message::assistant().with_text("finished")],
                Some(usage_with_finish(Some("stop"))),
            ),
        ],
    );
    run_with_platform(&fixture.worker(), &claim, None, &provider, false).await;
    let requests = provider.recorded();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].wire.starts_with(&requests[0].wire));
    for request in &requests {
        assert!(request.tools.iter().any(|name| name == "report_problem"));
        let messages = request.messages.last().unwrap().content[0]
            .as_text()
            .unwrap();
        assert!(messages.starts_with("Workflow attempt 1/2; time remaining:"));
    }
    assert!(format!("{:?}", requests[1].messages).contains("Problem reported."));
    assert_eq!(
        fixture.snapshot(claim.fence.run_id).await?.status,
        "succeeded"
    );
    let events = fixture.events(claim.fence.run_id).await?;
    assert!(
        events.iter().any(
            |(_, kind, payload)| kind == "problem.reported" && payload["message"] == "No title"
        )
    );
    assert_eq!(
        events
            .iter()
            .filter(|(_, kind, _)| kind == "problem.reported")
            .count(),
        1
    );
    check_problem_counts(&fixture, &claim, id, 2).await?;
    let reports: Vec<Value> = sqlx::query_scalar(
        "SELECT payload FROM workflow_event WHERE application_id=$1 AND workflow_id=$2 AND type='problem.reported'",
    ).bind(fixture.app.0).bind(id.0).fetch_all(&fixture.pool).await?;
    assert_eq!(
        reports,
        [json!({"category":"missing_input","message":"No title","path":"read"})]
    );
    let stored: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM session_history_item item
            WHERE application_id=$1 AND session_id=$2 AND to_jsonb(item)::text LIKE '%Workflow attempt%')")
        .bind(fixture.app.0).bind(claim.session_id.0).fetch_one(&fixture.pool).await?;
    assert!(!stored);
    Ok(())
}
