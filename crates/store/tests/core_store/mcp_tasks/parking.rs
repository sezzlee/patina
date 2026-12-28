use super::*;

#[tokio::test]
async fn parking_gives_back_the_worker_but_keeps_the_quota_and_a_stale_fence_cannot_park()
-> TestResult {
    let (
        Running {
            fixture,
            run,
            server,
        },
        _,
    ) = parked(1).await?;
    assert_eq!(status(&fixture, run).await?, "waiting_mcp_task");
    let (lease, attempts_open): (Option<String>, i64) = query_as(
        "SELECT lease_owner, (SELECT count(*) FROM attempt a
                              WHERE a.run_id = r.id AND a.ended_at IS NULL)
         FROM run r WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!((lease, attempts_open), (None, 0));
    assert_eq!(
        last_event(&fixture, run).await?,
        (
            "status.changed".to_owned(),
            serde_json::json!({ "status": "waiting" })
        )
    );
    let stored: String = query_scalar(
        "SELECT sealed_task_id FROM run_mcp_task WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(!stored.contains(TASK_ID));
    assert_eq!(
        park(&fixture.pool, run, parking(server, Uuid::now_v7(), None)).await?,
        Parked::FenceLost
    );
    let other = fixture.session("other").await?;
    assert!(matches!(
        submit(&fixture, other, "second", &[]).await?,
        AcceptRunOutcome::CapacityExceeded(_)
    ));
    Ok(())
}

#[tokio::test]
async fn one_supervisor_holds_a_task_and_a_taken_over_claim_writes_nothing() -> TestResult {
    let (Running { fixture, run, .. }, tool_call) = parked(4).await?;
    let first = claim_due(&fixture.pool, Some(fixture.id), "a", 8, Duration::ZERO).await?;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].task_id.as_str(), TASK_ID);
    assert_eq!(first[0].tool_call_id, tool_call);
    let second = only_claim(&fixture, "b").await?;
    assert!(second.generation > first[0].generation);
    assert!(
        claim_due(&fixture.pool, Some(fixture.id), "c", 8, Duration::ZERO)
            .await?
            .is_empty()
    );
    assert_eq!(
        record_poll(
            &fixture.pool,
            &first[0],
            "a",
            Poll::Ready { outcome: OUTCOME }
        )
        .await?,
        Recorded::Stale
    );
    assert_eq!(status(&fixture, run).await?, "waiting_mcp_task");
    assert!(report_progress(&fixture.pool, &second, "b", "Halfway").await?);
    assert!(!report_progress(&fixture.pool, &second, "b", "Still halfway").await?);
    assert_eq!(last_event(&fixture, run).await?.0, "mcp.progress");
    assert_eq!(
        record_poll(
            &fixture.pool,
            &second,
            "b",
            Poll::Working {
                after: Duration::from_secs(60),
                expires_at: None,
            }
        )
        .await?,
        Recorded::Recorded
    );
    assert!(
        claim_due(&fixture.pool, Some(fixture.id), "c", 8, Duration::ZERO)
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn a_finished_task_wakes_the_run_which_resumes_its_turn_once() -> TestResult {
    let (Running { fixture, run, .. }, tool_call) = parked(4).await?;
    let claim = only_claim(&fixture, "a").await?;
    assert_eq!(
        record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Recorded
    );
    assert_eq!(status(&fixture, run).await?, "queued");
    assert_eq!(
        last_event(&fixture, run).await?,
        (
            "status.changed".to_owned(),
            serde_json::json!({ "status": "queued" })
        )
    );
    let resumed = claimed(&fixture).await?;
    assert!(resumed.resumed);
    assert!(resumed.fence.fence > run.fence);
    assert!(resumed.deadline_ms.is_some_and(|ms| ms <= 60_000));
    assert_eq!(
        last_event(&fixture, run).await?,
        (
            "status.changed".to_owned(),
            serde_json::json!({ "status": "running" })
        )
    );
    assert!(take_resume(&fixture.pool, run).await?.is_none());
    let resume = take_resume(&fixture.pool, resumed.fence)
        .await?
        .ok_or("the resumed run should take its turn")?;
    assert_eq!(resume.tool_call_id, tool_call);
    assert_eq!(resume.checkpoint.as_str(), CHECKPOINT);
    assert_eq!(resume.outcome.as_str(), OUTCOME);
    assert!(take_resume(&fixture.pool, resumed.fence).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn resume_reads_previous_release_parked_checkpoint() -> TestResult {
    let (Running { fixture, run, .. }, tool_call) = parked(4).await?;
    // Roll the fixture's checkpoint back to the representation written by the previous worker.
    query(
        "WITH old AS (
             DELETE FROM run_step WHERE (application_id, run_id) = ($1, $2)
             RETURNING application_id, run_id, fence, kind, payload->>'state' AS sealed_state
         ), cleared AS (
             UPDATE run SET durable_fence = NULL, step_sequence = 0 WHERE (application_id, id) = ($1, $2)
         )
         INSERT INTO run_agent_checkpoint (application_id, run_id, fence, sealed_state)
         SELECT application_id, run_id, fence, sealed_state FROM old WHERE kind = 'park'",
    )
    .bind(run.application_id.0).bind(run.run_id.0).execute(&fixture.pool).await?;
    let claim = only_claim(&fixture, "a").await?;
    assert_eq!(
        record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Recorded,
    );
    let resumed = claimed(&fixture).await?;
    assert!(resumed.resumed);
    let resume = take_resume(&fixture.pool, resumed.fence)
        .await?
        .ok_or("legacy checkpoint was lost")?;
    assert_eq!(resume.tool_call_id, tool_call);
    assert_eq!(resume.checkpoint.as_str(), CHECKPOINT);
    assert_eq!(resume.outcome.as_str(), OUTCOME);
    Ok(())
}

#[tokio::test]
async fn cancelling_a_parked_read_with_a_caller_bearer_ends_the_run_and_deletes_the_task()
-> TestResult {
    let (Running { fixture, run, .. }, tool_call) = parked(4).await?;
    request_run_cancel(&fixture.pool, fixture.scope("tasks"), run.run_id).await?;
    assert_eq!(status(&fixture, run).await?, "cancelled");
    let closed: serde_json::Value = query_scalar(
        "SELECT payload FROM run_event WHERE (application_id, run_id) = ($1, $2)
           AND type = 'tool.completed'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        closed,
        serde_json::json!({ "toolCallId": tool_call, "outcome": "failed" })
    );
    let checkpoints: i64 = query_scalar(
        "SELECT count(*) FROM run_agent_checkpoint WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(checkpoints, 0);
    let tasks: i64 =
        query_scalar("SELECT count(*) FROM run_mcp_task WHERE (application_id, run_id) = ($1, $2)")
            .bind(fixture.id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(tasks, 0);
    assert!(
        claim_due(&fixture.pool, Some(fixture.id), "a", 8, Duration::ZERO)
            .await?
            .is_empty()
    );
    Ok(())
}
