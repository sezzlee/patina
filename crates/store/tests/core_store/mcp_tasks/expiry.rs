use super::*;

#[tokio::test]
async fn a_parked_run_that_runs_out_of_time_fails_and_its_tool_call_is_closed() -> TestResult {
    let (Running { fixture, run, .. }, tool_call) = park_running(running(4).await?).await?;
    query(
        "UPDATE execution_root SET execution_used_us=execution_limit_us
         WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        patina_store::ledger::sweep(&fixture.pool, Some(fixture.id)).await?,
        1
    );
    patina_store::ledger::drain(&fixture.pool, fixture.scope("tasks"), run.run_id.0).await?;
    assert!(
        claim_due(&fixture.pool, Some(fixture.id), "a", 8, Duration::ZERO)
            .await?
            .iter()
            .all(|claim| claim.cancel)
    );
    assert_eq!(status(&fixture, run).await?, "failed");
    let events: Vec<(String, serde_json::Value)> = query_as(
        "SELECT type, payload FROM run_event WHERE (application_id, run_id) = ($1, $2)
         ORDER BY seq DESC LIMIT 2",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(events[0].0, "run.failed");
    assert_eq!(events[0].1["failure"]["code"], "resource_exhausted");
    assert_eq!(events[0].1["failure"]["reason"], "execution");
    assert_eq!(
        events[1],
        (
            "tool.completed".to_owned(),
            serde_json::json!({ "toolCallId": tool_call, "outcome": "failed" })
        )
    );
    Ok(())
}

#[tokio::test]
async fn an_expired_claim_cannot_open_or_consume_an_input_round() -> TestResult {
    let (Running { fixture, .. }, _) = parked(4).await?;
    let mut claims = claim_due(&fixture.pool, Some(fixture.id), "a", 8, Duration::ZERO).await?;
    let claim = claims.pop().ok_or("expected a due task")?;
    assert_eq!(
        ask(&fixture.pool, &claim, "a", &[], None).await?,
        Asking::Stale
    );
    assert!(matches!(
        answers(&fixture.pool, &claim, "a").await?,
        TaskAnswers::Stale
    ));
    assert!(matches!(
        task_server(&fixture.pool, &claim, "a").await?,
        TaskServerLookup::Stale
    ));
    assert!(!report_progress(&fixture.pool, &claim, "a", "Halfway").await?);
    assert_eq!(
        record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Stale
    );
    Ok(())
}

#[tokio::test]
async fn deleting_a_server_fails_its_parked_reads_and_closes_their_tool_calls() -> TestResult {
    let (
        Running {
            fixture,
            run,
            server,
        },
        tool_call,
    ) = parked(4).await?;
    assert_eq!(
        external::delete_server(&fixture.pool, fixture.id, server).await?,
        patina_store::gateway::external::ServerDeletion::Deleted
    );
    assert_eq!(status(&fixture, run).await?, "failed");
    assert_eq!(
        last_event(&fixture, run).await?.1["failure"]["code"],
        "tool_gateway_unavailable"
    );
    assert_eq!(
        closed_tool(&fixture, run).await?,
        serde_json::json!({
            "toolCallId": tool_call,
            "outcome": "failed"
        })
    );
    Ok(())
}
