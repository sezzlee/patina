use super::*;

async fn sent_write(fixture: &Fixture, run: RunFence, tool_call: Uuid) -> TestResult<Uuid> {
    let operation: Uuid = query_scalar(
        "INSERT INTO gateway_operation (application_id, run_id, fence, invocation_key, effect,
                                        state, tool_call_id)
         VALUES ($1, $2, $3, $4, 'read', 'sent', $5) RETURNING id",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(Uuid::now_v7())
    .bind(tool_call)
    .fetch_one(&fixture.pool)
    .await?;
    query("UPDATE run SET gateway_write_in_flight = $3 WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .bind(operation)
        .execute(&fixture.pool)
        .await?;
    Ok(operation)
}

async fn parked_write(fixture: &Fixture, run: RunFence, server: Uuid) -> TestResult<Uuid> {
    let tool_call = Uuid::now_v7();
    let operation = sent_write(fixture, run, tool_call).await?;
    assert_eq!(
        park(
            &fixture.pool,
            run,
            parking(server, tool_call, Some(operation))
        )
        .await?,
        Parked::Parked
    );
    let (state, in_flight): (String, Option<Uuid>) = query_as(
        "SELECT o.state, r.gateway_write_in_flight FROM gateway_operation o
         JOIN run r ON (r.application_id, r.id) = (o.application_id, o.run_id) WHERE o.id = $1",
    )
    .bind(operation)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!((state.as_str(), in_flight), ("task_pending", None));
    Ok(tool_call)
}

#[tokio::test]
async fn a_write_parks_with_its_own_box_mutation_in_flight_but_not_another() -> TestResult {
    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    let tool_call = Uuid::now_v7();
    let operation = sent_write(&fixture, run, tool_call).await?;
    query("UPDATE run SET box_mutation_in_flight = $3 WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .bind(Uuid::now_v7())
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        park(
            &fixture.pool,
            run,
            parking(server, tool_call, Some(operation))
        )
        .await?,
        Parked::Refused
    );
    query("UPDATE run SET box_mutation_in_flight = $3 WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .bind(tool_call)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        park(
            &fixture.pool,
            run,
            parking(server, tool_call, Some(operation))
        )
        .await?,
        Parked::Parked
    );
    let (state, write, box_mutation): (String, Option<Uuid>, Option<Uuid>) = query_as(
        "SELECT o.state, r.gateway_write_in_flight, r.box_mutation_in_flight
         FROM gateway_operation o
         JOIN run r ON (r.application_id, r.id) = (o.application_id, o.run_id)
         WHERE (o.application_id, o.id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(operation)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        (state.as_str(), write, box_mutation),
        ("task_pending", None, None)
    );
    Ok(())
}

#[tokio::test]
async fn a_parked_write_whose_result_is_unknown_needs_attention_when_cancelled() -> TestResult {
    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    parked_write(&fixture, run, server).await?;
    request_run_cancel(&fixture.pool, fixture.scope("tasks"), run.run_id).await?;
    assert_eq!(status(&fixture, run).await?, "needs_attention");
    assert_eq!(
        last_event(&fixture, run).await?,
        (
            "status.changed".to_owned(),
            serde_json::json!({ "status": "needs_attention" })
        )
    );
    Ok(())
}

#[tokio::test]
async fn a_finished_write_not_yet_resumed_needs_attention_when_cancelled() -> TestResult {
    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    let tool_call = parked_write(&fixture, run, server).await?;
    let claim = only_claim(&fixture, "a").await?;
    assert_eq!(
        record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Recorded
    );
    assert_eq!(status(&fixture, run).await?, "queued");
    request_run_cancel(&fixture.pool, fixture.scope("tasks"), run.run_id).await?;
    assert_eq!(status(&fixture, run).await?, "needs_attention");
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
        serde_json::json!({ "toolCallId": tool_call, "outcome": "uncertain" })
    );
    Ok(())
}

#[tokio::test]
async fn deleting_a_server_leaves_a_woken_write_in_need_of_attention() -> TestResult {
    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    let tool_call = parked_write(&fixture, run, server).await?;
    let claim = only_claim(&fixture, "a").await?;
    assert_eq!(
        record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Recorded
    );
    assert_eq!(status(&fixture, run).await?, "queued");
    assert_eq!(
        external::delete_server(&fixture.pool, fixture.id, server).await?,
        patina_store::gateway::external::ServerDeletion::Deleted
    );
    assert_eq!(status(&fixture, run).await?, "needs_attention");
    assert_eq!(
        closed_tool(&fixture, run).await?,
        serde_json::json!({
            "toolCallId": tool_call,
            "outcome": "uncertain"
        })
    );
    Ok(())
}

#[tokio::test]
async fn a_resumed_run_that_fails_before_taking_back_its_parked_write_needs_attention() -> TestResult
{
    use patina_contracts::v1::{FailureCode, RunFailure};
    use patina_store::execution::{Finished, finish_run};

    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    parked_write(&fixture, run, server).await?;
    let claim = only_claim(&fixture, "a").await?;
    record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?;
    let resumed = claimed(&fixture).await?;
    finish_run(
        &fixture.pool,
        resumed.fence,
        Finished::Failed(RunFailure {
            code: FailureCode::UnsupportedCapability,
            message: "The selected server is disabled.".to_owned(),
            reason: None,
        }),
    )
    .await?;
    assert_eq!(
        status(&fixture, resumed.fence).await?,
        "needs_attention",
        "a write whose outcome is unknown must not end as a retryable failure"
    );
    Ok(())
}
