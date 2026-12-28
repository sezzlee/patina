use super::*;

#[tokio::test]
async fn gateway_owned_write_rechecks_consent_and_cannot_be_sent_twice() -> TestResult {
    use gateway::writes::{self, Permission, WriteRequest};
    let (f, run, live) = write_fixture("tenant", false, Approvals::Gateway).await?;
    let request = WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: [1; 32],
    };
    let permit = || writes::permitted(&f.pool, run, request, None);
    let Some(Permission::Send(first)) = permit().await? else {
        return Err("expected gateway authorization".into());
    };
    let Some(Permission::Send(duplicate)) = permit().await? else {
        return Err("expected a concurrent request before either send".into());
    };
    for enabled in [false, true] {
        query("UPDATE application SET gateway_owns_writes=$2 WHERE id=$1")
            .bind(f.id.0)
            .bind(enabled)
            .execute(&f.pool)
            .await?;
        assert_eq!(
            writes::authorize_write(&f.pool, run, request, first, &live)
                .await?
                .is_some(),
            enabled
        );
    }
    let in_flight: Uuid =
        query_scalar("SELECT gateway_write_in_flight FROM run WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0)
            .bind(run.run_id.0)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(in_flight, first.operation_id);
    assert!(writes::settle(&f.pool, run, first.operation_id, true).await?);
    assert!(
        writes::authorize_write(&f.pool, run, request, duplicate, &live)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Exercise both attempts of the same write in one fixture"
)]
async fn gateway_approval_is_scoped_single_use_and_bound_to_arguments() -> TestResult {
    use patina_store::{
        events::list_run_events,
        gateway::writes::{self, WriteRequest},
    };
    let (fixture, run, live) = write_gateway_fixture("tenant", false).await?;
    let request = WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: [1; 32],
    };
    let pending = park_write(&fixture, run, request).await?;
    let events = list_run_events(&fixture.pool, fixture.id, run.run_id, 0, 100).await?;
    assert!(events.iter().any(|event| event.r#type == "input.requested"
        && event.payload["source"] == "gateway"
        && !event.payload.to_string().contains("Cancel")));
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            fixture.scope("other"),
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::NotFound
    ));
    let another_actor = patina_store::sessions::ActorScope {
        actor_id: "other-actor",
        ..fixture.scope("tenant")
    };
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            another_actor,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::NotFound
    ));
    assert!(
        writes::authorize_write(&fixture.pool, run, request, pending, &live)
            .await?
            .is_none()
    );
    let scope = fixture.scope("tenant");
    let (first, second) = tokio::join!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            scope,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        ),
        patina_store::run_inputs::answer(
            &fixture.pool,
            scope,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        ),
    );
    let (
        patina_store::run_inputs::Decided::Recorded(first_at),
        patina_store::run_inputs::Decided::Recorded(second_at),
    ) = (first?, second?)
    else {
        return Err("a repeated approval must return the recorded decision".into());
    };
    assert_eq!(first_at, second_at);
    let resolved: i64 = query_scalar(
        "SELECT count(*) FROM run_event WHERE application_id = $1 AND run_id = $2 AND type = 'input.resolved'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(resolved, 1);
    let run = claim(&fixture).await?.fence;
    for mismatched in [
        writes::PendingWrite {
            input_id: Some(Uuid::now_v7()),
            ..pending
        },
        writes::PendingWrite {
            operation_id: Uuid::now_v7(),
            ..pending
        },
    ] {
        assert!(
            writes::permitted(&fixture.pool, run, request, Some(mismatched))
                .await?
                .is_none()
        );
        assert!(
            writes::authorize_write(&fixture.pool, run, request, mismatched, &live)
                .await?
                .is_none()
        );
    }
    let changed = WriteRequest {
        arguments_sha256: [2; 32],
        ..request
    };
    assert!(
        writes::authorize_write(&fixture.pool, run, changed, pending, &live)
            .await?
            .is_none()
    );
    assert!(
        writes::authorize_write(&fixture.pool, run, request, pending, &live)
            .await?
            .is_some()
    );
    assert!(
        writes::authorize_write(&fixture.pool, run, request, pending, &live)
            .await?
            .is_none()
    );
    assert!(writes::settle(&fixture.pool, run, pending.operation_id, true).await?);
    Ok(())
}

#[tokio::test]
async fn approval_that_exhausts_its_restored_budget_in_queue_closes_without_sending() -> TestResult
{
    let (fixture, run, _) = write_fixture("tenant", false, Approvals::Forward).await?;
    let request = gateway::writes::WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: [3; 32],
    };
    let pending = park_write(&fixture, run, request).await?;
    patina_store::run_inputs::answer(
        &fixture.pool,
        fixture.scope("tenant"),
        run.run_id,
        pending.input_id.unwrap(),
        &AnswerRunInputRequest::Approve,
    )
    .await?;
    let queued=query("UPDATE execution_root SET execution_used_us=execution_limit_us WHERE (application_id,id)=($1,$2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(queued.rows_affected(), 1);
    assert_eq!(
        patina_store::ledger::sweep(&fixture.pool, Some(fixture.id)).await?,
        1
    );
    patina_store::ledger::drain(&fixture.pool, fixture.scope("tenant"), run.run_id.0).await?;
    let closed: serde_json::Value = query_scalar(
        "SELECT e.payload FROM run_event e JOIN gateway_operation o USING (application_id, run_id)
         WHERE (e.application_id, e.run_id, o.id) = ($1, $2, $3)
           AND e.type = 'tool.completed' AND o.state = 'failed'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .bind(pending.operation_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        closed,
        json!({"toolCallId": request.tool_call_id, "outcome": "failed"})
    );
    Ok(())
}

#[tokio::test]
async fn lost_approved_write_after_handover_needs_attention() -> TestResult {
    for settled in [true, false] {
        lose_approved_write(settled).await?;
    }
    Ok(())
}

async fn lose_approved_write(settled: bool) -> TestResult {
    use patina_store::{
        execution::recover_expired_runs,
        gateway::writes::{self, WriteRequest},
    };
    let (fixture, run, live) = write_gateway_fixture("tenant", false).await?;
    let scope = fixture.scope("tenant");
    let next = || WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: [3; 32],
    };
    let send = next();
    let pending = park_write(&fixture, run, send).await?;
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            scope,
            run.run_id,
            pending.input_id.ok_or("missing approval input")?,
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Recorded(_)
    ));
    let run = claim(&fixture).await?.fence;
    let resume = patina_store::mcp_tasks::take_resume(&fixture.pool, run)
        .await?
        .ok_or("missing write approval")?;
    assert_eq!(resume.tool_call_id, send.tool_call_id);
    assert!(
        writes::authorize_write(&fixture.pool, run, send, pending, &live)
            .await?
            .is_some()
    );
    if settled {
        assert!(writes::settle(&fixture.pool, run, pending.operation_id, true).await?);
    } else {
        request_run_cancel(&fixture.pool, scope, run.run_id).await?;
    }
    query(
        "UPDATE run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.id)).await?,
        1
    );
    let state = patina_store::runs::find_run(&fixture.pool, scope, run.run_id)
        .await?
        .ok_or("run missing")?;
    assert_eq!(state.run.status, RunStatus::NeedsAttention);
    assert_operation_root(&fixture, pending.operation_id, run.run_id.0).await?;
    assert!(!writes::settle(&fixture.pool, run, pending.operation_id, true).await?);
    Ok(())
}
