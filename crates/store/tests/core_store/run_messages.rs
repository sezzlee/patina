use super::*;
use patina_contracts::{RunId, v1::SendRunMessageRequest};
use patina_store::{
    execution::{RunFence, WorkerRegistration, recover_expired_runs, release_for_recovery},
    run_messages::{
        CloseOutcome, EnqueueOutcome, RequestCommit, close, commit_request, enqueue, pending,
    },
    run_steps::{AppendStep, MAX_STEP_BYTES, StepKind},
    test_support::claim_run,
};

pub(super) async fn claimed(fixture: &Fixture) -> TestResult<RunFence> {
    queue(fixture).await?;
    claim(fixture).await
}

pub(super) async fn queue(fixture: &Fixture) -> TestResult<()> {
    assert!(matches!(
        admit(fixture, 120_000).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    Ok(())
}
pub(super) async fn admit(fixture: &Fixture, deadline: i32) -> TestResult<AcceptRunOutcome> {
    let session = fixture.session("tenant").await?;
    let input = json!({"kind":"text", "text":"process"});
    let mut admission = fixture.admission(session, "run", &[8; 32], &input);
    admission.deadline_ms = Some(deadline);
    Ok(accept_run(&fixture.pool, &admission).await?)
}

pub(super) async fn claim(fixture: &Fixture) -> TestResult<RunFence> {
    Ok(try_claim(fixture).await?.ok_or("expected claim")?)
}

pub(super) async fn try_claim(fixture: &Fixture) -> TestResult<Option<RunFence>> {
    let worker = WorkerRegistration {
        instance_id: uuid::Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("steer-test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    Ok(
        claim_run(&fixture.pool, &worker, Some(fixture.id), 60_000, 120_000)
            .await?
            .map(|run| run.fence),
    )
}

async fn send(
    fixture: &Fixture,
    run: RunId,
    key: &str,
) -> Result<EnqueueOutcome, patina_store::StoreError> {
    enqueue(
        &fixture.pool,
        fixture.scope("tenant"),
        run,
        key,
        &SendRunMessageRequest {
            text: "é".repeat(4096),
        },
    )
    .await
}

#[tokio::test]
async fn concurrent_sends_recheck_the_batch_and_release_capacity_only_at_commit() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let run = claimed(&fixture).await?;
    let (left, right) = tokio::try_join!(
        send(&fixture, run.run_id, "first"),
        send(&fixture, run.run_id, "first")
    )?;
    let ((EnqueueOutcome::Accepted(first), EnqueueOutcome::Replayed(retry))
    | (EnqueueOutcome::Replayed(retry), EnqueueOutcome::Accepted(first))) = (left, right)
    else {
        panic!("expected one acceptance and one replay")
    };
    assert_eq!(first.message_id, retry.message_id);
    let stale = pending(&fixture.pool, run).await?;
    for number in 2..=15 {
        let EnqueueOutcome::Accepted(receipt) =
            send(&fixture, run.run_id, &number.to_string()).await?
        else {
            panic!("expected acceptance")
        };
        assert_eq!(receipt.sequence, number);
    }
    let last_slot = tokio::try_join!(
        send(&fixture, run.run_id, "sixteen"),
        send(&fixture, run.run_id, "seventeen")
    )?;
    let ((EnqueueOutcome::Accepted(winner), EnqueueOutcome::Full)
    | (EnqueueOutcome::Full, EnqueueOutcome::Accepted(winner))) = last_slot
    else {
        panic!("only one concurrent sender can take the last slot")
    };
    assert_eq!(winner.sequence, 16);
    assert!(matches!(
        send(&fixture, run.run_id, "first").await?,
        EnqueueOutcome::Replayed(_)
    ));
    assert!(matches!(
        close(&fixture.pool, run).await?,
        CloseOutcome::Pending
    ));
    let request = json!({"step":1});
    assert!(matches!(
        commit_request(
            &fixture.pool,
            run,
            StepKind::ModelRequest,
            &request,
            1,
            &stale
        )
        .await?,
        RequestCommit::InboxChanged
    ));
    let batch = pending(&fixture.pool, run).await?;
    assert_eq!(batch.len(), 16);
    let lost = run;
    release_for_recovery(&fixture.pool, lost).await?;
    recover_expired_runs(&fixture.pool, Some(fixture.id)).await?;
    let run = claim(&fixture).await?;
    assert_eq!(run.run_id, lost.run_id);
    assert_ne!(run.fence, lost.fence);
    assert!(matches!(
        commit_request(
            &fixture.pool,
            lost,
            StepKind::ModelRequest,
            &request,
            1,
            &batch
        )
        .await?,
        RequestCommit::Appended(AppendStep::FenceLost)
    ));
    assert!(matches!(
        close(&fixture.pool, lost).await?,
        CloseOutcome::FenceLost
    ));
    assert!(matches!(
        commit_request(
            &fixture.pool,
            run,
            StepKind::RequestSnapshot,
            &request,
            1,
            &batch
        )
        .await?,
        RequestCommit::Appended(AppendStep::Committed)
    ));
    let applied: Vec<i32> = query_scalar("SELECT (e.payload->>'sequence')::int FROM run_event e
        JOIN run_message m ON (m.application_id,m.run_id,m.id) = (e.application_id,e.run_id,(e.payload->>'messageId')::uuid)
        JOIN run_step s ON (s.application_id,s.run_id,s.sequence,s.fence) = (m.application_id,m.run_id,m.applied_ledger_sequence,m.applied_fence)
        WHERE e.application_id=$1 AND e.run_id=$2 AND e.type='message.applied' AND m.applied_step=1 ORDER BY e.seq")
        .bind(fixture.id.0).bind(run.run_id.0).fetch_all(&fixture.pool).await?;
    assert_eq!(applied, (1..=16).collect::<Vec<_>>());
    let EnqueueOutcome::Accepted(receipt) = send(&fixture, run.run_id, "next").await? else {
        panic!("expected freed capacity")
    };
    assert_eq!(receipt.sequence, 17);
    Ok(())
}

#[tokio::test]
async fn expired_lease_cannot_apply_or_close_before_reclaim() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let run = claimed(&fixture).await?;
    send(&fixture, run.run_id, "note").await?;
    let batch = pending(&fixture.pool, run).await?;
    assert_eq!(batch.len(), 1);
    release_for_recovery(&fixture.pool, run).await?;
    assert!(matches!(
        commit_request(
            &fixture.pool,
            run,
            StepKind::ModelRequest,
            &json!({}),
            1,
            &batch
        )
        .await?,
        RequestCommit::Appended(AppendStep::FenceLost)
    ));
    assert!(matches!(
        close(&fixture.pool, run).await?,
        CloseOutcome::FenceLost
    ));
    Ok(())
}

#[tokio::test]
async fn oversized_request_cannot_mark_or_announce_delivery() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let run = claimed(&fixture).await?;
    let EnqueueOutcome::Accepted(receipt) = send(&fixture, run.run_id, "note").await? else {
        panic!("expected acceptance")
    };
    let batch = pending(&fixture.pool, run).await?;
    let oversized = json!({"messages":["x".repeat(usize::try_from(MAX_STEP_BYTES)?)]});
    assert!(matches!(
        commit_request(
            &fixture.pool,
            run,
            StepKind::RequestSnapshot,
            &oversized,
            1,
            &batch
        )
        .await?,
        RequestCommit::Appended(AppendStep::PayloadTooLarge)
    ));
    assert_eq!(
        pending(&fixture.pool, run).await?[0].id,
        receipt.message_id.0
    );
    let events: i64 = query_scalar("SELECT count(*) FROM run_event WHERE application_id=$1 AND run_id=$2 AND type='message.applied'")
        .bind(fixture.id.0).bind(run.run_id.0).fetch_one(&fixture.pool).await?;
    assert_eq!(events, 0);
    assert!(matches!(
        send(&fixture, run.run_id, "after-oversize").await?,
        EnqueueOutcome::Closed
    ));
    assert!(matches!(
        commit_request(
            &fixture.pool,
            run,
            StepKind::ModelRequest,
            &json!({}),
            1,
            &batch
        )
        .await?,
        RequestCommit::Appended(AppendStep::PayloadTooLarge)
    ));
    Ok(())
}

#[tokio::test]
async fn cancellation_blocks_new_messages_delivery_and_close() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let run = claimed(&fixture).await?;
    send(&fixture, run.run_id, "note").await?;
    let batch = pending(&fixture.pool, run).await?;
    request_run_cancel(&fixture.pool, fixture.scope("tenant"), run.run_id).await?;
    assert!(matches!(
        send(&fixture, run.run_id, "note").await?,
        EnqueueOutcome::Closed
    ));
    assert!(matches!(
        close(&fixture.pool, run).await?,
        CloseOutcome::CancelRequested
    ));
    assert!(matches!(
        commit_request(
            &fixture.pool,
            run,
            StepKind::ModelRequest,
            &json!({}),
            1,
            &batch
        )
        .await?,
        RequestCommit::Appended(AppendStep::CancelRequested)
    ));
    Ok(())
}

#[tokio::test]
async fn concurrent_close_and_enqueue_cannot_both_win() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let run = claimed(&fixture).await?;
    let (sent, closed) = tokio::try_join!(
        send(&fixture, run.run_id, "race"),
        close(&fixture.pool, run)
    )?;
    assert!(matches!(
        (sent, closed),
        (EnqueueOutcome::Accepted(_), CloseOutcome::Pending)
            | (EnqueueOutcome::Closed, CloseOutcome::Closed)
    ));
    Ok(())
}
