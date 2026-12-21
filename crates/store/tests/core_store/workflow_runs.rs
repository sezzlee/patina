use chrono::{DateTime, Duration, SecondsFormat, Utc};
use patina_contracts::{
    WorkflowId,
    v1::{RotateGatewayGrant, RunResult, SubmitWorkflowRequest, WorkflowEventBody},
};
use patina_runtime::workflow::WorkflowInvocationRequest;
use patina_store::{
    events::{RunProgressOutcome, find_run_progress, list_run_events},
    execution::{
        BoxToolAccess, FinishState, Finished, WorkerRegistration, claim_run, expire_queued_runs,
        finish_run, recover_expired_runs, release_for_recovery,
    },
    gateway::{RotateOutcome, rotate_grant},
    runs::{
        AcceptRunOutcome, AcceptedRun, accept_run, find_run, find_run_by_idempotency_key,
        request_run_cancel,
    },
    session_files::{FileRefusal, list_session_files},
    sessions::{RequestSessionDeletionOutcome, find_session, request_session_deletion},
    settlements::{SettlementOffset, publish_pending, read_settlements, settlement_cursor_key},
    workflows::{
        AcceptWorkflowRunOutcome as Outcome, accept_workflow_run, list_workflow_events,
        record_workflow_invocations,
    },
};
use serde_json::json;
use sqlx::{query, query_as, query_scalar};
use uuid::Uuid;

use super::{accept, accept_for, evaluate, submission};
use crate::common::{Fixture, TestResult};

#[path = "workflow_driver.rs"]
mod driver;

// These exercise the pre-ledger record_workflow_invocations / accept_workflow_run API.
async fn legacy_setup() -> TestResult<(Fixture, SubmitWorkflowRequest)> {
    let (fixture, request) = setup().await?;
    fixture.pin_legacy().await?;
    Ok((fixture, request))
}

async fn setup() -> TestResult<(Fixture, SubmitWorkflowRequest)> {
    let fixture = Fixture::new(1, Some(1)).await?;
    query("UPDATE application SET max_active_workflow_runs = 1 WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    query(
        "WITH credential AS (
             INSERT INTO provider_key (name, provider, hint, key_id, sealed_secret, updated_at)
             VALUES ($2, 'openai', 'test', 'fixture', 'fixture', now()) RETURNING name
         )
         UPDATE profile_revision pr SET settings=settings||'{\"askUser\":true}',deadline_ms = 600000, capabilities = '{\"structuredOutput\":true}',
                credential_ref = 'apikey:' || credential.name
         FROM application_profile ap, credential
         WHERE ap.application_id = $1 AND pr.profile_id = ap.profile_id",
    )
    .bind(fixture.id.0)
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    let mut wire = submission(&fixture);
    wire["definition"]["definition"]["root"]["branches"] = json!([
        {"kind":"agent","id":"first","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1},"instructions":{"developer":"Review"}}},
         "prompt":["Read"],"outputSchema":{"type":"object"},
         "limits":{"deadlineMs":400_000,"maxOutputTokens":64}},
        {"kind":"agent","id":"second","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}}},"prompt":["Check"]}
    ]);
    wire["deadlineAt"] =
        json!((Utc::now() + Duration::minutes(3)).to_rfc3339_opts(SecondsFormat::Millis, true));
    Ok((fixture, serde_json::from_value(wire)?))
}

async fn recorded<'a>(
    fixture: &Fixture,
    request: &'a SubmitWorkflowRequest,
) -> TestResult<(WorkflowId, Vec<WorkflowInvocationRequest<'a>>)> {
    recorded_for(fixture, request, "tenant", "key").await
}

async fn recorded_for<'a>(
    fixture: &Fixture,
    request: &'a SubmitWorkflowRequest,
    tenant: &str,
    key: &str,
) -> TestResult<(WorkflowId, Vec<WorkflowInvocationRequest<'a>>)> {
    let id = accept_for(fixture, request, tenant, key).await?;
    let requests = evaluate(request)?;
    record_workflow_invocations(&fixture.pool, fixture.id, id, &requests, Utc::now()).await?;
    Ok((id, requests))
}

async fn start(
    fixture: &Fixture,
    id: WorkflowId,
    request: &WorkflowInvocationRequest<'_>,
) -> TestResult<AcceptedRun> {
    let Outcome::Accepted(run) =
        accept_workflow_run(&fixture.pool, fixture.id, id, 1, 1, request, Utc::now()).await?
    else {
        return Err("expected an accepted workflow run".into());
    };
    Ok(run)
}

async fn worker(fixture: &Fixture) -> TestResult<WorkerRegistration> {
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 2,
        provider_key_id: Some("fixture".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    Ok(worker)
}

#[tokio::test]
async fn lowered_workflow_caps_bind_at_dispatch() -> TestResult {
    for (app_cap, tenant_cap) in [(3, 1), (1, 3)] {
        let (fixture, request) = legacy_setup().await?;
        let caps = |app: i32, tenant: i32| {
            query("UPDATE application SET max_active_workflow_runs=$2, max_active_runs_per_tenant=$3 WHERE id=$1").bind(fixture.id.0).bind(app).bind(tenant).execute(&fixture.pool)
        };
        caps(3, 3).await?;
        for key in ["first", "second", "third"] {
            let (id, requests) = recorded_for(&fixture, &request, "tenant", key).await?;
            start(&fixture, id, &requests[0]).await?;
        }
        caps(app_cap, tenant_cap).await?;
        let registration = worker(&fixture).await?;
        let claim = || {
            claim_run(
                &fixture.pool,
                &registration,
                Some(fixture.id),
                60_000,
                120_000,
            )
        };
        assert!(claim().await?.is_some());
        assert!(claim().await?.is_none());
        assert_eq!(query_scalar::<_,i64>("SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id IS NOT NULL AND status='queued'").bind(fixture.id.0).fetch_one(&fixture.pool).await?,2);
        registration.expire(&fixture.pool).await?;
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_workflow_acceptance_replays_one_atomic_invocation() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    let deadline: DateTime<Utc> = request.deadline_at.parse()?;
    let now = deadline - Duration::seconds(60);
    let submit = || accept_workflow_run(pool, fixture.id, id, 1, 1, &requests[0], now);
    let ((Outcome::Accepted(run), Outcome::Replayed(replay))
    | (Outcome::Replayed(replay), Outcome::Accepted(run))) = tokio::try_join!(submit(), submit())?
    else {
        return Err("expected exactly one acceptance and one replay".into());
    };
    assert_eq!(run.id, replay.id);
    assert_eq!(run.session_id, replay.session_id);
    assert_eq!(run.profile_id.as_deref(), Some(fixture.profile.0.as_str()));
    assert_eq!(run.profile_revision, Some(1));
    let counts: (i64, i64, i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM session WHERE application_id = $1 AND workflow_id = $2),
                (SELECT count(*) FROM run WHERE application_id = $1 AND workflow_id = $2),
                (SELECT count(*) FROM run_event WHERE application_id = $1 AND run_id = $3 AND seq = 1
                   AND type = 'status.changed' AND payload->>'status' = 'queued'),
                (SELECT count(*) FROM outbox o JOIN run r ON r.id = o.run_id
                   WHERE r.application_id = $1 AND r.id = $3 AND o.topic = 'run.dispatch')",
    ).bind(fixture.id.0).bind(id.0).bind(run.id.0).fetch_one(pool).await?;
    assert_eq!(counts, (1, 1, 1, 1));
    let limits: (i32, i32) = query_as(
        "SELECT r.deadline_ms, r.max_output_tokens FROM workflow_invocation i JOIN run r
           ON (r.application_id, r.workflow_id, r.id) = (i.application_id, i.workflow_id, i.run_id)
         WHERE i.application_id = $1 AND i.workflow_id = $2 AND i.ordinal = 1 AND i.status = 'running'
           AND i.attempts = 1 AND r.session_id = $3",
    ).bind(fixture.id.0).bind(id.0).bind(run.session_id.0).fetch_one(pool).await?;
    assert_eq!(limits, (60_000, 64));
    let events = list_workflow_events(pool, fixture.scope("tenant"), id, 3, 10)
        .await?
        .ok_or("missing workflow")?
        .events;
    assert_eq!(events.len(), 1);
    assert!(
        matches!(events[0].body, WorkflowEventBody::InvocationStarted { run_id, .. } if run_id == run.id)
    );
    Ok(())
}

#[tokio::test]
async fn workflow_run_and_session_are_not_public_resources() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let run = start(&fixture, id, &requests[0]).await?;
    let pool = &fixture.pool;
    let scope = fixture.scope("tenant");
    let key = format!("workflow:{}:1:1", id.0);
    assert!(find_session(pool, scope, run.session_id).await?.is_none());
    assert!(find_run(pool, scope, run.id).await?.is_none());
    assert!(
        find_run_by_idempotency_key(pool, scope, run.session_id, &key)
            .await?
            .is_none()
    );
    assert!(request_run_cancel(pool, scope, run.id).await?.is_none());
    let instruction = patina_contracts::v1::SendRunMessageRequest {
        text: "Do not steer a workflow invocation".to_owned(),
    };
    assert!(matches!(
        patina_store::run_messages::enqueue(pool, scope, run.id, "note", &instruction).await?,
        patina_store::run_messages::EnqueueOutcome::NotFound
    ));
    let rotation: RotateGatewayGrant = serde_json::from_value(json!({
        "expected":{"attemptId":Uuid::now_v7(),"routerFence":1,"productFence":1,"grantGeneration":1},
        "productFence":2,"token":"workflow-test-grant"
    }))?;
    assert!(matches!(
        rotate_grant(pool, scope, run.id, &rotation).await?,
        RotateOutcome::NotFound
    ));
    assert!(matches!(
        request_session_deletion(pool, scope, run.session_id).await?,
        RequestSessionDeletionOutcome::NotFound
    ));
    assert!(matches!(
        list_session_files(pool, scope, run.session_id).await?,
        Err(FileRefusal::NotFound)
    ));
    assert!(matches!(
        find_run_progress(pool, fixture.id, run.id).await?,
        RunProgressOutcome::Missing
    ));
    assert!(
        list_run_events(pool, fixture.id, run.id, 0, 10)
            .await?
            .is_empty()
    );
    let admission = fixture.admission(run.session_id, "other", &[1; 32], &serde_json::Value::Null);
    assert!(matches!(
        accept_run(pool, &admission).await?,
        AcceptRunOutcome::NotFound
    ));
    Ok(())
}

#[tokio::test]
async fn workflow_capacity_waits_without_a_permit_and_shares_run_quota() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    start(&fixture, id, &requests[0]).await?;
    let second = || accept_workflow_run(pool, fixture.id, id, 2, 1, &requests[1], Utc::now());
    assert!(matches!(second().await?, Outcome::Capacity));
    query(
        "UPDATE application SET max_active_workflow_runs = 2, max_active_runs_per_tenant = 2,
           run_quota = 1, run_quota_window_seconds = 600 WHERE id = $1",
    )
    .bind(fixture.id.0)
    .execute(pool)
    .await?;
    assert!(matches!(second().await?, Outcome::Capacity));
    let counts: (i64, i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM session WHERE application_id = $1),
                (SELECT count(*) FROM provider_run_permit WHERE application_id = $1),
                (SELECT count(*) FROM workflow_invocation WHERE application_id = $1 AND status = 'pending' AND attempts = 0)",
    ).bind(fixture.id.0).fetch_one(pool).await?;
    assert_eq!(counts, (1, 0, 1));
    let session = fixture.session("tenant").await?;
    let admission = fixture.admission(session, "public", &[1; 32], &serde_json::Value::Null);
    assert!(matches!(
        accept_run(pool, &admission).await?,
        AcceptRunOutcome::QuotaExceeded { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn workflow_tenant_capacity_spans_workflows_but_not_tenants() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    query("UPDATE application SET max_active_workflow_runs = 2 WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let (first, requests) = recorded(&fixture, &request).await?;
    let (second, _) = recorded_for(&fixture, &request, "tenant", "second").await?;
    let (other, _) = recorded_for(&fixture, &request, "other", "key").await?;
    start(&fixture, first, &requests[0]).await?;
    assert!(matches!(
        accept_workflow_run(
            &fixture.pool,
            fixture.id,
            second,
            1,
            1,
            &requests[0],
            Utc::now()
        )
        .await?,
        Outcome::Capacity
    ));
    start(&fixture, other, &requests[0]).await?;
    Ok(())
}

#[tokio::test]
async fn legacy_workflow_runs_do_not_consume_workflow_capacity() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    let (legacy, requests) = recorded(&fixture, &request).await?;
    start(&fixture, legacy, &requests[0]).await?;
    query("UPDATE workflow SET rust_owned = false WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(legacy.0)
        .execute(&fixture.pool)
        .await?;
    let (current, _) = recorded_for(&fixture, &request, "tenant", "current").await?;
    start(&fixture, current, &requests[0]).await?;
    Ok(())
}

#[tokio::test]
async fn locked_workflow_parent_does_not_idle_dispatch() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    // Keep one slot in each application pool available to the same tenant.
    query("UPDATE application SET max_active_runs_per_tenant=2 WHERE id=$1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    let workflow_run = start(&fixture, id, &requests[0]).await?;
    let session = fixture.session("tenant").await?;
    let input = json!({"kind":"text","text":"Public"});
    let admission = fixture.admission(session, "public", &[1; 32], &input);
    let AcceptRunOutcome::Accepted(public) = accept_run(pool, &admission).await? else {
        return Err("public admission failed".into());
    };
    let worker = worker(&fixture).await?;
    let claim = || claim_run(pool, &worker, Some(fixture.id), 60_000, 120_000);
    let mut lock = pool.begin().await?;
    query("SELECT FROM workflow WHERE application_id = $1 AND id = $2 FOR UPDATE")
        .bind(fixture.id.0)
        .bind(id.0)
        .fetch_one(&mut *lock)
        .await?;
    let claimed = tokio::time::timeout(crate::DB_TIMEOUT, claim()).await??;
    assert_eq!(
        claimed.ok_or("dispatch went idle")?.fence.run_id,
        public.run.id
    );
    lock.rollback().await?;
    assert_eq!(
        claim().await?.ok_or("missing workflow claim")?.fence.run_id,
        workflow_run.id
    );
    worker.expire(pool).await?;
    Ok(())
}

#[tokio::test]
async fn workflow_claim_recovers_under_a_fresh_fence_beside_a_public_run() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    // Keep one slot in each application pool available to the same tenant.
    query("UPDATE application SET max_active_runs_per_tenant=2 WHERE id=$1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    let worker = worker(&fixture).await?;
    let claim = || claim_run(pool, &worker, Some(fixture.id), 60_000, 120_000);
    let session = fixture.session("tenant").await?;
    let input = json!({"kind":"text","text":"Public"});
    let mut admission = fixture.admission(session, "public", &[1; 32], &input);
    admission.deadline_ms = Some(600_000);
    let AcceptRunOutcome::Accepted(public) = accept_run(pool, &admission).await? else {
        return Err("public admission failed".into());
    };
    assert_eq!(
        claim().await?.ok_or("missing public claim")?.fence.run_id,
        public.run.id
    );
    let run = start(&fixture, id, &requests[0]).await?;
    let first = claim().await?.ok_or("missing workflow claim")?;
    assert_eq!(first.fence.run_id, run.id);
    assert_eq!(first.box_tools, BoxToolAccess::Full);
    assert_eq!(first.input, json!({"kind":"text","text":"Read"}));
    assert_eq!(first.instructions, Some(json!({"developer":"Review"})));
    assert_eq!(first.output_schema, Some(json!({"type":"object"})));
    let deadline = || {
        query_scalar::<_, DateTime<Utc>>(
            "SELECT execution_deadline_at FROM run WHERE application_id = $1 AND id = $2",
        )
        .bind(fixture.id.0)
        .bind(run.id.0)
        .fetch_one(pool)
    };
    let initial = deadline().await?;
    assert!(initial <= request.deadline_at.parse::<DateTime<Utc>>()?);
    release_for_recovery(pool, first.fence).await?;
    recover_expired_runs(pool, Some(fixture.id)).await?;
    let second = claim().await?.ok_or("missing recovery claim")?;
    assert_eq!(second.fence.run_id, run.id);
    assert_eq!(second.box_tools, first.box_tools);
    assert!(second.fence.fence > first.fence.fence);
    let permits: Vec<i32> = query_scalar(
        "SELECT fence FROM provider_run_permit WHERE application_id = $1 AND run_id = $2",
    )
    .bind(fixture.id.0)
    .bind(run.id.0)
    .fetch_all(pool)
    .await?;
    assert_eq!(permits, [second.fence.fence]);
    assert_eq!(deadline().await?, initial);
    assert_eq!(
        finish_run(pool, first.fence, Finished::Cancelled).await?,
        FinishState::FenceLost
    );
    let result = RunResult::Text {
        text: "{}".into(),
        citations: vec![],
    };
    assert_eq!(
        finish_run(pool, second.fence, Finished::Succeeded(result)).await?,
        FinishState::Finished
    );
    settlement_cursor_key(pool, fixture.id).await?;
    publish_pending(pool, Some(fixture.id), 10).await?;
    let feed = read_settlements(pool, fixture.id, SettlementOffset::Snapshot(None), None, 10)
        .await?
        .ok_or("missing feed")?;
    assert!(feed.rows.is_empty());
    let Outcome::Accepted(next) =
        accept_workflow_run(pool, fixture.id, id, 2, 1, &requests[1], Utc::now()).await?
    else {
        return Err("a finished workflow run must release capacity".into());
    };
    assert_ne!(next.session_id, run.session_id);
    worker.expire(pool).await?;
    Ok(())
}

#[tokio::test]
async fn workflow_profile_resolution_respects_pins_and_rolls_back_refusals() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    query(
        "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter, capabilities,
                                       settings, deadline_ms, max_output_tokens)
         SELECT profile_id, 2, 'agent', 'patina', '{}', '{\"model\":\"latest\"}', 1000, 128
         FROM application_profile WHERE application_id = $1 AND profile_id = $2",
    )
    .bind(fixture.id.0)
    .bind(&fixture.profile.0)
    .execute(pool)
    .await?;
    let pinned = start(&fixture, id, &requests[0]).await?;
    assert_eq!(pinned.profile_revision, Some(1));
    let worker = worker(&fixture).await?;
    let claim = claim_run(pool, &worker, Some(fixture.id), 60_000, 120_000)
        .await?
        .ok_or("missing workflow claim")?;
    finish_run(pool, claim.fence, Finished::Cancelled).await?;
    worker.expire(pool).await?;
    let second = || accept_workflow_run(pool, fixture.id, id, 2, 1, &requests[1], Utc::now());
    query("DELETE FROM application_profile WHERE application_id = $1 AND profile_id = $2")
        .bind(fixture.id.0)
        .bind(&fixture.profile.0)
        .execute(pool)
        .await?;
    assert!(matches!(second().await?, Outcome::ProfileUnavailable));
    query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
        .bind(fixture.id.0)
        .bind(&fixture.profile.0)
        .execute(pool)
        .await?;
    let Outcome::Accepted(restored) = second().await? else {
        return Err("expected pinned revision after re-enabling profile".into());
    };
    assert_eq!(restored.profile_revision, Some(1));
    Ok(())
}

#[tokio::test]
async fn workflow_acceptance_checks_the_record_owner_and_deadline() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    let (id, mut requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    let other = Fixture::new(1, None).await?;
    assert!(matches!(
        accept_workflow_run(pool, other.id, id, 1, 1, &requests[0], Utc::now()).await?,
        Outcome::NotFound
    ));
    assert!(matches!(
        accept_workflow_run(
            pool,
            fixture.id,
            id,
            1,
            1,
            &requests[0],
            request.deadline_at.parse()?
        )
        .await?,
        Outcome::Expired
    ));
    requests[1].input.push('!');
    assert!(matches!(
        accept_workflow_run(pool, fixture.id, id, 2, 1, &requests[1], Utc::now()).await?,
        Outcome::Conflict
    ));
    start(&fixture, id, &requests[0]).await?;
    query("UPDATE workflow SET rust_owned = false WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id.0)
        .execute(pool)
        .await?;
    assert!(matches!(
        accept_workflow_run(pool, fixture.id, id, 1, 1, &requests[0], Utc::now()).await?,
        Outcome::NotFound
    ));
    let worker = worker(&fixture).await?;
    assert!(
        claim_run(pool, &worker, Some(fixture.id), 60_000, 120_000)
            .await?
            .is_none()
    );
    worker.expire(pool).await?;
    Ok(())
}

#[tokio::test]
async fn workflow_claim_requires_a_running_parent_without_pending_cancellation() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    start(&fixture, id, &requests[0]).await?;
    let worker = worker(&fixture).await?;
    for change in [
        "UPDATE workflow SET cancel_requested_at = now() WHERE application_id = $1 AND id = $2",
        "UPDATE workflow SET status = 'cancelled', cancel_requested_at = NULL, finished_at = now(), due_at = NULL
         WHERE application_id = $1 AND id = $2",
    ] {
        query(change).bind(fixture.id.0).bind(id.0).execute(pool).await?;
        assert!(claim_run(pool, &worker, Some(fixture.id), 60_000, 120_000).await?.is_none());
    }
    worker.expire(pool).await?;
    Ok(())
}

#[tokio::test]
async fn workflow_admission_rechecks_elapsed_deadline_after_sweep() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    query("UPDATE workflow SET deadline_at = clock_timestamp() - interval '1 minute' WHERE application_id=$1 AND id=$2")
        .bind(fixture.id.0).bind(id.0).execute(pool).await?;
    let outcome = accept_workflow_run(
        pool,
        fixture.id,
        id,
        1,
        1,
        &requests[0],
        Utc::now() - Duration::minutes(2),
    )
    .await?;
    assert!(matches!(outcome, Outcome::Expired));
    let sessions: i64 =
        query_scalar("SELECT count(*) FROM session WHERE application_id=$1 AND workflow_id=$2")
            .bind(fixture.id.0)
            .bind(id.0)
            .fetch_one(pool)
            .await?;
    assert_eq!(sessions, 0);
    Ok(())
}

#[tokio::test]
async fn workflow_expiring_in_queue_cannot_start() -> TestResult {
    let (fixture, request) = legacy_setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    start(&fixture, id, &requests[0]).await?;
    query("UPDATE workflow SET deadline_at = now() - interval '1 second' WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0).bind(id.0).execute(pool).await?;
    let worker = worker(&fixture).await?;
    assert!(
        claim_run(pool, &worker, Some(fixture.id), 60_000, 120_000)
            .await?
            .is_none()
    );
    assert_eq!(
        expire_queued_runs(pool, Some(fixture.id), 120_000).await?,
        1
    );
    worker.expire(pool).await?;
    Ok(())
}

async fn ordinary(f: &Fixture, tenant: &str, key: &str) -> TestResult<AcceptedRun> {
    let session = f.session(tenant).await?;
    let input = json!({"kind":"text","text":"Read"});
    let mut admission = f.admission(session, key, &[8; 32], &input);
    admission.deadline_ms = Some(120_000);
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&f.pool, &admission).await? else {
        return Err("ordinary admission denied".into());
    };
    Ok(accepted.run)
}

#[tokio::test]
async fn mixed_workloads_share_one_tenant_execution_limit() -> TestResult {
    for workflow_first in [false, true] {
        let (f, request) = legacy_setup().await?;
        query("UPDATE application SET max_active_runs=2,max_active_workflow_runs=2,max_queued_runs=3 WHERE id=$1")
            .bind(f.id.0).execute(&f.pool).await?;
        let (id, requests) = recorded(&f, &request).await?;
        let registration = worker(&f).await?;
        let claim = || claim_run(&f.pool, &registration, Some(f.id), 60_000, 120_000);
        let enqueue = async |workflow| {
            if workflow {
                start(&f, id, &requests[0]).await
            } else {
                ordinary(&f, "tenant", "first").await
            }
        };
        let first = enqueue(workflow_first).await?;
        assert_eq!(
            claim().await?.ok_or("missing first claim")?.fence.run_id,
            first.id
        );
        let second = enqueue(!workflow_first).await?;
        assert!(claim().await?.is_none(), "tenant already running");
        let other = ordinary(&f, "other", "other").await?;
        assert_eq!(
            claim().await?.ok_or("other tenant blocked")?.fence.run_id,
            other.id
        );
        assert_eq!(
            query_scalar::<_, String>(
                "SELECT status::text FROM run WHERE application_id=$1 AND id=$2"
            )
            .bind(f.id.0)
            .bind(second.id.0)
            .fetch_one(&f.pool)
            .await?,
            "queued"
        );
        registration.expire(&f.pool).await?;
    }
    Ok(())
}

#[tokio::test]
async fn capped_workflow_refuses_new_metered_invocation_without_root() -> TestResult {
    let (f, request) = legacy_setup().await?;
    query("UPDATE application SET workflow_credit_limit=20 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    let (id, requests) = recorded(&f, &request).await?;
    enable_metering(&f, 1000, 100).await?;
    assert!(matches!(
        accept_workflow_run(&f.pool, f.id, id, 1, 1, &requests[0], Utc::now()).await?,
        Outcome::BudgetExhausted
    ));
    assert_no_debit(&f).await
}

async fn enable_metering(f: &Fixture, ceiling: i64, maximum: i64) -> TestResult {
    query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
        VALUES ($1,'tenant',1,$2,$3,1,1,0,false)").bind(f.id.0).bind(ceiling).bind(maximum).execute(&f.pool).await?;
    Ok(())
}

async fn assert_no_debit(f: &Fixture) -> TestResult {
    assert!(!query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant' AND held+committed>0)")
        .bind(f.id.0).fetch_one(&f.pool).await?);
    Ok(())
}

#[tokio::test]
async fn capped_workflow_rechecks_new_metering_after_claim() -> TestResult {
    use patina_store::costs::{CallCreditEstimate, ModelCall, authorize_model_call};
    let (f, request) = legacy_setup().await?;
    query("UPDATE application SET workflow_credit_limit=20 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    let (id, requests) = recorded(&f, &request).await?;
    start(&f, id, &requests[0]).await?;
    let registration = worker(&f).await?;
    let run = claim_run(&f.pool, &registration, Some(f.id), 60_000, 120_000)
        .await?
        .ok_or("missing claim")?;
    query("UPDATE application SET workflow_credit_limit=NULL WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    enable_metering(&f, 1000, 100).await?;
    let estimate = CallCreditEstimate {
        input_tokens: 40,
        output_tokens: 10,
        search_microusd: 0,
    };
    assert!(matches!(
        authorize_model_call(&f.pool, run.fence, "gpt-4.1", estimate).await?,
        ModelCall::CreditExhausted(_)
    ));
    assert_no_debit(&f).await
}
