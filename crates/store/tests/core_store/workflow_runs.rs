use chrono::{DateTime, Duration, SecondsFormat, Utc};
use patina_contracts::{
    WorkflowId,
    v1::{RotateGatewayGrant, RunResult, SubmitWorkflowRequest, WorkflowEventBody},
};
use patina_store::ledger::Outcome;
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
    workflows::{list_workflow_events, record_workflow_invocations},
};
use serde_json::json;
use sqlx::{query, query_as, query_scalar};
use uuid::Uuid;

use super::{accept, accept_for, evaluate, submission};
use crate::common::{Fixture, TestResult};

#[path = "workflow_driver.rs"]
mod driver;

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

async fn recorded(
    fixture: &Fixture,
    request: &SubmitWorkflowRequest,
) -> TestResult<(WorkflowId, Vec<serde_json::Value>)> {
    recorded_for(fixture, request, "tenant", "key").await
}

async fn recorded_for(
    fixture: &Fixture,
    request: &SubmitWorkflowRequest,
    tenant: &str,
    key: &str,
) -> TestResult<(WorkflowId, Vec<serde_json::Value>)> {
    let id = accept_for(fixture, request, tenant, key).await?;
    let pinned = query_scalar::<_, sqlx::types::Json<SubmitWorkflowRequest>>(
        "SELECT request FROM workflow WHERE application_id=$1 AND id=$2 AND rust_owned",
    )
    .bind(fixture.id.0)
    .bind(id.0)
    .fetch_one(&fixture.pool)
    .await?;
    let requests = evaluate(&pinned.0)?;
    record_workflow_invocations(&fixture.pool, fixture.id, id, &requests, Utc::now()).await?;
    Ok((
        id,
        requests
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<_, _>>()?,
    ))
}

async fn spawn_attempt(
    f: &Fixture,
    id: WorkflowId,
    ordinal: i32,
    request: &serde_json::Value,
) -> TestResult<Outcome<Vec<Uuid>>> {
    use patina_store::ledger::{Spawn, SpawnLimits, SpawnParent, Work, spawn_batch};
    let (tenant, generation): (String, i32) =
        query_as("SELECT tenant_id,last_event_seq FROM workflow WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0)
            .bind(id.0)
            .fetch_optional(&f.pool)
            .await?
            .unwrap_or_default();
    let batch = [Spawn {
        key: &format!("workflow:{}:{ordinal}:1", id.0),
        input: request,
        work: Work::WorkflowAttempt {
            path: request["path"].as_str().ok_or("missing path")?,
            attempt: 1,
        },
        restrictions: &patina_runtime::authority::Restrictions::default(),
        limits: SpawnLimits::default(),
    }];
    let mut tx = f.pool.begin().await?;
    let outcome = spawn_batch(
        &mut tx,
        f.scope(&tenant),
        id.0,
        SpawnParent::Workflow { id, generation },
        &batch,
    )
    .await?;
    tx.commit().await?;
    Ok(outcome)
}
async fn read_attempt(f: &Fixture, id: Uuid) -> TestResult<AcceptedRun> {
    Ok(query_as("SELECT r.unavailable_tools,r.execution_policy_version,r.experiment_variant_id,r.id,r.session_id,r.status,s.profile_id,s.profile_revision FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id) WHERE (r.application_id,r.id)=($1,$2)").bind(f.id.0).bind(id).fetch_one(&f.pool).await?)
}
async fn start(
    f: &Fixture,
    id: WorkflowId,
    request: &serde_json::Value,
) -> TestResult<AcceptedRun> {
    let Outcome::Applied(ids) = spawn_attempt(f, id, 1, request).await? else {
        return Err("expected a workflow run".into());
    };
    read_attempt(f, ids[0]).await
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
        let (fixture, request) = setup().await?;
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
    let (fixture, request) = setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    let submit = || spawn_attempt(&fixture, id, 1, &requests[0]);
    let ((Outcome::Applied(run), Outcome::Replayed(replay))
    | (Outcome::Replayed(replay), Outcome::Applied(run))) = tokio::try_join!(submit(), submit())?
    else {
        return Err("expected exactly one acceptance and one replay".into());
    };
    assert_eq!(run, replay);
    let run = read_attempt(&fixture, run[0]).await?;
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
    assert!(limits.0 > 0 && limits.0 <= 400_000);
    assert_eq!(limits.1, 64);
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
    let (fixture, request) = setup().await?;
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
    let (fixture, request) = setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    start(&fixture, id, &requests[0]).await?;
    let second = || spawn_attempt(&fixture, id, 2, &requests[1]);
    assert!(matches!(second().await?, Outcome::Busy));
    query(
        "UPDATE application SET max_active_workflow_runs = 2, max_active_runs_per_tenant = 2,
           run_quota = 1, run_quota_window_seconds = 600 WHERE id = $1",
    )
    .bind(fixture.id.0)
    .execute(pool)
    .await?;
    assert!(matches!(second().await?, Outcome::Busy));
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
    let (fixture, request) = setup().await?;
    query("UPDATE application SET max_active_workflow_runs = 2 WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let (first, requests) = recorded(&fixture, &request).await?;
    let (second, _) = recorded_for(&fixture, &request, "tenant", "second").await?;
    let (other, _) = recorded_for(&fixture, &request, "other", "key").await?;
    start(&fixture, first, &requests[0]).await?;
    assert!(matches!(
        spawn_attempt(&fixture, second, 1, &requests[0]).await?,
        Outcome::Busy
    ));
    start(&fixture, other, &requests[0]).await?;
    Ok(())
}

#[tokio::test]
async fn unowned_workflow_runs_do_not_consume_workflow_capacity() -> TestResult {
    let (fixture, request) = setup().await?;
    let (unowned, requests) = recorded(&fixture, &request).await?;
    start(&fixture, unowned, &requests[0]).await?;
    query("UPDATE workflow SET rust_owned = false WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(unowned.0)
        .execute(&fixture.pool)
        .await?;
    let (current, _) = recorded_for(&fixture, &request, "tenant", "current").await?;
    start(&fixture, current, &requests[0]).await?;
    Ok(())
}

#[tokio::test]
async fn locked_workflow_parent_does_not_idle_dispatch() -> TestResult {
    let (fixture, request) = setup().await?;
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
    let (fixture, request) = setup().await?;
    query("UPDATE profile_revision SET settings=settings||'{\"sandboxMode\":\"on_demand\"}' WHERE profile_id=$1 AND revision=1").bind(&fixture.profile.0).execute(&fixture.pool).await?;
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
    let Outcome::Applied(next) = spawn_attempt(&fixture, id, 2, &requests[1]).await? else {
        return Err("a finished workflow run must release capacity".into());
    };
    assert_ne!(
        read_attempt(&fixture, next[0]).await?.session_id,
        run.session_id
    );
    worker.expire(pool).await?;
    Ok(())
}

#[tokio::test]
async fn workflow_profile_resolution_respects_pins_and_rolls_back_refusals() -> TestResult {
    let (fixture, request) = setup().await?;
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
    let second = || spawn_attempt(&fixture, id, 2, &requests[1]);
    query("DELETE FROM application_profile WHERE application_id = $1 AND profile_id = $2")
        .bind(fixture.id.0)
        .bind(&fixture.profile.0)
        .execute(pool)
        .await?;
    assert!(matches!(
        second().await?,
        Outcome::AuthorityExceeded | Outcome::NotFound
    ));
    query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
        .bind(fixture.id.0)
        .bind(&fixture.profile.0)
        .execute(pool)
        .await?;
    let Outcome::Applied(restored) = second().await? else {
        return Err("expected pinned revision after re-enabling profile".into());
    };
    assert_eq!(
        read_attempt(&fixture, restored[0]).await?.profile_revision,
        Some(1)
    );
    Ok(())
}

#[tokio::test]
async fn workflow_acceptance_checks_the_record_owner_and_deadline() -> TestResult {
    let (fixture, request) = setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    let other = Fixture::new(1, None).await?;
    assert!(matches!(
        spawn_attempt(&other, id, 1, &requests[0]).await?,
        Outcome::NotFound
    ));
    let mut changed = requests[1].clone();
    changed["input"] = json!("Check!");
    assert!(matches!(
        spawn_attempt(&fixture, id, 2, &changed).await?,
        Outcome::Conflict
    ));
    let admitted = start(&fixture, id, &requests[0]).await?;
    query("UPDATE workflow SET rust_owned = false WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(id.0)
        .execute(pool)
        .await?;
    assert!(matches!(
        spawn_attempt(&fixture,id,1,&requests[0]).await?,Outcome::Replayed(ids) if ids==[admitted.id.0]));
    assert!(matches!(
        spawn_attempt(&fixture, id, 2, &requests[1]).await?,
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
    let (fixture, request) = setup().await?;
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
    let (fixture, request) = setup().await?;
    let (id, requests) = recorded(&fixture, &request).await?;
    let pool = &fixture.pool;
    query("UPDATE workflow SET deadline_at = clock_timestamp() - interval '1 minute' WHERE application_id=$1 AND id=$2")
        .bind(fixture.id.0).bind(id.0).execute(pool).await?;
    let outcome = spawn_attempt(&fixture, id, 1, &requests[0]).await?;
    assert!(matches!(outcome, Outcome::Stopped));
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
    let (fixture, request) = setup().await?;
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
        let (f, request) = setup().await?;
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
