use super::*;
use patina_contracts::v1::{LimitReason, ResumeRunRequest};
use patina_store::{
    execution, limit_waits, mcp_tasks, retention, run_inputs, workflows::advance_due_workflows,
};
use sqlx::raw_sql;
use uuid::Uuid;

pub(crate) async fn price_fixture(pool: &sqlx::PgPool) -> crate::common::TestResult {
    query("INSERT INTO operator_model_price(provider,model,effective_from,uncached_input,cache_read,cache_write,output)
        VALUES ('openai','fixture','2000-01-01',1000000,1000000,1000000,1000000)
        ON CONFLICT (provider,model,effective_from) DO NOTHING").execute(pool).await?;
    Ok(())
}

#[path = "../common/split_fleet.rs"]
mod split_fleet;

#[tokio::test]
async fn automatic_limit_resume_preserves_execution_until_reclaim() -> TestResult {
    let f = Fixture::new(1, None).await?;
    query("UPDATE profile_revision SET settings=settings || '{\"queueTimeoutMs\":60000}' WHERE profile_id=$1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    let first = super::run_messages::claimed(&f).await?;
    let id = first.run_id.0;
    assert_eq!(
        limit_waits::park(
            &f.pool,
            first,
            LimitReason::RateLimit,
            Some(chrono::Utc::now())
        )
        .await?,
        mcp_tasks::Parked::Parked
    );
    let usage = async || {
        query_as::<_, (i64, bool, bool)>(
            "SELECT e.execution_used_us,e.running_since IS NOT NULL,r.execution_deadline_at IS NOT NULL
             FROM execution_root e JOIN run r ON (r.application_id,r.id)=(e.application_id,e.id)
             WHERE (e.application_id,e.id)=($1,$2)",
        )
        .bind(f.id.0)
        .bind(id)
        .fetch_one(&f.pool)
        .await
    };
    let (used, running, deadline) = usage().await?;
    assert!(!running && !deadline);
    assert_eq!(limit_waits::maintain(&f.pool, Some(f.id), 1).await?, 1);
    let queued = usage().await?;
    let view = patina_store::ledger::resource_snapshot(
        &f.pool,
        patina_store::ledger::Reader::Actor(f.scope("tenant")),
        id,
        None,
    )
    .await?
    .ok_or("missing queued execution")?;
    assert!(view.resources.wait_reason.is_none());
    assert!(view.resources.queue_expires_at.is_none());
    let next = super::run_messages::claim(&f).await?;
    assert_eq!(next.run_id, first.run_id);
    assert!(next.fence > first.fence);
    assert_eq!(
        usage().await?,
        (used, true, true),
        "queued state {queued:?}"
    );
    assert_eq!(queued, (used, false, false));
    Ok(())
}

#[tokio::test]
async fn manual_limit_resume_survives_sweep_past_remaining_execution_budget() -> TestResult {
    let f = Fixture::new(1, None).await?;
    let run = super::run_messages::claimed(&f).await?;
    assert_eq!(
        limit_waits::park(
            &f.pool,
            run,
            LimitReason::RateLimit,
            Some(chrono::Utc::now() + chrono::TimeDelta::hours(1))
        )
        .await?,
        mcp_tasks::Parked::Parked
    );
    // Leave one microsecond on the execution clock. No worker can claim this
    // run during the test, so crossing that boundary must only cost wall time.
    query(
        "UPDATE execution_root SET execution_used_us=execution_limit_us-1
           WHERE (application_id,id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(run.run_id.0)
    .execute(&f.pool)
    .await?;
    assert_eq!(patina_store::ledger::sweep(&f.pool, Some(f.id)).await?, 0);
    assert_eq!(
        limit_waits::resume_with_authority(
            &f.pool,
            f.scope("tenant"),
            run.run_id,
            "retry",
            ResumeRunRequest::default(),
            limit_waits::Authority::Operator,
        )
        .await?,
        limit_waits::Resume::Accepted
    );
    assert_eq!(patina_store::ledger::sweep(&f.pool, Some(f.id)).await?, 0);
    Ok(())
}

async fn ledger() -> TestResult<Fixture> {
    let f = Fixture::new(4, None).await?;
    let session = f.session("tenant").await?;
    let mut tx = f.pool.begin().await?;
    query("SELECT set_config('test.ledger_app',$1,true),set_config('test.ledger_session',$2,true)")
        .bind(f.id.0.to_string())
        .bind(session.0.to_string())
        .execute(&mut *tx)
        .await?;
    raw_sql(include_str!("ledger.sql"))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(f)
}

#[tokio::test]
async fn ledger_requires_scoped_immutable_nodes_and_conserved_allocations() -> TestResult {
    let f = ledger().await?;
    let other = Fixture::new(1, None).await?;
    let mut tx = f.pool.begin().await?;
    query("SELECT set_config('test.ledger_app',$1,true),set_config('test.other_app',$2,true)")
        .bind(f.id.0.to_string())
        .bind(other.id.0.to_string())
        .execute(&mut *tx)
        .await?;
    raw_sql(include_str!("ledger_constraints.sql"))
        .execute(&mut *tx)
        .await?;
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn ledger_readiness_requires_maintenance_even_on_draining_workers() -> TestResult {
    let f = Fixture::new(1, None).await?;
    let worker = execution::WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60_000).await?;
    super::run_messages::queue(&f).await?;
    let mut tx = split_fleet::registration(&f.pool, f.id.0).await?;
    query("UPDATE worker_registration SET adapters=adapters #- '{patina,executionLedgerFormats}' WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&mut *tx).await?;
    tx.commit().await?;
    assert!(
        execution::claim_run(&f.pool, &worker, Some(f.id), 120_000, 120_000)
            .await?
            .is_none()
    );
    worker.heartbeat(&f.pool, 60_000).await?;
    let mut tx = split_fleet::registration(&f.pool, f.id.0).await?;
    let ready = "SELECT worker_supports_policy(adapters,'harness-v3'),
        worker_supports_policy(adapters,'root-ledger-v1') FROM worker_registration WHERE instance_id=$1";
    assert_eq!(
        query_as::<_, (bool, bool)>(ready)
            .bind(worker.instance_id)
            .fetch_one(&mut *tx)
            .await?,
        (true, true)
    );
    query("ALTER TABLE worker_registration DISABLE TRIGGER require_authority_worker, DISABLE TRIGGER require_ledger_worker").execute(&mut *tx).await?;
    query("UPDATE worker_registration SET draining=true, adapters=adapters #- '{patina,maintenancePolicyVersions}' WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&mut *tx).await?;
    assert_eq!(
        query_as::<_, (bool, bool)>("SELECT worker_supports_policy(adapters,'harness-v3'),
                execution_policy_fleet_ready('harness-v3') FROM worker_registration WHERE instance_id=$1")
            .bind(worker.instance_id).fetch_one(&mut *tx)
            .await?,
        (false, false)
    );
    tx.rollback().await?;
    worker.expire(&f.pool).await?;
    Ok(())
}

async fn advance(f: &Fixture) -> TestResult {
    assert_eq!(
        advance_due_workflows(
            &f.pool,
            Some(f.id),
            chrono::Utc::now() + chrono::TimeDelta::hours(1),
            10,
            Duration::from_secs(1)
        )
        .await?,
        0
    );
    Ok(())
}

async fn assert_split_waiting(f: &Fixture, parent: patina_contracts::RunId) -> TestResult {
    advance(f).await?;
    let waiting: bool = query_scalar(
        "SELECT c.state='waiting' AND c.sealed_outcome IS NULL AND c.completed_at IS NULL
                AND r.status='waiting_mcp_task'
         FROM workflow_call c JOIN run r ON (r.application_id,r.id,r.wait_generation)=
             (c.application_id,c.parent_run_id,c.wait_generation)
         WHERE (c.application_id,c.parent_run_id)=($1,$2) AND c.split_group_id IS NOT NULL",
    )
    .bind(f.id.0)
    .bind(parent.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(waiting);
    let view = find_run(&f.pool, f.scope("tenant"), parent)
        .await?
        .ok_or("missing parent")?;
    assert_eq!(
        view.coordination_wait.map(|r| r.0),
        Some(patina_contracts::v1::WaitReason::Children)
    );
    let detail = patina_store::admin::runs::find_run_detail(&f.pool, parent)
        .await?
        .ok_or("missing detail")?;
    assert_eq!(
        detail.run.coordination_wait.map(|r| r.0),
        Some(patina_contracts::v1::WaitReason::Children)
    );
    Ok(())
}

#[tokio::test]
async fn workflow_delivery_ignores_split_waits() -> TestResult {
    let f = Fixture::new(4, None).await?;
    // Only legacy delivery uses the missing-workflow fallback.
    f.pin_legacy().await?;
    super::run_messages::queue(&f).await?;
    let parent = query_scalar(
        "WITH parked AS (
             UPDATE run SET status='waiting_mcp_task', wait_generation=uuidv7()
             WHERE application_id=$1 RETURNING application_id,id,wait_generation
         )
         INSERT INTO workflow_call(application_id,parent_run_id,tool_call_id,wait_generation,
             target_digest,request_digest,reserved_attempts,split_group_id,split_tasks,wait_any)
         SELECT application_id,id,uuidv7(),wait_generation,'split','wait',0,uuidv7(),ARRAY[uuidv7()],false
         FROM parked RETURNING parent_run_id",
    )
    .bind(f.id.0)
    .fetch_one(&f.pool)
    .await?;
    assert_split_waiting(&f, patina_contracts::RunId(parent)).await
}

#[tokio::test]
async fn ledger_workflows_and_team_jobs_skip_cancellation_delivery_and_closure() -> TestResult {
    let f = ledger().await?;
    let a = f.id.0;
    advance(&f).await?;
    let untouched: (bool, bool, bool) = query_as(
        "SELECT r.cancel_requested_at IS NULL,w.cancel_requested_at IS NULL,
        EXISTS (SELECT FROM workflow_cancel_intent WHERE application_id=$1 AND workflow_id=w.id)
        FROM run r JOIN workflow w USING(application_id) WHERE r.application_id=$1",
    )
    .bind(a)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(untouched, (true, true, true));

    query("UPDATE run SET status='waiting_mcp_task' WHERE application_id=$1")
        .bind(a)
        .execute(&f.pool)
        .await?;
    for member in [true, false] {
        if !member {
            query("UPDATE workflow_call SET member_tasks=NULL,purged_workflow_id=uuidv7() WHERE application_id=$1")
                .bind(a).execute(&f.pool).await?;
        }
        advance(&f).await?;
        let waiting: bool = query_scalar(
            "SELECT c.state='waiting' AND r.status='waiting_mcp_task' FROM workflow_call c
            JOIN run r ON (r.application_id,r.id)=(c.application_id,c.parent_run_id) WHERE c.application_id=$1")
            .bind(a).fetch_one(&f.pool).await?;
        assert!(waiting);
    }
    cancel(&f).await?;
    advance(&f).await?;
    assert!(
        !query_scalar::<_, bool>("SELECT closed FROM team_job WHERE application_id=$1")
            .bind(a)
            .fetch_one(&f.pool)
            .await?
    );
    Ok(())
}

async fn cancel(f: &Fixture) -> TestResult {
    query("UPDATE run SET status='cancelled',finished_at=clock_timestamp(),updated_at=now()-interval '1 hour' WHERE application_id=$1")
        .bind(f.id.0).execute(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn ledger_reviews_abandoned_and_finished_calls_never_debit_legacy_credit() -> TestResult {
    let f = ledger().await?;
    cancel(&f).await?;
    for finished in [false, true] {
        if finished {
            query("UPDATE operator_model_call SET finished_at=clock_timestamp(),input_tokens=5,output_tokens=2 WHERE application_id=$1")
                .bind(f.id.0).execute(&f.pool).await?;
        }
        retention::delete_expired_runs(&f.pool, Some(f.id), 10).await?;
        let balances: (bool, bool, bool, String, i64, i64) = query_as(
            "SELECT c.abandoned,c.finished_at IS NOT NULL,h.committed IS NULL,r.status,b.held,b.committed
             FROM operator_model_call c JOIN model_call_credit h ON (h.application_id,h.call_id)=(c.application_id,c.id)
             JOIN credit_reservation r ON (r.application_id,r.run_id)=(h.application_id,h.run_id)
             JOIN credit_budget b ON (b.application_id,b.tenant_id,b.period_start)=(h.application_id,h.tenant_id,h.period_start)
             WHERE c.application_id=$1").bind(f.id.0).fetch_one(&f.pool).await?;
        assert_eq!(balances, (false, finished, true, "pending".into(), 200, 0));
    }
    Ok(())
}

#[tokio::test]
async fn ledger_queue_recovery_and_attention_expiry_leave_due_work_untouched() -> TestResult {
    let f = ledger().await?;
    let app = Some(f.id);
    assert_eq!(execution::expire_queued_runs(&f.pool, app, 1).await?, 0);
    query("UPDATE run SET recovery_count=1,execution_deadline_at=now()-interval '1 hour' WHERE application_id=$1")
        .bind(f.id.0).execute(&f.pool).await?;
    execution::recover_expired_runs(&f.pool, app).await?;
    assert_eq!(
        query_scalar::<_, String>("SELECT status::text FROM run WHERE application_id=$1")
            .bind(f.id.0)
            .fetch_one(&f.pool)
            .await?,
        "queued"
    );
    query("UPDATE run SET status='needs_attention',attention='review',attention_at=now()-interval '100 years' WHERE application_id=$1")
        .bind(f.id.0).execute(&f.pool).await?;
    assert_eq!(execution::expire_parked_runs(&f.pool, app, 10).await?, 0);
    Ok(())
}

#[tokio::test]
async fn ledger_parked_runs_keep_their_input_and_tool_waits() -> TestResult {
    let f = ledger().await?;
    let a = f.id.0;
    query("UPDATE run SET status='waiting_mcp_task',execution_deadline_at=now()-interval '1 hour' WHERE application_id=$1")
        .bind(a).execute(&f.pool).await?;
    assert_eq!(mcp_tasks::expire_parked(&f.pool, Some(f.id)).await?, 0);
    query("UPDATE run SET execution_deadline_at=NULL,paused_budget=interval '1 hour' WHERE application_id=$1")
        .bind(a).execute(&f.pool).await?;
    query("INSERT INTO run_input(application_id,run_id,id,tool_call_id,wait_generation,origin_attempt_id,origin_fence,
        source,kind,round,request_key,sealed_request,request_digest,expires_at)
        SELECT application_id,id,uuidv7(),uuidv7(),wait_generation,uuidv7(),1,'agent','text',1,'question','v1.fixture',
        request_digest,now()-interval '1 hour' FROM run WHERE application_id=$1").bind(a).execute(&f.pool).await?;
    run_inputs::expire(&f.pool, Some(f.id)).await?;
    assert_eq!(
        query_scalar::<_, String>("SELECT state FROM run_input WHERE application_id=$1")
            .bind(a)
            .fetch_one(&f.pool)
            .await?,
        "open"
    );
    Ok(())
}

#[tokio::test]
async fn ledger_box_failure_sweep_skips_incompatible_work() -> TestResult {
    let f = ledger().await?;
    query("UPDATE profile_revision SET settings=settings || '{\"sandboxMode\":\"always\"}'::jsonb WHERE profile_id=$1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    let worker = execution::WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60_000).await?;
    worker
        .publish_box_capacity(
            &f.pool,
            execution::WorkerBoxCapacity {
                sample: None,
                max_run_ms: Some(1000),
                named_network: false,
                available: Some(true),
            },
            60_000,
        )
        .await?;
    let failed = execution::fail_unhostable_box_runs(&f.pool, Some(f.id)).await?;
    worker.expire(&f.pool).await?;
    assert_eq!(failed, 0);
    Ok(())
}

#[tokio::test]
async fn ledger_task_poll_and_cancel_cleanup_leave_due_tasks_alone() -> TestResult {
    let f = ledger().await?;
    query("UPDATE run SET status='waiting_mcp_task' WHERE application_id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    query("WITH server AS (INSERT INTO mcp_server(application_id,name,url)
           VALUES ($1,'fixture','https://example.org/') RETURNING id,url)
           INSERT INTO run_mcp_task(application_id,run_id,tool_call_id,server_id,server_url,phase,sealed_task_id,next_poll_at)
           SELECT $1,r.id,uuidv7(),server.id,server.url,'working','v1.fixture',now()
           FROM server, run r WHERE r.application_id=$1")
        .bind(f.id.0).execute(&f.pool).await?;
    for cancel in [false, true] {
        if cancel {
            query("UPDATE run_mcp_task SET phase='cancelling',expires_at=now() WHERE application_id=$1")
                .bind(f.id.0).execute(&f.pool).await?;
        }
        mcp_tasks::claim_due(&f.pool, Some(f.id), "poll", 1, Duration::from_secs(5)).await?;
        let generation: i64 =
            query_scalar("SELECT claim_generation FROM run_mcp_task WHERE application_id=$1")
                .bind(f.id.0)
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(generation, 0);
    }
    Ok(())
}

#[tokio::test]
async fn supported_lease_recovery_uses_pinned_policy_after_override_changes() -> TestResult {
    let f = Fixture::new(1, None).await?;
    let run = run_messages::claimed(&f).await?;
    execution::release_for_recovery(&f.pool, run).await?;
    query("UPDATE application SET execution_policy_version='root-ledger-v1' WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        execution::recover_expired_runs(&f.pool, Some(f.id)).await?,
        1
    );
    Ok(())
}

#[path = "ledger_admission.rs"]
mod admission;

#[path = "../common/nested_fleet.rs"]
pub(crate) mod fleet;

#[path = "ledger_nested_workflow.rs"]
mod nested_workflow;

#[path = "ledger_plans.rs"]
pub(crate) mod plans;

#[path = "ledger_spawn.rs"]
mod spawn;

#[path = "ledger_splits.rs"]
pub(crate) mod splits;

#[path = "ledger_teams.rs"]
mod teams;
