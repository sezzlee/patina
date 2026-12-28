mod admission;
pub(crate) mod nested_workflow;
pub(crate) mod plans;
mod spawn;
pub(crate) mod splits;
mod teams;

use super::*;
use patina_contracts::v1::{LimitReason, ResumeRunRequest};
use patina_store::{
    execution::{self, RunFence, recover_expired_runs},
    ledger::{Outcome, Transition, transition},
    limit_waits, mcp_tasks,
};
use sqlx::query_as;
use uuid::Uuid;

pub(crate) async fn price_fixture(pool: &sqlx::PgPool) -> crate::common::TestResult {
    query("INSERT INTO operator_model_price(provider,model,effective_from,uncached_input,cache_read,cache_write,output)
        VALUES ('openai','fixture','2000-01-01',1000000,1000000,1000000,1000000)
        ON CONFLICT (provider,model,effective_from) DO NOTHING").execute(pool).await?;
    Ok(())
}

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
    let mut tx = f.pool.begin().await?;
    query("UPDATE worker_registration SET adapters=adapters #- '{patina,executionLedgerFormats}' WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&mut *tx).await?;
    tx.commit().await?;
    assert!(
        patina_store::test_support::claim_run(&f.pool, &worker, Some(f.id), 120_000, 120_000)
            .await?
            .is_none()
    );
    worker.heartbeat(&f.pool, 60_000).await?;
    let mut tx = f.pool.begin().await?;
    let ready = "SELECT worker_supports_coordination(adapters),
        execution_policy_fleet_ready('root-ledger-v2') FROM worker_registration WHERE instance_id=$1";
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
        query_as::<_, (bool, bool)>("SELECT worker_supports_coordination(adapters),
                execution_policy_fleet_ready('root-ledger-v2') FROM worker_registration WHERE instance_id=$1")
            .bind(worker.instance_id).fetch_one(&mut *tx)
            .await?,
        (false, false)
    );
    tx.rollback().await?;
    Ok(())
}

async fn advance(f: &Fixture) -> TestResult {
    assert_eq!(
        patina_store::workflows::advance_due_workflows(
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
async fn supported_lease_recovery_uses_the_pinned_execution_root() -> TestResult {
    let f = Fixture::new(1, None).await?;
    let run = run_messages::claimed(&f).await?;
    execution::release_for_recovery(&f.pool, run).await?;
    query("UPDATE application SET root_max_parallel=1 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        execution::recover_expired_runs(&f.pool, Some(f.id)).await?,
        1
    );
    Ok(())
}

#[tokio::test]
async fn ledger_requires_scoped_immutable_nodes_and_conserved_allocations() -> TestResult {
    let f = Fixture::new(4, None).await?;
    query("UPDATE application SET root_max_model_attempts=100 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    super::run_messages::queue(&f).await?;
    let other = Fixture::new(1, None).await?;
    let mut tx = f.pool.begin().await?;
    query("SELECT set_config('test.ledger_app',$1,true),set_config('test.other_app',$2,true)")
        .bind(f.id.0.to_string())
        .bind(other.id.0.to_string())
        .execute(&mut *tx)
        .await?;
    sqlx::raw_sql(include_str!("ledger_constraints.sql"))
        .execute(&mut *tx)
        .await?;
    tx.rollback().await?;
    Ok(())
}

async fn running() -> TestResult<(Fixture, RunFence)> {
    let f = Fixture::new(4, None).await?;
    query("UPDATE application SET root_max_model_attempts=10,root_max_model_turns=2 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    query("UPDATE profile_revision SET settings=settings||'{\"askUser\":true}' WHERE profile_id=$1 AND revision=1").bind(&f.profile.0).execute(&f.pool).await?;
    let run = crate::run_messages::claimed(&f).await?;
    Ok((f, run))
}

async fn change_slot(f: &Fixture, run: RunFence, event: Transition) -> TestResult {
    let mut tx = f.pool.begin().await?;
    assert_eq!(
        transition(
            &mut tx,
            f.scope("tenant"),
            run.run_id.0,
            run.run_id.0,
            event
        )
        .await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    Ok(())
}

async fn finish_slot(f: &Fixture, run: RunFence) -> TestResult {
    change_slot(
        f,
        run,
        Transition::Complete {
            fence: i64::from(run.fence),
        },
    )
    .await
}

#[tokio::test]
async fn unreadable_root_does_not_keep_later_roots_open() -> TestResult {
    let (f, first) = running().await?;
    let session = f.session("tenant").await?;
    let input = serde_json::json!({"kind":"text", "text":"process"});
    let admission = f.admission(session, "later", &[9; 32], &input);
    patina_store::runs::accept_run(&f.pool, &admission).await?;
    let later = crate::run_messages::claim(&f).await?;
    assert!(first.run_id.0 < later.run_id.0);
    for run in [first, later] {
        finish_slot(&f, run).await?;
    }
    query("INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,mode,ceiling,granted,free)
           VALUES ($1,$2,$2,'credit','finite',5,5,5)")
        .bind(f.id.0).bind(first.run_id.0).execute(&f.pool).await?;
    let states = || {
        query_scalar::<_, String>(
            "SELECT state FROM execution_root WHERE application_id=$1 ORDER BY id",
        )
        .bind(f.id.0)
        .fetch_all(&f.pool)
    };

    recover_expired_runs(&f.pool, Some(f.id)).await?;
    assert_eq!(states().await?, ["open", "closed"]);

    sqlx::raw_sql(include_str!(
        "../../migrations/0192_drop_open_credit_allocations.sql"
    ))
    .execute(&f.pool)
    .await?;
    recover_expired_runs(&f.pool, Some(f.id)).await?;
    assert_eq!(states().await?, ["closed", "closed"]);
    Ok(())
}
