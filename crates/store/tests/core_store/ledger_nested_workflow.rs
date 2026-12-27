use super::{spawn::claim_parent, splits};
use crate::{
    common::{Fixture, TestResult},
    run_messages,
};
use patina_contracts::RunId;
use patina_store::{
    admin::readiness::nested_workflow_fleet_ready,
    execution::WorkerRegistration,
    ledger::{self, Outcome, mark_nested_workflow_root},
    runs::{AcceptRunOutcome, accept_run_in_transaction, request_run_cancel},
    sessions::{AdmissionLock, lock_application_for_admission},
};
use serde_json::json;
use sqlx::{PgPool, Postgres, Transaction, query, query_scalar};
use uuid::Uuid;

use super::fleet as nested_fleet;

type Tx = Transaction<'static, Postgres>;

pub(crate) fn worker() -> WorkerRegistration {
    WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    }
}

async fn downgrade(pool: &PgPool, worker: &WorkerRegistration) -> TestResult {
    query(
        "UPDATE worker_registration SET adapters=adapters #- '{patina,nestedWorkflowVersion}'
           WHERE instance_id=$1 RETURNING instance_id",
    )
    .bind(worker.instance_id)
    .fetch_one(pool)
    .await?;
    Ok(())
}

async fn admission(
    f: &Fixture,
    capable: &WorkerRegistration,
    old: &WorkerRegistration,
) -> TestResult<(Tx, RunId)> {
    capable.heartbeat(&f.pool, 120_000).await?;
    let session = f.session("tenant").await?;
    let input = json!({"kind":"text","text":"work"});
    let request = f.admission(session, "run", &[8; 32], &input);
    let mut tx = f.pool.begin().await?;
    lock_application_for_admission(&mut tx, f.id, AdmissionLock::Exclusive).await?;
    let AcceptRunOutcome::Accepted(accepted) = accept_run_in_transaction(&mut tx, &request).await?
    else {
        return Err("expected coordinated root".into());
    };
    // Other tests leave incompatible registrations. A view keeps concurrent
    // commits visible to the admission trigger without changing those workers.
    query("SELECT set_config('test.fleet',$1::uuid[]::text,true)")
        .bind([capable.instance_id, old.instance_id])
        .execute(&mut *tx)
        .await?;
    query(
        "CREATE TEMP VIEW worker_registration AS SELECT * FROM public.worker_registration
         WHERE instance_id=ANY(current_setting('test.fleet')::uuid[])",
    )
    .execute(&mut *tx)
    .await?;
    Ok((tx, accepted.run.id))
}

#[tokio::test]
async fn nested_workflow_fleet_includes_draining_workers() -> TestResult {
    let f = Fixture::new(1, None).await?;
    let (capable, old) = (worker(), worker());
    let (mut tx, root) = admission(&f, &capable, &old).await?;
    let scope = f.scope("tenant");
    old.heartbeat(&f.pool, 120_000).await?;
    downgrade(&f.pool, &old).await?;
    old.drain(&f.pool).await?;
    assert!(!nested_workflow_fleet_ready(&mut tx).await?);
    assert_eq!(
        mark_nested_workflow_root(&mut tx, scope, root.0).await?,
        Outcome::Unavailable
    );
    old.expire(&f.pool).await?;
    assert!(nested_workflow_fleet_ready(&mut tx).await?);
    capable.drain(&f.pool).await?;
    assert_eq!(
        mark_nested_workflow_root(&mut tx, scope, root.0).await?,
        Outcome::Unavailable
    );
    tx.rollback().await?;
    Ok(())
}

pub(super) async fn commit_when_blocking(mut tx: Tx) -> TestResult {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted AND locktype='advisory'
             AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))",
        )
        .fetch_one(&mut *tx)
        .await?
        {
            tokio::task::yield_now().await;
        }
        Ok::<_, sqlx::Error>(())
    })
    .await??;
    tx.commit().await?;
    Ok(())
}

fn assert_refused(error: &sqlx::Error) -> TestResult {
    let db = error
        .as_database_error()
        .ok_or("expected registration refusal")?;
    assert_eq!(db.code().as_deref(), Some("23514"));
    assert_eq!(db.constraint(), Some("require_nested_workflow_worker"));
    Ok(())
}

#[tokio::test]
async fn nested_workflow_registration_races_root_admission() -> TestResult {
    let f = Fixture::new(1, None).await?;
    let (capable, old) = (worker(), worker());
    let (mut tx, root) = admission(&f, &capable, &old).await?;
    let scope = f.scope("tenant");
    let mut registration = f.pool.begin().await?;
    query("UPDATE worker_registration SET adapters=adapters #- '{patina,nestedWorkflowVersion}' WHERE instance_id=$1")
        .bind(capable.instance_id).execute(&mut *registration).await?;
    assert!(nested_workflow_fleet_ready(&mut tx).await?);
    let (committed, result) = tokio::join!(
        commit_when_blocking(registration),
        mark_nested_workflow_root(&mut tx, scope, root.0)
    );
    committed?;
    assert_eq!(result?, Outcome::Unavailable);

    capable.heartbeat(&f.pool, 120_000).await?;
    old.heartbeat(&f.pool, 120_000).await?;
    old.expire(&f.pool).await?;
    downgrade(&f.pool, &old).await?;
    assert_eq!(
        mark_nested_workflow_root(&mut tx, scope, root.0).await?,
        Outcome::Applied(())
    );
    query("DROP VIEW pg_temp.worker_registration")
        .execute(&mut *tx)
        .await?;
    nested_fleet::run(f.pool.clone(), f.id.0, root.0, async move {
        let scope = f.scope("tenant");
        let (committed, result) =
            tokio::join!(commit_when_blocking(tx),
                query("UPDATE worker_registration SET expires_at=now()+interval '2 minutes' WHERE instance_id=$1")
                    .bind(old.instance_id).execute(&f.pool));
        committed?;
        request_run_cancel(&f.pool, scope, root).await?;
        ledger::drain(&f.pool, scope, root.0).await?;
        let Err(error) = result else {
            return Err("expected incompatible registration to fail".into());
        };
        assert_refused(&error)
    })
    .await
}

#[tokio::test]
async fn ordinary_roots_do_not_require_nested_workflow_support() -> TestResult {
    let f = Fixture::new(4, None).await?;
    let old = worker();
    old.heartbeat(&f.pool, 120_000).await?;
    assert!(
        query_scalar::<_, bool>(
            "SELECT worker_supports_nested_workflow(adapters) FROM worker_registration WHERE instance_id=$1",
        )
        .bind(old.instance_id)
        .fetch_one(&f.pool)
        .await?
    );
    let (target, digest) = splits::agent(&f, "peer", 1).await?;
    splits::allow(&f, &[digest]).await?;
    run_messages::queue(&f).await?;
    let parent = claim_parent(&f).await?;
    downgrade(&f.pool, &old).await?;
    splits::start(&f, parent, &[splits::task("peer", &target, "work")]).await?;
    downgrade(&f.pool, &old).await?;
    old.expire(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn closed_nested_root_releases_fleet_gate() -> TestResult {
    let f = Fixture::new(1, None).await?;
    let (capable, old) = (worker(), worker());
    old.heartbeat(&f.pool, 120_000).await?;
    old.expire(&f.pool).await?;
    downgrade(&f.pool, &old).await?;
    let (mut tx, root) = admission(&f, &capable, &old).await?;
    let scope = f.scope("tenant");
    assert_eq!(
        mark_nested_workflow_root(&mut tx, scope, root.0).await?,
        Outcome::Applied(())
    );
    query("DROP VIEW pg_temp.worker_registration")
        .execute(&mut *tx)
        .await?;
    nested_fleet::run(f.pool.clone(), f.id.0, root.0, async move {
        let scope = f.scope("tenant");
        tx.commit().await?;
        request_run_cancel(&f.pool, scope, root).await?;
        let renew = || {
            query("UPDATE worker_registration SET expires_at=now()+interval '2 minutes' WHERE instance_id=$1")
            .bind(old.instance_id).execute(&f.pool)
        };
        let refused = renew().await;
        ledger::drain(&f.pool, scope, root.0).await?;
        assert_refused(&refused.unwrap_err())?;
        assert!(query_scalar::<_, bool>(
            "SELECT state='closed' AND requires_nested_workflow FROM execution_root WHERE (application_id,id)=($1,$2)",
        ).bind(f.id.0).bind(root.0).fetch_one(&f.pool).await?);
        assert_eq!(renew().await?.rows_affected(), 1);
        old.expire(&f.pool).await?;
        Ok(())
    })
    .await
}

pub(crate) const WORKFLOW_CATALOG: &str = "UPDATE worker_registration
    SET adapters=jsonb_set(adapters,'{patina}',adapters->'patina' ||
        '{\"executionWorkflowUserCatalogVersion\":1,\"maintenanceWorkflowUserCatalogVersion\":1}'::jsonb)
    WHERE instance_id=$1";

#[tokio::test]
async fn workflow_user_catalog_serializes_first_chat_call_and_worker_registration() -> TestResult {
    use ledger::mark_workflow_user_catalog_root as mark;
    let f = Fixture::new(1, None).await?;
    // Earlier tests leave marked roots in the shared database, which would refuse the old worker.
    query(
        "UPDATE execution_root SET state='closed',closed_at=clock_timestamp(),running_since=NULL,human_since=NULL
         WHERE requires_workflow_user_catalog AND state<>'closed'",
    )
    .execute(&f.pool)
    .await?;
    let (capable, old) = (worker(), worker());
    let (mut tx, root) = admission(&f, &capable, &old).await?;
    let scope = f.scope("tenant");
    assert!(
        query_scalar::<_, bool>("SELECT workflow_user_catalog_fleet_ready()")
            .fetch_one(&mut *tx)
            .await?
    );
    query(WORKFLOW_CATALOG)
        .bind(capable.instance_id)
        .execute(&f.pool)
        .await?;
    old.heartbeat(&f.pool, 120_000).await?;
    old.drain(&f.pool).await?;
    for missing in [
        "executionWorkflowUserCatalogVersion",
        "maintenanceWorkflowUserCatalogVersion",
    ] {
        query(WORKFLOW_CATALOG)
            .bind(old.instance_id)
            .execute(&f.pool)
            .await?;
        query("UPDATE worker_registration SET adapters=adapters #- ARRAY['patina',$2::text] WHERE instance_id=$1")
            .bind(old.instance_id).bind(missing).execute(&f.pool).await?;
        assert_eq!(mark(&mut tx, scope, root.0).await?, Outcome::Unavailable);
    }
    old.expire(&f.pool).await?;
    let mut registration = f.pool.begin().await?;
    query(
        "UPDATE worker_registration SET expires_at=now()+interval '2 minutes' WHERE instance_id=$1",
    )
    .bind(old.instance_id)
    .execute(&mut *registration)
    .await?;
    assert!(
        query_scalar::<_, bool>("SELECT workflow_user_catalog_fleet_ready()")
            .fetch_one(&mut *tx)
            .await?
    );
    let (committed, outcome) = tokio::join!(
        commit_when_blocking(registration),
        mark(&mut tx, scope, root.0)
    );
    committed?;
    assert_eq!(outcome?, Outcome::Unavailable);
    old.expire(&f.pool).await?;
    assert_eq!(
        mark(&mut tx, f.scope("other"), root.0).await?,
        Outcome::NotFound
    );
    assert_eq!(mark(&mut tx, scope, root.0).await?, Outcome::Applied(()));
    query("DROP VIEW pg_temp.worker_registration")
        .execute(&mut *tx)
        .await?;
    nested_fleet::run(f.pool.clone(), f.id.0, root.0, async move {
        let renew=query("UPDATE worker_registration SET expires_at=now()+interval '2 minutes' WHERE instance_id=$1").bind(old.instance_id).execute(&f.pool);
        let (committed,result) = tokio::join!(commit_when_blocking(tx),renew);
        committed?;
        let error = result.unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.constraint()),
            Some("require_workflow_user_catalog_worker")
        );
        let scope = f.scope("tenant");
        request_run_cancel(&f.pool, scope, root).await?;
        ledger::drain(&f.pool, scope, root.0).await?;
        old.heartbeat(&f.pool, 120_000).await?;
        Ok(())
    })
    .await
}
