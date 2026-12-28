use super::*;

fn worker() -> execution::WorkerRegistration {
    execution::WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 4,
        provider_key_id: None,
        subscriptions_resolved: false,
    }
}

#[tokio::test]
async fn incompatible_worker_cannot_register_while_a_split_root_is_live() -> TestResult {
    let (f, parent, _) = waiting_parent().await?;
    let old = worker();
    let register = async |renew: bool| {
        let mut tx = f.pool.begin().await?;
        let inserted = query(
            "INSERT INTO worker_registration(instance_id,worker_id,adapters,registered_at,expires_at)
             SELECT $1,$1::uuid::text,adapters #- '{patina,splitVersion}',now()-interval '2 minutes',
                    CASE WHEN $3 THEN now()-interval '1 minute' ELSE now()+interval '2 minutes' END
             FROM worker_registration WHERE instance_id=$2",
        )
        .bind(old.instance_id)
        .bind(Uuid::nil())
        .bind(renew)
        .execute(&mut *tx)
        .await;
        let result = if renew {
            assert_eq!(inserted.unwrap().rows_affected(), 1);
            query("UPDATE worker_registration SET expires_at=now()+interval '2 minutes' WHERE instance_id=$1")
                .bind(old.instance_id).execute(&mut *tx).await
        } else {
            inserted
        };
        tx.rollback().await?;
        result
    };
    let child = claim_parent(&f).await?;
    succeed(&f, child, "done").await?;
    // A sealed answer still needs the driver even after the last child succeeds.
    for renew in [false, true] {
        let err = register(renew).await.unwrap_err();
        let db = err
            .as_database_error()
            .ok_or("expected registration refusal")?;
        assert_eq!(db.code().as_deref(), Some("23514"));
        assert_eq!(db.constraint(), Some("require_split_worker"));
    }
    advance(&f).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Succeeded);
    ledger::drain(&f.pool, f.scope("tenant"), parent.run_id.0).await?;
    assert!(
        query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM execution_root e JOIN execution_split g
             ON (g.application_id,g.root_id)=(e.application_id,e.id)
         WHERE (e.application_id,e.id)=($1,$2) AND e.state='closed')",
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .fetch_one(&f.pool)
        .await?
    );
    for renew in [false, true] {
        assert_eq!(register(renew).await?.rows_affected(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn capable_worker_heartbeats_do_not_wait_for_split_admission() -> TestResult {
    let (f, parent, _) = root().await?;
    let worker = worker();
    worker.heartbeat(&f.pool, 120_000).await?;
    let mut tx = f.pool.begin().await?;
    query(
        "INSERT INTO execution_split(application_id,root_id,parent_run_id,group_key,request_digest)
         VALUES ($1,$2,$2,'pending',sha256('pending'::bytea))",
    )
    .bind(f.id.0)
    .bind(parent.run_id.0)
    .execute(&mut *tx)
    .await?;
    assert!(
        query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM pg_locks WHERE pid=pg_backend_pid()
         AND locktype='advisory' AND mode='ShareLock' AND granted)",
        )
        .fetch_one(&mut *tx)
        .await?
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        worker.heartbeat(&f.pool, 120_000),
    )
    .await??;
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn split_readiness_change_preserves_existing_roots_and_policy_digests() -> TestResult {
    let (f, parent, targets) = root().await?;
    let pinned = || {
        query_as::<_, (Uuid, String, Vec<u8>, Vec<u8>)>(
            "SELECT e.id,e.policy_version,e.policy_digest,n.authority_digest FROM execution_root e
             JOIN execution_node n ON (n.application_id,n.root_id)=(e.application_id,e.id)
             WHERE (e.application_id,n.run_id)=($1,$2) AND n.delegation_id IS NULL",
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .fetch_one(&f.pool)
    };
    let original = pinned().await?;
    let tasks = pair(&targets);
    let old = worker();
    old.heartbeat(&f.pool, 120_000).await?;
    old.drain(&f.pool).await?;
    let mut tx = f.pool.begin().await?;
    query("UPDATE worker_registration SET adapters=adapters #- '{patina,splitVersion}' WHERE instance_id=$1")
        .bind(old.instance_id).execute(&mut *tx).await?;
    tx.commit().await?;
    assert_eq!(
        split(&f.pool, parent, "research", &tasks).await?,
        Outcome::Unavailable
    );
    assert_eq!(pinned().await?, original);
    old.heartbeat(&f.pool, 120_000).await?;
    old.expire(&f.pool).await?;
    start(&f, parent, &tasks).await?;
    assert_eq!(pinned().await?, original);
    Ok(())
}
