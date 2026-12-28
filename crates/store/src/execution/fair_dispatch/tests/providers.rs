use super::*;
use crate::{
    execution::recover_expired_for_adapter,
    provider::provider_capacity::{CooldownReason, record_run_cooldown},
    run::runs::cancel_run_in_transaction,
};

impl Pool {
    async fn credential(
        &self,
        app: ApplicationId,
        max: Option<i32>,
    ) -> TestResult<(ProfileId, Uuid, Uuid)> {
        let name = format!("fair-{}", Uuid::now_v7());
        let profile = ProfileId(name.clone());
        let key = query_scalar(
            "INSERT INTO provider_key (name, provider, hint, key_id, sealed_secret, updated_at)
             VALUES ($1, 'openai', 'test', 'fixture', 'fixture', now()) RETURNING id",
        )
        .bind(&name)
        .fetch_one(&self.db)
        .await?;
        let scope = query_scalar(
            "WITH lim AS (INSERT INTO provider_limit_scope (max_concurrent) VALUES ($1) RETURNING id)
             INSERT INTO provider_credential_limit (scope_id, provider_key_id)
             SELECT id, $2 FROM lim RETURNING scope_id",
        )
        .bind(max)
        .bind(key)
        .fetch_one(&self.db)
        .await?;
        query("INSERT INTO profile (id, display_name) VALUES ($1, $1)")
            .bind(&name)
            .execute(&self.db)
            .await?;
        query(
            "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter, credential_ref,
                                           capabilities, settings, deadline_ms, max_output_tokens)
             VALUES ($1, 1, 'agent', $2, 'apikey:' || $1, '{}', '{\"model\":\"fixture\"}', 60000, 128)",
        )
        .bind(&name)
        .bind(&self.adapter)
        .execute(&self.db)
        .await?;
        query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
            .bind(app.0)
            .bind(&name)
            .execute(&self.db)
            .await?;
        Ok((profile, key, scope))
    }

    async fn permits(&self, run: RunId) -> TestResult<i64> {
        Ok(
            query_scalar("SELECT count(*) FROM provider_run_permit WHERE run_id = $1")
                .bind(run.0)
                .fetch_one(&self.db)
                .await?,
        )
    }
}

#[tokio::test]
async fn provider_credit_survives_cancellation_and_stale_fences() -> TestResult {
    use crate::{
        provider::provider_capacity::{CreditSignal, observe_credit},
        waits::{limit_waits, mcp_tasks::Parked},
    };
    use patina_contracts::v1::LimitReason;
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let (profile, _, _) = pool.credential(app, None).await?;
    let worker = pool.worker(3).await?;
    let queued = pool
        .enqueue_for(app, "tenant", "actor", 3, &profile)
        .await?;
    let first = pool
        .claim(&worker)
        .await?
        .ok_or("missing first claim")?
        .fence;
    let second = pool
        .claim(&worker)
        .await?
        .ok_or("missing sibling claim")?
        .fence;
    observe_credit(&pool.db, first, CreditSignal::StructuredRefusal).await?;
    assert_eq!(
        limit_waits::park(&pool.db, first, LimitReason::ProviderCredit, None).await?,
        Parked::Parked
    );
    let mut tx = pool.db.begin().await?;
    cancel_run_in_transaction(&mut tx, app, first.run_id).await?;
    tx.commit().await?;
    observe_credit(&pool.db, first, CreditSignal::SuccessfulCall).await?;
    assert!(pool.claim(&worker).await?.is_none());
    observe_credit(&pool.db, second, CreditSignal::SuccessfulCall).await?;
    assert_eq!(pool.claim_id(&worker).await?, queued[2]);
    Ok(())
}

#[tokio::test]
async fn saturated_credential_does_not_take_a_fair_turn() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let (limited, key, _) = pool.credential(app, Some(1)).await?;
    let (other, _, _) = pool.credential(app, None).await?;
    let worker = pool.worker(3).await?;
    let running = pool
        .enqueue_for(app, "tenant", "actor", 1, &limited)
        .await?[0];
    let claim = pool.claim(&worker).await?.ok_or("claim expected")?;
    assert_eq!(claim.fence.run_id, running);
    assert_eq!(pool.permits(running).await?, 1);
    let bound: Uuid =
        query_scalar("SELECT provider_key_id FROM attempt WHERE run_id = $1 AND fence = $2")
            .bind(running.0)
            .bind(claim.fence.fence)
            .fetch_one(&pool.db)
            .await?;
    assert_eq!(bound, key);
    let waiting = pool
        .enqueue_for(app, "tenant", "actor", 1, &limited)
        .await?[0];
    pool.enqueue_for(app, "tenant", "actor", 256, &limited)
        .await?;
    let independent = pool.enqueue_for(app, "tenant", "actor", 1, &other).await?[0];
    assert_eq!(pool.claim_id(&worker).await?, independent);
    assert!(pool.claim(&worker).await?.is_none());

    finish_run(
        &pool.db,
        claim.fence,
        Finished::Succeeded(patina_contracts::v1::RunResult::Text {
            text: "done".into(),
            citations: Vec::new(),
        }),
    )
    .await?;
    assert_eq!(pool.permits(running).await?, 0);
    assert_eq!(pool.claim_id(&worker).await?, waiting);
    Ok(())
}

#[tokio::test]
async fn shared_scope_caps_different_credentials_across_applications() -> TestResult {
    let pool = Pool::new().await?;
    let first = pool.application(1).await?;
    let second = pool.application(1).await?;
    let (profile_a, _, a) = pool.credential(first, None).await?;
    let (profile_b, _, b) = pool.credential(second, None).await?;
    query(
        "WITH shared AS (INSERT INTO provider_limit_scope (max_concurrent) VALUES (1) RETURNING id)
         UPDATE provider_credential_limit SET shared_scope_id = shared.id FROM shared
         WHERE scope_id IN ($1, $2)",
    )
    .bind(a)
    .bind(b)
    .execute(&pool.db)
    .await?;
    let first_id = pool
        .enqueue_for(first, "tenant", "actor", 1, &profile_a)
        .await?[0];
    let worker = pool.worker(2).await?;
    let claim = pool.claim(&worker).await?.ok_or("claim expected")?;
    assert_eq!(claim.fence.run_id, first_id);
    assert_eq!(pool.permits(first_id).await?, 2);
    let second_id = pool
        .enqueue_for(second, "tenant", "actor", 1, &profile_b)
        .await?[0];
    assert!(pool.claim(&worker).await?.is_none());
    finish_run(&pool.db, claim.fence, Finished::Cancelled).await?;
    assert_eq!(pool.claim_id(&worker).await?, second_id);
    Ok(())
}

#[tokio::test]
async fn permit_admission_is_exclusive_across_workers_until_cancel_or_expiry() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let (profile, _, _) = pool.credential(app, Some(1)).await?;
    let queued = pool
        .enqueue_for(app, "tenant", "actor", 3, &profile)
        .await?;
    let first = pool.worker(3).await?;
    let second = pool.worker(3).await?;
    let (a, b) = tokio::try_join!(pool.claim(&first), pool.claim(&second))?;
    assert_ne!(a.is_some(), b.is_some());
    let run = a.or(b).ok_or("claim expected")?.fence;
    assert_eq!(run.run_id, queued[0]);
    let mut tx = pool.db.begin().await?;
    cancel_run_in_transaction(&mut tx, app, run.run_id).await?;
    tx.commit().await?;
    assert!(pool.claim(&second).await?.is_none());
    finish_run(&pool.db, run, Finished::Cancelled).await?;
    assert_eq!(pool.permits(run.run_id).await?, 0);

    let expiring = pool.claim(&first).await?.ok_or("claim expected")?.fence;
    assert_eq!(expiring.run_id, queued[1]);
    query("UPDATE run SET lease_expires_at = now() - interval '1 second' WHERE application_id = $1 AND id = $2")
        .bind(app.0).bind(expiring.run_id.0).execute(&pool.db).await?;
    assert_eq!(pool.permits(expiring.run_id).await?, 1);
    assert_eq!(pool.claim_id(&second).await?, queued[2]);
    assert_eq!(
        recover_expired_for_adapter(&pool.db, Some(app), &pool.adapter).await?,
        1
    );
    assert_eq!(pool.permits(expiring.run_id).await?, 0);
    Ok(())
}

#[tokio::test]
async fn cooldown_is_monotonic_and_blocks_until_it_passes() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let (profile, _, scope) = pool.credential(app, None).await?;
    let runs = pool
        .enqueue_for(app, "tenant", "actor", 2, &profile)
        .await?;
    let worker = pool.worker(2).await?;
    let run = pool.claim(&worker).await?.ok_or("claim expected")?.fence;
    let time = Utc::now() + TimeDelta::seconds(30);
    let recorded = record_run_cooldown(&pool.db, run, time, CooldownReason::RateLimited)
        .await?
        .ok_or("cooldown expected")?;
    assert_eq!(
        record_run_cooldown(
            &pool.db,
            run,
            time - TimeDelta::seconds(5),
            CooldownReason::RateLimited
        )
        .await?,
        Some(recorded)
    );
    assert!(pool.claim(&worker).await?.is_none());
    query("UPDATE provider_limit_scope SET cooldown_until = now() - interval '1 second' WHERE id = $1")
        .bind(scope).execute(&pool.db).await?;
    assert_eq!(pool.claim_id(&worker).await?, runs[1]);
    Ok(())
}

#[tokio::test]
async fn worker_claims_only_keys_sealed_to_its_private_key() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let (profile, _, _) = pool.credential(app, None).await?;
    let queued = pool
        .enqueue_for(app, "tenant", "actor", 1, &profile)
        .await?[0];
    let rotated = WorkerRegistration {
        provider_key_id: Some("fixture-next".to_owned()),
        ..pool.worker(1).await?
    };
    rotated
        .heartbeat_for_adapter(&pool.db, LEASE_MS, &pool.adapter)
        .await?;
    assert!(pool.claim(&rotated).await?.is_none());
    let current = pool.worker(1).await?;
    assert_eq!(pool.claim_id(&current).await?, queued);
    Ok(())
}
