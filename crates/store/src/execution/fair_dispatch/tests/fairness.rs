use super::*;
use crate::execution::WorkerAdmission;

impl Pool {
    async fn advertise(&self, worker: &WorkerRegistration, slots: i32, age_ms: i64) -> TestResult {
        worker
            .publish(
                &self.db,
                LEASE_MS,
                &self.adapter,
                Some(WorkerAdmission {
                    slots,
                    sampled_at: Utc::now() - TimeDelta::milliseconds(age_ms),
                    max_age_ms: 30_000,
                }),
            )
            .await?;
        Ok(())
    }
}

#[tokio::test]
async fn application_fairness_precedes_candidate_limit() -> TestResult {
    assert_fairness_beyond_first_page(true).await
}

#[tokio::test]
async fn tenant_fairness_precedes_candidate_limit() -> TestResult {
    assert_fairness_beyond_first_page(false).await
}

async fn assert_fairness_beyond_first_page(by_application: bool) -> TestResult {
    let pool = Pool::new().await?;
    let page = usize::try_from(super::super::MAX_CANDIDATES)?;
    let apps = if by_application {
        query_scalar::<_, Uuid>(
            "WITH apps AS (
                 INSERT INTO application (name, weight, max_active_runs, execution_policy_version)
                 SELECT $1 || '-' || n, 1, 512, 'root-ledger-v2' FROM generate_series(1, $2) n
                 RETURNING id
             )
             INSERT INTO application_profile (application_id, profile_id)
             SELECT id, $1 FROM apps RETURNING application_id",
        )
        .bind(&pool.profile.0)
        .bind(i32::try_from(page + 1)?)
        .fetch_all(&pool.db)
        .await?
    } else {
        vec![pool.application(1).await?.0; page + 1]
    };
    let worker = pool.worker(i32::try_from(page + 1)?).await?;
    let tenants: Vec<_> = (0..page).map(|n| format!("tenant-{n}")).collect();
    let served: Vec<_> = apps[..page]
        .iter()
        .zip(&tenants)
        .map(|(&id, tenant)| ActorScope {
            application_id: ApplicationId(id),
            tenant_id: tenant,
            actor_id: "actor",
        })
        .collect();
    for batch in served.chunks(16) {
        let active = pool
            .enqueue_batch(batch.iter().copied(), &pool.profile, None, 1)
            .await?;
        for id in active {
            assert_eq!(pool.claim_id(&worker).await?, id);
        }
    }
    pool.enqueue_batch(served.into_iter(), &pool.profile, None, 1)
        .await?;
    let unserved = pool
        .enqueue(ApplicationId(apps[page]), "unserved", "actor", 1)
        .await?[0];
    assert_eq!(pool.claim_id(&worker).await?, unserved);
    Ok(())
}

#[tokio::test]
async fn pressured_worker_does_not_reduce_its_neighbor_free_capacity() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let queued = pool.enqueue(app, "tenant", "actor", 4).await?;
    let pressured = pool.worker(2).await?;
    let neighbor = pool.worker(2).await?;
    assert_eq!(pool.claim_id(&pressured).await?, queued[0]);
    pool.advertise(&pressured, 0, 0).await?;
    let advertised: (Option<i32>, Option<chrono::DateTime<Utc>>) =
        sqlx::query_as("SELECT admission_slots, admission_sampled_at FROM worker_registration WHERE instance_id = $1")
            .bind(pressured.instance_id).fetch_one(&pool.db).await?;
    assert_eq!(advertised.0, Some(0));
    assert!(advertised.1.is_some());
    assert!(pool.claim(&pressured).await?.is_none());
    assert_eq!(pool.claim_id(&neighbor).await?, queued[1]);
    assert_eq!(pool.claim_id(&neighbor).await?, queued[2]);
    pool.advertise(&pressured, 2, 60_000).await?;
    assert!(pool.claim(&pressured).await?.is_none());
    pool.advertise(&pressured, 2, 0).await?;
    assert_eq!(pool.claim_id(&pressured).await?, queued[3]);
    Ok(())
}

#[tokio::test]
async fn small_application_runs_before_second_backlog_run() -> TestResult {
    let pool = Pool::new().await?;
    let busy = pool.application(1).await?;
    let quiet = pool.application(1).await?;
    let backlog = pool.enqueue(busy, "tenant", "actor", 100).await?;
    let single = pool.enqueue(quiet, "tenant", "actor", 1).await?[0];
    let worker = pool.worker(2).await?;
    assert_eq!(pool.claim_id(&worker).await?, backlog[0]);
    assert_eq!(pool.claim_id(&worker).await?, single);
    Ok(())
}

#[tokio::test]
async fn small_tenant_runs_before_second_backlog_run() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let backlog = pool.enqueue(app, "busy", "actor", 10).await?;
    let single = pool.enqueue(app, "quiet", "actor", 1).await?[0];
    let worker = pool.worker(2).await?;
    assert_eq!(pool.claim_id(&worker).await?, backlog[0]);
    assert_eq!(pool.claim_id(&worker).await?, single);
    Ok(())
}

#[tokio::test]
async fn small_actor_runs_before_second_backlog_run() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let backlog = pool.enqueue(app, "tenant", "busy", 10).await?;
    let single = pool.enqueue(app, "tenant", "quiet", 1).await?[0];
    let worker = pool.worker(2).await?;
    assert_eq!(pool.claim_id(&worker).await?, backlog[0]);
    assert_eq!(pool.claim_id(&worker).await?, single);
    Ok(())
}

#[tokio::test]
async fn double_application_weight_gets_twice_the_slots() -> TestResult {
    let pool = Pool::new().await?;
    let heavy = pool.application(2).await?;
    let light = pool.application(1).await?;
    pool.enqueue(heavy, "tenant", "actor", 9).await?;
    pool.enqueue(light, "tenant", "actor", 9).await?;
    let worker = pool.worker(9).await?;
    let mut heavy_claims = 0;
    let mut light_claims = 0;
    for _ in 0..9 {
        let app = pool
            .claim(&worker)
            .await?
            .ok_or("expected a claim")?
            .fence
            .application_id;
        heavy_claims += usize::from(app == heavy);
        light_claims += usize::from(app == light);
    }
    assert_eq!((heavy_claims, light_claims), (6, 3));
    Ok(())
}

#[tokio::test]
async fn tenant_weight_divides_only_its_applications_share() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let other = pool.application(1).await?;
    let paid = ActorScope {
        application_id: app,
        tenant_id: "paid",
        actor_id: "actor",
    };
    let paid = pool
        .enqueue_batch(std::iter::repeat_n(paid, 10), &pool.profile, None, 4)
        .await?;
    let free = pool.enqueue(app, "free", "actor", 10).await?;
    let neighbors = pool.enqueue(other, "tenant", "actor", 10).await?;
    let worker = pool.worker(10).await?;
    let mut counts = [0; 3];
    for _ in 0..10 {
        let id = pool.claim_id(&worker).await?;
        counts[0] += i32::from(paid.contains(&id));
        counts[1] += i32::from(free.contains(&id));
        counts[2] += i32::from(neighbors.contains(&id));
    }
    assert_eq!(counts, [4, 1, 5]);
    Ok(())
}

async fn set_slot_seconds(
    pool: &Pool,
    fence: crate::execution::RunFence,
    seconds: i32,
) -> TestResult {
    let updated = query(
        "UPDATE attempt a
         SET started_at = COALESCE(a.ended_at, statement_timestamp()) - $4 * interval '1 second'
         FROM run r WHERE r.application_id = $1 AND r.id = $2 AND a.run_id = r.id AND a.fence = $3",
    )
    .bind(fence.application_id.0)
    .bind(fence.run_id.0)
    .bind(fence.fence)
    .bind(seconds)
    .execute(&pool.db)
    .await?;
    assert_eq!(updated.rows_affected(), 1);
    Ok(())
}

#[tokio::test]
async fn held_slots_outweigh_recent_application_usage() -> TestResult {
    let pool = Pool::new().await?;
    let busy = pool.application(1).await?;
    let quiet = pool.application(1).await?;
    let worker = pool.worker(4).await?;
    pool.enqueue(quiet, "tenant", "actor", 1).await?;
    let prior = pool
        .claim(&worker)
        .await?
        .ok_or("missing prior claim")?
        .fence;
    finish_run(&pool.db, prior, Finished::Cancelled).await?;
    set_slot_seconds(&pool, prior, 45).await?;
    pool.enqueue(busy, "tenant", "actor", 4).await?;
    for _ in 0..3 {
        pool.claim_id(&worker).await?;
    }
    let single = pool.enqueue(quiet, "tenant", "actor", 1).await?[0];
    assert_eq!(pool.claim_id(&worker).await?, single);
    Ok(())
}

#[tokio::test]
async fn less_recent_slot_time_wins_between_actors_of_one_tenant() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let worker = pool.worker(1).await?;
    pool.enqueue(app, "tenant", "busy", 1).await?;
    let prior = pool
        .claim(&worker)
        .await?
        .ok_or("missing prior claim")?
        .fence;
    finish_run(&pool.db, prior, Finished::Cancelled).await?;
    set_slot_seconds(&pool, prior, 45).await?;
    pool.enqueue(app, "tenant", "busy", 1).await?;
    let quiet = pool.enqueue(app, "tenant", "quiet", 1).await?[0];
    assert_eq!(pool.claim_id(&worker).await?, quiet);
    Ok(())
}

#[tokio::test]
async fn double_application_weight_sustains_two_thirds_of_slot_time() -> TestResult {
    let pool = Pool::new().await?;
    let heavy = pool.application(2).await?;
    let light = pool.application(1).await?;
    let worker = pool.worker(2).await?;
    pool.enqueue(heavy, "tenant", "actor", 31).await?;
    pool.enqueue(light, "tenant", "actor", 31).await?;
    let mut oldest = pool
        .claim(&worker)
        .await?
        .ok_or("missing first claim")?
        .fence;
    let mut heavy_seconds = 0;
    for _ in 0..30 {
        set_slot_seconds(&pool, oldest, 1).await?;
        let next = pool
            .claim(&worker)
            .await?
            .ok_or("missing replacement")?
            .fence;
        heavy_seconds +=
            i32::from(oldest.application_id == heavy) + i32::from(next.application_id == heavy);
        finish_run(&pool.db, oldest, Finished::Cancelled).await?;
        set_slot_seconds(&pool, oldest, 2).await?;
        oldest = next;
    }
    assert!(
        (38..=42).contains(&heavy_seconds),
        "{heavy_seconds} of 60 slot seconds"
    );
    Ok(())
}

#[tokio::test]
async fn equal_slot_time_costs_less_when_it_ended_less_recently() -> TestResult {
    let pool = Pool::new().await?;
    let recent = pool.application(1).await?;
    let older = pool.application(1).await?;
    let worker = pool.worker(1).await?;
    for (app, minutes_ago) in [(recent, 1), (older, 21)] {
        let run = pool.enqueue(app, "tenant", "actor", 1).await?[0];
        let claim = pool.claim(&worker).await?.ok_or("expected a claim")?;
        assert_eq!(claim.fence.run_id, run);
        finish_run(&pool.db, claim.fence, Finished::Cancelled).await?;
        query(
            "UPDATE attempt a SET started_at = statement_timestamp() - ($3 + 10) * interval '1 minute',
                                  ended_at = statement_timestamp() - $3 * interval '1 minute'
             FROM run r WHERE r.application_id = $1 AND r.id = $2 AND a.run_id = r.id",
        )
        .bind(app.0)
        .bind(run.0)
        .bind(minutes_ago)
        .execute(&pool.db)
        .await?;
    }
    pool.enqueue(recent, "tenant", "actor", 1).await?;
    let waiting = pool.enqueue(older, "tenant", "actor", 1).await?[0];
    assert_eq!(pool.claim_id(&worker).await?, waiting);
    Ok(())
}

#[tokio::test]
async fn concurrent_workers_claim_distinct_runs_up_to_capacity() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let queued = pool.enqueue(app, "tenant", "actor", 6).await?;
    let first = pool.worker(2).await?;
    let second = pool.worker(3).await?;
    let mut claimed = HashSet::new();
    for _ in 0..2 {
        let (a, b) = tokio::try_join!(pool.claim_id(&first), pool.claim_id(&second))?;
        assert!(claimed.insert(a));
        assert!(claimed.insert(b));
    }
    assert!(pool.claim(&first).await?.is_none());
    let (full, last) = tokio::try_join!(pool.claim(&first), pool.claim(&second))?;
    assert!(full.is_none());
    let last = last
        .ok_or("second worker's last slot was not filled")?
        .fence
        .run_id;
    assert!(claimed.insert(last));
    assert_eq!(claimed, queued[..5].iter().copied().collect());
    let (a, b) = tokio::try_join!(pool.claim(&first), pool.claim(&second))?;
    assert!(a.is_none() && b.is_none());
    Ok(())
}

#[tokio::test]
async fn keeps_one_in_five_slots_for_waiting_background_work() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let interactive = pool.enqueue(app, "tenant", "actor", 5).await?;
    let profile = pool
        .tools_profile(
            app,
            "background",
            json!({"model": "fixture", "background": true}),
        )
        .await?;
    let background = pool
        .enqueue_for(app, "tenant", "actor", 5, &profile)
        .await?;
    let worker = pool.worker(5).await?;
    let draining = pool.worker(20).await?;
    draining.drain(&pool.db).await?;
    let expired = pool.worker(20).await?;
    expired.expire(&pool.db).await?;
    let first = pool.claim(&worker).await?.ok_or("expected a claim")?;
    assert_eq!(first.fence.run_id, background[0]);
    for expected in &interactive[..4] {
        let claim = pool.claim(&worker).await?.ok_or("expected a claim")?;
        assert_eq!(claim.fence.run_id, *expected);
    }
    Ok(())
}

#[tokio::test]
async fn holds_runs_beyond_the_application_execution_limit_without_blocking_others() -> TestResult {
    let pool = Pool::new().await?;
    let limited = pool.application(1).await?;
    let other = pool.application(1).await?;
    query("UPDATE application SET max_active_runs = 1 WHERE id = $1")
        .bind(limited.0)
        .execute(&pool.db)
        .await?;
    let held = pool.enqueue(limited, "tenant", "actor", 2).await?;
    let free = pool.enqueue(other, "tenant", "actor", 1).await?;
    let worker = pool.worker(3).await?;

    let mut claimed = vec![pool.claim_id(&worker).await?, pool.claim_id(&worker).await?];
    claimed.sort_by_key(|run| run.0);
    let mut expected = vec![held[0], free[0]];
    expected.sort_by_key(|run| run.0);
    assert_eq!(claimed, expected);
    assert!(pool.claim(&worker).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn holds_a_tenant_at_its_execution_limit() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    query("UPDATE application SET max_active_runs_per_tenant = 1 WHERE id = $1")
        .bind(app.0)
        .execute(&pool.db)
        .await?;
    let busy = pool.enqueue(app, "busy", "actor", 2).await?;
    let quiet = pool.enqueue(app, "quiet", "actor", 1).await?;
    let worker = pool.worker(3).await?;

    let mut claimed = vec![pool.claim_id(&worker).await?, pool.claim_id(&worker).await?];
    claimed.sort_by_key(|run| run.0);
    let mut expected = vec![busy[0], quiet[0]];
    expected.sort_by_key(|run| run.0);
    assert_eq!(claimed, expected);
    assert!(pool.claim(&worker).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn retries_fair_selection_when_first_run_is_locked() -> TestResult {
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let runs = pool.enqueue(app, "tenant", "actor", 2).await?;
    let worker = pool.worker(1).await?;
    let mut tx = pool.db.begin().await?;
    query("SELECT id FROM run WHERE application_id = $1 AND id = $2 FOR UPDATE")
        .bind(app.0)
        .bind(runs[0].0)
        .execute(&mut *tx)
        .await?;
    assert_eq!(pool.claim_id(&worker).await?, runs[1]);
    tx.rollback().await?;
    Ok(())
}
