use super::*;
use crate::box_capacity::BoxHosting;
use sqlx::query_as;

#[tokio::test]
async fn box_preparation_is_exclusive_and_reclaimable_after_expiry() -> TestResult {
    use crate::{
        box_capacity::{Dispatch, record_box_start_failure},
        execution::dispatch_scoped_run,
    };

    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let first = pool.worker(1).await?;
    let second = pool.worker(1).await?;
    let profile = pool
        .tools_profile(
            app,
            "box",
            json!({"model": "fixture", "sandboxMode":"always"}),
        )
        .await?;
    let runs = pool
        .enqueue_for(app, "tenant", "actor", 2, &profile)
        .await?;
    let dispatch = |worker| {
        dispatch_scoped_run(
            &pool.db,
            worker,
            DispatchScope {
                adapter: &pool.adapter,
                application: Some(app),
            },
            LEASE_MS,
            QUEUE_MS,
            BoxDispatch::Available(BoxHosting {
                max_lifetime_ms: 1000,
                named_network: false,
            }),
        )
    };
    let (a, b) = tokio::try_join!(dispatch(&first), dispatch(&second))?;
    let (Dispatch::PrepareBox(a), Dispatch::PrepareBox(b)) = (a, b) else {
        return Err("each dispatcher should reserve a different run".into());
    };
    assert_eq!(
        HashSet::from([a.identity.run_id, b.identity.run_id]),
        HashSet::from([runs[0], runs[1]])
    );
    assert!(matches!(dispatch(&second).await?, Dispatch::Idle));
    query(
        "WITH expired AS (
UPDATE run SET box_preparation_expires_at=clock_timestamp() WHERE application_id=$1 AND id=$2
RETURNING application_id,execution_root_id,execution_node_id,box_preparation_expires_at)
UPDATE execution_node n SET slot_expires_at=e.box_preparation_expires_at FROM expired e
WHERE (n.application_id,n.root_id,n.id)=(e.application_id,e.execution_root_id,e.execution_node_id)",
    )
    .bind(app.0)
    .bind(a.identity.run_id.0)
    .execute(&pool.db)
    .await?;
    for _ in 0..3 {
        let Dispatch::PrepareBox(next) = dispatch(&second).await? else {
            return Err("expected a fresh reservation after expiry or startup failure".into());
        };
        assert_eq!(next.identity.run_id, a.identity.run_id);
        assert_eq!(next.identity.fence, a.identity.fence);
        assert_ne!(next.preparation_id, a.preparation_id);
        record_box_start_failure(&pool.db, &a).await?;
        record_box_start_failure(&pool.db, &next).await?;
    }
    let state: (String, i32) = query_as(
        "SELECT status::text, box_start_failures FROM run
                                        WHERE application_id = $1 AND id = $2",
    )
    .bind(app.0)
    .bind(a.identity.run_id.0)
    .fetch_one(&pool.db)
    .await?;
    assert_eq!(state, ("failed".to_owned(), 3));
    Ok(())
}

#[tokio::test]
async fn concurrent_session_box_reservations_and_eviction_keep_one_current_generation() -> TestResult
{
    use crate::{
        box_capacity::{Dispatch, release_box_preparation},
        execution::dispatch_scoped_run,
        session::session_boxes::{SessionBoxHost, pending_evictions},
    };

    let pool = Pool::new().await?;
    let app = pool.application(2).await?;
    let other_app = pool.application(2).await?;
    let first = pool.worker(1).await?;
    let second = pool.worker(1).await?;
    let profile = pool
        .tools_profile(
            app,
            "persistent-race",
            json!({"model": "fixture", "sandboxMode":"always", "sessionBox": true,
                   "sessionBoxIdleMs": 60_000}),
        )
        .await?;
    pool.enqueue_for(app, "tenant", "actor", 1, &profile)
        .await?;

    let host = SessionBoxHost {
        name: format!("patina-test-/{}", Uuid::now_v7()),
        incarnation: Uuid::now_v7(),
    };
    let dispatch = |worker| {
        dispatch_scoped_run(
            &pool.db,
            worker,
            DispatchScope {
                adapter: &pool.adapter,
                application: Some(app),
            },
            LEASE_MS,
            QUEUE_MS,
            BoxDispatch::AvailableWithSession(
                BoxHosting {
                    max_lifetime_ms: 1000,
                    named_network: false,
                },
                host.clone(),
            ),
        )
    };
    let ((Dispatch::PrepareBox(old), Dispatch::Idle) | (Dispatch::Idle, Dispatch::PrepareBox(old))) =
        tokio::try_join!(dispatch(&first), dispatch(&second))?
    else {
        return Err("concurrent dispatch must reserve exactly one box for the session".into());
    };
    let old_box = old.session_box.as_ref().ok_or("missing session box")?;
    old_box.stopped(&pool.db, "policy").await?;
    release_box_preparation(&pool.db, &old).await?;
    query(
        "UPDATE session_box SET last_used_at = now() - interval '2 minutes'
         WHERE (application_id, session_id, generation) = ($1, $2, $3)",
    )
    .bind(app.0)
    .bind(old_box.key.session_id)
    .bind(old_box.key.generation)
    .execute(&pool.db)
    .await?;
    query(
        "INSERT INTO session_box (application_id, session_id, generation, launcher_host,
            launcher_instance, box_name, state, run_id, preparation_id, active_until, idle_ms, last_used_at)
         SELECT $4, session_id, generation, launcher_host, launcher_instance, 'foreign-box',
            state, run_id, preparation_id, active_until, idle_ms, last_used_at
         FROM session_box WHERE (application_id, session_id, generation) = ($1, $2, $3)",
    )
    .bind(app.0)
    .bind(old_box.key.session_id)
    .bind(old_box.key.generation)
    .bind(other_app.0)
    .execute(&pool.db)
    .await?;

    let (replacement, mut evictions) = tokio::try_join!(
        dispatch(&second),
        pending_evictions(&pool.db, Some(app), &host.name, 10),
    )?;
    let Dispatch::PrepareBox(replacement) = replacement else {
        return Err("expected a fresh preparation instead of reusing an expired box".into());
    };
    let new_box = replacement
        .session_box
        .as_ref()
        .ok_or("missing replacement box")?;
    assert_eq!(new_box.key.session_id, old_box.key.session_id);
    assert_ne!(new_box.key.generation, old_box.key.generation);
    assert!(new_box.key.previous_policy.is_none());
    if evictions.is_empty() {
        // The sweep can skip the row while dispatch marks it for eviction.
        evictions = pending_evictions(&pool.db, Some(app), &host.name, 10).await?;
    }
    assert_eq!(evictions.len(), 1);
    assert_eq!(evictions[0].box_name, old_box.name);
    for eviction in evictions {
        eviction.complete(&pool.db).await?;
    }
    assert!(new_box.cover_lease(&pool.db, 30_000, true).await?);
    let other = pending_evictions(&pool.db, Some(other_app), &host.name, 10).await?;
    assert_eq!(other.len(), 1);
    assert_eq!(other[0].box_name, "foreign-box");
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Exercises the reservation, fallback and eviction sequence in one session"
)]
async fn session_box_affinity_falls_back_and_sweeps_only_stale_generations() -> TestResult {
    use crate::{
        box_capacity::Dispatch,
        execution::dispatch_scoped_run,
        session::session_boxes::{SessionBoxHost, pending_evictions},
    };
    let pool = Pool::new().await?;
    let app = pool.application(1).await?;
    let worker = pool.worker(1).await?;
    let profile = pool.tools_profile(app, "persistent", json!({
        "model": "fixture", "sandboxMode":"always", "sessionBox": true, "sessionBoxIdleMs": 60_000,
    })).await?;
    let runs = pool
        .enqueue_for(app, "tenant", "actor", 4, &profile)
        .await?;
    let hosts = ["patina-test-/one", "patina-test-/two"].map(|name| SessionBoxHost {
        name: name.into(),
        incarnation: Uuid::now_v7(),
    });
    let dispatch = |index: usize| {
        dispatch_scoped_run(
            &pool.db,
            &worker,
            DispatchScope {
                adapter: &pool.adapter,
                application: Some(app),
            },
            LEASE_MS,
            QUEUE_MS,
            BoxDispatch::AvailableWithSession(
                BoxHosting {
                    max_lifetime_ms: 1000,
                    named_network: false,
                },
                hosts[index].clone(),
            ),
        )
    };
    let Dispatch::PrepareBox(first) = dispatch(0).await? else {
        return Err("expected a session box reservation".into());
    };
    let retained = first
        .session_box
        .as_ref()
        .ok_or("missing box reservation")?;
    assert!(retained.cover_lease(&pool.db, 30_000, true).await?);
    retained.stopped(&pool.db, "policy").await?;
    crate::box_capacity::release_box_preparation(&pool.db, &first).await?;
    let Dispatch::PrepareBox(reused) = dispatch(0).await? else {
        return Err("preferred host did not reserve a box".into());
    };
    let reused_box = reused
        .session_box
        .as_ref()
        .ok_or("preferred box was not reserved")?;
    assert_eq!(reused_box.key.generation, retained.key.generation);
    assert_eq!(reused_box.key.previous_policy.as_deref(), Some("policy"));
    reused_box.stopped(&pool.db, "policy").await?;
    crate::box_capacity::release_box_preparation(&pool.db, &reused).await?;

    query(
        "UPDATE session_box SET workspace_generation = sha256(convert_to('[]', 'UTF8'))
         WHERE (application_id, session_id, generation) = ($1, $2, $3)",
    )
    .bind(app.0)
    .bind(reused_box.key.session_id)
    .bind(reused_box.key.generation)
    .execute(&pool.db)
    .await?;
    let Dispatch::PrepareBox(legacy) = dispatch(0).await? else {
        return Err("legacy workspace was not reserved".into());
    };
    let legacy_box = legacy.session_box.as_ref().ok_or("missing legacy box")?;
    assert_eq!(legacy_box.key.generation, retained.key.generation);
    assert!(legacy_box.key.previous_policy.is_none());
    legacy_box.stopped(&pool.db, "policy").await?;
    crate::box_capacity::release_box_preparation(&pool.db, &legacy).await?;

    query("INSERT INTO session_file (application_id, session_id, path, object_key, size, sha256, origin)
           VALUES ($1, $2, 'changed.txt', $3, 0, sha256(''::bytea), 'application')")
        .bind(app.0)
        .bind(reused_box.key.session_id)
        .bind(format!("{}{}", crate::session::session_files::session_file_prefix(app, patina_contracts::SessionId(reused_box.key.session_id)), Uuid::now_v7()))
        .execute(&pool.db).await?;
    let Dispatch::PrepareBox(changed) = dispatch(0).await? else {
        return Err("changed workspace was not reserved".into());
    };
    let changed_box = changed
        .session_box
        .as_ref()
        .ok_or("changed box was not reserved")?;
    assert_eq!(changed_box.key.generation, retained.key.generation);
    assert!(changed_box.key.previous_policy.is_none());
    changed_box.stopped(&pool.db, "policy").await?;
    crate::box_capacity::release_box_preparation(&pool.db, &changed).await?;

    // Leave only the first run eligible while checking the affinity delay.
    for run in runs.into_iter().filter(|run| *run != first.identity.run_id) {
        query("UPDATE outbox SET eligible_at = 'infinity' WHERE run_id = $1 AND topic = 'run.dispatch'")
            .bind(run.0).execute(&pool.db).await?;
    }
    query("UPDATE run SET updated_at=now(),created_at=now() WHERE (application_id,id)=($1,$2)")
        .bind(app.0)
        .bind(first.identity.run_id.0)
        .execute(&pool.db)
        .await?;
    assert!(matches!(dispatch(1).await?, Dispatch::Idle));
    query("UPDATE run SET updated_at = now() - interval '10 seconds', created_at = now() - interval '10 seconds'
           WHERE (application_id, id) = ($1, $2)")
        .bind(app.0).bind(first.identity.run_id.0).execute(&pool.db).await?;
    let Dispatch::PrepareBox(fallback) = dispatch(1).await? else {
        return Err("second host did not take over".into());
    };
    let new_box = fallback.session_box.as_ref().ok_or("missing replacement")?;
    assert_ne!(new_box.key.generation, retained.key.generation);
    assert!(new_box.key.previous_policy.is_none());
    let mut old = pending_evictions(&pool.db, Some(app), &hosts[0].name, 10).await?;
    assert_eq!(old.len(), 1);
    assert_eq!(old[0].box_name, retained.name);
    old.pop().unwrap().complete(&pool.db).await?;
    assert!(
        pending_evictions(&pool.db, Some(app), &hosts[1].name, 10)
            .await?
            .is_empty()
    );

    new_box.stopped(&pool.db, "policy").await?;
    let second_session: Uuid = query_scalar(
        "SELECT id FROM session WHERE application_id = $1 AND id <> $2 ORDER BY id LIMIT 1",
    )
    .bind(app.0)
    .bind(new_box.key.session_id)
    .fetch_one(&pool.db)
    .await?;
    query(
        "INSERT INTO session_box (application_id, session_id, generation, launcher_host,
        launcher_instance, box_name, state, run_id, preparation_id, active_until, idle_ms)
        VALUES ($1,$2,$3,$4,$5,'idle-box','stopped',$6,$7,now(),60000)",
    )
    .bind(app.0)
    .bind(second_session)
    .bind(Uuid::new_v4())
    .bind(&hosts[1].name)
    .bind(hosts[1].incarnation)
    .bind(fallback.identity.run_id.0)
    .bind(fallback.preparation_id)
    .execute(&pool.db)
    .await?;
    query(
        "UPDATE session_box SET last_used_at = now() - interval '2 minutes'
        WHERE (application_id, session_id) = ($1, $2)",
    )
    .bind(app.0)
    .bind(second_session)
    .execute(&pool.db)
    .await?;
    query("UPDATE session SET deletion_requested_at = now() WHERE (application_id, id) = ($1, $2)")
        .bind(app.0)
        .bind(new_box.key.session_id)
        .execute(&pool.db)
        .await?;
    let stale = pending_evictions(&pool.db, Some(app), &hosts[1].name, 10).await?;
    assert_eq!(
        stale
            .iter()
            .map(|box_| box_.box_name.as_str())
            .collect::<HashSet<_>>(),
        HashSet::from(["idle-box", new_box.name.as_str()])
    );
    Ok(())
}

#[tokio::test]
async fn box_capacity_filters_before_ranking_and_preparing_does_not_fence() -> TestResult {
    use crate::{
        box_capacity::{BoxDispatch, Dispatch},
        execution::dispatch_scoped_run,
    };

    let fixture = Pool::new().await?;
    let app = fixture.application(1).await?;
    let worker = fixture.worker(2).await?;
    let box_profile = fixture
        .tools_profile(
            app,
            "box",
            json!({"model": "fixture", "sandboxMode":"always"}),
        )
        .await?;
    let gateway_profile = fixture
        .tools_profile(app, "gateway", json!({"model": "fixture"}))
        .await?;
    let box_run = fixture
        .enqueue_for(app, "tenant", "actor", 1, &box_profile)
        .await?[0];
    let gateway_run = fixture
        .enqueue_for(app, "tenant", "actor", 1, &gateway_profile)
        .await?[0];
    let dispatch = |boxes| {
        dispatch_scoped_run(
            &fixture.db,
            &worker,
            DispatchScope {
                adapter: &fixture.adapter,
                application: Some(app),
            },
            LEASE_MS,
            QUEUE_MS,
            boxes,
        )
    };
    let available = BoxDispatch::Available(BoxHosting {
        max_lifetime_ms: 1000,
        named_network: false,
    });
    let Dispatch::PrepareBox(candidate) = dispatch(available).await? else {
        return Err("expected the older box run to win when capacity is available".into());
    };
    assert_eq!(candidate.identity.run_id, box_run);
    assert_eq!(candidate.identity.fence, 1);
    let state: (String, i32, bool, bool) = query_as(
        "SELECT status::text, fence, lease_owner IS NULL,
                NOT EXISTS (SELECT FROM attempt WHERE run_id = r.id)
         FROM run r WHERE application_id = $1 AND id = $2",
    )
    .bind(app.0)
    .bind(box_run.0)
    .fetch_one(&fixture.db)
    .await?;
    assert_eq!(state, ("queued".to_owned(), 0, true, true));
    let Dispatch::Claimed(run) = dispatch(BoxDispatch::Unavailable).await? else {
        return Err("a saturated launcher blocked the inherited tools profile".into());
    };
    assert_eq!(run.fence.run_id, gateway_run);
    assert!(matches!(
        dispatch(BoxDispatch::Unavailable).await?,
        Dispatch::Idle
    ));
    assert!(matches!(
        dispatch(BoxDispatch::Available(BoxHosting {
            max_lifetime_ms: 999,
            named_network: false,
        }))
        .await?,
        Dispatch::Idle
    ));
    let mut wrong_fence = candidate.clone();
    wrong_fence.identity.fence += 1;
    assert!(matches!(
        dispatch(BoxDispatch::Ready(wrong_fence)).await?,
        Dispatch::Idle
    ));
    let Dispatch::Claimed(run) = dispatch(BoxDispatch::Ready(candidate.clone())).await? else {
        return Err("expected the prepared run to be claimed".into());
    };
    assert_eq!(run.fence.run_id, box_run);
    assert_eq!(run.fence.fence, candidate.identity.fence);
    assert!(matches!(
        dispatch(BoxDispatch::Ready(candidate)).await?,
        Dispatch::Idle
    ));
    Ok(())
}

#[tokio::test]
async fn box_network_approval_is_rechecked_when_claiming_a_ready_box() -> TestResult {
    let fixture = Pool::new().await?;
    let app = fixture.application(1).await?;
    let worker = fixture.worker(1).await?;
    let profile = fixture
        .tools_profile(
            app,
            "box",
            json!({"model": "fixture", "sandboxMode":"always"}),
        )
        .await?;
    query("UPDATE application SET box_network_hosts=ARRAY['example.com','pypi.org'],box_network_package_sources=true WHERE id=$1").bind(app.0).execute(&fixture.db).await?;
    let network = json!({"version":1,"network":{"allow":["example.com","pypi.org"],"packageSources":true},
            "tools": {"native": "full", "gateway": {"mode": "allowlist", "tools": []}},
    });
    fixture
        .enqueue_scoped(app, "tenant", "actor", 1, &profile, Some(&network))
        .await?;
    let dispatch = |boxes| {
        crate::execution::dispatch_scoped_run(
            &fixture.db,
            &worker,
            DispatchScope {
                adapter: &fixture.adapter,
                application: Some(app),
            },
            LEASE_MS,
            QUEUE_MS,
            boxes,
        )
    };
    let hosting = |named_network| {
        BoxDispatch::Available(BoxHosting {
            max_lifetime_ms: 1000,
            named_network,
        })
    };
    assert!(matches!(
        dispatch(hosting(false)).await?,
        crate::box_capacity::Dispatch::Idle
    ));
    let crate::box_capacity::Dispatch::PrepareBox(candidate) = dispatch(hosting(true)).await?
    else {
        return Err("box network was not prepared".into());
    };
    let mut expected = patina_contracts::v1::PACKAGE_SOURCE_HOSTS.to_vec();
    expected.push("example.com");
    expected.sort_unstable();
    assert_eq!(candidate.network_hosts, expected);
    query("UPDATE application SET box_network_package_sources = false WHERE id = $1")
        .bind(app.0)
        .execute(&fixture.db)
        .await?;
    assert!(matches!(
        dispatch(BoxDispatch::Ready(candidate)).await?,
        crate::box_capacity::Dispatch::Idle
    ));
    Ok(())
}
