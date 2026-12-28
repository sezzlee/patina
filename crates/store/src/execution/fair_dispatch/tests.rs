// file-length-exemption: Fairness and capacity tests use the same queue builder to vary workers, tenants and credentials.
use std::{collections::HashSet, error::Error};

use chrono::{TimeDelta, Utc};
use patina_contracts::{ProfileId, RunId};
use serde_json::{Value, json};
use sqlx::{PgPool, query_as};

use sqlx::query_scalar;

use super::{BoxDispatch, DispatchScope, query};
use crate::box_capacity::BoxHosting;
use crate::{
    connect,
    execution::{
        ClaimedRun, Finished, WorkerAdmission, WorkerRegistration, finish_run,
        recover_expired_for_adapter,
    },
    provider_capacity::{CooldownReason, record_run_cooldown},
    runs::cancel_run_in_transaction,
    sessions::{ActorScope, CreateSessionOutcome, create_session_in_transaction},
};

use super::{ApplicationId, Uuid};

async fn claim_scoped_run(
    pool: &PgPool,
    worker: &WorkerRegistration,
    scope: DispatchScope<'_>,
    lease_ms: i32,
    max_queue_ms: i32,
) -> Result<Option<ClaimedRun>, crate::StoreError> {
    use crate::{box_capacity::Dispatch, execution::dispatch_scoped_run};

    match dispatch_scoped_run(
        pool,
        worker,
        scope,
        lease_ms,
        max_queue_ms,
        BoxDispatch::Unavailable,
    )
    .await?
    {
        Dispatch::Claimed(run) => Ok(Some(*run)),
        Dispatch::Idle => Ok(None),
        Dispatch::PrepareBox(_) => panic!("unexpected box preparation for a scoped claim"),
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
    use patina_runtime::fair_queue::{
        FairCandidate, FairState, FairUsage, FairUsageKey, ServiceClass, pick_fair_runs,
    };

    let pool = Pool::new().await?;
    let shared = pool.application(1).await?;
    let worker = pool.worker(257).await?;
    let mut groups = Vec::new();
    for group in 0..257 {
        let app = if by_application {
            pool.application(1).await?
        } else {
            shared
        };
        let tenant = format!("tenant-{group}");
        if group != 256 {
            let active = pool.enqueue(app, &tenant, "actor", 1).await?[0];
            assert_eq!(pool.claim_id(&worker).await?, active);
        }
        groups.push((app, tenant, group));
    }
    let mut rows = Vec::new();
    for (app, tenant, group) in groups {
        let queued = pool.enqueue(app, &tenant, "actor", 1).await?[0];
        rows.push((app, tenant, queued, group));
    }
    worker
        .heartbeat_for_adapter(&pool.db, LEASE_MS, &pool.adapter)
        .await?;
    let mut state = FairState {
        capacity: 257,
        free: 1,
        ..FairState::default()
    };
    let candidates: Vec<_> = rows
        .iter()
        .map(|(application_id, tenant_id, run_id, age)| {
            let key = if by_application {
                FairUsageKey::Application(*application_id)
            } else {
                FairUsageKey::Tenant(*application_id, tenant_id)
            };
            state.usage.insert(
                key,
                FairUsage {
                    running: i32::from(*age != 256),
                    seconds: 0.0,
                },
            );
            FairCandidate {
                application_id: *application_id,
                tenant_id,
                run_id: *run_id,
                actor_id: "actor",
                weight: 1,
                queued_at: *age,
                service_class: ServiceClass::Interactive,
            }
        })
        .collect();
    let expected = pick_fair_runs(&candidates, &state)
        .next()
        .ok_or("missing runtime choice")?;
    assert_eq!(expected.run_id, rows[256].2);
    assert_eq!(pool.claim_id(&worker).await?, expected.run_id);
    Ok(())
}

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

const LEASE_MS: i32 = 300_000;
const QUEUE_MS: i32 = 300_000;
type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[tokio::test]
async fn concurrent_session_box_reservations_and_eviction_keep_one_current_generation() -> TestResult
{
    use crate::{
        box_capacity::{Dispatch, release_box_preparation},
        execution::dispatch_scoped_run,
        session_boxes::{SessionBoxHost, pending_evictions},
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
        session_boxes::{SessionBoxHost, pending_evictions},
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
        .bind(format!("{}{}", crate::session_files::session_file_prefix(app, patina_contracts::SessionId(reused_box.key.session_id)), Uuid::now_v7()))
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

struct Pool {
    db: PgPool,
    adapter: String,
    profile: ProfileId,
}

impl Pool {
    async fn new() -> TestResult<Self> {
        let db = connect(crate::test_database::url().await?)
            .await
            .map_err(|_| "could not connect to test PostgreSQL")?;
        let adapter = format!("fair-dispatch-{}", Uuid::now_v7());
        let profile = ProfileId(adapter.clone());
        query("INSERT INTO profile (id, display_name) VALUES ($1, $1)")
            .bind(&profile.0)
            .execute(&db)
            .await?;
        query(
            "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter,
                    capabilities, settings, deadline_ms, max_output_tokens)
             VALUES ($1, 1, 'agent', $1, '{}', '{\"model\":\"fixture\"}', 60000, 128)",
        )
        .bind(&profile.0)
        .execute(&db)
        .await?;
        Ok(Self {
            db,
            adapter,
            profile,
        })
    }

    async fn tools_profile(
        &self,
        app: ApplicationId,
        label: &str,
        settings: Value,
    ) -> TestResult<ProfileId> {
        let profile = ProfileId(format!("{}-{label}", self.adapter));
        query("INSERT INTO profile (id, display_name) VALUES ($1, $1)")
            .bind(&profile.0)
            .execute(&self.db)
            .await?;
        query(
            "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter, capabilities,
                                           settings, deadline_ms, max_output_tokens)
             VALUES ($1, 1, 'agent', $2, '{\"tools\":true}', $3, 1000, 128)",
        )
        .bind(&profile.0)
        .bind(&self.adapter)
        .bind(settings)
        .execute(&self.db)
        .await?;
        query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
            .bind(app.0)
            .bind(&profile.0)
            .execute(&self.db)
            .await?;
        Ok(profile)
    }

    async fn application(&self, weight: i32) -> TestResult<ApplicationId> {
        let app = query_scalar(
            "INSERT INTO application (name, weight, max_active_runs,execution_policy_version)
             VALUES ($1, $2, 512,'root-ledger-v2') RETURNING id",
        )
        .bind(format!("{}-{}", self.adapter, Uuid::now_v7()))
        .bind(weight)
        .fetch_one(&self.db)
        .await?;
        query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
            .bind(app)
            .bind(&self.profile.0)
            .execute(&self.db)
            .await?;
        Ok(ApplicationId(app))
    }

    async fn enqueue(
        &self,
        app: ApplicationId,
        tenant: &str,
        actor: &str,
        count: usize,
    ) -> TestResult<Vec<RunId>> {
        self.enqueue_for(app, tenant, actor, count, &self.profile)
            .await
    }

    async fn enqueue_for(
        &self,
        app: ApplicationId,
        tenant: &str,
        actor: &str,
        count: usize,
        profile: &ProfileId,
    ) -> TestResult<Vec<RunId>> {
        self.enqueue_scoped(app, tenant, actor, count, profile, None)
            .await
    }
    async fn enqueue_scoped(
        &self,
        app: ApplicationId,
        tenant: &str,
        actor: &str,
        count: usize,
        profile: &ProfileId,
        policy: Option<&Value>,
    ) -> TestResult<Vec<RunId>> {
        let scope = ActorScope {
            application_id: app,
            tenant_id: tenant,
            actor_id: actor,
        };
        crate::execution::WorkerRegistration {
            instance_id: Uuid::nil(),
            slots: 1,
            provider_key_id: None,
            subscriptions_resolved: false,
        }
        .heartbeat(&self.db, 120_000)
        .await?;
        let deadline_ms =
            query_scalar("SELECT deadline_ms FROM profile_revision WHERE profile_id=$1")
                .bind(&profile.0)
                .fetch_one(&self.db)
                .await?;
        let mut ids = Vec::new();
        for _ in 0..count {
            // Admit with the service adapter and restore the test adapter before
            // committing. Other queue tests cannot see these candidates.
            let mut tx = self.db.begin().await?;
            crate::sessions::lock_application_for_admission(
                &mut tx,
                app,
                crate::sessions::AdmissionLock::Exclusive,
            )
            .await?;
            query("UPDATE profile_revision SET adapter='patina' WHERE profile_id=$1")
                .bind(&profile.0)
                .execute(&mut *tx)
                .await?;
            let CreateSessionOutcome::Created(session) =
                create_session_in_transaction(&mut tx, scope, profile, 1, policy, None).await?
            else {
                return Err("could not create a fairness test session".into());
            };
            let request = crate::runs::RunAdmission {
                application_id: app,
                session_id: session.id,
                idempotency_key: "run",
                request_digest: &[8; 32],
                include_receipt: false,
                input: &json!({"kind":"text","text":"fixture"}),
                instructions: None,
                output_schema: None,
                deadline_ms: Some(deadline_ms),
                max_output_tokens: 128,
                model: None,
                weight: 1,
                unsupported_limit: None,
                options: crate::runs::RunOptions::default(),
            };
            let crate::runs::AcceptRunOutcome::Accepted(accepted) =
                crate::runs::accept_run_in_transaction(&mut tx, &request).await?
            else {
                return Err("fairness run admission refused".into());
            };
            query("UPDATE profile_revision SET adapter=$2 WHERE profile_id=$1")
                .bind(&profile.0)
                .bind(&self.adapter)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            ids.push(accepted.run.id);
        }
        Ok(ids)
    }

    async fn worker(&self, slots: i32) -> TestResult<WorkerRegistration> {
        let worker = WorkerRegistration {
            instance_id: Uuid::now_v7(),
            slots,
            provider_key_id: Some("fixture".to_owned()),
            subscriptions_resolved: false,
        };
        worker
            .heartbeat_for_adapter(&self.db, LEASE_MS, &self.adapter)
            .await?;
        Ok(worker)
    }

    async fn claim(
        &self,
        worker: &WorkerRegistration,
    ) -> Result<Option<ClaimedRun>, crate::StoreError> {
        claim_scoped_run(
            &self.db,
            worker,
            DispatchScope {
                adapter: &self.adapter,
                application: None,
            },
            LEASE_MS,
            QUEUE_MS,
        )
        .await
    }

    async fn claim_id(&self, worker: &WorkerRegistration) -> TestResult<RunId> {
        Ok(self
            .claim(worker)
            .await?
            .ok_or("expected a claim")?
            .fence
            .run_id)
    }
}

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

#[tokio::test]
async fn provider_credit_survives_cancellation_and_stale_fences() -> TestResult {
    use crate::{
        limit_waits,
        mcp_tasks::Parked,
        provider_capacity::{CreditSignal, observe_credit},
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
    let backlog = pool.enqueue(busy, "tenant", "actor", 10).await?;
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
    let queued = pool.enqueue(app, "tenant", "actor", 4).await?;
    let first = pool.worker(1).await?;
    let second = pool.worker(2).await?;
    let (a, b) = tokio::try_join!(pool.claim(&first), pool.claim(&second))?;
    let a = a.ok_or("first worker did not claim")?.fence.run_id;
    let b = b.ok_or("second worker did not claim")?.fence.run_id;
    let (full, c) = tokio::try_join!(pool.claim(&first), pool.claim(&second))?;
    assert!(full.is_none());
    let c = c
        .ok_or("second worker's last slot was not filled")?
        .fence
        .run_id;
    assert_eq!(
        HashSet::from([a, b, c]),
        queued[..3].iter().copied().collect()
    );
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
