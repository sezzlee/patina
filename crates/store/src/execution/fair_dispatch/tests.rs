mod boxes;
mod fairness;
mod providers;

use std::{collections::HashSet, error::Error};

use chrono::{TimeDelta, Utc};
use patina_contracts::{ProfileId, RunId};
use serde_json::{Value, json};
use sqlx::{PgPool, query_scalar};

use super::{ApplicationId, BoxDispatch, DispatchScope, Uuid, query};
use crate::{
    database::connection::connect,
    execution::{ClaimedRun, Finished, WorkerRegistration, finish_run},
    session::sessions::{ActorScope, CreateSessionOutcome, create_session_in_transaction},
};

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

const LEASE_MS: i32 = 300_000;
const QUEUE_MS: i32 = 300_000;
type TestResult<T = ()> = Result<T, Box<dyn Error>>;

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
        self.enqueue_batch(std::iter::repeat_n(scope, count), profile, policy, 1)
            .await
    }

    async fn enqueue_batch<'a>(
        &self,
        scopes: impl ExactSizeIterator<Item = ActorScope<'a>>,
        profile: &ProfileId,
        policy: Option<&Value>,
        weight: i16,
    ) -> TestResult<Vec<RunId>> {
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
        let mut ids = Vec::with_capacity(scopes.len());
        let mut tx = self.db.begin().await?;
        query("UPDATE profile_revision SET adapter='patina' WHERE profile_id=$1")
            .bind(&profile.0)
            .execute(&mut *tx)
            .await?;
        for scope in scopes {
            crate::session::sessions::lock_application_for_admission(
                &mut tx,
                scope.application_id,
                crate::session::sessions::AdmissionLock::Exclusive,
            )
            .await?;
            let CreateSessionOutcome::Created(session) =
                create_session_in_transaction(&mut tx, scope, profile, 1, policy, None).await?
            else {
                return Err("could not create a fairness test session".into());
            };
            let request = crate::run::runs::RunAdmission {
                application_id: scope.application_id,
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
                weight,
                unsupported_limit: None,
                options: crate::run::runs::RunOptions::default(),
            };
            let crate::run::runs::AcceptRunOutcome::Accepted(accepted) =
                crate::run::runs::accept_run_in_transaction(&mut tx, &request).await?
            else {
                return Err("fairness run admission refused".into());
            };
            ids.push(accepted.run.id);
        }
        query("UPDATE profile_revision SET adapter=$2 WHERE profile_id=$1")
            .bind(&profile.0)
            .bind(&self.adapter)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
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
