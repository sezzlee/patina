use std::{env, error::Error};

use patina_contracts::{ApplicationId, ProfileId, SessionId};
use patina_store::{
    StoreError, connect, migrate,
    runs::RunAdmission,
    sessions::{ActorScope, CreateSessionOutcome, create_session},
};
use serde_json::Value;
use sqlx::{PgPool, query, query_scalar};
use uuid::Uuid;

pub type TestResult<T = ()> = Result<T, Box<dyn Error>>;

pub async fn test_pool() -> TestResult<PgPool> {
    let url = env::var("TEST_DATABASE_URL")
        .map_err(|_| "set TEST_DATABASE_URL to run PostgreSQL integration tests")?;
    Ok(connect(&url).await.map_err(|err| match err {
        StoreError::Connect(sqlx::Error::Io(source)) => {
            format!("test database connection I/O error ({:?})", source.kind())
        }
        StoreError::Connect(sqlx::Error::Database(source)) => {
            format!(
                "test database rejected the connection (SQLSTATE {:?})",
                source.code()
            )
        }
        _ => "could not connect to the test database".to_owned(),
    })?)
}

pub struct Fixture {
    pub pool: PgPool,
    pub id: ApplicationId,
    pub profile: ProfileId,
}

impl Fixture {
    pub async fn new(application_limit: i32, tenant_limit: Option<i32>) -> TestResult<Self> {
        Self::with_adapter(application_limit, tenant_limit, "patina").await
    }

    pub async fn with_adapter(
        application_limit: i32,
        tenant_limit: Option<i32>,
        adapter: &str,
    ) -> TestResult<Self> {
        let pool = test_pool().await?;
        migrate(&pool).await?;
        patina_store::execution::WorkerRegistration {
            instance_id: Uuid::nil(),
            slots: 1,
            provider_key_id: None,
            subscriptions_resolved: false,
        }
        .heartbeat(&pool, 120_000)
        .await?;
        let name = format!("store-{}", Uuid::now_v7());
        let mut tx = pool.begin().await?;
        let id = query_scalar(
            "INSERT INTO application (name, max_active_runs, max_active_runs_per_tenant,
                                      max_queued_runs, max_queued_runs_per_tenant)
             VALUES ($1::text, $2::int, $3::int, $2::int, $3::int) RETURNING id",
        )
        .bind(&name)
        .bind(application_limit)
        .bind(tenant_limit)
        .fetch_one(&mut *tx)
        .await?;
        query("INSERT INTO profile (id, display_name) VALUES ($1::text, $1::text)")
            .bind(&name)
            .execute(&mut *tx)
            .await?;
        query(
            "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter, capabilities,
                                           settings, deadline_ms, max_output_tokens)
             VALUES ($1::text, 1, 'agent', $2, '{}'::jsonb, '{\"model\":\"fixture\"}'::jsonb, 1000, 128)",
        )
        .bind(&name).bind(adapter).execute(&mut *tx).await?;
        query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1::uuid, $2::text)")
            .bind(id).bind(&name).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Self {
            pool,
            id: ApplicationId(id),
            profile: ProfileId(name),
        })
    }

    /// Reproduce work admitted before the switch for tests of the old call and reservation records.
    pub async fn pin_legacy(&self) -> TestResult {
        query("UPDATE application SET execution_policy_version='legacy-v1' WHERE id=$1")
            .bind(self.id.0)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub fn scope<'a>(&self, tenant_id: &'a str) -> ActorScope<'a> {
        ActorScope {
            application_id: self.id,
            tenant_id,
            actor_id: "actor",
        }
    }

    pub async fn session(&self, tenant: &str) -> TestResult<SessionId> {
        let CreateSessionOutcome::Created(session) =
            create_session(&self.pool, self.scope(tenant), &self.profile, 1, None).await?
        else {
            return Err("fixture profile did not create a session".into());
        };
        Ok(session.id)
    }

    pub async fn key(&self) -> TestResult<String> {
        let key = format!("air_şifre🔑{}", Uuid::now_v7());
        query(
            "INSERT INTO api_key (application_id, hash, label)
             VALUES ($1::uuid, sha256(convert_to($2::text, 'UTF8')), 'store-test')",
        )
        .bind(self.id.0)
        .bind(&key)
        .execute(&self.pool)
        .await?;
        Ok(key)
    }

    pub fn admission<'a>(
        &self,
        session_id: SessionId,
        key: &'a str,
        digest: &'a [u8],
        input: &'a Value,
    ) -> RunAdmission<'a> {
        RunAdmission {
            application_id: self.id,
            session_id,
            idempotency_key: key,
            request_digest: digest,
            include_receipt: true,
            input,
            instructions: None,
            output_schema: None,
            deadline_ms: Some(1000),
            max_output_tokens: 128,
            model: None,
            weight: 1,
            unsupported_limit: None,
            options: patina_store::runs::RunOptions::default(),
        }
    }
}
