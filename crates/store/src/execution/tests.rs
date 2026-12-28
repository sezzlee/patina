use std::error::Error;

use patina_contracts::{ApplicationId, ProfileId};
use serde_json::{Value, json};
use sqlx::{PgPool, query, query_scalar};
use uuid::Uuid;

use crate::{
    database::connection::connect,
    run::runs::{AcceptRunOutcome, RunAdmission, accept_run},
    session::sessions::{ActorScope, CreateSessionOutcome, create_session},
    test_support::claim_run,
};

use super::{
    ADAPTER, EffectiveSearchMode, EffectiveWebSearch, FinishState, Finished, WorkerRegistration,
    finish_run,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

async fn claim_with_policy(
    pool: &PgPool,
    app: ApplicationId,
    profile: &ProfileId,
    worker: &WorkerRegistration,
    key: &str,
    policy: Option<&Value>,
) -> TestResult<EffectiveWebSearch> {
    let scope = ActorScope {
        application_id: app,
        tenant_id: "tenant",
        actor_id: "actor",
    };
    let CreateSessionOutcome::Created(session) =
        create_session(pool, scope, profile, 1, policy).await?
    else {
        return Err("expected session creation".into());
    };
    let input = json!({"kind": "text", "text": "hello"});
    let AcceptRunOutcome::Accepted(_) = accept_run(
        pool,
        &RunAdmission {
            application_id: app,
            session_id: session.id,
            idempotency_key: key,
            request_digest: &[1_u8; 32],
            include_receipt: false,
            input: &input,
            instructions: None,
            output_schema: None,
            deadline_ms: Some(1000),
            max_output_tokens: 128,
            model: None,
            weight: 1,
            unsupported_limit: None,
            options: crate::run::runs::RunOptions::default(),
        },
    )
    .await?
    else {
        return Err("expected run acceptance".into());
    };
    // Renew per claim: against a remote test database the test outlives one registration.
    worker.heartbeat(pool, 30_000).await?;
    let claimed = claim_run(pool, worker, Some(app), 60_000, 30_000)
        .await?
        .ok_or("expected claimed run")?;
    let effective = claimed.web_search;
    assert_eq!(
        finish_run(pool, claimed.fence, Finished::Cancelled).await?,
        FinishState::Finished
    );
    Ok(effective)
}

async fn seed_web_search_fixture(pool: &PgPool) -> TestResult<(ApplicationId, ProfileId)> {
    let name = format!("ws-claim-{}", Uuid::now_v7());
    let app = ApplicationId(
        query_scalar("INSERT INTO application (name, max_active_runs) VALUES ($1, 4) RETURNING id")
            .bind(&name)
            .fetch_one(pool)
            .await?,
    );
    let profile = ProfileId(name.clone());
    query("INSERT INTO profile (id, display_name) VALUES ($1, $1)")
        .bind(&name)
        .execute(pool)
        .await?;
    query(
        "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter, capabilities,
                                           settings, deadline_ms, max_output_tokens)
             VALUES ($1, 1, 'agent', $2, '{}'::jsonb, '{\"model\":\"fixture\"}'::jsonb, 1000, 128)",
    )
    .bind(&name)
    .bind(ADAPTER)
    .execute(pool)
    .await?;
    query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
        .bind(app.0)
        .bind(&name)
        .execute(pool)
        .await?;
    Ok((app, profile))
}

#[tokio::test]
async fn claim_run_computes_effective_web_search() -> TestResult {
    let pool = connect(crate::test_database::url().await?)
        .await
        .map_err(|_| "test database connection failed")?;

    let (app, profile) = seed_web_search_fixture(&pool).await?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&pool, 30_000).await?;

    let result: TestResult = async {
        let policy = |web_search: Value| {
            json!({
                "version": 1,
                "tools": {"native": "none", "gateway": {"mode": "all"}, "webSearch": web_search}
            })
        };
        assert_eq!(
            claim_with_policy(&pool, app, &profile, &worker, "default-live", None).await?,
            EffectiveWebSearch::Enabled {
                mode: EffectiveSearchMode::Live,
                domains: Vec::new(),
            }
        );
        let explicit_off = policy(json!({"mode": "off"}));
        assert_eq!(
            claim_with_policy(
                &pool,
                app,
                &profile,
                &worker,
                "explicit-off",
                Some(&explicit_off),
            )
            .await?,
            EffectiveWebSearch::Off
        );
        let explicit_domains = policy(json!({"mode": "live", "domains": ["example.com"]}));
        assert_eq!(
            claim_with_policy(
                &pool,
                app,
                &profile,
                &worker,
                "explicit-domains",
                Some(&explicit_domains),
            )
            .await?,
            EffectiveWebSearch::Enabled {
                mode: EffectiveSearchMode::Live,
                domains: vec!["example.com".into()],
            }
        );
        query("UPDATE application SET max_web_search = 'cached' WHERE id = $1")
            .bind(app.0)
            .execute(&pool)
            .await?;
        assert_eq!(
            claim_with_policy(&pool, app, &profile, &worker, "capped-cached", None).await?,
            EffectiveWebSearch::Enabled {
                mode: EffectiveSearchMode::Cached,
                domains: Vec::new(),
            }
        );
        query(
            "UPDATE profile_revision
                 SET settings = '{\"model\":\"fixture\",\"toolPolicy\":{\"gateway\":{\"mode\":\"all\"},\"webSearch\":{\"mode\":\"live\",\"domains\":[\"docs.example.com\"]}}}'::jsonb
                 WHERE profile_id = $1 AND revision = 1",
        )
        .bind(&profile.0)
        .execute(&pool)
        .await?;
        query("UPDATE application SET max_web_search = 'off' WHERE id = $1")
            .bind(app.0)
            .execute(&pool)
            .await?;
        assert_eq!(
            claim_with_policy(&pool, app, &profile, &worker, "capped-off", None).await?,
            EffectiveWebSearch::Off
        );
        Ok(())
    }
    .await;

    worker.expire(&pool).await?;
    result
}
