use serde_json::json;

use chrono::{TimeDelta, Utc};
use patina_contracts::{
    ApplicationId,
    admin::{CapacityCredentialKind, SubscriptionProvider},
};
use patina_store::{
    admin::{
        provider_capacity::{self, SetCredentialCapacity},
        subscriptions::{self, CreateSubscriptionAccount, SubmitLoginCallback},
    },
    execution::{Finished, WorkerRegistration, finish_run},
    subscriptions::{
        PasteLogin, PasteLoginUpdate, SignInUpdate, SubscriptionChore, claim_subscription_chore,
        complete_subscription_login, read_paste_login, read_subscription_sign_in,
        record_paste_login, record_subscription_login_code, release_subscription_chore,
    },
    test_support::claim_run,
};
use sqlx::{PgPool, query, query_as, query_scalar, raw_sql};
use uuid::Uuid;

use super::common::{Fixture, TestResult, test_pool};

async fn replay_migration_0027(pool: &PgPool) -> TestResult {
    let mut tx = pool.begin().await?;
    raw_sql(
        "CREATE TEMP TABLE subscription_account
             (LIKE public.subscription_account INCLUDING DEFAULTS INCLUDING INDEXES);
         ALTER TABLE pg_temp.subscription_account DROP COLUMN provider;
         ALTER TABLE pg_temp.subscription_account
             RENAME COLUMN provider_account_id TO chatgpt_account_id;
         ALTER TABLE pg_temp.subscription_account
             RENAME COLUMN login_url TO login_verification_url;
         SET LOCAL search_path TO pg_temp, public;
         INSERT INTO subscription_account
             (name, status, sealed_auth, chatgpt_account_id, login_verification_url)
         VALUES
             ('legacy-chatgpt', 'active', 'sealed'::bytea, 'acct-legacy', 'https://auth.example/device');",
    )
    .execute(&mut *tx)
    .await?;
    raw_sql(include_str!(
        "../../migrations/0027_subscription_provider.sql"
    ))
    .execute(&mut *tx)
    .await?;
    let migrated: (String, Option<String>, Option<String>) = query_as(
        "SELECT provider, provider_account_id, login_url
         FROM pg_temp.subscription_account WHERE name = 'legacy-chatgpt'",
    )
    .fetch_one(&mut *tx)
    .await?;
    assert_eq!(
        migrated,
        (
            "chatgpt".to_owned(),
            Some("acct-legacy".to_owned()),
            Some("https://auth.example/device".to_owned()),
        )
    );
    let legacy_create: String = query_scalar(
        "INSERT INTO pg_temp.subscription_account (name) VALUES ('no-provider') RETURNING provider",
    )
    .fetch_one(&mut *tx)
    .await?;
    assert_eq!(
        legacy_create, "chatgpt",
        "an API from before the migration still creates ChatGPT accounts"
    );
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn existing_chatgpt_account_keeps_working_after_migration_0027_shape() -> TestResult {
    let pool = test_pool().await?;
    replay_migration_0027(&pool).await?;

    let name = format!("store-sub-{}", Uuid::now_v7());
    let CreateSubscriptionAccount::Created(created) =
        subscriptions::create(&pool, &name, SubscriptionProvider::Chatgpt).await?
    else {
        return Err("expected ChatGPT account creation to succeed".into());
    };
    assert_eq!(created.provider, SubscriptionProvider::Chatgpt);

    let id: Uuid = query_scalar("SELECT id FROM subscription_account WHERE name = $1")
        .bind(&name)
        .fetch_one(&pool)
        .await?;
    let Some(SubscriptionChore::Login(lease)) = claim_subscription_chore(&pool, Some(id)).await?
    else {
        return Err("expected a login chore for the new ChatGPT account".into());
    };
    assert_eq!(lease.provider, SubscriptionProvider::Chatgpt);
    assert!(
        record_subscription_login_code(
            &pool,
            &lease,
            "ABCD-EFGH",
            "https://auth.example/device",
            Utc::now() + TimeDelta::minutes(10),
        )
        .await?
    );
    let listed = subscriptions::list(&pool)
        .await?
        .into_iter()
        .find(|row| row.name == name)
        .ok_or("created ChatGPT account missing from list")?;
    assert_eq!(listed.provider, SubscriptionProvider::Chatgpt);
    assert_eq!(
        listed.login_url.as_deref(),
        Some("https://auth.example/device")
    );
    assert_eq!(listed.login_user_code.as_deref(), Some("ABCD-EFGH"));

    complete_subscription_login(
        &pool,
        &lease,
        SignInUpdate {
            sealed_auth: b"sealed-chatgpt",
            expires_at: Utc::now() + TimeDelta::hours(1),
            account_id: "acct-1",
            plan_type: Some("pro"),
        },
    )
    .await?;
    assert!(subscriptions::revoke(&pool, &name).await?);
    let restarted = subscriptions::request_login(&pool, &name)
        .await?
        .ok_or("revoked account should exist")?;
    assert_eq!(restarted.provider, SubscriptionProvider::Chatgpt);
    assert_eq!(restarted.status, "awaiting_login");
    assert!(restarted.login_url.is_none());
    Ok(())
}

#[tokio::test]
async fn paste_callback_requires_a_live_waiting_login_and_is_claimed_once() -> TestResult {
    let pool = test_pool().await?;
    let name = format!("paste-{}", Uuid::now_v7());
    let CreateSubscriptionAccount::Created(_) =
        subscriptions::create(&pool, &name, SubscriptionProvider::Antigravity).await?
    else {
        return Err("expected Antigravity account".into());
    };
    let id: Uuid = query_scalar("SELECT id FROM subscription_account WHERE name = $1")
        .bind(&name)
        .fetch_one(&pool)
        .await?;
    let callback = "?code=fake-code&state=fake-state";
    assert_eq!(
        subscriptions::submit_login_callback(&pool, &name, callback).await?,
        SubmitLoginCallback::Conflict
    );
    let Some(SubscriptionChore::Login(lease)) = claim_subscription_chore(&pool, Some(id)).await?
    else {
        return Err("expected initial keeper lease".into());
    };
    let url = "https://example.invalid/fake-authorize";
    let sealed_pending = b"fake-sealed-pending";
    assert_eq!(
        record_paste_login(
            &pool,
            &lease,
            url,
            Utc::now() + TimeDelta::minutes(5),
            sealed_pending
        )
        .await?,
        PasteLoginUpdate::Updated,
    );
    release_subscription_chore(&pool, &lease).await?;
    assert!(matches!(
        read_paste_login(&pool, &lease).await?,
        PasteLogin::LostLease
    ));
    assert!(claim_subscription_chore(&pool, Some(id)).await?.is_none());
    assert_eq!(
        subscriptions::submit_login_callback(&pool, &name, callback).await?,
        SubmitLoginCallback::Accepted
    );
    assert_eq!(
        subscriptions::submit_login_callback(&pool, &name, callback).await?,
        SubmitLoginCallback::Conflict
    );
    // The API-side functions return only the public login fields.
    let listed = subscriptions::list(&pool)
        .await?
        .into_iter()
        .find(|row| row.name == name)
        .ok_or("missing account")?;
    let requested = subscriptions::request_login(&pool, &name)
        .await?
        .ok_or("missing account")?;
    for record in [listed, requested] {
        assert_eq!(record.login_kind.as_deref(), Some("paste"));
        assert_eq!(record.login_url.as_deref(), Some(url));
        assert!(record.login_user_code.is_none());
    }
    let Some(SubscriptionChore::Login(completion)) =
        claim_subscription_chore(&pool, Some(id)).await?
    else {
        return Err("expected completion keeper lease".into());
    };
    assert!(claim_subscription_chore(&pool, Some(id)).await?.is_none());
    assert!(matches!(read_paste_login(&pool, &completion).await?,
        PasteLogin::Complete { sealed_pending: sealed, callback: stored, .. }
        if sealed == sealed_pending && stored == callback));
    query(
        "UPDATE subscription_account SET login_expires_at = clock_timestamp() - interval '1 second'
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await?;
    assert_eq!(
        subscriptions::submit_login_callback(&pool, &name, callback).await?,
        SubmitLoginCallback::Expired
    );
    assert!(subscriptions::revoke(&pool, &name).await?);
    assert_eq!(
        subscriptions::submit_login_callback(&pool, &name, callback).await?,
        SubmitLoginCallback::Conflict
    );
    Ok(())
}

async fn enqueue_subscription_run(
    credential_ref: &str,
) -> TestResult<(ApplicationId, patina_store::runs::AcceptRunOutcome)> {
    let fixture = Fixture::new(16, None).await?;
    query("UPDATE application SET allow_subscription = true WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    query(
        "UPDATE profile_revision
         SET credential_ref = $2, deadline_ms = 10000
         WHERE profile_id = $1 AND revision = 1",
    )
    .bind(&fixture.profile.0)
    .bind(credential_ref)
    .execute(&fixture.pool)
    .await?;
    Ok((
        fixture.id,
        crate::run_messages::admit(&fixture, 10000).await?,
    ))
}

async fn claim_and_check_claude_resolution(
    pool: &PgPool,
    worker: &WorkerRegistration,
    account_name: &str,
    expected_account: Option<Uuid>,
    expected_sealed: Option<&[u8]>,
) -> TestResult {
    let reference = format!("claude:{account_name}");
    let (app, outcome) = enqueue_subscription_run(&reference).await?;
    if expected_account.is_none() {
        assert!(matches!(
            outcome,
            patina_store::runs::AcceptRunOutcome::AuthorityExceeded
        ));
        assert!(
            claim_run(pool, worker, Some(app), 60000, 60000)
                .await?
                .is_none()
        );
        return Ok(());
    }
    let patina_store::runs::AcceptRunOutcome::Accepted(accepted) = outcome else {
        return Err("Claude admission refused".into());
    };
    let run_id = accepted.run.id.0;
    let claimed = claim_run(pool, worker, Some(app), 60_000, 60_000)
        .await?
        .ok_or("expected claude run to be claimed")?;
    assert_eq!(claimed.fence.run_id.0, run_id);
    let attempt_account: Option<Uuid> = query_scalar(
        "SELECT subscription_account_id FROM attempt WHERE run_id = $1 AND fence = $2",
    )
    .bind(claimed.fence.run_id.0)
    .bind(claimed.fence.fence)
    .fetch_one(pool)
    .await?;
    assert_eq!(attempt_account, expected_account);
    let claude_sign_in = read_subscription_sign_in(
        pool,
        claimed.fence,
        SubscriptionProvider::Claude,
        account_name,
    )
    .await?;
    assert_eq!(
        claude_sign_in
            .as_ref()
            .map(|sealed| sealed.sealed_auth.as_slice()),
        expected_sealed
    );
    assert!(
        read_subscription_sign_in(
            pool,
            claimed.fence,
            SubscriptionProvider::Chatgpt,
            account_name,
        )
        .await?
        .is_none()
    );
    finish_run(pool, claimed.fence, Finished::Cancelled).await?;
    Ok(())
}

#[tokio::test]
async fn claude_credential_ref_parses_and_resolves_only_to_claude_account() -> TestResult {
    let pool = test_pool().await?;
    let chatgpt_name = format!("same-name-{}", Uuid::now_v7());
    assert_eq!(
        SubscriptionProvider::parse_credential_ref(&format!("claude:{chatgpt_name}")),
        Some((SubscriptionProvider::Claude, chatgpt_name.as_str()))
    );

    query(
        "INSERT INTO subscription_account (name, provider, status, sealed_auth, access_expires_at)
         VALUES ($1, 'chatgpt', 'active', 'chatgpt-sealed'::bytea, clock_timestamp() + interval '1 hour')",
    )
    .bind(&chatgpt_name)
    .execute(&pool)
    .await?;

    assert!(matches!(
        provider_capacity::set_credential(
            &pool,
            CapacityCredentialKind::Claude,
            &chatgpt_name,
            Some(1),
            None,
            false,
        )
        .await?,
        SetCredentialCapacity::CredentialNotFound
    ));

    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 2,
        provider_key_id: None,
        subscriptions_resolved: true,
    };
    worker.heartbeat(&pool, 60_000).await?;

    // `claude:<chatgpt_name>` must not resolve to the ChatGPT account of the same name.
    claim_and_check_claude_resolution(&pool, &worker, &chatgpt_name, None, None).await?;

    let claude_name = format!("claude-acct-{}", Uuid::now_v7());
    let claude_id: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider, status, sealed_auth, access_expires_at)
         VALUES ($1, 'claude', 'active', 'claude-sealed'::bytea, clock_timestamp() + interval '1 hour')
         RETURNING id",
    )
    .bind(&claude_name)
    .fetch_one(&pool)
    .await?;

    assert!(matches!(
        provider_capacity::set_credential(
            &pool,
            CapacityCredentialKind::Chatgpt,
            &claude_name,
            Some(2),
            None,
            false,
        )
        .await?,
        SetCredentialCapacity::CredentialNotFound
    ));
    assert!(matches!(
        provider_capacity::set_credential(
            &pool,
            CapacityCredentialKind::Claude,
            &claude_name,
            Some(2),
            None,
            false,
        )
        .await?,
        SetCredentialCapacity::Updated
    ));

    claim_and_check_claude_resolution(
        &pool,
        &worker,
        &claude_name,
        Some(claude_id),
        Some(b"claude-sealed"),
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn a_keeper_claims_chores_only_for_providers_it_can_run() -> TestResult {
    use patina_store::subscriptions::claim_subscription_chore_of_kind;

    let pool = test_pool().await?;
    let name = format!("unconfigured-{}", Uuid::now_v7());
    let CreateSubscriptionAccount::Created(_) =
        subscriptions::create(&pool, &name, SubscriptionProvider::Antigravity).await?
    else {
        return Err("expected Antigravity account".into());
    };
    let id: Uuid = query_scalar("SELECT id FROM subscription_account WHERE name = $1")
        .bind(&name)
        .fetch_one(&pool)
        .await?;
    assert!(
        claim_subscription_chore_of_kind(&pool, Some(id), None, &[SubscriptionProvider::Chatgpt])
            .await?
            .is_none(),
        "a keeper without Antigravity must not hold the account's lease"
    );
    let Some(SubscriptionChore::Login(lease)) = claim_subscription_chore_of_kind(
        &pool,
        Some(id),
        None,
        &[
            SubscriptionProvider::Chatgpt,
            SubscriptionProvider::Antigravity,
        ],
    )
    .await?
    else {
        return Err("a keeper with Antigravity should take the sign-in".into());
    };
    release_subscription_chore(&pool, &lease).await?;
    assert!(subscriptions::revoke(&pool, &name).await?);
    Ok(())
}

#[tokio::test]
async fn monthly_fees_follow_subscription_provider_after_account_deletion() -> TestResult {
    use patina_store::costs::{
        SubscriptionFeeWrite, cost_report, create_subscription_fee_revision,
    };
    let f = Fixture::new(1, None).await?;
    for (provider, fee) in [("chatgpt", "20"), ("claude", "30"), ("antigravity", "40")] {
        let id: uuid::Uuid = query_scalar(
            "INSERT INTO subscription_account(name,provider) VALUES ($1,$2) RETURNING id",
        )
        .bind(format!("fee-{}", uuid::Uuid::now_v7()))
        .bind(provider)
        .fetch_one(&f.pool)
        .await?;
        let input = serde_json::from_value(
            json!({"accountId":id,"effectiveMonth":"1901-01-01","monthlyFeeUsd":fee}),
        )?;
        assert!(matches!(
            create_subscription_fee_revision(&f.pool, &input).await?,
            SubscriptionFeeWrite::Created(_)
        ));
        query("DELETE FROM subscription_account WHERE id=$1")
            .bind(id)
            .execute(&f.pool)
            .await?;
    }
    for (provider, expected) in [
        (None, "90"),
        (Some("openai"), "20"),
        (Some("anthropic"), "30"),
        (Some("gemini"), "40"),
    ] {
        let filter = serde_json::from_value(
            json!({"from":"1901-01-01","to":"1901-02-01","period":"month","provider":provider}),
        )?;
        assert_eq!(
            cost_report(&f.pool, &filter)
                .await?
                .subscription_fee_total_usd,
            expected
        );
    }
    Ok(())
}
