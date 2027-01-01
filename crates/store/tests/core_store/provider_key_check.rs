use patina_contracts::ApplicationId;
use patina_store::{
    admin::{
        provider_keys::{self, RequestCheck},
        subscriptions::{self, RequestRefresh},
    },
    execution::{Finished, WorkerRegistration, finish_run},
    provider_key_check::{
        ClaimedKeyCheck, KeyCheckOutcome, RecordedKeyCheck, claim_key_check, record_key_check,
        request_key_check_for_run,
    },
    test_support::claim_run,
};
use serde_json::json;
use sqlx::{PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::common::{Fixture, TestResult, test_pool};

struct KeyFixture {
    pool: PgPool,
    name: String,
    seal: String,
    id: Uuid,
}

impl KeyFixture {
    async fn new(checked_ago: Option<&str>) -> TestResult<Self> {
        let pool = test_pool().await?;
        let name = format!("check-{}", Uuid::now_v7());
        let id = query_scalar(
            "INSERT INTO provider_key (name, provider, hint, key_id, sealed_secret, models,
                                       verified_at, checked_at, updated_at)
             VALUES ($1, 'openai', 'test', $1, 'sealed', '[{\"id\":\"old\",\"displayName\":null,\"efforts\":[]}]',
                     now(), now() - $2::interval, now()) RETURNING id",
        )
        .bind(&name)
        .bind(checked_ago.unwrap_or("0 seconds"))
        .fetch_one(&pool)
        .await?;
        if checked_ago.is_none() {
            query("UPDATE provider_key SET checked_at = NULL, verified_at = NULL WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await?;
        }
        Ok(Self {
            pool,
            seal: name.clone(),
            name,
            id,
        })
    }

    async fn claim(&self) -> TestResult<Option<ClaimedKeyCheck>> {
        Ok(claim_key_check(&self.pool, &self.seal).await?)
    }

    async fn row(&self) -> TestResult<Row> {
        Ok(query_as(
            "SELECT models, array_remove(ARRAY[
                        CASE WHEN verified_at > now() - interval '1 minute' THEN 'verified_now'
                             WHEN verified_at IS NOT NULL THEN 'verified_before' END,
                        CASE WHEN rejected_at IS NOT NULL THEN 'rejected' END,
                        CASE WHEN checked_at IS NOT NULL THEN 'checked' END,
                        CASE WHEN check_requested_at IS NOT NULL THEN 'requested' END,
                        CASE WHEN keeper_lease IS NOT NULL THEN 'leased' END
                    ], NULL) AS flags
             FROM provider_key WHERE id = $1",
        )
        .bind(self.id)
        .fetch_one(&self.pool)
        .await?)
    }
}

#[derive(sqlx::FromRow, Debug, PartialEq)]
struct Row {
    models: serde_json::Value,
    flags: Vec<String>,
}

fn row(models: serde_json::Value, flags: &[&str]) -> Row {
    Row {
        models,
        flags: flags.iter().map(|flag| (*flag).to_owned()).collect(),
    }
}

fn old_models() -> serde_json::Value {
    json!([{"id": "old", "displayName": null, "efforts": []}])
}

#[tokio::test]
async fn a_key_is_claimed_once_while_it_is_due_unleased_and_not_revoked() -> TestResult {
    let new = KeyFixture::new(None).await?;
    let claimed = new.claim().await?.ok_or("a never-checked key is due")?;
    assert_eq!(
        (claimed.id, claimed.name.as_str()),
        (new.id, new.name.as_str())
    );
    assert_eq!(claimed.provider, "openai");
    assert!(
        new.claim().await?.is_none(),
        "a leased key is not claimed twice"
    );

    let fresh = KeyFixture::new(Some("1 hour")).await?;
    assert!(fresh.claim().await?.is_none(), "a recent check is not due");
    assert_eq!(
        provider_keys::request_check(&fresh.pool, &fresh.name).await?,
        RequestCheck::Requested
    );
    assert!(fresh.claim().await?.is_some(), "a requested check is due");

    let stale = KeyFixture::new(Some("7 hours")).await?;
    assert!(
        stale.claim().await?.is_some(),
        "a check older than six hours is due"
    );

    let revoked = KeyFixture::new(None).await?;
    provider_keys::revoke(&revoked.pool, &revoked.name).await?;
    assert!(
        revoked.claim().await?.is_none(),
        "a revoked key is never checked"
    );

    let expired = KeyFixture::new(None).await?;
    expired.claim().await?.ok_or("claimable")?;
    query("UPDATE provider_key SET keeper_until = clock_timestamp() - interval '1 second' WHERE id = $1")
        .bind(expired.id)
        .execute(&expired.pool)
        .await?;
    assert!(
        expired.claim().await?.is_some(),
        "an expired lease is claimable again"
    );
    Ok(())
}

#[tokio::test]
async fn each_outcome_records_only_what_it_proves_and_releases_the_key() -> TestResult {
    let models = json!([{"id": "new", "displayName": null, "efforts": []}]);
    let empty = json!([]);
    let malformed = json!([{"id":"bad"}]);
    for (outcome, expected) in [
        (
            KeyCheckOutcome::Valid {
                models: Some(&models),
            },
            row(models.clone(), &["verified_now", "checked"]),
        ),
        (
            KeyCheckOutcome::Valid {
                models: Some(&empty),
            },
            row(old_models(), &["verified_now", "checked"]),
        ),
        (
            KeyCheckOutcome::Valid {
                models: Some(&malformed),
            },
            row(old_models(), &["verified_now", "checked"]),
        ),
        (
            KeyCheckOutcome::Rejected,
            row(old_models(), &["verified_before", "rejected", "checked"]),
        ),
        (
            KeyCheckOutcome::Unavailable,
            row(old_models(), &["verified_before", "checked"]),
        ),
    ] {
        let key = KeyFixture::new(Some("7 hours")).await?;
        query("UPDATE provider_key SET verified_at = now() - interval '2 days', check_requested_at = now(), models_refreshed_at = '2020-01-01T00:00:00Z'  WHERE id = $1")
            .bind(key.id)
            .execute(&key.pool)
            .await?;
        let claimed = key.claim().await?.ok_or("claimable")?;
        assert_eq!(
            record_key_check(&key.pool, &claimed, outcome).await?,
            RecordedKeyCheck::Recorded
        );
        assert_eq!(key.row().await?, expected);
        let changed: bool = query_scalar(
            "SELECT models_refreshed_at > '2020-01-01T00:00:00Z' FROM provider_key WHERE id = $1",
        )
        .bind(key.id)
        .fetch_one(&key.pool)
        .await?;
        assert_eq!(changed, expected.models == models);
    }
    Ok(())
}

#[tokio::test]
async fn an_accepted_check_clears_an_earlier_rejection() -> TestResult {
    let key = KeyFixture::new(None).await?;
    query("UPDATE provider_key SET rejected_at = now() WHERE id = $1")
        .bind(key.id)
        .execute(&key.pool)
        .await?;
    let claimed = key.claim().await?.ok_or("claimable")?;
    record_key_check(&key.pool, &claimed, KeyCheckOutcome::Valid { models: None }).await?;
    assert_eq!(
        key.row().await?,
        row(old_models(), &["verified_now", "checked"])
    );
    Ok(())
}

#[tokio::test]
async fn a_lost_lease_records_nothing() -> TestResult {
    let key = KeyFixture::new(None).await?;
    let slow = key.claim().await?.ok_or("claimable")?;
    query("UPDATE provider_key SET keeper_until = clock_timestamp() - interval '1 second' WHERE id = $1")
        .bind(key.id)
        .execute(&key.pool)
        .await?;
    let other = key.claim().await?.ok_or("claimable after expiry")?;
    let before = key.row().await?;

    assert_eq!(
        record_key_check(
            &key.pool,
            &slow,
            KeyCheckOutcome::Valid {
                models: Some(&json!([{"id":"stale","displayName":null,"efforts":[]}]))
            }
        )
        .await?,
        RecordedKeyCheck::LeaseLost
    );
    assert_eq!(key.row().await?, before);
    assert_eq!(
        record_key_check(&key.pool, &other, KeyCheckOutcome::Rejected).await?,
        RecordedKeyCheck::Recorded
    );

    let revoked = KeyFixture::new(None).await?;
    let claimed = revoked.claim().await?.ok_or("claimable")?;
    provider_keys::revoke(&revoked.pool, &revoked.name).await?;
    assert_eq!(
        record_key_check(&revoked.pool, &claimed, KeyCheckOutcome::Rejected).await?,
        RecordedKeyCheck::LeaseLost
    );
    assert!(!revoked.row().await?.flags.contains(&"rejected".to_owned()));
    Ok(())
}

#[tokio::test]
async fn an_admin_check_request_is_idempotent_and_refused_for_unknown_or_revoked_keys() -> TestResult
{
    let key = KeyFixture::new(Some("1 hour")).await?;
    for _ in 0..2 {
        assert_eq!(
            provider_keys::request_check(&key.pool, &key.name).await?,
            RequestCheck::Requested
        );
    }
    assert!(key.row().await?.flags.contains(&"requested".to_owned()));
    assert_eq!(
        provider_keys::request_check(&key.pool, "no-such-key").await?,
        RequestCheck::NotFound
    );
    provider_keys::revoke(&key.pool, &key.name).await?;
    assert!(!key.row().await?.flags.contains(&"requested".to_owned()));
    assert_eq!(
        provider_keys::request_check(&key.pool, &key.name).await?,
        RequestCheck::NotFound
    );
    Ok(())
}

#[tokio::test]
async fn a_run_that_the_provider_refused_queues_a_check_of_its_own_key() -> TestResult {
    let key = KeyFixture::new(Some("1 hour")).await?;
    let fixture = Fixture::new(16, None).await?;
    query("UPDATE profile_revision SET credential_ref = $2, deadline_ms = 10000 WHERE profile_id = $1 AND revision = 1")
        .bind(&fixture.profile.0)
        .bind(format!("apikey:{}", key.name))
        .execute(&fixture.pool)
        .await?;
    assert!(matches!(
        crate::run_messages::admit(&fixture, 10000).await?,
        patina_store::runs::AcceptRunOutcome::Accepted(_)
    ));
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 2,
        provider_key_id: Some(key.seal.clone()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let claimed = claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.id.0)),
        60_000,
        60_000,
    )
    .await?
    .ok_or("expected the run to be claimed")?;

    assert!(!key.row().await?.flags.contains(&"requested".to_owned()));
    request_key_check_for_run(&fixture.pool, claimed.fence).await?;
    assert!(key.row().await?.flags.contains(&"requested".to_owned()));
    finish_run(&fixture.pool, claimed.fence, Finished::Cancelled).await?;
    Ok(())
}

#[tokio::test]
async fn admin_lists_carry_the_latest_model_call_per_credential() -> TestResult {
    let key = KeyFixture::new(Some("1 hour")).await?;
    let unused = KeyFixture::new(Some("1 hour")).await?;
    let account = format!("used-{}", Uuid::now_v7());
    let account_id: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider) VALUES ($1, 'chatgpt') RETURNING id",
    )
    .bind(&account)
    .fetch_one(&key.pool)
    .await?;
    for (credential, kind, ago) in [
        (key.id, "api_key", "3 hours"),
        (key.id, "api_key", "1 hour"),
        (account_id, "subscription", "2 hours"),
    ] {
        query(
            "INSERT INTO operator_model_call (application_id, tenant_id, run_id, attempt_id,
                    started_at, provider, model, credential_kind, credential_id)
             VALUES (uuidv7(), 't', uuidv7(), uuidv7(), now() - $1::interval, 'openai', 'm', $2, $3)",
        )
        .bind(ago)
        .bind(kind)
        .bind(credential)
        .execute(&key.pool)
        .await?;
    }

    let keys = provider_keys::list(&key.pool).await?;
    let used_at = |id| {
        keys.iter()
            .find(|row| row.id == id)
            .map(|row| row.last_used_at)
    };
    let hour_ago = used_at(key.id)
        .flatten()
        .ok_or("used key has no last use")?;
    assert!(hour_ago < chrono::Utc::now() - chrono::TimeDelta::minutes(59));
    assert!(hour_ago > chrono::Utc::now() - chrono::TimeDelta::minutes(61));
    assert_eq!(used_at(unused.id), Some(None));

    let accounts = subscriptions::list(&key.pool).await?;
    let subscription = accounts
        .iter()
        .find(|row| row.name == account)
        .ok_or("account missing")?;
    assert!(subscription.last_used_at.is_some());
    Ok(())
}

#[tokio::test]
async fn an_admin_refresh_request_needs_an_active_account() -> TestResult {
    let pool = test_pool().await?;
    let name = format!("refresh-{}", Uuid::now_v7());
    query("INSERT INTO subscription_account (name, provider) VALUES ($1, 'chatgpt')")
        .bind(&name)
        .execute(&pool)
        .await?;
    assert_eq!(
        subscriptions::request_refresh(&pool, &name).await?,
        RequestRefresh::NotActive
    );
    query("UPDATE subscription_account SET status = 'active', sealed_auth = 'sealed'::bytea WHERE name = $1")
        .bind(&name)
        .execute(&pool)
        .await?;
    for _ in 0..2 {
        assert_eq!(
            subscriptions::request_refresh(&pool, &name).await?,
            RequestRefresh::Requested
        );
    }
    let requested: bool = query_scalar(
        "SELECT refresh_requested_at IS NOT NULL FROM subscription_account WHERE name = $1",
    )
    .bind(&name)
    .fetch_one(&pool)
    .await?;
    assert!(requested);
    assert_eq!(
        subscriptions::request_refresh(&pool, "no-such-account").await?,
        RequestRefresh::NotFound
    );
    Ok(())
}

#[tokio::test]
async fn compatible_base_url_survives_replace_and_revoke_and_db_rejects_mismatches() -> TestResult {
    let pool = test_pool().await?;
    let name = format!("compat-{}", Uuid::now_v7());
    let base_url = "http://127.0.0.1:8080/v1";
    let secret = |hint: &str, models: serde_json::Value| provider_keys::VerifiedSecret {
        sealed: b"sealed".to_vec(),
        key_id: "key-1",
        hint: hint.to_owned(),
        models,
    };

    let provider_keys::CreateProviderKey::Created(created) = provider_keys::create(
        &pool,
        &name,
        "openai_compatible",
        Some(base_url),
        secret(
            "1111",
            json!([{"id":"qwen4@gpu0","displayName":null,"efforts":[]}]),
        ),
    )
    .await?
    else {
        return Err("expected created key".into());
    };
    assert_eq!(created.base_url.as_deref(), Some(base_url));
    let target = provider_keys::target(&pool, &name)
        .await?
        .ok_or("missing key target")?;
    assert_eq!(
        (target.provider.as_str(), target.base_url.as_deref()),
        ("openai_compatible", Some(base_url))
    );

    let replaced = provider_keys::replace(
        &pool,
        &name,
        secret(
            "2222",
            json!([{"id":"qwen4@gpu0","displayName":null,"efforts":[]}]),
        ),
    )
    .await?
    .ok_or("missing replaced key")?;
    assert_eq!(replaced.base_url.as_deref(), Some(base_url));

    provider_keys::revoke(&pool, &name).await?;
    let after_revoke = provider_keys::target(&pool, &name)
        .await?
        .ok_or("missing revoked target")?;
    assert_eq!(after_revoke.base_url.as_deref(), Some(base_url));

    for (provider, url) in [("openai_compatible", None), ("openai", Some(base_url))] {
        let bad = format!("mismatch-{}", Uuid::now_v7());
        let err = query(
            "INSERT INTO provider_key (name, provider, base_url, hint, key_id, sealed_secret, updated_at)
             VALUES ($1, $2, $3, '1111', 'key-1', 'sealed', now())",
        )
        .bind(&bad)
        .bind(provider)
        .bind(url)
        .execute(&pool)
        .await;
        assert!(
            err.is_err(),
            "database must reject provider={provider} with base_url={url:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn compatible_refresh_and_replace_keep_last_reported_window_only_for_compatible_keys()
-> TestResult {
    let pool = test_pool().await?;
    let with_window = json!([{
        "id": "qwen4@gpu0",
        "displayName": null,
        "efforts": [],
        "capabilities": {"contextWindow": 131_072}
    }]);
    let without_window = json!([{
        "id": "qwen4@gpu0",
        "displayName": null,
        "efforts": [],
        "capabilities": {"maxContextWindow": 262_144}
    }]);

    for (provider, base_url, expect_kept) in [
        (
            "openai_compatible",
            Some("http://127.0.0.1:8080/v1"),
            Some(131_072),
        ),
        ("anthropic", None, None),
    ] {
        let keeper_name = format!("keep-{}", Uuid::now_v7());
        let seal = format!("seal-{}", Uuid::now_v7());
        let provider_keys::CreateProviderKey::Created(created) = provider_keys::create(
            &pool,
            &keeper_name,
            provider,
            base_url,
            provider_keys::VerifiedSecret {
                sealed: b"sealed".to_vec(),
                key_id: &seal,
                hint: "1111".into(),
                models: with_window.clone(),
            },
        )
        .await?
        else {
            return Err("expected created key".into());
        };
        provider_keys::request_check(&pool, &keeper_name).await?;
        let claimed = claim_key_check(&pool, &seal).await?.ok_or("claimable")?;
        assert_eq!(claimed.base_url.as_deref(), base_url);
        assert_eq!(
            record_key_check(
                &pool,
                &claimed,
                KeyCheckOutcome::Valid {
                    models: Some(&without_window)
                }
            )
            .await?,
            RecordedKeyCheck::Recorded
        );
        let stored: serde_json::Value =
            query_scalar("SELECT models FROM provider_key WHERE id = $1")
                .bind(created.id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(
            stored[0]["capabilities"]["contextWindow"].as_u64(),
            expect_kept,
            "keeper path for {provider}"
        );

        let replace_name = format!("repl-{}", Uuid::now_v7());
        let provider_keys::CreateProviderKey::Created(_) = provider_keys::create(
            &pool,
            &replace_name,
            provider,
            base_url,
            provider_keys::VerifiedSecret {
                sealed: b"sealed".to_vec(),
                key_id: &seal,
                hint: "1111".into(),
                models: with_window.clone(),
            },
        )
        .await?
        else {
            return Err("expected created key".into());
        };
        let replaced = provider_keys::replace(
            &pool,
            &replace_name,
            provider_keys::VerifiedSecret {
                sealed: b"sealed-2".to_vec(),
                key_id: &seal,
                hint: "2222".into(),
                models: without_window.clone(),
            },
        )
        .await?
        .ok_or("missing replaced key")?;
        assert_eq!(
            replaced.models[0]["capabilities"]["contextWindow"].as_u64(),
            expect_kept,
            "replace path for {provider}"
        );
    }
    Ok(())
}
