use super::*;

#[tokio::test]
async fn only_one_keeper_claims_an_account_and_a_stale_lease_cannot_release_it() -> TestResult {
    let (fixture, _, id) = subscription(Utc::now() - chrono::Duration::minutes(1)).await?;
    let (first, second) = tokio::join!(
        claim_subscription_chore(&fixture.pool, Some(id)),
        claim_subscription_chore(&fixture.pool, Some(id)),
    );
    let ((Some(SubscriptionChore::Refresh(lease, _)), None)
    | (None, Some(SubscriptionChore::Refresh(lease, _)))) = (first?, second?)
    else {
        panic!("expected exactly one keeper lease");
    };
    query("UPDATE subscription_account SET keeper_until = clock_timestamp() - interval '1 second' WHERE id = $1")
        .bind(id)
        .execute(&fixture.pool)
        .await?;
    let Some(SubscriptionChore::Refresh(replacement, _)) =
        claim_subscription_chore(&fixture.pool, Some(id)).await?
    else {
        panic!("expired lease was not reclaimable");
    };
    release_subscription_chore(&fixture.pool, &lease).await?;
    let held: Uuid = query_scalar("SELECT keeper_lease FROM subscription_account WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(held, replacement.token);
    release_subscription_chore(&fixture.pool, &replacement).await?;
    Ok(())
}

#[tokio::test]
async fn keeper_refresh_unblocks_run_and_preserves_rotated_token_and_unknown_fields() -> TestResult
{
    let (fixture, key, id) = subscription(Utc::now() - chrono::Duration::minutes(1)).await?;
    let access = jwt(Utc::now() + chrono::Duration::hours(1));
    let expected = access.clone();
    let backend = Server::start(move |request, _| {
        if request.headers().get("authorization").is_none_or(|header| {
            header.as_bytes() != format!("Bearer {expected}").as_bytes()
        }) {
            return response(StatusCode::UNAUTHORIZED, "application/json", "{}");
        }
        match request.uri().path() {
            "/responses" => success_response(),
            "/models" => response(
                StatusCode::OK,
                "application/json",
                r#"{"models":[{"slug":"gpt-5.5","display_name":"GPT-5.5","visibility":"list","supported_reasoning_levels":[{"effort":"high"}]}]}"#,
            ),
            "/wham/usage" => response(
                StatusCode::OK,
                "application/json",
                r#"{"plan_type":"pro","rate_limit":{"allowed":true,"primary_window":{"used_percent":14,"limit_window_seconds":18000,"reset_at":1893456000}}}"#,
            ),
            _ => response(StatusCode::NOT_FOUND, "application/json", "{}"),
        }
    })
    .await;
    let issuer = Server::start(move |request, body| {
        if request.uri().path() != "/oauth/token"
            || !String::from_utf8_lossy(&body).contains("refresh_token=original-refresh")
        {
            return response(StatusCode::BAD_REQUEST, "text/plain", "unexpected request");
        }
        response(
            StatusCode::OK,
            "application/json",
            json!({
                "access_token": access,
                "refresh_token": "rotated-refresh",
                "expires_in": 3600,
            })
            .to_string(),
        )
    })
    .await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&issuer.base)?,
        backend.client(),
    );
    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(Arc::clone(&key), backends(backend.client()));
    let row = Box::pin(run_subscription(&fixture, worker, run, async {
        wait_for_refresh_request(&fixture, id).await?;
        keeper.tick(Some(id), &CancellationToken::new()).await?;
        Ok(())
    }))
    .await?;
    assert_subscription_success(&fixture, run, row, (2, 1)).await?;
    let (sealed, account, renewed): (Vec<u8>, String, bool) = sqlx::query_as(
        "SELECT sealed_auth, provider_account_id,
                access_expires_at > clock_timestamp() AND refreshed_at IS NOT NULL
                    AND models_refreshed_at IS NOT NULL AND refresh_requested_at IS NULL AND keeper_lease IS NULL
         FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(account, "test-account");
    assert!(renewed);
    let file: Value = serde_json::from_slice(&key.open(&fixture.profile.0, &sealed)?)?;
    let refresh_rotated = file["tokens"]["refresh_token"] == "rotated-refresh";
    let id_preserved = file["tokens"]["id_token"] == "original-id";
    assert!(refresh_rotated && id_preserved);
    assert_eq!(file["tokens"]["future_token_field"], json!(["keep me"]));
    assert_eq!(file["future_root_field"], json!({"keep": true}));
    assert_ne!(file["last_refresh"], "2026-01-01T00:00:00Z");
    let (plan, limits, models) = metadata(&fixture, id).await?;
    assert_eq!(plan.as_deref(), Some("pro"));
    assert_eq!(
        models,
        json!([{"id":"gpt-5.5","displayName":"GPT-5.5","efforts":["high"], "capabilities":{"thinkingSupported":true,"thinkingMode":"level","reasoningEfforts":["high"]}}])
    );
    DateTime::parse_from_rfc3339(limits["checkedAt"].as_str().unwrap())?;
    assert_eq!(
        limits,
        json!({
            "primary":{"usedPercent":14.0,"windowMinutes":300,"resetsAt":"2030-01-01T00:00:00.000Z"},
            "secondary":null,"ordinaryUsageAllowed":true,"checkedAt":limits["checkedAt"],
        })
    );
    Ok(())
}

async fn metadata(fixture: &Fixture, id: Uuid) -> TestResult<(Option<String>, Value, Value)> {
    Ok(sqlx::query_as(
        "SELECT plan_type, rate_limits, models FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?)
}

#[tokio::test]
async fn refresh_preserves_metadata_when_the_backend_cannot_read_it() -> TestResult {
    let (fixture, key, id) = subscription(Utc::now() - chrono::Duration::minutes(1)).await?;
    let limits = json!({"primary":null,"secondary":null,"ordinaryUsageAllowed":false,"checkedAt":"2026-01-01T00:00:00.000Z"});
    let models = json!([{"id":"previous","displayName":null,"efforts":[]}]);
    query("UPDATE subscription_account SET plan_type = 'plus', rate_limits = $2, models = $3, models_refreshed_at = '2020-01-01T00:00:00Z' WHERE id = $1")
        .bind(id)
        .bind(&limits)
        .bind(&models)
        .execute(&fixture.pool)
        .await?;
    let access = jwt(Utc::now() + chrono::Duration::hours(1));
    let (issuer, calls) = refresh_issuer(access).await;
    let backend =
        Server::start(|_, _| response(StatusCode::BAD_GATEWAY, "application/json", "{}")).await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        key,
        ChatGptAuth::with_issuer(&issuer.base)?,
        backend.client(),
    );
    assert!(keeper.tick(Some(id), &CancellationToken::new()).await?);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        metadata(&fixture, id).await?,
        (Some("plus".to_owned()), limits, models)
    );
    let refreshed: bool = query_scalar(
        "SELECT access_expires_at > clock_timestamp() AND keeper_lease IS NULL AND models_refreshed_at = '2020-01-01T00:00:00Z'
         FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(refreshed);
    Ok(())
}

async fn login_and_refresh_issuer(approval: Arc<AtomicBool>) -> Server {
    Server::start(move |request, body| {
        let (status, body) = match request.uri().path() {
            "/api/accounts/deviceauth/usercode" => (
                StatusCode::OK,
                json!({
                    "device_auth_id": "test-device-id",
                    "user_code": "TEST-CODE",
                    "interval": 1,
                }),
            ),
            "/api/accounts/deviceauth/token" if approval.load(Ordering::Acquire) => (
                StatusCode::OK,
                json!({
                    "authorization_code": "test-approval",
                    "code_verifier": "test-verifier",
                }),
            ),
            "/api/accounts/deviceauth/token" => (StatusCode::FORBIDDEN, json!({})),
            "/oauth/token" => (
                StatusCode::OK,
                json!({
                    "access_token": jwt(Utc::now() + chrono::Duration::hours(1)),
                    "refresh_token": if String::from_utf8_lossy(&body).contains("grant_type=refresh_token") {
                        "renewed-refresh"
                    } else {
                        "new-login-refresh"
                    },
                    "id_token": format!("e30.{}.fixture", URL_SAFE_NO_PAD.encode(
                        json!({"https://api.openai.com/auth": {"chatgpt_plan_type": "plus"}}).to_string()
                    )),
                    "expires_in": 3600,
                }),
            ),
            _ => (StatusCode::NOT_FOUND, json!({})),
        };
        response(status, "application/json", body.to_string())
    })
    .await
}

#[tokio::test]
async fn keeper_refreshes_another_account_before_device_login_finishes() -> TestResult {
    let (fixture, key, refresh_id) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let login_name = format!("login-{}", Uuid::now_v7());
    let id: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider, provider_account_id, models, models_refreshed_at)
         VALUES ($1, 'chatgpt', 'previous-account', $2, now()) RETURNING id",
    )
    .bind(&login_name)
    .bind(json!([{"id":"previous","displayName":null,"efforts":[]}]))
    .fetch_one(&fixture.pool)
    .await?;
    let approved = Arc::new(AtomicBool::new(false));
    let issuer = login_and_refresh_issuer(Arc::clone(&approved)).await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&issuer.base)?,
        issuer.client(),
    );
    let stop = CancellationToken::new();
    let approve_when_published = async {
        loop {
            let published: (Option<String>, Option<String>, Option<bool>) = sqlx::query_as(
                "SELECT login_user_code, login_url, login_expires_at > clock_timestamp()
                 FROM subscription_account WHERE id = $1",
            )
            .bind(id)
            .fetch_one(&fixture.pool)
            .await
            .unwrap();
            if let (Some(code), Some(url), Some(true)) = published {
                assert_eq!(code, "TEST-CODE");
                assert_eq!(url, format!("{}/codex/device", issuer.base));
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        query("UPDATE subscription_account SET refresh_requested_at = now() WHERE id = $1")
            .bind(refresh_id)
            .execute(&fixture.pool)
            .await?;
        loop {
            let sealed: Vec<u8> =
                query_scalar("SELECT sealed_auth FROM subscription_account WHERE id = $1")
                    .bind(refresh_id)
                    .fetch_one(&fixture.pool)
                    .await?;
            let file: Value = serde_json::from_slice(&key.open(&fixture.profile.0, &sealed)?)?;
            if file["tokens"]["refresh_token"] == "renewed-refresh" {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        approved.store(true, Ordering::Release);
        while !query_scalar::<_, bool>(
            "SELECT status = 'active' FROM subscription_account WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&fixture.pool)
        .await?
        {
            sleep(Duration::from_millis(20)).await;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let ((), result) = tokio::join!(keeper.run(stop.clone()), async {
        let result = timeout(Duration::from_secs(20), approve_when_published).await;
        stop.cancel();
        result
    });
    result??;
    let sealed: Vec<u8> = query_scalar(
        "SELECT sealed_auth FROM subscription_account
         WHERE id = $1 AND status = 'active' AND provider_account_id = 'test-account'
           AND models = '[]'::jsonb AND models_refreshed_at IS NULL AND plan_type = 'plus'
           AND login_user_code IS NULL AND login_url IS NULL
           AND login_expires_at IS NULL AND keeper_lease IS NULL",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    let file: Value = serde_json::from_slice(&key.open(&login_name, &sealed)?)?;
    let saved_token = file["tokens"]["refresh_token"] == "new-login-refresh";
    assert!(saved_token);
    assert!(file["last_refresh"].is_string());
    Ok(())
}
