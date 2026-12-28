use super::*;

async fn assert_antigravity_sign_in_was_refreshed(
    fixture: &Fixture,
    key: &SubscriptionKey,
    id: Uuid,
) -> TestResult {
    let (name, sealed_auth): (String, Vec<u8>) =
        query_as("SELECT name, sealed_auth FROM subscription_account WHERE id = $1")
            .bind(id)
            .fetch_one(&fixture.pool)
            .await?;
    let plaintext = key.open(&name, &sealed_auth)?;
    let sign_in: Value = serde_json::from_slice(&plaintext)?;
    assert_eq!(sign_in["access_token"], "fake-refreshed-access");
    assert_eq!(sign_in["refresh_token"], "fake-refresh");
    assert_eq!(
        sign_in["project_id"], "fake-project",
        "a refresh discovers the project sign-in fell back from"
    );
    assert_eq!(sign_in["email"], "fake-user@example.invalid");
    assert!(sign_in.get("project_unconfirmed").is_none());
    Ok(())
}

async fn assert_antigravity_catalog_carries_per_model_quota(
    fixture: &Fixture,
    id: Uuid,
) -> TestResult {
    let (models, limits): (Value, Option<Value>) =
        query_as("SELECT models, rate_limits FROM subscription_account WHERE id = $1")
            .bind(id)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(
        models,
        json!([
            {
                "id": "claude-sonnet-4-6", "displayName": null, "efforts": [],
                "quota": {"remainingPercent": 0, "resetsAt": null},
            },
            {"id": "gemini-3-flash", "displayName": null, "efforts": [], "quota": null},
            {
                "id": "gemini-3-pro", "displayName": "Gemini 3 Pro", "efforts": [],
                "quota": {"remainingPercent": 62.5, "resetsAt": "2026-12-16T20:00:00.000Z"},
            },
        ])
    );
    assert_eq!(
        limits, None,
        "per-model quota must not put the whole account in cooldown"
    );
    Ok(())
}

#[tokio::test]
async fn antigravity_paste_login_retries_bad_callback_then_signs_in_and_refreshes() -> TestResult {
    // Cloud Code is down when the account signs in, so the project is only a fallback until
    // the first refresh discovers it.
    let fixture = Fixture::new(Some("antigravity:")).await?;
    let name = fixture.profile.0.clone();
    let id: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider) VALUES ($1, 'antigravity') RETURNING id",
    )
    .bind(&name)
    .fetch_one(&fixture.pool)
    .await?;
    let key = test_key()?;
    let exchanges = Arc::new(AtomicUsize::new(0));
    let server = Server::start({
        let exchanges = Arc::clone(&exchanges);
        move |request, body| antigravity_reply(request.uri().path(), &body, &exchanges)
    })
    .await;
    let auth = AntigravityAuth::with_test_endpoints(
        "fake-client-id".into(),
        "fake-client-secret".into(),
        &server.base,
        &[&server.base],
    )?;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&server.base)?,
        server.client(),
    )
    .with_antigravity_models(
        patina_providers::antigravity::AntigravityBackend::with_test_bases(&[&server.base])?,
    )
    .with_antigravity(Some(auth));
    let shutdown = CancellationToken::new();
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let (url, sealed): (String, Vec<u8>) =
        query_as("SELECT login_url, login_sealed_pending FROM subscription_account WHERE id = $1")
            .bind(id)
            .fetch_one(&fixture.pool)
            .await?;
    let state = url::Url::parse(&url)?
        .query_pairs()
        .find(|(key, _)| key == "state")
        .ok_or("missing OAuth state")?
        .1
        .into_owned();
    assert!(
        !sealed
            .windows(state.len())
            .any(|bytes| bytes == state.as_bytes())
    );
    assert_eq!(
        submit_login_callback(&fixture.pool, &name, "code=fake-code&state=wrong-state").await?,
        SubmitLoginCallback::Accepted,
    );
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let still_open: bool = query_scalar(
        "SELECT status = 'awaiting_login' AND login_url = $2 AND login_callback IS NULL
            AND login_expires_at > clock_timestamp() FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .bind(&url)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(still_open);
    assert_eq!(exchanges.load(std::sync::atomic::Ordering::Relaxed), 0);

    let callback = format!("http://localhost:51121/oauth-callback?code=fake-code&state={state}");
    assert_eq!(
        submit_login_callback(&fixture.pool, &name, &callback).await?,
        SubmitLoginCallback::Accepted
    );
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let cleared: bool = query_scalar(
        "SELECT status = 'active' AND provider_account_id <> 'fake-project'
            AND login_kind IS NULL AND login_url IS NULL AND login_user_code IS NULL
            AND login_callback IS NULL AND login_sealed_pending IS NULL AND login_expires_at IS NULL
         FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(cleared);
    assert!(keeper.tick(Some(id), &shutdown).await?);
    assert_antigravity_sign_in_was_refreshed(&fixture, &key, id).await?;
    assert_eq!(exchanges.load(std::sync::atomic::Ordering::Relaxed), 2);
    assert_antigravity_catalog_carries_per_model_quota(&fixture, id).await?;

    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(key, mock_backends(&server));
    let row = run_subscription(&fixture, worker, run, async { Ok(()) }).await?;
    assert_subscription_success(&fixture, run, row, (2, 1)).await
}

fn antigravity_reply(path: &str, body: &[u8], exchanges: &AtomicUsize) -> Response<Full<Bytes>> {
    let json = match path {
        "/token" => {
            exchanges.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut form = url::Url::parse("https://example.invalid").unwrap();
            form.set_query(Some(std::str::from_utf8(body).unwrap()));
            let fields: std::collections::HashMap<_, _> = form.query_pairs().into_owned().collect();
            match fields["grant_type"].as_str() {
                "authorization_code" => {
                    assert_eq!(fields["code"], "fake-code");
                    assert_eq!(fields["code_verifier"].len(), 43);
                    json!({"access_token":"fake-access", "refresh_token":"fake-refresh", "expires_in":3600})
                }
                "refresh_token" => {
                    assert_eq!(fields["refresh_token"], "fake-refresh");
                    json!({"access_token":"fake-refreshed-access", "expires_in":3600})
                }
                _ => panic!("unexpected grant"),
            }
        }
        "/oauth2/v1/userinfo" => json!({"email":"fake-user@example.invalid"}),
        "/v1internal:loadCodeAssist"
            if exchanges.load(std::sync::atomic::Ordering::Relaxed) < 2 =>
        {
            return response(StatusCode::SERVICE_UNAVAILABLE, "application/json", "{}");
        }
        "/v1internal:loadCodeAssist" => json!({"projectId":"fake-project"}),
        "/v1internal:fetchAvailableModels" => json!({"models": {
            "gemini-3-pro": {
                "displayName": "Gemini 3 Pro",
                "quotaInfo": {"remainingFraction": 0.625, "resetTime": "2026-12-16T20:00:00Z"},
            },
            "claude-sonnet-4-6": {"quotaInfo": {"remainingFraction": -0.2}},
            "gemini-3-flash": {"quotaInfo": {"resetTime": "2026-12-16T20:00:00Z"}},
        }}),
        "/v1internal:streamGenerateContent" => return antigravity_stream(),
        _ => panic!("unexpected request {path}"),
    };
    response(StatusCode::OK, "application/json", json.to_string())
}

#[tokio::test]
async fn claude_paste_login_signs_in_refreshes_and_runs_as_claude_code() -> TestResult {
    let fixture = Fixture::new(Some("claude:")).await?;
    let name = fixture.profile.0.clone();
    let id: Uuid = query_scalar(
        "INSERT INTO subscription_account (name, provider) VALUES ($1, 'claude') RETURNING id",
    )
    .bind(&name)
    .fetch_one(&fixture.pool)
    .await?;
    let key = test_key()?;
    let server = Server::start(|request, body| claude_reply(request.uri().path(), &body)).await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&server.base)?,
        server.client(),
    )
    .with_claude_models(patina_providers::claude::ClaudeBackend::with_test_base(
        &server.base,
    )?)
    .with_claude(ClaudeAuth::with_test_endpoints(&server.base)?);
    let shutdown = CancellationToken::new();
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let url: String = query_scalar("SELECT login_url FROM subscription_account WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await?;
    let state = url::Url::parse(&url)?
        .query_pairs()
        .find(|(key, _)| key == "state")
        .ok_or("missing OAuth state")?
        .1
        .into_owned();

    assert_eq!(
        submit_login_callback(&fixture.pool, &name, &format!("fake-code#{state}")).await?,
        SubmitLoginCallback::Accepted
    );
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let active: bool = query_scalar(
        "SELECT status = 'active' AND provider_account_id = 'fake-account'
            AND login_kind IS NULL AND login_callback IS NULL
         FROM subscription_account WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(active);
    assert!(keeper.tick(Some(id), &shutdown).await?);
    let sealed_auth: Vec<u8> =
        query_scalar("SELECT sealed_auth FROM subscription_account WHERE id = $1")
            .bind(id)
            .fetch_one(&fixture.pool)
            .await?;
    let sign_in: Value = serde_json::from_slice(&key.open(&name, &sealed_auth)?)?;
    assert_eq!(sign_in["access_token"], "fake-refreshed-access");
    assert_eq!(sign_in["refresh_token"], "fake-rotated-refresh");
    assert_eq!(sign_in["email"], "fake-user@example.invalid");
    let models: Value = query_scalar("SELECT models FROM subscription_account WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(
        models,
        json!([{"id": "claude-fixture-4", "displayName": "Claude Fixture 4", "efforts": [], "quota": null}])
    );
    let limits: Value = query_scalar("SELECT rate_limits FROM subscription_account WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(
        limits["primary"],
        json!({"usedPercent": 12.5, "windowMinutes": 300, "resetsAt": "2026-12-16T20:00:00.000Z"})
    );
    assert_eq!(
        limits["secondary"],
        json!({"usedPercent": 41.5, "windowMinutes": 10080, "resetsAt": "2026-12-20T08:30:00.000Z"})
    );
    assert!(limits["checkedAt"].is_string());

    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(key, mock_backends(&server));
    let row = run_subscription(&fixture, worker, run, async { Ok(()) }).await?;
    assert_subscription_success(&fixture, run, row, (2, 1)).await
}

fn claude_reply(path: &str, body: &[u8]) -> Response<Full<Bytes>> {
    if path == "/api/oauth/usage" {
        return response(
            StatusCode::OK,
            "application/json",
            json!({
                "five_hour": {"utilization": 12.5, "resets_at": "2026-12-16T20:00:00.000000+00:00"},
                "seven_day": {"utilization": 41.5, "resets_at": "2026-12-20T08:30:00+00:00"},
                "seven_day_opus": null,
            })
            .to_string(),
        );
    }
    if path == "/v1/models" {
        return response(
            StatusCode::OK,
            "application/json",
            json!({"data": [
                {"type": "model", "id": "claude-fixture-4", "display_name": "Claude Fixture 4"},
                {"type": "model", "id": "claude-image-1", "display_name": "Image"},
            ]})
            .to_string(),
        );
    }
    let request: Value = serde_json::from_slice(body).unwrap();
    let json = match path {
        "/v1/oauth/token" => match request["grant_type"].as_str() {
            Some("authorization_code") => {
                assert_eq!(request["code"], "fake-code");
                json!({
                    "access_token": "fake-access",
                    "refresh_token": "fake-refresh",
                    "expires_in": 3600,
                    "account": {"uuid": "fake-account", "email_address": "fake-user@example.invalid"},
                })
            }
            Some("refresh_token") => {
                assert_eq!(request["refresh_token"], "fake-refresh");
                json!({
                    "access_token": "fake-refreshed-access",
                    "refresh_token": "fake-rotated-refresh",
                    "expires_in": 3600,
                })
            }
            _ => panic!("unexpected grant"),
        },
        "/v1/messages" => {
            assert_eq!(
                request["messages"][0]["content"][0]["cache_control"]["ttl"],
                "1h"
            );
            assert!(
                request["system"][0]["text"]
                    .as_str()
                    .unwrap()
                    .starts_with("x-anthropic-billing-header:")
            );
            return claude_stream();
        }
        _ => panic!("unexpected request {path}"),
    };
    response(StatusCode::OK, "application/json", json.to_string())
}
