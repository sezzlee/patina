use super::*;

async fn retry_after_run(header: String, deadline: i32, automatic: bool) -> TestResult {
    let (fixture, key, account) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let calls = Arc::new(AtomicUsize::new(0));
    let server_calls = Arc::clone(&calls);
    let backend = Server::start(move |request, _| {
        assert_eq!(request.uri().path(), "/responses");
        if server_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .header("Retry-After", &header)
                .body(Full::new(Bytes::new()))
                .unwrap()
        } else {
            success_response()
        }
    })
    .await;
    let run = fixture.enqueue(deadline).await?;
    let worker = fixture
        .worker()
        .with_subscription(key, backends(backend.client()));
    let started = std::time::Instant::now();
    let row = run_subscription(&fixture, worker, run, async {
        if !automatic {
            loop {
                if fixture
                    .events(run)
                    .await?
                    .iter()
                    .any(|(_, _, e)| e["limit"]["reason"] == "rate_limit")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(
                patina_store::limit_waits::resume_with_authority(
                    &fixture.pool,
                    fixture.scope(),
                    run,
                    "probe",
                    patina_contracts::v1::ResumeRunRequest::default(),
                    patina_store::limit_waits::Authority::Operator
                )
                .await?,
                patina_store::limit_waits::Resume::Accepted
            );
        }
        Ok(())
    })
    .await?;
    let elapsed = started.elapsed();
    let stored: (DateTime<Utc>, String) = sqlx::query_as(
        "SELECT lim.cooldown_until, lim.cooldown_reason FROM provider_credential_limit mapped
         JOIN provider_limit_scope lim ON lim.id = mapped.scope_id
         WHERE mapped.subscription_account_id = $1",
    )
    .bind(account)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(stored.1, "provider_rate_limited");
    let attempts: i64 = query_scalar("SELECT count(*) FROM attempt WHERE run_id = $1")
        .bind(run.0)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(attempts, 2);
    if automatic {
        assert!(elapsed >= Duration::from_secs(5));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_subscription_success(&fixture, run, row, (2, 1)).await?;
    } else {
        assert!(stored.0 > Utc::now() + chrono::Duration::seconds(5));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_subscription_success(&fixture, run, row, (2, 1)).await?;
    }
    Ok(())
}

#[tokio::test]
async fn retry_after_seconds_waits_and_succeeds_on_the_same_run() -> TestResult {
    // The wait outlasts the execution limit, so success shows it is not charged as
    // execution time; the limit still leaves room for both attempts under CI load.
    retry_after_run("5".into(), 4_000, true).await
}

#[tokio::test]
async fn retry_after_http_date_allows_an_explicit_retry_before_reset() -> TestResult {
    let reset = Utc::now() + chrono::Duration::seconds(60);
    retry_after_run(
        reset.format("%a, %d %b %Y %H:%M:%S GMT").to_string(),
        8_000,
        false,
    )
    .await
}

#[tokio::test]
async fn refresh_clears_the_window_cooldown_and_preserves_a_concurrent_429() -> TestResult {
    let (fixture, _, id) = subscription(Utc::now() - chrono::Duration::minutes(1)).await?;
    let reset = Utc::now() + chrono::Duration::hours(1);
    let retry_after = Utc::now() + chrono::Duration::minutes(30);
    let mut shared_scope = None;
    for allowed in [false, true] {
        query("UPDATE subscription_account SET refresh_requested_at = now() WHERE id = $1")
            .bind(id)
            .execute(&fixture.pool)
            .await?;
        let Some(SubscriptionChore::Refresh(lease, stored)) =
            claim_subscription_chore(&fixture.pool, Some(id)).await?
        else {
            return Err("keeper refresh lease expected".into());
        };
        let limits = json!({
            "ordinaryUsageAllowed": allowed,
            "primary": {"usedPercent": if allowed { 20 } else { 100 }, "resetsAt": reset.to_rfc3339()},
            "secondary": {"usedPercent": 20, "resetsAt": (reset + chrono::Duration::days(6)).to_rfc3339()},
        });
        let refresh = record_subscription_refresh(
            &fixture.pool,
            &lease,
            SignInUpdate {
                sealed_auth: &stored.sealed_auth,
                expires_at: reset,
                account_id: "test-account",
                plan_type: None,
            },
            SubscriptionMetadata {
                rate_limits: Some(&limits),
                models: None,
            },
        );
        if allowed {
            let shared: Uuid = query_scalar(
                "INSERT INTO provider_limit_scope (max_concurrent) VALUES (1) RETURNING id",
            )
            .fetch_one(&fixture.pool)
            .await?;
            query("UPDATE provider_credential_limit SET shared_scope_id = $2 WHERE subscription_account_id = $1")
                .bind(id).bind(shared).execute(&fixture.pool).await?;
            shared_scope = Some(shared);
            let record_429 = query(
                "UPDATE provider_limit_scope AS lim SET cooldown_until = $2,
                   cooldown_reason = 'provider_rate_limited' FROM provider_credential_limit mapped
                 WHERE lim.id IN (mapped.scope_id, mapped.shared_scope_id)
                   AND mapped.subscription_account_id = $1",
            )
            .bind(id)
            .bind(retry_after)
            .execute(&fixture.pool);
            let (refreshed, limited) = tokio::join!(refresh, record_429);
            refreshed?;
            assert_eq!(limited?.rows_affected(), 2);
        } else {
            refresh.await?;
        }
        let cooldown: (Option<DateTime<Utc>>, Option<DateTime<Utc>>) = sqlx::query_as(
            "SELECT lim.subscription_window_until, lim.cooldown_until
             FROM provider_credential_limit mapped JOIN provider_limit_scope lim ON lim.id = mapped.scope_id
             WHERE mapped.subscription_account_id = $1",
        ).bind(id).fetch_one(&fixture.pool).await?;
        assert_eq!(
            (
                cooldown.0.map(|t| t.timestamp()),
                cooldown.1.map(|t| t.timestamp())
            ),
            if allowed {
                (None, Some(retry_after.timestamp()))
            } else {
                (Some(reset.timestamp()), None)
            }
        );
    }
    let shared: (Option<DateTime<Utc>>, DateTime<Utc>) = sqlx::query_as(
        "SELECT subscription_window_until, cooldown_until FROM provider_limit_scope WHERE id = $1",
    )
    .bind(shared_scope)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(shared.0, None);
    assert_eq!(shared.1.timestamp(), retry_after.timestamp());
    Ok(())
}

#[tokio::test]
async fn openai_429_reaches_the_worker_before_the_provider_can_retry() -> TestResult {
    use oi_kit_providers::api_client::{ApiClient, AuthMethod};
    use patina_providers::OpenAiRunProvider;

    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claim = fixture.claim().await?;
    let calls = Arc::new(AtomicUsize::new(0));
    let server_calls = Arc::clone(&calls);
    let backend = Server::start(move |request, _| {
        assert_eq!(request.uri().path(), "/v1/responses");
        if server_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .header("Retry-After", "1")
                .body(Full::new(Bytes::from_static(
                    br#"{"error":{"message":"fixture"}}"#,
                )))
                .unwrap()
        } else {
            success_response()
        }
    })
    .await;
    let client = ApiClient::with_timeout_and_tls(
        backend.base.clone(),
        AuthMethod::BearerToken("fixture".into()),
        Duration::from_secs(2),
        None,
    )?;
    let provider = OpenAiRunProvider::new(client);
    let worker = fixture.worker();
    worker
        .supervise(&claim, &CancellationToken::new(), |agent| async move {
            agent
                .execute(crate::agent::ModelSource::ApiKey(&provider))
                .await
        })
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.events(run).await?.last().unwrap().2["limit"]["reason"],
        "rate_limit"
    );
    let stored: String = query_scalar(
        "SELECT lim.cooldown_reason FROM provider_credential_limit mapped
         JOIN provider_limit_scope lim ON lim.id = mapped.scope_id
         JOIN attempt a ON a.provider_key_id = mapped.provider_key_id
         WHERE a.run_id = $1",
    )
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(stored, "provider_rate_limited");
    Ok(())
}
