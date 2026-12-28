use super::*;

async fn rejected_request(reject_retry: bool) -> TestResult {
    let expiry = Utc::now() + chrono::Duration::hours(1);
    let (fixture, key, id) = subscription(expiry).await?;
    let original = jwt(expiry);
    let replacement = jwt(expiry + chrono::Duration::hours(1));
    let (issuer, refreshes) = refresh_issuer(replacement.clone()).await;
    let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&attempts);
    let backend = Server::start(move |request, body| {
        if request.uri().path() != "/responses" {
            return response(StatusCode::NOT_FOUND, "application/json", "{}");
        }
        let authorization = &request.headers()["authorization"];
        let is_original = authorization.as_bytes() == format!("Bearer {original}").as_bytes();
        let is_replacement = authorization.as_bytes() == format!("Bearer {replacement}").as_bytes();
        assert!(is_original || is_replacement);
        captured.lock().unwrap().push((is_original, body));
        if is_original || reject_retry {
            response(StatusCode::UNAUTHORIZED, "application/json", "{}")
        } else {
            success_response()
        }
    })
    .await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&issuer.base)?,
        backend.client(),
    );
    let worker = fixture.worker();
    let run = fixture.enqueue(10_000).await?;
    let mut registration = fixture.registration(true).await?;
    registration.subscriptions_resolved = true;
    registration.heartbeat(&fixture.pool, 60_000).await?;
    let claimed = claim_run(
        &fixture.pool,
        &registration,
        Some(fixture.app),
        LEASE,
        QUEUE,
    )
    .await?
    .ok_or("subscription test run was not claimed")?;
    let catalog = super::tool_calls::catalog(false);
    let backend_client = backends(backend.client());
    let stop = CancellationToken::new();
    let source = SubscriptionSource {
        pool: &fixture.pool,
        key: &key,
        provider: SubscriptionProvider::Chatgpt,
        account: &fixture.profile.0,
        fence: claimed.fence,
        backends: &backend_client,
    };
    let tools = &catalog;
    let drive = worker.supervise(&claimed, &stop, |agent| async move {
        agent
            .execute_with_tools(ModelSource::Subscription(source), tools, &NoTools)
            .await
    });
    let refresh = async {
        wait_for_refresh_request(&fixture, id).await?;
        assert!(keeper.tick(Some(id), &CancellationToken::new()).await?);
        Ok::<_, Box<dyn Error>>(())
    };
    let ((), refresh_result) = tokio::join!(drive, refresh);
    refresh_result?;
    let row = fixture.snapshot(run).await?;
    if reject_retry {
        assert_eq!(row.status, "failed");
        assert_eq!(row.failure_code.as_deref(), Some("provider_auth_expired"));
        assert!(
            !fixture
                .events(run)
                .await?
                .iter()
                .any(|(_, kind, _)| kind == "text.delta")
        );
    } else {
        assert_subscription_success(&fixture, run, row, (2, 1)).await?;
    }
    let attempts = attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert!(attempts[0].0 && !attempts[1].0);
    assert_eq!(attempts[0].1, attempts[1].1);
    assert_advertised_catalog(&attempts[0].1, &catalog.provider_tools())?;
    assert_eq!(refreshes.load(Ordering::Relaxed), 1);
    Ok(())
}

fn assert_advertised_catalog(body: &[u8], expected: &[Tool]) -> TestResult {
    let request: Value = serde_json::from_slice(body)?;
    assert_eq!(request["prompt_cache_key"].as_str().unwrap().len(), 64);
    let advertised: Vec<_> = request["tools"]
        .as_array()
        .ok_or("missing provider tools")?
        .iter()
        .filter(|tool| tool["type"] == "function")
        .collect();
    assert_eq!(advertised.len(), expected.len());
    for (actual, expected) in advertised.iter().zip(expected) {
        assert_eq!(actual["name"].as_str(), Some(expected.name.as_ref()));
        assert_eq!(
            actual["description"].as_str(),
            expected.description.as_deref()
        );
        assert_eq!(
            actual["parameters"].as_object(),
            Some(expected.input_schema.as_ref())
        );
    }
    Ok(())
}

#[tokio::test]
async fn unauthorized_request_refreshes_and_retries_once() -> TestResult {
    Box::pin(rejected_request(false)).await
}

#[tokio::test]
async fn unauthorized_retry_fails_with_provider_auth_expired() -> TestResult {
    Box::pin(rejected_request(true)).await
}

#[tokio::test]
async fn forbidden_request_fails_at_deadline_without_a_new_token() -> TestResult {
    let (fixture, key, id) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let attempts = Arc::new(AtomicUsize::new(0));
    let captured = Arc::clone(&attempts);
    let backend = Server::start(move |request, _| {
        assert_eq!(request.uri().path(), "/responses");
        captured.fetch_add(1, Ordering::Relaxed);
        response(StatusCode::FORBIDDEN, "application/json", "{}")
    })
    .await;
    let worker = fixture
        .worker()
        .with_subscription(key, backends(backend.client()));
    let run = fixture.enqueue(5_000).await?;
    let row = run_subscription(
        &fixture,
        worker,
        run,
        wait_for_refresh_request(&fixture, id),
    )
    .await?;
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("resource_exhausted"));
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
    Ok(())
}

async fn refuse_refresh(
    fixture: &Fixture,
    key: &Arc<SubscriptionKey>,
    backend: &Server,
    id: Uuid,
) -> TestResult {
    let issuer = Server::start(|_, _| {
        response(
            StatusCode::BAD_REQUEST,
            "application/json",
            r#"{"error":"invalid_grant"}"#,
        )
    })
    .await;
    SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(key),
        ChatGptAuth::with_issuer(&issuer.base)?,
        backend.client(),
    )
    .tick(Some(id), &CancellationToken::new())
    .await?;
    let state: (String, bool) = sqlx::query_as(
        "SELECT status, sealed_auth IS NULL AND keeper_lease IS NULL FROM subscription_account WHERE id = $1",
    ).bind(id).fetch_one(&fixture.pool).await?;
    assert_eq!(state, ("expired".to_owned(), true));
    Ok(())
}

#[tokio::test]
async fn refused_refresh_fails_the_run_waiting_for_it() -> TestResult {
    let (fixture, key, id) = subscription(Utc::now() - chrono::Duration::minutes(1)).await?;
    let backend = Server::backend("unused".to_owned()).await;
    let run = fixture.enqueue(10_000).await?;
    // Keep lease renewal from noticing the lost account before the waiting run does.
    let timing = Timing {
        lease_ms: 60_000,
        ..Fixture::timing(Duration::from_millis(150))
    };
    let worker = Worker::new(fixture.pool.clone(), timing, None)
        .with_subscription(Arc::clone(&key), backends(backend.client()));
    let row = Box::pin(run_subscription(&fixture, worker, run, async {
        wait_for_refresh_request(&fixture, id).await?;
        refuse_refresh(&fixture, &key, &backend, id).await
    }))
    .await?;
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("provider_auth_expired"));
    assert!(row.input_tokens.is_none() && row.output_tokens.is_none());
    Ok(())
}

#[tokio::test]
async fn refused_refresh_fails_a_run_during_its_model_request() -> TestResult {
    let (fixture, key, id) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let sent = Arc::new(Notify::new());
    let notify = Arc::clone(&sent);
    let backend = Server::start_async(move |_, _| {
        notify.notify_one();
        std::future::pending()
    })
    .await;
    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(Arc::clone(&key), backends(backend.client()));
    let row = Box::pin(run_subscription(&fixture, worker, run, async {
        sent.notified().await;
        query("UPDATE subscription_account SET refresh_requested_at=clock_timestamp() WHERE id=$1")
            .bind(id)
            .execute(&fixture.pool)
            .await?;
        refuse_refresh(&fixture, &key, &backend, id).await
    }))
    .await?;
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("provider_auth_expired"));
    assert!(row.input_tokens.is_none() && row.output_tokens.is_none());
    Ok(())
}

#[tokio::test]
async fn a_requested_cancellation_wins_over_an_expired_sign_in() -> TestResult {
    let (fixture, key, id) = subscription(Utc::now() + chrono::Duration::hours(1)).await?;
    let sent = Arc::new(Notify::new());
    let notify = Arc::clone(&sent);
    let backend = Server::start_async(move |_, _| {
        notify.notify_one();
        std::future::pending()
    })
    .await;
    let run = fixture.enqueue(10_000).await?;
    let worker = fixture
        .worker()
        .with_subscription(key, backends(backend.client()));
    let row = Box::pin(run_subscription(&fixture, worker, run, async {
        sent.notified().await;
        query(
            "WITH expired AS (
                 UPDATE subscription_account SET status='expired',sealed_auth=NULL,access_expires_at=NULL
                 WHERE id=$1)
             UPDATE run SET cancel_requested_at=clock_timestamp() WHERE id=$2",
        )
        .bind(id)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
        Ok(())
    }))
    .await?;
    assert_eq!(row.status, "cancelled");
    assert_eq!(row.failure_code, None);
    Ok(())
}
