use super::*;

#[tokio::test]
async fn subscription_reloads_access_after_the_first_step_expires_it() -> TestResult {
    let expiry = Utc::now() + chrono::Duration::hours(1);
    let (fixture, key, id) = subscription(expiry).await?;
    let original = jwt(expiry);
    let replacement = jwt(expiry + chrono::Duration::hours(1));
    let (issuer, refreshes) = refresh_issuer(replacement.clone()).await;
    let pool = fixture.pool.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    let backend = Server::start_async(move |request, body| {
        let pool = pool.clone();
        let original = original.clone();
        let replacement = replacement.clone();
        let count = Arc::clone(&count);
        async move {
            if request.uri().path() != "/responses" {
                return response(StatusCode::NOT_FOUND, "application/json", "{}");
            }
            let authorization = &request.headers()["authorization"];
            match count.fetch_add(1, Ordering::Relaxed) {
                0 => {
                    assert_eq!(authorization.as_bytes(), format!("Bearer {original}").as_bytes());
                    query("UPDATE subscription_account SET access_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1")
                        .bind(id)
                        .execute(&pool)
                        .await
                        .unwrap();
                    response(
                        StatusCode::OK,
                        "text/event-stream",
                        "data: {\"type\":\"response.completed\",\"sequence_number\":2,\"response\":{\"id\":\"resp_first\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-5.5\",\"output\":[{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"test_tool\",\"arguments\":\"{}\"}],\"usage\":{\"input_tokens\":2,\"output_tokens\":1,\"total_tokens\":3}}}\n\n",
                    )
                }
                1 => {
                    assert_eq!(authorization.as_bytes(), format!("Bearer {replacement}").as_bytes());
                    let request: Value = serde_json::from_slice(&body).unwrap();
                    assert!(request["input"].as_array().unwrap().iter().any(|item| {
                        item["type"] == "function_call_output" && item["call_id"] == "call_1"
                    }));
                    success_response()
                }
                _ => response(StatusCode::BAD_REQUEST, "application/json", "{}"),
            }
        }
    })
    .await;
    let keeper = SubscriptionKeeper::new(
        fixture.pool.clone(),
        Arc::clone(&key),
        ChatGptAuth::with_issuer(&issuer.base)?,
        backend.client(),
    );
    let worker = fixture
        .worker()
        .with_subscription(key, backends(backend.client()));
    let run = fixture.enqueue(10_000).await?;
    let row = Box::pin(run_subscription(&fixture, worker, run, async {
        wait_for_refresh_request(&fixture, id).await?;
        assert!(keeper.tick(Some(id), &CancellationToken::new()).await?);
        Ok(())
    }))
    .await?;
    assert_subscription_success(&fixture, run, row, (4, 2)).await?;
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(refreshes.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn subscription_reloads_rotated_credentials_after_siblings_are_claimed() -> TestResult {
    let expiry = Utc::now() + chrono::Duration::hours(1);
    let (f, key, account) = subscription(expiry).await?;
    query("UPDATE application SET max_active_workflow_runs=2,max_active_runs_per_tenant=2,max_web_search='off' WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    query("UPDATE provider_limit_scope SET max_concurrent=2 WHERE id IN (SELECT scope_id FROM provider_credential_limit WHERE subscription_account_id=$1)")
        .bind(account).execute(&f.pool).await?;
    let branch = |id: &str| {
        json!({"kind":"agent","id":id,"agent":{"type":"inline","definition":{
        "formatVersion":1,"profile":{"id":f.profile,"revision":1}}},"prompt":["Read"]})
    };
    super::workflows::submit(&f,json!({"definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
        "root":{"kind":"parallel","id":"both","branches":[branch("first"),branch("second")]}}}})).await?;
    super::workflows::tick(&f, 1).await?;
    let mut registration = f.registration(false).await?;
    registration.subscriptions_resolved = true;
    registration.slots = 2;
    registration.heartbeat(&f.pool, 60000).await?;
    let claim = || claim_run(&f.pool, &registration, Some(f.app), 60000, QUEUE);
    let first = claim().await?.ok_or("first sibling")?;
    let second = claim().await?.ok_or("second sibling")?;
    let replacement = jwt(expiry + chrono::Duration::hours(1));
    let (issuer, _) = refresh_issuer(replacement.clone()).await;
    let server = Server::backend(replacement).await;
    let keeper = SubscriptionKeeper::new(
        f.pool.clone(),
        key.clone(),
        ChatGptAuth::with_issuer(&issuer.base)?,
        server.client(),
    );
    let clients = backends(server.client());
    let worker = f.worker();
    let stop = CancellationToken::new();
    let drive = async |run: &ClaimedRun| {
        let source = SubscriptionSource {
            pool: &f.pool,
            key: &key,
            provider: SubscriptionProvider::Chatgpt,
            account: &f.profile.0,
            fence: run.fence,
            backends: &clients,
        };
        worker
            .supervise(run, &stop, |agent| async move {
                agent.execute(ModelSource::Subscription(source)).await
            })
            .await;
    };
    query("UPDATE subscription_account SET access_expires_at=now()-interval '1 second',refresh_requested_at=now() WHERE id=$1")
            .bind(account).execute(&f.pool).await?;
    assert!(keeper.tick(Some(account), &stop).await?);
    drive(&first).await;
    drive(&second).await;
    for run in [first, second] {
        assert_eq!(f.snapshot(run.fence.run_id).await?.status, "succeeded");
        assert_eq!(
            query_scalar::<_, i64>(
                "SELECT count(*) FROM operator_model_call WHERE application_id=$1 AND run_id=$2"
            )
            .bind(f.app.0)
            .bind(run.fence.run_id.0)
            .fetch_one(&f.pool)
            .await?,
            1
        );
    }
    Ok(())
}
