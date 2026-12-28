use super::*;

#[tokio::test]
async fn api_key_rate_limit_without_reset_retries_same_attempt() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claim = fixture.claim().await?;
    let provider = FakeProvider::new([
        Script::Tool,
        Script::RateLimited(Duration::ZERO),
        Script::RateLimited(Duration::ZERO),
        Script::RateLimited(Duration::ZERO),
        Script::Text,
    ]);
    execute(
        &fixture.worker(),
        &claim,
        &CancellationToken::new(),
        &provider,
    )
    .await;

    assert!(provider.saw_tool_error.load(Ordering::SeqCst));
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    let trace = patina_store::evidence::tree(
        &fixture.pool,
        patina_store::evidence::Access::Operator(fixture.app),
        run.0,
    )
    .await?
    .unwrap();
    let mut chats: Vec<_> = trace
        .spans
        .iter()
        .filter(|s| s.name == "chat")
        .map(|s| &s.attributes)
        .collect();
    chats.sort_by_key(|a| a["patina.request.ordinal"].as_i64());
    assert_eq!(chats.len(), 5);
    assert_ne!(
        chats[0]["patina.generation.id"],
        chats[1]["patina.generation.id"]
    );
    for (index, chat) in chats[1..].iter().enumerate() {
        assert_eq!(
            chat["patina.generation.id"],
            chats[1]["patina.generation.id"]
        );
        assert_eq!(chat["patina.generation.attempt"], index + 1);
    }
    let detections: Vec<_> = fixture
        .events(run)
        .await?
        .into_iter()
        .filter(|(_, kind, _)| kind == "anomaly.detected")
        .map(|(_, _, body)| body)
        .collect();
    assert_eq!(
        detections,
        [json!({"kind":"retry_storm","action":"report","step":2})]
    );
    let recorded: (String, i64) = sqlx::query_as(
        "SELECT lim.cooldown_reason, (SELECT count(*) FROM attempt WHERE run_id = $2)
         FROM provider_credential_limit mapped
         JOIN provider_limit_scope lim ON lim.id = mapped.scope_id
         JOIN provider_key key ON key.id = mapped.provider_key_id WHERE key.name = $1",
    )
    .bind(&fixture.profile.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(recorded, ("transient".to_owned(), 1));
    Ok(())
}

#[tokio::test]
async fn last_model_call_records_cooldown_without_waiting_for_a_retry() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query("UPDATE profile_revision SET max_model_calls=1 WHERE profile_id=$1")
        .bind(&fixture.profile.0)
        .execute(&fixture.pool)
        .await?;
    let run = fixture.enqueue(30_000).await?;
    let claimed = fixture.claim().await?;
    tokio::time::timeout(
        Duration::from_secs(10),
        execute(
            &fixture.worker(),
            &claimed,
            &CancellationToken::new(),
            &FakeProvider::new([Script::RateLimited(Duration::from_secs(60))]),
        ),
    )
    .await?;
    let wait = fixture.events(run).await?.pop().unwrap().2;
    assert_eq!(wait["waitReason"], "limit");
    assert_eq!(wait["limit"]["reason"], "model_calls");
    assert!(wait["limit"]["resetsAt"].is_string());
    let cooling: bool = sqlx::query_scalar(
        "SELECT lim.cooldown_until > clock_timestamp()
         FROM provider_credential_limit mapped
         JOIN provider_limit_scope lim ON lim.id = mapped.scope_id
         JOIN provider_key key ON key.id = mapped.provider_key_id WHERE key.name = $1",
    )
    .bind(&fixture.profile.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(cooling);
    Ok(())
}
