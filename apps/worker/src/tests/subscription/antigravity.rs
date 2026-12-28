use super::*;

#[tokio::test]
async fn subscription_run_uses_antigravity_backend_and_records_usage() -> TestResult {
    let expires = Utc::now() + chrono::Duration::hours(1);
    let fixture = Fixture::new(Some("antigravity:")).await?;
    let key = test_key()?;
    let plaintext = json!({
        "access_token": "antigravity-access",
        "refresh_token": "antigravity-refresh",
        "expires_at": expires,
        "project_id": "test-project",
    });
    let sealed = key.seal(&fixture.profile.0, plaintext.to_string().as_bytes())?;
    query(
        "INSERT INTO subscription_account
            (name, provider, status, sealed_auth, access_expires_at, provider_account_id, refreshed_at)
         VALUES ($1, 'antigravity', 'active', $2, $3, 'test-project', clock_timestamp())",
    )
    .bind(&fixture.profile.0)
    .bind(sealed)
    .bind(expires)
    .execute(&fixture.pool)
    .await?;
    let server = Server::start(|request, body| {
        let envelope: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        if request.uri().path() != "/v1internal:streamGenerateContent"
            || request
                .headers()
                .get("authorization")
                .is_none_or(|header| header != "Bearer antigravity-access")
            || envelope["project"] != "test-project"
        {
            return response(StatusCode::BAD_REQUEST, "application/json", "{}");
        }
        antigravity_stream()
    })
    .await;
    let run = fixture.enqueue(10_000).await?;
    let unavailable =
        Server::start(|_, _| response(StatusCode::SERVICE_UNAVAILABLE, "application/json", "{}"))
            .await;
    let mut backends = mock_backends(&server);
    backends.antigravity = patina_providers::antigravity::AntigravityBackend::with_test_bases(&[
        &unavailable.base,
        &server.base,
    ])?;
    let worker = fixture.worker().with_subscription(key, backends);
    let row = run_subscription(&fixture, worker, run, async { Ok(()) }).await?;
    let tree = patina_store::evidence::tree(
        &fixture.pool,
        patina_store::evidence::Access::Operator(fixture.app),
        run.0,
    )
    .await?
    .unwrap();
    assert_eq!(tree.totals[0].model_calls, 2);
    assert_eq!(tree.totals[0].generations, Some(1));
    assert_eq!(tree.totals[0].input_tokens, Some(2));
    assert!(tree.totals[0].cost_usd.is_none());
    let chat = tree
        .spans
        .iter()
        .find(|s| s.name == "chat" && s.attributes["patina.transport.retries"].is_array())
        .ok_or("no retry recorded")?;
    assert_eq!(
        chat.attributes["patina.transport.retries"],
        json!(["http_503"])
    );
    assert_subscription_success(&fixture, run, row, (2, 1)).await
}

const ANTIGRAVITY_FAMILIES: [(&str, &[&str]); 2] = [
    ("gemini-4-neon", &["low", "medium", "high", "xhigh"]),
    ("gemini-4-carbon", &["low", "medium", "high"]),
];

async fn antigravity_family_run(
    model: &str,
    effort: Option<ReasoningEffort>,
) -> TestResult<Option<(RunRow, Vec<Value>)>> {
    let expires = Utc::now() + chrono::Duration::hours(1);
    let fixture = Fixture::new(Some("antigravity:")).await?;
    let key = test_key()?;
    let sealed = key.seal(
        &fixture.profile.0,
        json!({
            "access_token": "antigravity-access",
            "refresh_token": "antigravity-refresh",
            "expires_at": expires,
            "project_id": "test-project",
        })
        .to_string()
        .as_bytes(),
    )?;
    let catalog: Vec<Value> = ANTIGRAVITY_FAMILIES
        .iter()
        .map(|(id, efforts)| json!({"id": id, "displayName": null, "efforts": efforts, "quota": null}))
        .collect();
    query(
        "INSERT INTO subscription_account
            (name, provider, status, sealed_auth, access_expires_at, provider_account_id,
             refreshed_at, models)
         VALUES ($1, 'antigravity', 'active', $2, $3, 'test-project', clock_timestamp(), $4)",
    )
    .bind(&fixture.profile.0)
    .bind(sealed)
    .bind(expires)
    .bind(Value::Array(catalog))
    .execute(&fixture.pool)
    .await?;
    query("UPDATE profile_revision SET settings = settings || $2 WHERE profile_id = $1 AND revision = 1")
        .bind(&fixture.profile.0)
        .bind(json!({
            "model": model,
            "allowedReasoningEfforts": ["none", "minimal", "low", "medium", "high", "xhigh"],
        }))
        .execute(&fixture.pool)
        .await?;
    let sent = Arc::new(Mutex::new(Vec::new()));
    let server = Server::start({
        let sent = Arc::clone(&sent);
        move |request, body| {
            if request.uri().path() == "/v1internal:streamGenerateContent" {
                sent.lock()
                    .unwrap()
                    .push(serde_json::from_slice(&body).unwrap_or_default());
            }
            antigravity_stream()
        }
    })
    .await;
    let session = fixture.session().await?;
    query("UPDATE subscription_account SET models='[]' WHERE provider='antigravity' AND name=$1")
        .bind(&fixture.profile.0)
        .execute(&fixture.pool)
        .await?;
    let outcome = fixture
        .submit_with_options(
            session,
            10_000,
            "run",
            "hi",
            patina_store::runs::RunOptions {
                reasoning_effort: effort,
                ..Default::default()
            },
        )
        .await?;
    let run = match outcome {
        AcceptRunOutcome::Accepted(run) => run,
        AcceptRunOutcome::UnsupportedFeature(patina_store::UnsupportedFeature::ReasoningEffort) => {
            return Ok(None);
        }
        _ => return Err("could not enqueue worker test run".into()),
    };
    let worker = fixture
        .worker()
        .with_subscription(key, mock_backends(&server));
    let row = run_subscription(&fixture, worker, run.run.id, async { Ok(()) }).await?;
    let sent = sent.lock().unwrap().clone();
    Ok(Some((row, sent)))
}

#[tokio::test]
async fn an_antigravity_family_runs_the_variant_its_effort_names() -> TestResult {
    let cases = [
        (
            "gemini-4-neon",
            Some(ReasoningEffort::Medium),
            "gemini-4-neon-medium",
        ),
        (
            "gemini-4-neon",
            Some(ReasoningEffort::Xhigh),
            "gemini-4-neon-xhigh",
        ),
        ("gemini-4-neon", None, "gemini-4-neon-high"),
        ("gemini-4-neon-low", None, "gemini-4-neon-low"),
        ("gemini-3-pro", Some(ReasoningEffort::Low), "gemini-3-pro"),
    ];
    for (model, effort, expected) in cases {
        let label = format!("{model} {:?}", effort.map(ReasoningEffort::as_str));
        let (row, sent) = antigravity_family_run(model, effort)
            .await?
            .ok_or("valid variant refused")?;
        assert_eq!(row.status, "succeeded", "{label}");
        assert_eq!(sent.len(), 1, "{label}");
        assert_eq!(sent[0]["model"], expected, "{label}");
    }
    Ok(())
}

#[tokio::test]
async fn an_antigravity_family_fails_an_effort_it_does_not_offer_without_a_request() -> TestResult {
    let cases = [
        ("gemini-4-carbon", ReasoningEffort::Xhigh),
        ("gemini-4-neon", ReasoningEffort::None),
        ("gemini-4-neon", ReasoningEffort::Minimal),
    ];
    for (model, effort) in cases {
        let label = format!("{model} {}", effort.as_str());
        assert!(
            antigravity_family_run(model, Some(effort)).await?.is_none(),
            "{label}"
        );
    }
    Ok(())
}
