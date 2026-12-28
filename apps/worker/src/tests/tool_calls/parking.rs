use super::*;

#[tokio::test]
async fn resume_reuses_model_response_and_committed_tool_result_after_handover() -> TestResult {
    use patina_store::{execution::recover_expired_runs, test_support::claim_run};

    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(120_000).await?;
    let first = fixture.claim().await?;
    assert_eq!(
        patina_store::execution::renew_lease(&fixture.pool, first.fence, 30_000).await?,
        patina_store::execution::LeaseState::Active,
    );
    let catalog = catalog(false).with_discovery(true)?;
    let stop = CancellationToken::new();
    let streamed = format!("I will check both items. {}", "é".repeat(2100));
    let first_provider = ProviderScript::new(
        &catalog,
        [Ok(turn(&[
            ("search", "search_tools", json!({})),
            ("first", "test_tool", json!({"argument":"first"})),
            ("second", "test_tool", json!({"argument":"second"})),
        ])
        .with_text(&streamed))],
    );
    let first_tools = FakeTools {
        handover: Some(stop.clone()),
        ..Default::default()
    };
    let worker = fixture.worker_with_grace(None, Duration::from_secs(10));
    let (first_provider, catalog_ref, first_tools_ref) = (&first_provider, &catalog, &first_tools);
    worker
        .supervise(&first, &stop, |agent| async move {
            agent
                .execute_with_tools(
                    ModelSource::ApiKey(first_provider),
                    catalog_ref,
                    first_tools_ref,
                )
                .await
        })
        .await;
    assert_eq!(*first_tools.sent.lock().unwrap(), ["first"]);
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    assert_eq!(fixture.snapshot(run).await?.status, "queued");
    let registration = fixture.registration(true).await?;
    let second = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(claim) = claim_run(
                &fixture.pool,
                &registration,
                Some(fixture.app),
                super::LEASE,
                super::QUEUE,
            )
            .await?
            {
                return Ok::<_, patina_store::StoreError>(claim);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    assert!(second.resumed);
    assert!(second.fence.fence > first.fence.fence);
    let provider = ProviderScript::new(&catalog, [Ok(Message::assistant().with_text("done"))]);
    let tools = FakeTools::default();
    Box::pin(run_with_tools(
        &fixture,
        &second,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &tools,
        None,
    ))
    .await;
    let observed = provider.responses.lock().unwrap().clone();
    assert_eq!(*tools.sent.lock().unwrap(), ["second"]);
    assert_eq!(observed[0].len(), 3);
    assert_eq!(observed[0][0].0, "search");
    assert_eq!(
        serde_json::from_str::<Value>(&observed[0][0].2)?,
        json!({"tools":[],"next_cursor":null})
    );
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    let events = fixture.events(run).await?;
    let searches = events
        .iter()
        .filter(|(_, kind, event)| kind == "tool.requested" && event["name"] == "search_tools");
    assert_eq!(searches.count(), 1);
    let first_delta = events.iter().position(|(_, kind, _)| kind == "text.delta");
    let first_usage = events
        .iter()
        .position(|(_, kind, _)| kind == "usage.reported");
    assert!(matches!((first_delta, first_usage), (Some(delta), Some(usage)) if delta < usage));
    super::streamed_text::assert_parts(&events, &[&streamed, "done"]);
    Ok(())
}

struct ParkingTools {
    server: Uuid,
    sent: Mutex<Vec<String>>,
    resumed: Mutex<Vec<String>>,
}

#[expect(clippy::unused_async_trait_impl, reason = "The fake answers at once")]
impl Dispatcher for ParkingTools {
    fn permits(&self, _: &str, _: &Value) -> bool {
        true
    }

    async fn dispatch(
        &self,
        _: &str,
        input: &Value,
        context: &DispatchContext<'_>,
    ) -> DispatchOutcome {
        assert!(context.mark_sent());
        let argument = input["argument"].as_str().unwrap().to_owned();
        self.sent.lock().unwrap().push(argument.clone());
        if argument == "park" {
            return DispatchOutcome::Parked(Box::new(patina_tools::ParkedCall::Task(
                patina_tools::RemoteTask {
                    server_id: self.server,
                    server_url: "https://mcp.example/mcp".to_owned(),
                    operation_id: None,
                    grant_generation: None,
                    task_id: zeroize::Zeroizing::new("t-1".to_owned()),
                    ttl: None,
                    created_at: String::new(),
                    poll_after: Duration::ZERO,
                },
            )));
        }
        DispatchOutcome::Succeeded(ToolOutput::text(format!("ran {argument}"), None))
    }

    async fn resume(
        &self,
        _: &str,
        _: &Value,
        outcome: &str,
        _: Option<Uuid>,
        _: &DispatchContext<'_>,
    ) -> DispatchOutcome {
        self.resumed.lock().unwrap().push(outcome.to_owned());
        DispatchOutcome::Succeeded(ToolOutput::text(format!("task said {outcome}"), None))
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "One run parks and resumes end to end"
)]
async fn a_call_that_becomes_a_task_parks_the_run_which_resumes_the_same_turn() -> TestResult {
    use patina_store::mcp_tasks::{Poll, Recorded, claim_due, record_poll};

    let fixture = Fixture::new(None).await?;
    let (claim, server) = super::external_mcp::enqueue_with_server(&fixture).await?;
    let catalog = catalog(false);
    let tools = ParkingTools {
        server,
        sent: Mutex::default(),
        resumed: Mutex::default(),
    };
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[
                ("first", "test_tool", json!({"argument":"park"})),
                ("second", "test_tool", json!({"argument":"after"})),
            ])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    let stop = CancellationToken::new();
    let worker = fixture.worker();
    let (provider, catalog, tools) = (&provider, &catalog, &tools);
    worker
        .supervise(&claim, &stop, |agent| async move {
            agent
                .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                .await
        })
        .await;
    let run_id = claim.fence.run_id;
    assert_eq!(fixture.snapshot(run_id).await?.status, "waiting_mcp_task");
    let instruction = patina_store::run_messages::enqueue(
        &fixture.pool,
        fixture.scope(),
        run_id,
        "parked",
        &patina_contracts::v1::SendRunMessageRequest {
            text: "compare both".into(),
        },
    )
    .await?;
    assert!(matches!(
        instruction,
        patina_store::run_messages::EnqueueOutcome::Accepted(_)
    ));
    assert_eq!(*tools.sent.lock().unwrap(), ["park"]);
    let opened: Vec<_> = fixture
        .events(run_id)
        .await?
        .into_iter()
        .map(|(_, kind, _)| kind)
        .filter(|kind| kind.starts_with("tool."))
        .collect();
    assert_eq!(opened, ["tool.requested"]);

    let claims = claim_due(
        &fixture.pool,
        Some(fixture.app),
        "supervisor",
        8,
        Duration::from_secs(30),
    )
    .await?;
    assert_eq!(claims.len(), 1);
    assert_eq!(
        record_poll(
            &fixture.pool,
            &claims[0],
            "supervisor",
            Poll::Ready { outcome: "ok" }
        )
        .await?,
        Recorded::Recorded
    );
    let resumed = fixture.claim().await?;
    assert!(resumed.resumed);
    worker
        .supervise(&resumed, &stop, |agent| async move {
            agent
                .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                .await
        })
        .await;

    let row = fixture.snapshot(run_id).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(*tools.sent.lock().unwrap(), ["park", "after"]);
    assert_eq!(*tools.resumed.lock().unwrap(), ["ok"]);
    {
        let prompts = provider.prompts.lock().unwrap();
        assert_eq!(prompts.len(), 2);
        let messages = &prompts[1].messages[..prompts[1].messages.len() - 1];
        let results: Value = serde_json::from_slice(&messages[messages.len() - 2])?;
        assert_eq!(results["content"].as_array().unwrap().len(), 2);
        let instruction: Value = serde_json::from_slice(messages.last().unwrap())?;
        assert_eq!(instruction["role"], "user");
        assert_eq!(instruction["content"][0]["text"], "compare both");
    }
    let responses = provider.responses.lock().unwrap().clone();
    assert_eq!(responses.len(), 1);
    let answered: Vec<_> = responses[0]
        .iter()
        .map(|(id, error, text)| (id.as_str(), *error, text.as_str()))
        .collect();
    assert_eq!(
        answered,
        [
            ("first", false, "task said ok"),
            ("second", false, "ran after")
        ]
    );
    let events = fixture.events(run_id).await?;
    let kinds: Vec<_> = events
        .iter()
        .map(|(_, kind, _)| kind.as_str())
        .filter(|kind| kind.starts_with("tool.") || *kind == "run.started")
        .collect();
    assert_eq!(
        kinds,
        [
            "run.started",
            "tool.requested",
            "tool.completed",
            "tool.requested",
            "tool.completed"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn rate_limit_blocks_shared_credentials_only() -> TestResult {
    let f = Fixture::new(None).await?;
    let sibling = Fixture::new(None).await?;
    let other = Fixture::new(None).await?;
    let shared: Uuid =
        query_scalar("INSERT INTO provider_limit_scope(max_concurrent) VALUES (2) RETURNING id")
            .fetch_one(&f.pool)
            .await?;
    for target in [&f, &sibling] {
        let mapped = query(
            "WITH own AS (INSERT INTO provider_limit_scope DEFAULT VALUES RETURNING id)
            INSERT INTO provider_credential_limit(scope_id,shared_scope_id,provider_key_id)
            SELECT own.id,$1,k.id FROM own CROSS JOIN provider_key k WHERE k.name=$2",
        )
        .bind(shared)
        .bind(&target.profile.0)
        .execute(&f.pool)
        .await?;
        assert_eq!(mapped.rows_affected(), 1);
    }
    query("UPDATE profile_revision SET max_model_calls=1 WHERE profile_id=$1")
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    let run = f.enqueue(120_000).await?;
    let claim = f.claim().await?;
    let catalog = catalog(false);
    let provider = ProviderScript::new(
        &catalog,
        [Err(ProviderError::RateLimitExceeded {
            retry_delay: Some(Duration::from_secs(120)),
            details: "limited".into(),
        })],
    );
    run_with_tools(
        &f,
        &claim,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &FakeTools::default(),
        None,
    )
    .await;
    assert_eq!(provider.control_requests.lock().unwrap().len(), 1);
    assert_eq!(f.snapshot(run).await?.status, "waiting_mcp_task");
    let worker = f.registration(true).await?;
    for target in [&f, &sibling, &other] {
        target.enqueue(60_000).await?;
        let next = claim_run(&f.pool, &worker, Some(target.app), LEASE, QUEUE).await?;
        assert_eq!(next.is_some(), target.app == other.app);
    }
    assert!(query_scalar::<_,bool>("SELECT cooldown_until>now()+interval '110 seconds' FROM provider_limit_scope WHERE id=$1")
        .bind(shared).fetch_one(&f.pool).await?);
    Ok(())
}
