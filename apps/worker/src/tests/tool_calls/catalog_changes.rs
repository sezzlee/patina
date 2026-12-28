use super::*;

#[tokio::test]
async fn changed_gateway_description_hides_pinned_tool_and_prevents_rpc() -> TestResult {
    let f = Fixture::new(None).await?;
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let server = echoing_gateway(calls.clone()).await?;
    let policy = configure_gateway(&f, &server.base).await?;
    let claim = claim_gateway_session(&f, f.session_with_policy(Some(&policy)).await?).await?;
    let name = pin_gateway_tool(&f, &claim, Effect::Read).await?;
    let gateways = crate::gateway::Gateways::default();
    let gateway = gateways
        .prepare(
            &f.pool,
            claim.fence,
            tokio::time::Instant::now() + Duration::from_secs(30),
        )
        .await
        .map_err(|_| "prepare")?
        .unwrap();
    let registry = gateway
        .catalog()
        .map_err(|_| "catalog")?
        .with_discovery(true)?;
    let reference = &registry.get(name).unwrap().remote().unwrap().reference;
    let changed = json!({"description":"Amount in cents","inputSchema":{"type":"object","additionalProperties":false},"outputSchema":null,"readOnly":true});
    discover(&f, &[("Read-Record".into(), changed)]).await?;
    let provider = ProviderScript::discovery(&registry, reference);
    let tools = crate::gateway::RunTools {
        reporting: None,
        workspace: None,
        gateway: Some(&gateway),
        external: None,
        platform: None,
        skills: None,
        delivery: None,
    };
    f.worker()
        .supervise(&claim, &CancellationToken::new(), |agent| {
            let (provider, registry, tools) = (&provider, &registry, &tools);
            async move {
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), registry, tools)
                    .await
            }
        })
        .await;
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let responses = provider.responses.lock().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&responses[0][0].2)?["tools"],
        json!([])
    );
    assert!(responses[1][0].1 && responses[1][0].2.contains("unavailable"));
    Ok(())
}

async fn claimed_gateway_run(f: &Fixture) -> TestResult<ClaimedRun> {
    let policy = configure_gateway(f, "http://10.42.0.10/mcp").await?;
    claim_gateway_session(f, f.session_with_policy(Some(&policy)).await?).await
}

#[tokio::test]
async fn tool_changed_between_admission_and_start_fails_before_the_model() -> TestResult {
    let f = Fixture::new(None).await?;
    let claim = claimed_gateway_run(&f).await?;
    let changed = json!({"description":"Amount in cents","inputSchema":{"type":"object","additionalProperties":false},"outputSchema":null,"readOnly":true});
    discover(&f, &[("Read-Record".into(), changed)]).await?;
    let prepared = crate::gateway::Gateways::default()
        .prepare(&f.pool, claim.fence, None)
        .await;
    let Err(RunError::Failed(failure)) = prepared else {
        return Err("the changed tool was not refused".into());
    };
    assert!(matches!(
        failure.code,
        patina_contracts::v1::FailureCode::ToolContractChanged
    ));
    Ok(())
}

#[tokio::test]
async fn admitted_run_keeps_its_tools_while_rediscovery_is_pending() -> TestResult {
    use patina_store::gateway::catalog;
    let f = Fixture::new(None).await?;
    let claim = claimed_gateway_run(&f).await?;
    catalog::server(&f.pool, f.app, catalog::PatchServer::default(), true).await?;
    let gateways = crate::gateway::Gateways::default();
    let gateway = gateways
        .prepare(&f.pool, claim.fence, None)
        .await
        .map_err(|_| "prepare")?
        .ok_or("missing gateway")?;
    let catalog = gateway.catalog().map_err(|_| "catalog")?;
    assert!(catalog.get("mcp_fixture_read_record").is_some());
    Ok(())
}
