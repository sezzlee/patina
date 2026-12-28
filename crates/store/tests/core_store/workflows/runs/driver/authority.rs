use super::*;

#[tokio::test]
async fn rotation_drains_non_gateway_child_before_failure() -> TestResult {
    let mut scenario = Scenario::start(agent(), 2, 1, true).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let fixture = &scenario.fixture;
    query("UPDATE application SET tool_gateway_name = 'replaced' WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    assert!(query_scalar::<_,bool>("SELECT gateway_fenced_token IS NULL AND gateway_token_digest IS NULL AND cancel_requested_at IS NOT NULL AND status = 'running' FROM workflow WHERE application_id=$1 AND id=$2")
        .bind(fixture.id.0).bind(scenario.id.0).fetch_one(&fixture.pool).await?);
    // Rotation sets due_at from the database clock, which can overtake the simulated ticks.
    scenario.now = scenario
        .now
        .max(patina_store::workflows::database_now(&fixture.pool).await?);
    scenario.tick().await?;
    assert!(query_scalar::<_,bool>("SELECT cancel_requested_at IS NOT NULL AND gateway_fenced_token IS NULL FROM run WHERE application_id=$1 AND id=$2")
        .bind(scenario.fixture.id.0).bind(run.fence.run_id.0).fetch_one(&scenario.fixture.pool).await?);
    scenario.finish(&run, timeout()).await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(1).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::ToolGatewayUnavailable)
    );
    assert_eq!(query_scalar::<_,i64>("SELECT count(*) FROM workflow_event WHERE application_id=$1 AND workflow_id=$2 AND type IN ('workflow.failed','workflow.cancelled','workflow.succeeded')")
        .bind(scenario.fixture.id.0).bind(scenario.id.0).fetch_one(&scenario.fixture.pool).await?,1);
    Ok(())
}

#[tokio::test]
async fn gateway_invalidation_fails_the_workflow_once() -> TestResult {
    let mut scenario = Scenario::start(agent(), 2, 1, true).await?;
    for name in ["rotated", "rotated-again"] {
        query("UPDATE application SET tool_gateway_name = $2 WHERE id = $1")
            .bind(scenario.fixture.id.0)
            .bind(name)
            .execute(&scenario.fixture.pool)
            .await?;
        if name == "rotated" {
            scenario.tick().await?;
        }
    }
    assert!(
        matches!(scenario.terminal(0).await?.status, WorkflowStatus::Failed { failure }
        if failure.code == WorkflowFailureCode::ToolGatewayUnavailable)
    );
    Ok(())
}

#[tokio::test]
async fn incompatible_profile_fails_without_leaking_the_attempt_session() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    query(
        "UPDATE profile_revision pr SET capabilities = '{}' FROM application_profile ap
           WHERE ap.application_id = $1 AND pr.profile_id = ap.profile_id",
    )
    .bind(scenario.fixture.id.0)
    .execute(&scenario.fixture.pool)
    .await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(0).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::InvocationFailed)
    );
    assert!(
        !query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM session WHERE application_id = $1 AND workflow_id = $2)"
        )
        .bind(scenario.fixture.id.0)
        .bind(scenario.id.0)
        .fetch_one(&scenario.fixture.pool)
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn pinned_gateway_agent_cannot_start_after_tools_are_revoked() -> TestResult {
    let mut root = agent();
    root["gateway"] = json!(true);
    let mut scenario = Scenario::new(root).await?;
    query("UPDATE profile_revision SET capabilities=capabilities||'{\"tools\":false}' WHERE profile_id=$1")
        .bind(&scenario.fixture.profile.0).execute(&scenario.fixture.pool).await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(0).await?.status,WorkflowStatus::Failed{failure}
        if failure.code == WorkflowFailureCode::InvocationFailed && failure.message == "The invocation profile is unavailable.")
    );
    Ok(())
}

#[tokio::test]
async fn gateway_node_inherits_workflow_grant_and_authority() -> TestResult {
    let mut root = agent();
    root["gateway"] = json!(true);
    let mut scenario = Scenario::new(root).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    assert!(run.gateway_requested);
    let gateway = patina_store::gateway::live_gateway(&scenario.fixture.pool, run.fence)
        .await?
        .ok_or("no live grant")?;
    assert_eq!(gateway.token.as_str(), "workflow-test-only-bearer");
    assert_eq!(gateway.authority.workflow_id, Some(scenario.id.0));
    assert_eq!(
        (
            gateway.authority.product_fence,
            gateway.authority.grant_generation
        ),
        (7, 2)
    );
    assert!(matches!(
        gateway.catalog.map(|k| k.scope),
        Some(patina_tools::mcp::user_catalog::CatalogScope::Workflow(_))
    ));
    scenario.finish(&run, answer("{}".into())).await?;
    scenario.tick().await?;
    scenario.terminal(1).await?;
    patina_store::ledger::drain(
        &scenario.fixture.pool,
        scenario.fixture.scope("tenant"),
        scenario.id.0,
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn rotated_gateway_node_fails_without_opening_a_run() -> TestResult {
    let mut root = agent();
    root["gateway"] = json!(true);
    let mut scenario = Scenario::new(root).await?;
    query("UPDATE application SET tool_gateway_name='changed' WHERE id=$1")
        .bind(scenario.fixture.id.0)
        .execute(&scenario.fixture.pool)
        .await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(0).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::ToolGatewayUnavailable)
    );
    Ok(())
}
