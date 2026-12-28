use super::*;

#[tokio::test]
async fn workflow_retries_a_write_that_never_received_approval() -> TestResult {
    for decision in ["decline", "expired"] {
        let mut scenario = Scenario::new(agent()).await?;
        scenario.tick().await?;
        let run = scenario.claim().await?;
        gateway_operation(&scenario.fixture, &run, "write").await?;
        refuse_write(&scenario, &run, decision).await?;
        scenario.finish(&run, timeout()).await?;
        scenario.tick().await?;
        assert_ne!(scenario.claim().await?.fence.run_id, run.fence.run_id);
    }
    Ok(())
}

#[tokio::test]
async fn settled_workflow_write_preserves_valid_success() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &run, "write").await?;
    let output = json!({"saved":true});
    scenario.finish(&run, answer(output.to_string())).await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(1).await?.status, WorkflowStatus::Succeeded { result } if result == output)
    );
    Ok(())
}

#[tokio::test]
async fn lost_read_response_remains_safe_to_retry() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &run, "read").await?;
    scenario.finish(&run, timeout()).await?;
    scenario.tick().await?;
    let retry = scenario.claim().await?;
    scenario.finish(&retry, answer("{}".into())).await?;
    scenario.tick().await?;
    assert!(matches!(
        scenario.terminal(2).await?.status,
        WorkflowStatus::Succeeded { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn uncertain_effect_overrides_retry_and_null_fallback() -> TestResult {
    for (effect, outcome) in [
        (Some("write"), timeout()),
        (Some("write"), answer("[]".into())),
        (None, Finished::NeedsAttention),
    ] {
        let mut root = agent();
        root["onFailure"] = json!("null");
        let mut scenario = Scenario::new(root).await?;
        scenario.tick().await?;
        let run = scenario.claim().await?;
        if let Some(effect) = effect {
            gateway_operation(&scenario.fixture, &run, effect).await?;
        }
        scenario.finish(&run, outcome).await?;
        scenario.tick().await?;
        assert_uncertain(&scenario, 1).await?;
    }
    Ok(())
}

#[tokio::test]
async fn gateway_operation_inherits_the_workflow_root_and_null_stays_run_scoped() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let f = &scenario.fixture;
    let operation = gateway_operation(f, &run, "write").await?;
    crate::gateway::assert_operation_root(f, operation, scenario.id.0).await?;

    query(
        "UPDATE gateway_operation SET execution_root_id=NULL WHERE (application_id,run_id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(run.fence.run_id.0)
    .execute(&f.pool)
    .await?;
    assert_eq!(expire_attempt(&scenario, &run).await?, "queued");
    let resumed = scenario.claim().await?;
    assert_eq!(resumed.fence.run_id, run.fence.run_id);
    scenario.finish(&resumed, timeout()).await?;
    scenario.tick().await?;
    assert_uncertain(&scenario, 1).await
}

#[tokio::test]
async fn workflow_write_lookup_is_scoped_to_the_owning_application() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &run, "write").await?;
    let other = Fixture::new(1, None).await?;
    let visible: (bool, bool) = query_as(
        "SELECT workflow_step_has_write($1,$3,$3,1,1), workflow_step_has_write($2,$3,$3,1,1)",
    )
    .bind(scenario.fixture.id.0)
    .bind(other.id.0)
    .bind(scenario.id.0)
    .fetch_one(&scenario.fixture.pool)
    .await?;
    assert_eq!(visible, (true, false));
    Ok(())
}

#[tokio::test]
async fn workflow_read_retries_despite_a_sibling_write_under_the_same_root() -> TestResult {
    let mut scenario = Scenario::new(json!({"kind":"map","id":"documents","maxItems":3,
        "items":{"kind":"input","path":[]},"body":agent()}))
    .await?;
    scenario.tick().await?;
    let first = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &first, "write").await?;
    scenario.finish(&first, answer("{}".into())).await?;
    scenario.tick().await?;
    let second = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &second, "read").await?;
    assert_eq!(expire_attempt(&scenario, &second).await?, "queued");
    let resumed = scenario.claim().await?;
    assert_eq!(resumed.fence.run_id, second.fence.run_id);
    scenario.finish(&resumed, timeout()).await?;
    scenario.tick().await?;
    let retry = scenario.claim().await?;
    assert_ne!(retry.fence.run_id, second.fence.run_id);
    scenario.finish(&retry, answer("{}".into())).await?;
    scenario.tick().await?;
    scenario
        .finish(&scenario.claim().await?, answer("{}".into()))
        .await?;
    scenario.tick().await?;
    assert!(matches!(
        scenario.terminal(4).await?.status,
        WorkflowStatus::Succeeded { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn workflow_recovery_stops_after_a_completed_gateway_write() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    gateway_operation(&scenario.fixture, &run, "write").await?;
    assert_eq!(expire_attempt(&scenario, &run).await?, "needs_attention");
    scenario.tick().await?;
    assert_uncertain(&scenario, 1).await
}

#[tokio::test]
async fn workflow_recovery_sees_an_earlier_attempts_pending_task() -> TestResult {
    let mut scenario = Scenario::configured(agent(), 3).await?;
    scenario.tick().await?;
    let first = scenario.claim().await?;
    scenario.finish(&first, timeout()).await?;
    scenario.tick().await?;
    let second = scenario.claim().await?;
    prior_mcp_write(&scenario, &first, "task_pending").await?;
    assert_eq!(expire_attempt(&scenario, &second).await?, "needs_attention");
    scenario.tick().await?;
    assert_uncertain(&scenario, 2).await
}

#[tokio::test]
async fn workflow_harvest_checks_every_earlier_attempt_before_retrying() -> TestResult {
    let mut scenario = Scenario::configured(agent(), 4).await?;
    scenario.tick().await?;
    let first = scenario.claim().await?;
    scenario.finish(&first, timeout()).await?;
    scenario.tick().await?;
    scenario.finish(&scenario.claim().await?, timeout()).await?;
    scenario.tick().await?;
    let third = scenario.claim().await?;
    prior_mcp_write(&scenario, &first, "succeeded").await?;
    scenario.finish(&third, timeout()).await?;
    scenario.tick().await?;
    assert_uncertain(&scenario, 3).await
}

#[tokio::test]
async fn workflow_rechecks_pending_retries_after_backoff() -> TestResult {
    let mut root = agent();
    root["retry"] =
        json!({"maxAttempts":2,"initialDelayMs":2000,"backoffRate":1,"maxDelayMs":2000});
    let mut scenario = Scenario::new(root).await?;
    scenario.tick().await?;
    let first = scenario.claim().await?;
    scenario.finish(&first, timeout()).await?;
    scenario.tick().await?;
    assert_eq!(scenario.snapshot().await?.invocations.pending, 1);
    prior_mcp_write(&scenario, &first, "sent").await?;
    scenario.now += TimeDelta::seconds(2);
    scenario.tick().await?;
    assert_uncertain(&scenario, 1).await
}
