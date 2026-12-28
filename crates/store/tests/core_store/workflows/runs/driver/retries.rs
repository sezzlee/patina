use super::*;

async fn anomalies(scenario: &Scenario) -> TestResult<Vec<String>> {
    Ok(query_scalar("SELECT payload->>'kind' FROM workflow_event WHERE application_id=$1 AND workflow_id=$2 AND type='anomaly.detected' ORDER BY seq")
       .bind(scenario.fixture.id.0).bind(scenario.id.0).fetch_all(&scenario.fixture.pool).await?)
}

#[tokio::test]
async fn unchanged_rounds_and_retries_are_advisory_and_deduplicated() -> TestResult {
    let mut scenario = Scenario::configured(
        json!({"kind":"repeat","id":"fix","maxRounds":3,"body":agent(),"until":{"kind":"step","id":"review","path":["done"]}}),
        5,
    ).await?;
    scenario.tick().await?;
    for _ in 0..3 {
        scenario.finish(&scenario.claim().await?, timeout()).await?;
        scenario.tick().await?;
    }
    for _ in 0..3 {
        scenario
            .finish(
                &scenario.claim().await?,
                answer(json!({"done":false}).to_string()),
            )
            .await?;
        scenario.tick().await?;
    }
    assert!(matches!(
        scenario.terminal(6).await?.status,
        WorkflowStatus::Succeeded { .. }
    ));
    assert_eq!(
        anomalies(&scenario).await?,
        [
            "retry_storm",
            "repeated_request",
            "unchanged_round",
            "repeated_request"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn restarted_driver_returns_one_ordered_table_without_repeating_documents() -> TestResult {
    let mut body = agent();
    body["prompt"] = json!([{"kind":"item","path":[]}]);
    let mut scenario = Scenario::new(json!({"kind":"map","id":"documents","maxItems":3,
        "items":{"kind":"input","path":[]},"body":body}))
    .await?;
    scenario.tick().await?;
    for (index, document) in ["one", "two", "three"].into_iter().enumerate() {
        let state = scenario.snapshot().await?;
        assert_eq!(state.invocations.running, 1);
        assert_eq!(state.invocations.succeeded, u64::try_from(index)?);
        let run = scenario.claim().await?;
        assert_eq!(run.input["text"], document);
        scenario.tick().await?;
        assert_eq!(
            scenario.snapshot().await?.last_event_seq,
            state.last_event_seq
        );
        scenario
            .finish(&run, answer(json!({"doc":document}).to_string()))
            .await?;
        scenario.tick().await?;
    }
    let workflow = scenario.terminal(3).await?;
    assert_eq!(workflow.invocations.succeeded, 3);
    assert_eq!(workflow.last_event_seq, 11);
    assert!(
        matches!(workflow.status, WorkflowStatus::Succeeded { result }
        if result == json!([{"doc":"one"},{"doc":"two"},{"doc":"three"}]))
    );
    Ok(())
}

#[tokio::test]
async fn invalid_output_retries_with_a_fresh_run_then_exhausts_attempts() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let first = scenario.claim().await?;
    scenario.finish(&first, answer("[]".into())).await?;
    scenario.tick().await?;
    let second = scenario.claim().await?;
    assert_ne!(first.fence.run_id, second.fence.run_id);
    assert_ne!(first.session_id, second.session_id);
    scenario.finish(&second, timeout()).await?;
    scenario.tick().await?;
    let workflow = scenario.terminal(2).await?;
    assert!(
        matches!(workflow.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::InvocationFailed)
    );
    let events = query_as::<_, (String, Option<String>)>(
        "SELECT type, payload->>'code' FROM workflow_event WHERE application_id = $1 AND workflow_id = $2 AND seq > 3 ORDER BY seq",
    ).bind(scenario.fixture.id.0).bind(scenario.id.0).fetch_all(&scenario.fixture.pool).await?;
    assert_eq!(
        events,
        [
            ("invocation.retrying".into(), Some("output_invalid".into())),
            ("invocation.started".into(), None),
            ("invocation.failed".into(), Some("provider_timeout".into())),
            ("workflow.failed".into(), None)
        ]
    );
    Ok(())
}

#[tokio::test]
async fn safe_timeout_and_independent_cancellation_retry_to_verbatim_success() -> TestResult {
    for outcome in [timeout(), Finished::Cancelled] {
        let mut scenario =
            Scenario::new(json!({"kind":"agent","id":"read","prompt":["Read"]})).await?;
        scenario.tick().await?;
        let first = scenario.claim().await?;
        scenario.finish(&first, outcome).await?;
        scenario.tick().await?;
        let retry = scenario.claim().await?;
        scenario.finish(&retry, answer("42".into())).await?;
        scenario.tick().await?;
        assert!(
            matches!(scenario.terminal(2).await?.status, WorkflowStatus::Succeeded { result } if result == "42")
        );
    }
    Ok(())
}

#[tokio::test]
async fn terminal_failure_honors_null_without_a_retry() -> TestResult {
    for code in [
        FailureCode::UnsupportedCapability,
        FailureCode::ModelCallLimitExceeded,
        FailureCode::AnomalyDetected,
    ] {
        let mut root = agent();
        root["onFailure"] = json!("null");
        let mut scenario = Scenario::new(root).await?;
        scenario.tick().await?;
        let run = scenario.claim().await?;
        scenario
            .finish(
                &run,
                Finished::Failed(RunFailure {
                    code,
                    message: "unsupported".into(),
                    reason: None,
                }),
            )
            .await?;
        scenario.tick().await?;
        assert!(matches!(
            scenario.terminal(1).await?.status,
            WorkflowStatus::Succeeded {
                result: Value::Null
            }
        ));
    }
    Ok(())
}
