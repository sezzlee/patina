use super::*;

#[tokio::test]
async fn direct_step_executes_gateway_read_without_a_model() -> TestResult {
    direct_step(Effect::Read, false).await
}

#[tokio::test]
async fn direct_write_requires_permission_and_gateway_owned_dispatches_once() -> TestResult {
    let (f, calls, _server, definition) = direct_fixture(Effect::Write, "saved").await?;
    query("UPDATE application SET gateway_owns_writes=true WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    let mut body = json!({"definition":definition,"deadlineAt":(Utc::now()+TimeDelta::minutes(5)).to_rfc3339_opts(SecondsFormat::Millis,true),
        "limits":{"maxInvocations":1,"maxParallel":1},"gatewayScopeId":Uuid::now_v7(),
        "policy":{"version":1,"tools":{"gateway":{"mode":"all"}},"approvals":"decline"},
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1,"catalogDigest":tool_calls::workflow_offer(false)?.0}});
    let declined = serde_json::from_value(body.clone())?;
    assert!(matches!(
        submit_workflow(&f.pool, f.scope(), "documents", &declined, Utc::now()).await?,
        SubmitWorkflowOutcome::AuthorityExceeded
    ));
    body["policy"]["approvals"] = json!("gateway");
    let id = submit(&f, body).await?;
    tick(&f, 1).await?;
    let claim = f.claim().await?;
    dispatch_direct(&f, &claim).await?;
    tick(&f, 2).await?;
    assert!(matches!(
        get_workflow(&f.pool, f.scope(), id)
            .await?
            .ok_or("workflow")?
            .status,
        WorkflowStatus::Succeeded { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(query_scalar::<_,bool>("SELECT gateway_owned AND input_id IS NULL AND state='succeeded' FROM gateway_operation WHERE (application_id,run_id)=($1,$2)").bind(f.app.0).bind(claim.fence.run_id.0).fetch_one(&f.pool).await?);
    Ok(())
}

#[tokio::test]
async fn direct_step_waits_for_approval_and_never_repeats_an_uncertain_write() -> TestResult {
    direct_step(Effect::Write, false).await
}

#[tokio::test]
async fn direct_write_timeout_after_approval_never_replays_the_sent_call() -> TestResult {
    let gate = Arc::new(tool_calls::WorkflowGate::default());
    gate.hold_call.store(true, Ordering::SeqCst);
    let (f, calls, _server, mut workflow) =
        scripted_fixture(Effect::Write, "saved", Some(gate), None).await?;
    workflow["definition"]["root"]["timeoutMs"] = json!(1250);
    workflow["definition"]["root"]["retry"] =
        json!({"maxAttempts":2,"initialDelayMs":0,"backoffRate":1,"maxDelayMs":0});
    let id = submit_direct(&f, workflow).await?;
    tick(&f, 1).await?;
    let claim = f.claim().await?;
    Box::pin(dispatch_direct(&f, &claim)).await?;
    tool_calls::answer_write(
        &f,
        claim.fence.run_id,
        patina_contracts::v1::AnswerRunInputRequest::Approve,
    )
    .await?;
    let resumed = f.claim().await?;
    tokio::time::timeout(
        Duration::from_secs(10),
        Box::pin(dispatch_direct(&f, &resumed)),
    )
    .await??;
    tick(&f, 2).await?;
    let page = list_workflow_invocations(&f.pool, f.scope(), id, 0, 10)
        .await?
        .ok_or("missing invocations")?;
    let step = &page.invocations[0];
    assert_eq!(step.attempts, 1);
    assert!(matches!(
        step.failure.as_ref().map(|f| &f.code),
        Some(WorkflowInvocationFailureCode::ToolOutcomeUncertain)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(tick(&f, 3).await?, 0);
    Ok(())
}

#[tokio::test]
async fn direct_step_fails_closed_on_changed_effect() -> TestResult {
    direct_step(Effect::Read, true).await
}

async fn direct_step(effect: Effect, change_effect: bool) -> TestResult {
    let gate = Arc::new(tool_calls::WorkflowGate::default());
    let (fixture, calls, _server, workflow) =
        scripted_fixture(effect, tool_calls::ECHO_TOKEN, Some(gate.clone()), None).await?;
    let id = submit(&fixture,json!({
        "policy":{"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"forward","gatewayApprovalKind":"gateway_tool"},
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1},
        "definition":workflow
    })).await?;
    if change_effect {
        gate.drift.store(true, Ordering::SeqCst);
        tick(&fixture, 1).await?;
        dispatch_direct(&fixture, &fixture.claim().await?).await?;
        tick(&fixture, 2).await?;
        let snapshot = get_workflow(&fixture.pool, fixture.scope(), id)
            .await?
            .ok_or("missing workflow")?;
        assert!(
            matches!(&snapshot.status,WorkflowStatus::Failed{failure} if failure.code==patina_contracts::v1::WorkflowFailureCode::ToolContractChanged),
            "{}",
            serde_json::to_value(&snapshot.status)?
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        return Ok(());
    }
    assert_eq!(tick(&fixture, 1).await?, 1);
    let claim = fixture.claim().await?;
    assert_eq!(claim.workflow_id, Some(id));
    Box::pin(dispatch_direct(&fixture, &claim)).await?;
    if effect == Effect::Write {
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        tool_calls::answer_write(
            &fixture,
            claim.fence.run_id,
            patina_contracts::v1::AnswerRunInputRequest::Approve,
        )
        .await?;
        let resumed = fixture.claim().await?;
        assert_eq!(resumed.fence.run_id, claim.fence.run_id);
        Box::pin(dispatch_direct(&fixture, &resumed)).await?;
    }
    assert_eq!(tick(&fixture, 2).await?, 1);
    let snapshot = get_workflow(&fixture.pool, fixture.scope(), id)
        .await?
        .ok_or("missing workflow")?;
    if effect == Effect::Write {
        assert!(matches!(snapshot.status, WorkflowStatus::Failed { .. }));
        let page = list_workflow_invocations(&fixture.pool, fixture.scope(), id, 0, 10)
            .await?
            .ok_or("missing invocations")?;
        assert_eq!(page.invocations[0].attempts, 1);
        assert!(matches!(
            page.invocations[0].failure.as_ref().map(|f| &f.code),
            Some(WorkflowInvocationFailureCode::ToolOutcomeUncertain)
        ));
        assert_eq!(tick(&fixture, 3).await?, 0);
    } else {
        assert!(
            matches!(snapshot.status,WorkflowStatus::Succeeded {result} if result[0]["text"]=="record found")
        );
    }
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn workflow_dispatches_one_direct_gateway_node() -> TestResult {
    let (f, calls, _server, definition) =
        direct_fixture(Effect::Read, tool_calls::ECHO_TOKEN).await?;
    f.registration(true).await?;
    query(
        "UPDATE application SET execution_policy_version='root-ledger-v2',
        root_execution_limit_us=120000000,root_wall_limit_us=240000000,root_max_parallel=2,
        root_max_model_attempts=20,root_max_model_turns=20 WHERE id=$1",
    )
    .bind(f.app.0)
    .execute(&f.pool)
    .await?;
    let id=submit(&f,json!({
        "policy":{"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"forward","gatewayApprovalKind":"gateway_tool"},
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1},
        "definition":definition
    })).await?;
    tick(&f, 1).await?;
    let step = f.claim().await?;
    assert_eq!(step.workflow_id, Some(id));
    Box::pin(dispatch_direct(&f, &step)).await?;
    tick(&f, 2).await?;
    let w = get_workflow(&f.pool, f.scope(), id)
        .await?
        .ok_or("missing workflow")?;
    assert!(
        matches!(w.status, WorkflowStatus::Succeeded { .. }),
        "{}",
        serde_json::to_value(&w.status)?
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    let nodes: i64 = query_scalar(
        "SELECT count(*) FROM execution_node WHERE application_id=$1 AND root_id=$2 AND run_id=$3",
    )
    .bind(f.app.0)
    .bind(id.0)
    .bind(step.fence.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(nodes, 1);
    Ok(())
}
