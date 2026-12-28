use super::*;
use crate::tests::workflows::{configure, submit, tick};
use patina_contracts::{
    WorkflowId,
    v1::{WorkflowInvocationFailureCode, WorkflowStatus},
};
use patina_store::workflows::{get_workflow, list_workflow_invocations};
use std::sync::atomic::AtomicUsize;

/// The end user declines the write and the next model call fails, so the run
/// fails with a retryable error after a write that never started.
async fn assert_waiting_invocation(
    fixture: &Fixture,
    workflow: patina_contracts::WorkflowId,
    claim: &ClaimedRun,
) -> TestResult {
    let page = patina_store::workflows::list_workflow_invocations(
        &fixture.pool,
        fixture.scope(),
        workflow,
        0,
        10,
    )
    .await?
    .ok_or("missing workflow")?;
    let [invocation] = page.invocations.as_slice() else {
        return Err("expected one invocation".into());
    };
    assert_eq!(invocation.run_id, Some(claim.fence.run_id));
    assert_eq!(invocation.pending_inputs.len(), 1);
    assert!(
        patina_store::run_inputs::detail(
            &fixture.pool,
            fixture.scope(),
            claim.fence.run_id,
            invocation.pending_inputs[0].input_id,
        )
        .await?
        .is_some()
    );
    Ok(())
}

pub(super) async fn run_declined_gateway_write(
    fixture: &Fixture,
    claim: &ClaimedRun,
    calls: &std::sync::atomic::AtomicUsize,
) -> TestResult {
    use crate::gateway::{Gateways, RunTools};

    let gateways = Gateways::default();
    let gateway = gateways
        .prepare(
            &fixture.pool,
            claim.fence,
            tokio::time::Instant::now() + Duration::from_secs(30),
        )
        .await
        .map_err(|_| "gateway preparation failed")?
        .ok_or("gateway not prepared")?;
    let catalog = gateway
        .catalog()
        .map_err(|_| "gateway catalog failed")?
        .with_discovery(true)?;
    let (definition, tool) = catalog.deferred().next().ok_or("no gateway tool")?;
    let reference = &tool.reference;
    assert!(definition.mutates());
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[(
                "operation",
                "call_tool",
                json!({"ref":reference,"arguments_json":"{}"}),
            )])),
            Err(ProviderError::Http {
                status: hyper::StatusCode::BAD_REQUEST,
                error_type: None,
                error_code: None,
                message: None,
                source: Box::new(ProviderError::RequestFailed("request refused".into())),
            }),
        ],
    );
    let tools = RunTools {
        reporting: None,
        workspace: None,
        gateway: Some(&gateway),
        external: None,
        platform: None,
        skills: None,
        delivery: None,
    };
    let workflow = claim.workflow_id.ok_or("missing workflow")?;
    let stop = CancellationToken::new();
    let worker = fixture.worker();
    worker
        .supervise(claim, &stop, |agent| {
            let (provider, catalog, tools) = (&provider, &catalog, &tools);
            async move {
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                    .await
            }
        })
        .await;
    assert_waiting_invocation(fixture, workflow, claim).await?;
    answer_write(
        fixture,
        claim.fence.run_id,
        patina_contracts::v1::AnswerRunInputRequest::Decline,
    )
    .await?;
    let resumed = fixture.claim().await?;
    assert!(resumed.resumed);
    let gateway = gateways
        .prepare(
            &fixture.pool,
            resumed.fence,
            tokio::time::Instant::now() + Duration::from_secs(30),
        )
        .await
        .map_err(|_| "gateway preparation failed")?
        .ok_or("missing gateway")?;
    let resumed_tools = RunTools {
        gateway: Some(&gateway),
        ..tools
    };
    worker
        .supervise(&resumed, &stop, |agent| {
            let (provider, catalog, tools) = (&provider, &catalog, &resumed_tools);
            async move {
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), catalog, tools)
                    .await
            }
        })
        .await;
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(fixture.snapshot(claim.fence.run_id).await?.status, "failed");
    Ok(())
}

async fn gateway_workflow(
    fixture: &Fixture,
    effect: Effect,
) -> TestResult<(WorkflowId, ClaimedRun)> {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = tool_calls::echoing_gateway(Arc::clone(&calls)).await?;
    let policy = configure(fixture, &format!("{}/mcp", server.base)).await?;
    let id = submit(fixture, json!({
        "policy":policy,
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1},
        "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"agent","id":"record","gateway":true,
            "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1},"tools":{"gateway":[if effect==Effect::Write {"Write-Record"} else {"Read-Record"}]}}},"prompt":["Process the record"]}}}
    })).await?;
    assert_eq!(tick(fixture, 1).await?, 1);
    let claim = fixture.claim().await?;
    Box::pin(tool_calls::run_gateway_call(
        fixture, &claim, &calls, effect,
    ))
    .await?;
    assert_eq!(tick(fixture, 2).await?, 1);
    Ok((id, claim))
}

#[tokio::test]
async fn workflow_harvests_a_settled_gateway_read() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (id, _) = gateway_workflow(&fixture, Effect::Read).await?;
    let snapshot = get_workflow(&fixture.pool, fixture.scope(), id)
        .await?
        .ok_or("missing workflow")?;
    assert!(matches!(snapshot.status, WorkflowStatus::Succeeded { result } if result == "done"));
    Ok(())
}

#[tokio::test]
async fn workflow_never_retries_an_unsettled_gateway_write() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (id, claim) = gateway_workflow(&fixture, Effect::Write).await?;
    let page =
        patina_store::workflows::list_workflow_events(&fixture.pool, fixture.scope(), id, 0, 100)
            .await?
            .ok_or("missing events")?;
    let approvals: Vec<_> = page
        .events
        .iter()
        .map(|event| json!(event.body))
        .filter(|body| body.get("inputId").is_some())
        .collect();
    assert_eq!(approvals.len(), 2);
    assert_eq!(approvals[0]["type"], "input.requested");
    assert_eq!(approvals[0]["path"], "record");
    assert_eq!(approvals[0]["runId"], json!(claim.fence.run_id));
    assert_eq!(approvals[1]["type"], "input.resolved");
    assert_eq!(approvals[1]["inputId"], approvals[0]["inputId"]);
    assert_eq!(approvals[1]["resolution"], "approve");
    assert_eq!(tick(&fixture, 3).await?, 0);
    let snapshot = get_workflow(&fixture.pool, fixture.scope(), id)
        .await?
        .ok_or("missing workflow")?;
    assert!(matches!(snapshot.status, WorkflowStatus::Failed { .. }));
    let page = list_workflow_invocations(&fixture.pool, fixture.scope(), id, 0, 10)
        .await?
        .ok_or("missing invocations")?;
    let [invocation] = page.invocations.as_slice() else {
        return Err("expected one invocation".into());
    };
    assert_eq!(invocation.attempts, 1);
    assert_eq!(invocation.run_id, Some(claim.fence.run_id));
    assert!(matches!(
        invocation.failure.as_ref().map(|failure| &failure.code),
        Some(WorkflowInvocationFailureCode::ToolOutcomeUncertain)
    ));
    Ok(())
}

#[tokio::test]
async fn workflow_retries_a_failed_run_whose_write_was_declined() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let calls = Arc::new(AtomicUsize::new(0));
    let server = tool_calls::echoing_gateway(Arc::clone(&calls)).await?;
    let policy = configure(&fixture, &format!("{}/mcp", server.base)).await?;
    let effect = Effect::Write;
    let id = submit(&fixture, json!({
        "policy":policy,
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1},
        "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"agent","id":"record","gateway":true,
            "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1},"tools":{"gateway":[if effect==Effect::Write {"Write-Record"} else {"Read-Record"}]}}},"prompt":["Process the record"]}}}
    })).await?;
    assert_eq!(tick(&fixture, 1).await?, 1);
    let claim = fixture.claim().await?;
    Box::pin(tool_calls::run_declined_gateway_write(
        &fixture, &claim, &calls,
    ))
    .await?;
    assert_eq!(tick(&fixture, 2).await?, 1);
    let pins: Vec<(i32, i32, String)> = sqlx::query_as(
        "SELECT workflow_step_ordinal,workflow_step_attempt,execution_policy_version FROM run
         WHERE application_id=$1 AND execution_root_id=$2 ORDER BY workflow_step_attempt",
    )
    .bind(fixture.app.0)
    .bind(id.0)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(
        pins,
        [
            (1, 1, "root-ledger-v2".into()),
            (1, 2, "root-ledger-v2".into())
        ]
    );
    let page = list_workflow_invocations(&fixture.pool, fixture.scope(), id, 0, 10)
        .await?
        .ok_or("missing invocations")?;
    let [invocation] = page.invocations.as_slice() else {
        return Err("expected one invocation".into());
    };
    assert_eq!(invocation.attempts, 2);
    assert_ne!(invocation.run_id, Some(claim.fence.run_id));
    Ok(())
}
