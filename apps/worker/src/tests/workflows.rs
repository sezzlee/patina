use std::sync::atomic::AtomicUsize;

use chrono::{SecondsFormat, TimeDelta, Utc};
use patina_contracts::{
    WorkflowId,
    v1::{WorkflowInvocationFailureCode, WorkflowStatus},
};
use patina_store::gateway::catalog::Effect;
use patina_store::workflows::{
    SubmitWorkflowOutcome, advance_due_workflows, get_workflow, list_workflow_invocations,
    submit_workflow,
};

use super::{tool_calls::ProviderScript, *};

pub(super) async fn submit(fixture: &Fixture, mut request: Value) -> TestResult<WorkflowId> {
    let now = Utc::now();
    request["limits"] = json!({"maxInvocations":3,"maxAttempts":2,"maxParallel":3});
    request["deadlineAt"] =
        json!((now + TimeDelta::hours(1)).to_rfc3339_opts(SecondsFormat::Millis, true));
    let request = serde_json::from_value(request)?;
    let SubmitWorkflowOutcome::Accepted(workflow) =
        submit_workflow(&fixture.pool, fixture.scope(), "documents", &request, now).await?
    else {
        return Err("workflow not accepted".into());
    };
    Ok(workflow.id)
}

pub(super) async fn tick(fixture: &Fixture, seconds: i64) -> TestResult<u64> {
    Ok(advance_due_workflows(
        &fixture.pool,
        Some(fixture.app),
        Utc::now() + TimeDelta::seconds(seconds),
        1,
        Duration::from_millis(100),
    )
    .await?)
}

#[tokio::test]
async fn workflow_restarts_after_two_documents_and_returns_one_ordered_table() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query("UPDATE profile_revision SET capabilities = '{\"structuredOutput\":true}' WHERE profile_id=$1 AND revision=1")
        .bind(&fixture.profile.0).execute(&fixture.pool).await?;
    let id = submit(
        &fixture,
        json!({
            "input":["one","two","three"],
            "definition":{"version":1,"root":{"kind":"sequence","id":"main","steps":[
                {"kind":"map","id":"documents","maxItems":3,"items":{"kind":"input","path":[]},
                 "body":{"kind":"agent","id":"review","profileId":fixture.profile.0,
                         "prompt":[{"kind":"item","path":[]}],"outputSchema":{"type":"object"}}},
                {"kind":"value","id":"table","value":{"kind":"object","fields":{
                    "rows":{"kind":"step","id":"documents","path":[]}}}}
            ]}}
        }),
    )
    .await?;
    assert_eq!(tick(&fixture, 1).await?, 1);
    let mut runs = Vec::new();
    let mut previous = None;
    for documents in [&["one", "two"][..], &["three"][..]] {
        let worker = fixture.worker();
        let registration = fixture.registration(true).await?;
        assert_ne!(previous, Some(registration.instance_id));
        for document in documents {
            let claim = claim_run(
                &fixture.pool,
                &registration,
                Some(fixture.app),
                LEASE,
                QUEUE,
            )
            .await?
            .ok_or("document was not claimed")?;
            assert_eq!(claim.workflow_id, Some(id));
            assert_eq!(claim.input["text"], *document);
            let answer = Message::assistant().with_text(json!({"doc":document}).to_string());
            let provider = ProviderScript::new(&patina_tools::Catalog::default(), [Ok(answer)]);
            worker
                .supervise(&claim, &CancellationToken::new(), |agent| async move {
                    agent
                        .execute(crate::agent::ModelSource::ApiKey(&provider))
                        .await
                })
                .await;
            runs.push(claim.fence.run_id.0);
            assert_eq!(
                fixture.snapshot(claim.fence.run_id).await?.status,
                "succeeded"
            );
            assert_eq!(tick(&fixture, i64::try_from(runs.len())? + 1).await?, 1);
        }
        let snapshot = get_workflow(&fixture.pool, fixture.scope(), id)
            .await?
            .ok_or("missing workflow")?;
        assert_eq!(snapshot.invocations.succeeded, u64::try_from(runs.len())?);
        registration.expire(&fixture.pool).await?;
        previous = Some(registration.instance_id);
    }
    let snapshot = get_workflow(&fixture.pool, fixture.scope(), id)
        .await?
        .ok_or("missing workflow")?;
    assert!(
        matches!(snapshot.status, WorkflowStatus::Succeeded { result }
        if result == json!({"rows":[{"doc":"one"},{"doc":"two"},{"doc":"three"}]}))
    );
    let persisted: Vec<Uuid> =
        query_scalar("SELECT id FROM run WHERE application_id=$1 AND workflow_id=$2 ORDER BY id")
            .bind(fixture.app.0)
            .bind(id.0)
            .fetch_all(&fixture.pool)
            .await?;
    runs.sort_unstable();
    assert_eq!(persisted, runs);
    Ok(())
}

async fn gateway_workflow(
    fixture: &Fixture,
    effect: Effect,
) -> TestResult<(WorkflowId, ClaimedRun)> {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = tool_calls::echoing_gateway(Arc::clone(&calls)).await?;
    let policy = tool_calls::configure_gateway(fixture, &format!("{}/mcp", server.base)).await?;
    let id = submit(fixture, json!({
        "policy":policy,
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1},
        "definition":{"version":1,"root":{"kind":"agent","id":"record","gateway":true,
            "profileId":fixture.profile.0,"prompt":["Process the record"]}}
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
    let policy = tool_calls::configure_gateway(&fixture, &format!("{}/mcp", server.base)).await?;
    let id = submit(&fixture, json!({
        "policy":policy,
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1},
        "definition":{"version":1,"root":{"kind":"agent","id":"record","gateway":true,
            "profileId":fixture.profile.0,"prompt":["Process the record"]}}
    })).await?;
    assert_eq!(tick(&fixture, 1).await?, 1);
    let claim = fixture.claim().await?;
    Box::pin(tool_calls::run_declined_gateway_write(
        &fixture, &claim, &calls,
    ))
    .await?;
    assert_eq!(tick(&fixture, 2).await?, 1);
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
