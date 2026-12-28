use super::*;

#[tokio::test]
async fn directly_submitted_write_waits_for_approval_within_its_deadline() -> TestResult {
    let (f, calls, _server, workflow) = direct_fixture(Effect::Write, "saved").await?;
    let original =
        (Utc::now() + TimeDelta::seconds(60)).to_rfc3339_opts(SecondsFormat::Millis, true);
    let id=submit(&f,json!({
        "policy":{"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"forward","gatewayApprovalKind":"gateway_tool"},
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1},
        "definition":workflow,"deadlineAt":original
    })).await?;
    let read = || get_workflow(&f.pool, f.scope(), id);
    assert_eq!(
        read().await?.ok_or("missing workflow")?.deadline_at,
        original
    );
    drive_now(&f).await?;
    let run = f.claim().await?;
    Box::pin(dispatch_direct(&f, &run)).await?;
    let now = patina_store::workflows::database_now(&f.pool).await?;
    assert!(now < original.parse::<chrono::DateTime<Utc>>()?);
    drive_now(&f).await?;
    let waiting = read().await?.ok_or("missing workflow")?;
    assert!(matches!(waiting.status, WorkflowStatus::Running {}));
    assert!(waiting.deadline_at.parse::<chrono::DateTime<Utc>>()? > now);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    tool_calls::answer_write(
        &f,
        run.fence.run_id,
        patina_contracts::v1::AnswerRunInputRequest::Approve,
    )
    .await?;
    let approved = f.claim().await?;
    assert_eq!(approved.fence.run_id, run.fence.run_id);
    Box::pin(dispatch_direct(&f, &approved)).await?;
    drive_now(&f).await?;
    let done = read().await?.ok_or("missing workflow")?;
    assert!(matches!(done.status,WorkflowStatus::Succeeded{result} if result[0]["text"]=="saved"));
    assert_eq!(done.deadline_at, original);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

async fn finish_parallel_agent(f: &Fixture, workflow_id: WorkflowId) -> TestResult {
    let agent = f.claim().await?;
    assert_eq!(agent.workflow_id, Some(workflow_id));
    assert_eq!(agent.input["text"], "Read");
    finish_run(
        &f.pool,
        agent.fence,
        Finished::Succeeded(patina_contracts::v1::RunResult::Text {
            text: "done".into(),
            citations: vec![],
        }),
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn workflow_approval_pauses_the_step_child_and_chat_budget() -> TestResult {
    use patina_store::mcp_tasks::take_resume;
    let (f, calls, server, mut workflow) = direct_fixture(Effect::Write, "saved").await?;
    let write = workflow["definition"]["root"].take();
    workflow["definition"]["root"] = json!({"kind":"parallel","id":"work","branches":[write,
        {"kind":"agent","id":"sibling","agent":{"type":"inline","definition":{
            "formatVersion":1,"profile":{"id":f.profile,"revision":1}}},"prompt":["Read"]}]});
    query("UPDATE application SET max_active_workflow_runs=3,max_active_runs_per_tenant=3 WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    let (parent, call) = park_gateway_workflow(&f, &server, workflow, 60).await?;
    drive_now(&f).await?;
    let child = f.claim().await?;
    let workflow_id = child.workflow_id.ok_or("missing workflow")?;
    Box::pin(dispatch_direct(&f, &child)).await?;
    finish_parallel_agent(&f, workflow_id).await?;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(patina_store::ledger::sweep(&f.pool, Some(f.app)).await?, 0);
    drive_now(&f).await?;
    let snapshot = get_workflow(&f.pool, f.scope(), workflow_id)
        .await?
        .ok_or("missing workflow")?;
    assert!(matches!(snapshot.status, WorkflowStatus::Running {}));
    assert_eq!(snapshot.invocations.succeeded, 1);
    assert!(snapshot.deadline_at.parse::<chrono::DateTime<Utc>>()? > Utc::now());
    tool_calls::answer_write(
        &f,
        child.fence.run_id,
        patina_contracts::v1::AnswerRunInputRequest::Approve,
    )
    .await?;
    let approved = f.claim().await?;
    assert_eq!(approved.fence.run_id, child.fence.run_id);
    Box::pin(dispatch_direct(&f, &approved)).await?;
    drive_now(&f).await?;
    let resumed = f.claim().await?;
    assert_eq!(resumed.fence.run_id, parent.fence.run_id);
    assert!(resumed.deadline_ms.is_some_and(|ms| ms > 0 && ms <= 60000));
    let excluded_wait: bool = query_scalar(
        "SELECT human_wait_used_us>=20000 AND human_since IS NULL AND running_since IS NOT NULL
 FROM execution_root WHERE (application_id,id)=($1,$2)
 AND NOT EXISTS(SELECT FROM run_metrics WHERE (application_id,run_id)=($1,$3))",
    )
    .bind(f.app.0)
    .bind(parent.fence.run_id.0)
    .bind(child.fence.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(excluded_wait);
    let done = get_workflow(&f.pool, f.scope(), workflow_id)
        .await?
        .ok_or("missing child")?;
    assert!(matches!(done.status, WorkflowStatus::Succeeded { .. }));
    let (parent_deadline,wall):(chrono::DateTime<Utc>,chrono::DateTime<Utc>)=query_as("SELECT r.execution_deadline_at,date_trunc('milliseconds',n.wall_deadline_at) FROM run r JOIN execution_node n ON (n.application_id,n.root_id)=(r.application_id,r.id) WHERE (r.application_id,r.id,n.id)=($1,$2,$3)").bind(f.app.0).bind(parent.fence.run_id.0).bind(workflow_id.0).fetch_one(&f.pool).await?;
    assert!(parent_deadline <= wall);
    assert_eq!(wall, done.deadline_at.parse::<chrono::DateTime<Utc>>()?);
    assert_eq!(
        take_resume(&f.pool, resumed.fence)
            .await?
            .ok_or("missing result")?
            .tool_call_id,
        call
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}
