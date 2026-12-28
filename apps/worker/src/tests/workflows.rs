// file-length-exemption: Workflow tests drive direct and agent steps with the same fixtures for gateway approval and retry.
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

fn policy() -> Value {
    json!({"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"forward","gatewayApprovalKind":"gateway_tool"})
}

async fn configure(f: &Fixture, url: &str) -> TestResult<Value> {
    f.registration(true).await?;
    query("WITH app AS (UPDATE application SET tool_gateway_name='fixture',tool_gateway_url=$2,allow_approval_forwarding=true WHERE id=$1 RETURNING id,gateway_registration_generation)
        INSERT INTO mcp_server_policy(application_id,registration_generation,user_catalog_rules)
        SELECT id,gateway_registration_generation,$3 FROM app")
        .bind(f.app.0).bind(url).bind(json!({"read":[{"exact":"Read-Record"}],"write":[{"exact":"Write-Record"}]})).execute(&f.pool).await?;
    query("UPDATE profile_revision SET capabilities=capabilities||'{\"tools\":true}', settings=settings||$2 WHERE profile_id=$1")
        .bind(&f.profile.0)
        .bind(json!({"toolPolicy":{"gateway":{"mode":"all"}}}))
        .execute(&f.pool)
        .await?;
    Ok(policy())
}

pub(crate) async fn submit(fixture: &Fixture, mut request: Value) -> TestResult<WorkflowId> {
    let now = Utc::now();
    request["limits"] = json!({"maxInvocations":3,"maxAttempts":2,"maxParallel":3});
    if request.get("deadlineAt").is_none() {
        request["deadlineAt"] =
            json!((now + TimeDelta::hours(1)).to_rfc3339_opts(SecondsFormat::Millis, true));
    }
    if request.get("toolGateway").is_some() {
        request["gatewayScopeId"] = json!(Uuid::now_v7());
        request["toolGateway"]["catalogDigest"] = json!(tool_calls::workflow_offer(false)?.0);
    }
    let request: patina_contracts::v1::SubmitWorkflowRequest = serde_json::from_value(request)?;
    let mut outcome =
        submit_workflow(&fixture.pool, fixture.scope(), "documents", &request, now).await?;
    if let SubmitWorkflowOutcome::CatalogRequired(pending) = outcome {
        let listed = pending
            .list(
                &patina_tools::mcp::user_catalog::CatalogCache::default(),
                request.tool_gateway.as_ref().ok_or("grant")?,
            )
            .await?;
        outcome = patina_store::workflows::submit_listed(
            &fixture.pool,
            fixture.scope(),
            "documents",
            &request,
            Utc::now(),
            Some(&listed),
        )
        .await?;
    }
    let SubmitWorkflowOutcome::Accepted(workflow) = outcome else {
        return Err("workflow not accepted".into());
    };
    Ok(workflow.id)
}

pub(crate) async fn tick(fixture: &Fixture, seconds: i64) -> TestResult<u64> {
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
            "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"sequence","id":"main","steps":[
                {"kind":"map","id":"documents","maxItems":3,"items":{"kind":"input","path":[]},
                 "body":{"kind":"agent","id":"review","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}}},
                         "prompt":[{"kind":"item","path":[]}],"outputSchema":{"type":"object"}}},
                {"kind":"value","id":"table","value":{"kind":"object","fields":{
                    "rows":{"kind":"step","id":"documents","path":[]}}}}
            ]}}}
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

async fn dispatch_direct(fixture: &Fixture, claim: &ClaimedRun) -> TestResult {
    Box::pin(prepared_dispatch(fixture, claim, None)).await
}

async fn prepared_dispatch(
    fixture: &Fixture,
    claim: &ClaimedRun,
    revoke: Option<&'static str>,
) -> TestResult {
    let gateways = crate::gateway::Gateways::default();
    let gateway = gateways
        .prepare(
            &fixture.pool,
            claim.fence,
            tokio::time::Instant::now() + Duration::from_secs(30),
        )
        .await
        .map_err(|_| "gateway preparation failed")?
        .ok_or("gateway not prepared")?;
    if let Some(statement) = revoke {
        query(statement)
            .bind(fixture.app.0)
            .execute(&fixture.pool)
            .await?;
    }
    execute_prepared(fixture, claim, &gateway).await
}

async fn execute_prepared(
    fixture: &Fixture,
    claim: &ClaimedRun,
    gateway: &crate::gateway::GatewayTools<'_>,
) -> TestResult {
    Box::pin(
        fixture
            .worker()
            .supervise(claim, &CancellationToken::new(), |agent| async move {
                agent.execute_gateway(Some(gateway)).await
            }),
    )
    .await;
    Ok(())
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

async fn direct_fixture(
    effect: Effect,
    write_reply: &'static str,
) -> TestResult<(
    Fixture,
    Arc<AtomicUsize>,
    super::subscription::Server,
    Value,
)> {
    scripted_fixture(effect, write_reply, None, None).await
}

async fn scripted_fixture(
    effect: Effect,
    write_reply: &'static str,
    gate: Option<Arc<tool_calls::WorkflowGate>>,
    reply: Option<Value>,
) -> TestResult<(
    Fixture,
    Arc<AtomicUsize>,
    super::subscription::Server,
    Value,
)> {
    let f = Fixture::new(None).await?;
    let calls = Arc::new(AtomicUsize::new(0));
    let server = tool_calls::gateway_script(Arc::clone(&calls), write_reply, gate, reply).await?;
    configure(&f, &format!("{}/mcp", server.base)).await?;
    let name = if effect == Effect::Write {
        "Write-Record"
    } else {
        "Read-Record"
    };
    let workflow = json!({"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{
        "kind":"tool","id":"record","target":{"source":"gateway","sourceId":"fixture","name":name,"effect":effect,"inputSchema":{"type":"object","additionalProperties":false}},
        "arguments":{"kind":"literal","value":{}},"outputSchema":{"type":"array"},"timeoutMs":60000,"maxOutputBytes":8192
    }}});
    Ok((f, calls, server, workflow))
}

#[tokio::test]
async fn direct_reads_stay_visible_and_check_live_permissions_after_preparation() -> TestResult {
    for revoke in [
        "UPDATE mcp_server_policy SET user_catalog_rules='{}' WHERE application_id=$1",
        "UPDATE mcp_server_policy SET enabled=false WHERE application_id=$1",
    ] {
        let (f, calls, _server, workflow) =
            direct_fixture(Effect::Read, tool_calls::ECHO_TOKEN).await?;
        let id=submit(&f,json!({"definition":workflow,
            "policy":{"version":1,"tools":{"native":"none","gateway":{"mode":"all"}}},
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1}
        })).await?;
        tick(&f, 1).await?;
        let live = || {
            patina_store::admin::live::snapshot(
                &f.pool,
                patina_contracts::admin::AdminLiveQuery {
                    application_id: Some(f.app),
                    reason: None,
                },
            )
        };
        let queued = live().await?.oldest_queued_runs;
        assert_eq!(queued.len(), 1);
        assert!(queued[0].profile_id.is_none());
        let claim = f.claim().await?;
        let detail = patina_store::admin::runs::find_run_detail(&f.pool, claim.fence.run_id)
            .await?
            .ok_or("missing run")?;
        assert!(detail.input.is_null());
        assert_eq!(
            live().await?.longest_running_runs[0].run_id,
            claim.fence.run_id
        );
        let message = patina_contracts::v1::SendRunMessageRequest {
            text: "steer".into(),
        };
        assert!(matches!(
            patina_store::run_messages::enqueue(
                &f.pool,
                f.scope(),
                claim.fence.run_id,
                "steer",
                &message
            )
            .await?,
            patina_store::run_messages::EnqueueOutcome::Closed
        ));
        Box::pin(prepared_dispatch(&f, &claim, Some(revoke))).await?;
        let attempt = f.snapshot(claim.fence.run_id).await?;
        assert_eq!(attempt.status, "failed");
        assert_eq!(
            attempt.failure_code.as_deref(),
            Some("tool_contract_changed")
        );
        tick(&f, 2).await?;
        assert!(live().await?.oldest_queued_runs.is_empty());
        assert!(
            matches!(get_workflow(&f.pool,f.scope(),id).await?.ok_or("missing workflow")?.status,
            WorkflowStatus::Failed{failure} if failure.code==patina_contracts::v1::WorkflowFailureCode::ToolContractChanged)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[tokio::test]
async fn workflow_refuses_direct_and_agent_attempts_without_a_live_user_catalog_policy()
-> TestResult {
    for agent in [false, true] {
        for revoke in [
            "UPDATE mcp_server_policy SET enabled=false WHERE application_id=$1",
            "WITH removed AS (DELETE FROM mcp_server_policy WHERE application_id=$1
                 RETURNING application_id,registration_generation)
             INSERT INTO mcp_server_policy(application_id,registration_generation)
             SELECT application_id,registration_generation FROM removed",
        ] {
            let (f, _, _server, mut workflow) =
                direct_fixture(Effect::Read, tool_calls::ECHO_TOKEN).await?;
            if agent {
                workflow["definition"]["root"] = json!({
                    "kind":"agent","id":"record","gateway":true,"prompt":["Process the record"],
                    "agent":{"type":"inline","definition":{"formatVersion":1,
                        "profile":{"id":f.profile.0,"revision":1},"tools":{"gateway":["Read-Record"]}}}
                });
            }
            let id = submit_direct(&f, workflow).await?;
            query(revoke).bind(f.app.0).execute(&f.pool).await?;
            assert_eq!(tick(&f, 1).await?, 1);
            let workflow = get_workflow(&f.pool, f.scope(), id)
                .await?
                .ok_or("missing workflow")?;
            let WorkflowStatus::Failed { failure } = workflow.status else {
                return Err("expected failed workflow".into());
            };
            assert_eq!(
                failure.code,
                patina_contracts::v1::WorkflowFailureCode::ToolGatewayUnavailable,
                "{}",
                failure.message
            );
            let runs: i64 =
                query_scalar("SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id=$2")
                    .bind(f.app.0)
                    .bind(id.0)
                    .fetch_one(&f.pool)
                    .await?;
            assert_eq!(runs, 0);
        }
    }
    Ok(())
}

async fn drive_now(f: &Fixture) -> TestResult {
    let now = patina_store::workflows::database_now(&f.pool).await?;
    assert_eq!(
        advance_due_workflows(&f.pool, Some(f.app), now, 10, Duration::from_millis(1)).await?,
        1
    );
    Ok(())
}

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

#[tokio::test]
async fn published_gateway_step_keeps_its_contract_across_policy_changes() -> TestResult {
    use patina_store::catalog::{Publication, Publisher, publish};
    let (f, calls, _server, workflow) =
        direct_fixture(Effect::Read, tool_calls::ECHO_TOKEN).await?;
    let publication = || {
        serde_json::from_value(
            json!({"name":"read","displayName":"Read","body":{"kind":"workflow","definition":workflow["definition"]}}),
        )
    };
    let version = publish(
        &f.pool,
        f.app,
        "publish",
        Publisher::Operator,
        Publication::Create(publication()?),
    )
    .await?;
    for changed in [false, true] {
        if changed {
            query("UPDATE mcp_server_policy SET user_catalog_rules='{}' WHERE application_id=$1")
                .bind(f.app.0)
                .execute(&f.pool)
                .await?;
        }
        let entry = patina_store::admin::readiness::check(&f.pool)
            .await?
            .applications
            .into_iter()
            .find(|a| a.application_id == f.app)
            .ok_or("missing application")?;
        assert_eq!(
            entry
                .blockers
                .iter()
                .any(|b| b.starts_with("Catalog workflow read ")),
            changed,
            "{:?}",
            entry.blockers
        );
    }
    let replay = publish(
        &f.pool,
        f.app,
        "publish",
        Publisher::Operator,
        Publication::Create(publication()?),
    )
    .await?;
    assert_eq!(
        serde_json::to_value(&version)?,
        serde_json::to_value(replay)?
    );
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app.0)
        .bind(json!({"read":[{"exact":"Read-Record"}]}))
        .execute(&f.pool)
        .await?;
    let id = submit_direct(
        &f,
        json!({"type":"catalog","id":version.entry_id,"version":version.version}),
    )
    .await?;
    tick(&f, 1).await?;
    let step = f.claim().await?;
    assert_eq!(step.workflow_id, Some(id));
    dispatch_direct(&f, &step).await?;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    tick(&f, 2).await?;
    assert!(matches!(
        get_workflow(&f.pool, f.scope(), id)
            .await?
            .ok_or("missing workflow")?
            .status,
        WorkflowStatus::Succeeded { .. }
    ));
    Ok(())
}

async fn allow_workflow_calls(f: &Fixture, session: Uuid) -> TestResult {
    query("UPDATE profile_revision p SET settings=settings||jsonb_build_object('askUser',true,'callModels',jsonb_build_array('scripted'::text),
         'callTargets',jsonb_path_query_array(x.manifest,'$.targets[*].digest') || jsonb_path_query_array(x.manifest,'$.targets[*].targets.*.agent.digest'))
         FROM session s JOIN execution_snapshot x ON (s.application_id,s.snapshot_id)=(x.application_id,x.id)
         WHERE (s.application_id,s.id)=($1,$2) AND p.profile_id=s.profile_id AND p.revision=1")
       .bind(f.app.0).bind(session).execute(&f.pool).await?;
    Ok(())
}

async fn parked_question(f: &Fixture, expiry: bool) -> TestResult<(RunId, ClaimedRun, Uuid)> {
    use patina_store::{
        mcp_tasks::{Destination, Parked, park_call},
        sessions::create_agent_session,
        workflows::workflow_targets,
    };
    let agent = json!({"formatVersion":1,"profile":{"id":f.profile,"revision":1}});
    let workflow = json!({"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
        "root":{"kind":"agent","id":"read","agent":{"type":"inline","definition":agent},"prompt":["Read"]}}});
    let selector = serde_json::from_value(json!({"type":"inline","definition":{
        "formatVersion":1,"profile":agent["profile"],"tools":{"workflows":[workflow]}}}))?;
    let CreateSessionOutcome::Created(session) =
        create_agent_session(&f.pool, f.scope(), &selector, None).await?
    else {
        return Err("session refused".into());
    };
    allow_workflow_calls(f, session.id.0).await?;
    f.submit(session.id, 60000).await?;
    let parent = f.claim().await?.fence;
    let (snapshot, targets) = workflow_targets(&f.pool, parent)
        .await?
        .ok_or("missing targets")?;
    assert_eq!(
        park_call(
            &f.pool,
            parent,
            Uuid::now_v7(),
            "checkpoint",
            Destination::Workflow {
                snapshot,
                index: 0,
                digest: targets[0]["digest"].as_str().ok_or("missing digest")?,
                input: &Value::Null
            }
        )
        .await?,
        Parked::Parked
    );
    tick(f, 1).await?;
    let child = f.claim().await?;
    if expiry {
        query("UPDATE run SET input_wait_ms=1 WHERE application_id=$1 AND id=$2")
            .bind(f.app.0)
            .bind(child.fence.run_id.0)
            .execute(&f.pool)
            .await?;
    }
    let id = park_agent_question(f, &child).await?;
    Ok((parent.run_id, child, id))
}

async fn park_agent_question(f: &Fixture, child: &ClaimedRun) -> TestResult<Uuid> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    let wait = patina_tools::InputWait::Questions(vec![patina_contracts::v1::Question::Text {
        header: None,
        question: "Where?".into(),
    }]);
    assert_eq!(
        park_call(
            &f.pool,
            child.fence,
            Uuid::now_v7(),
            "checkpoint",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    let id = query_scalar(
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='open'",
    )
    .bind(f.app.0)
    .bind(child.fence.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    Ok(id)
}

#[tokio::test]
async fn parent_cancel_races_final_child_answer_and_expiry_without_deadlock() -> TestResult {
    use patina_contracts::v1::{AnswerRunInputRequest, QuestionAnswer};
    use patina_store::{
        run_inputs::{self, Decided},
        runs::cancel_run_in_transaction,
    };

    let f = Fixture::new(None).await?;
    query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    query("UPDATE application SET max_active_runs_per_tenant=3,max_active_workflow_runs=3 WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    for expiry in [false, true].into_iter().cycle().take(20) {
        let (parent, child, input) = parked_question(&f, expiry).await?;
        let run = child.fence.run_id;
        let workflow = child.workflow_id.ok_or("missing child")?;
        let mut tx = f.pool.begin().await?;
        query("SELECT id FROM execution_root WHERE application_id=$1 AND id=$2 FOR NO KEY UPDATE")
            .bind(f.app.0)
            .bind(parent.0)
            .execute(&mut *tx)
            .await?;
        if expiry {
            query(
                "SELECT pg_sleep(greatest(0,extract(epoch FROM expires_at-clock_timestamp())))
                   FROM run_input WHERE application_id=$1 AND run_id=$2 AND id=$3",
            )
            .bind(f.app.0)
            .bind(run.0)
            .bind(input)
            .execute(&mut *tx)
            .await?;
        }
        let cancel = async {
            while !query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM pg_locks WHERE transactionid=pg_current_xact_id()::xid AND NOT granted)")
                .fetch_one(&mut *tx).await? {}
            cancel_run_in_transaction(&mut tx, f.app, parent).await?;
            tx.commit().await?;
            Ok::<_, Box<dyn Error>>(())
        };
        let resolve = async {
            if expiry {
                run_inputs::expire(&f.pool, Some(f.app)).await?;
            } else {
                let answer = AnswerRunInputRequest::Answer {
                    value: QuestionAnswer::Single("here".into()),
                };
                assert!(matches!(
                    run_inputs::answer(&f.pool, f.scope(), run, input, &answer).await?,
                    Decided::Recorded(_) | Decided::Closed
                ));
            }
            Ok::<_, Box<dyn Error>>(())
        };
        timeout(Duration::from_secs(5), async {
            tokio::try_join!(cancel, resolve)
        })
        .await??;
        assert_eq!(f.snapshot(parent).await?.status, "cancelled");
        let worker = f.registration(true).await?;
        assert!(
            claim_run(&f.pool, &worker, Some(f.app), LEASE, QUEUE)
                .await?
                .is_none()
        );
        patina_store::ledger::drain(&f.pool, f.scope(), parent.0).await?;
        tick(&f, 3).await?;
        assert_eq!(f.snapshot(run).await?.status, "cancelled");
        assert!(matches!(
            get_workflow(&f.pool, f.scope(), workflow)
                .await?
                .ok_or("missing workflow")?
                .status,
            WorkflowStatus::Cancelled {}
        ));
        assert!(query_scalar::<_,bool>("SELECT c.state='abandoned' AND i.state <> 'open' AND w.paused_budget IS NULL
                   AND p.paused_budget IS NULL AND NOT workflow_cancel_pending(w.application_id,w.id)
            FROM workflow_call c JOIN run p ON (p.application_id,p.id)=(c.application_id,c.parent_run_id)
            JOIN workflow w ON (w.application_id,w.id)=(c.application_id,c.child_workflow_id)
            JOIN run_input i ON i.application_id=c.application_id AND i.run_id=$3 AND i.id=$4
            WHERE c.application_id=$1 AND c.parent_run_id=$2")
            .bind(f.app.0).bind(parent.0).bind(run.0).bind(input).fetch_one(&f.pool).await?);
    }
    Ok(())
}
async fn park_gateway_workflow(
    f: &Fixture,
    _server: &super::subscription::Server,
    workflow: Value,
    seconds: i32,
) -> TestResult<(ClaimedRun, Uuid)> {
    use patina_store::{
        mcp_tasks::{Destination, Parked, park_call},
        sessions::create_agent_session,
        workflows::workflow_targets,
    };
    let policy = policy();
    query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    let selector = serde_json::from_value(json!({"type":"inline","definition":{
         "formatVersion":1,"profile":{"id":f.profile,"revision":1},"tools":{"workflows":[workflow]}}}))?;
    let CreateSessionOutcome::Created(session) =
        create_agent_session(&f.pool, f.scope(), &selector, Some(&policy)).await?
    else {
        return Err("session refused".into());
    };
    allow_workflow_calls(f, session.id.0).await?;
    let parent = tool_calls::claim_session(f, session.id, true).await?;
    let (snapshot, targets) = workflow_targets(&f.pool, parent.fence)
        .await?
        .ok_or("missing snapshot")?;
    query("UPDATE run SET execution_deadline_at=clock_timestamp()+$3*interval '1 second' WHERE application_id=$1 AND id=$2")
        .bind(f.app.0).bind(parent.fence.run_id.0).bind(seconds).execute(&f.pool).await?;
    let call = Uuid::now_v7();
    assert_eq!(
        park_call(
            &f.pool,
            parent.fence,
            call,
            "saved",
            Destination::Workflow {
                snapshot,
                index: 0,
                digest: targets[0]["digest"].as_str().ok_or("missing digest")?,
                input: &json!({})
            }
        )
        .await?,
        Parked::Parked
    );
    Ok((parent, call))
}

#[tokio::test]
async fn direct_gateway_step_stops_when_caller_loses_profile_or_approval_forwarding() -> TestResult
{
    for revoke in [
        "DELETE FROM application_profile WHERE application_id=$1",
        "UPDATE application SET allow_approval_forwarding=false WHERE id=$1",
    ] {
        let (f, calls, server, workflow) = direct_fixture(Effect::Write, "saved").await?;
        let (parent, _) = park_gateway_workflow(&f, &server, workflow, 60).await?;
        tick(&f, 1).await?;
        let child = f.claim().await?;
        let deadline = async || {
            let mut tx = f.pool.begin().await?;
            patina_store::ledger::deadline(
                &mut tx,
                f.scope(),
                parent.fence.run_id.0,
                child.fence.run_id.0,
            )
            .await
        };
        assert!(matches!(
            deadline().await?,
            patina_store::ledger::Outcome::Applied(_)
        ));
        query(revoke).bind(f.app.0).execute(&f.pool).await?;
        assert_eq!(deadline().await?, patina_store::ledger::Outcome::Stopped);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[tokio::test]
async fn cancel_during_gateway_initialization_prevents_approved_write() -> TestResult {
    let mut sent = vec![];
    for mode in ["intent", "transferred", "sdk", "run"] {
        let gate = Arc::new(tool_calls::WorkflowGate::default());
        let (f, calls, server, workflow) =
            scripted_fixture(Effect::Write, "saved", Some(gate.clone()), None).await?;
        let (parent, _) = park_gateway_workflow(&f, &server, workflow, 60).await?;
        tick(&f, 1).await?;
        let child = f.claim().await?;
        dispatch_direct(&f, &child).await?;
        tool_calls::answer_write(
            &f,
            child.fence.run_id,
            patina_contracts::v1::AnswerRunInputRequest::Approve,
        )
        .await?;
        let approved = f.claim().await?;
        let gateways = crate::gateway::Gateways::default();
        let gateway = gateways
            .prepare(
                &f.pool,
                approved.fence,
                tokio::time::Instant::now() + Duration::from_secs(30),
            )
            .await
            .map_err(|_| "gateway preparation failed")?
            .ok_or("gateway not prepared")?;
        gate.armed.store(true, Ordering::SeqCst);
        let cancel = async {
            gate.entered.notified().await;
            match mode {
                "sdk" => {
                    patina_store::workflows::cancel_workflow(
                        &f.pool,
                        f.scope(),
                        child.workflow_id.ok_or("workflow")?,
                    )
                    .await?
                    .ok_or("cancel")?;
                }
                "run" => {
                    let mut tx = f.pool.begin().await?;
                    patina_store::runs::cancel_run_in_transaction(
                        &mut tx,
                        f.app,
                        child.fence.run_id,
                    )
                    .await?;
                    tx.commit().await?;
                }
                _ => {
                    request_run_cancel(&f.pool, f.scope(), parent.fence.run_id).await?;
                    if mode == "transferred" {
                        let mut lock = f.pool.begin().await?;
                        query("SELECT id FROM run WHERE application_id=$1 AND id=$2 FOR NO KEY UPDATE")
                            .bind(f.app.0).bind(child.fence.run_id.0).execute(&mut *lock).await?;
                        tick(&f, 3).await?;
                        lock.commit().await?;
                    }
                }
            }
            gate.release.notify_one();
            Ok::<_, Box<dyn Error>>(())
        };
        timeout(Duration::from_secs(8), async {
            tokio::try_join!(cancel, execute_prepared(&f, &approved, &gateway))
        })
        .await??;
        sent.push(calls.load(Ordering::SeqCst));
    }
    assert_eq!(sent, [0, 0, 0, 0]);
    Ok(())
}

async fn submit_direct(f: &Fixture, workflow: Value) -> TestResult<WorkflowId> {
    submit(f,json!({
        "policy":{"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"forward","gatewayApprovalKind":"gateway_tool"},
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1},
        "definition":workflow
    })).await
}

#[tokio::test]
async fn read_errors_follow_retry_catch_and_null_fallback() -> TestResult {
    for catch in [false, true] {
        let (f, calls, _server, mut workflow) = scripted_fixture(
            Effect::Read,
            "",
            None,
            Some(json!({"isError":true,"content":[]})),
        )
        .await?;
        let step = &mut workflow["definition"]["root"];
        let attempts = if catch { 2 } else { 1 };
        step["retry"] =
            json!({"maxAttempts":attempts,"initialDelayMs":10,"backoffRate":1,"maxDelayMs":10});
        if catch {
            step["catch"] = json!([{"codes":["tool_gateway_unavailable"],"then":{"kind":"value","id":"fallback","value":{"kind":"literal","value":"handled"}}}]);
        } else {
            step["onFailure"] = json!("null");
        }
        let id = submit_direct(&f, workflow).await?;
        drive_now(&f).await?;
        for attempt in 0..attempts {
            if attempt > 0 {
                query("SELECT pg_sleep(greatest(0,extract(epoch FROM retry_at-clock_timestamp()))) FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2 AND status='pending'").bind(f.app.0).bind(id.0).execute(&f.pool).await?;
                drive_now(&f).await?;
            }
            dispatch_direct(&f, &f.claim().await?).await?;
            drive_now(&f).await?;
        }
        let done = get_workflow(&f.pool, f.scope(), id)
            .await?
            .ok_or("workflow missing")?;
        assert!(
            matches!(done.status,WorkflowStatus::Succeeded{result} if result==if catch {json!("handled")} else {Value::Null})
        );
        assert_eq!(calls.load(Ordering::SeqCst), usize::try_from(attempts)?);
        let failed:i64=query_scalar("SELECT count(*) FROM gateway_operation WHERE application_id=$1 AND effect='read' AND state='failed'")
            .bind(f.app.0).fetch_one(&f.pool).await?;
        assert_eq!(failed, attempts);
    }
    Ok(())
}

#[tokio::test]
async fn declared_output_limit_controls_direct_reads() -> TestResult {
    direct_results(Effect::Read).await
}
#[tokio::test]
async fn declared_output_limit_controls_approved_writes() -> TestResult {
    direct_results(Effect::Write).await
}

async fn direct_results(effect: Effect) -> TestResult {
    for size in [1024, 16_385, 20_480, 32_769, 262_144] {
        let expected = json!({"data":"x".repeat(size-11)});
        assert_eq!(expected.to_string().len(), size);
        let response = json!({"content":[],"structuredContent":expected});
        let (f, calls, _server, mut workflow) =
            scripted_fixture(effect, "", None, Some(response)).await?;
        let step = &mut workflow["definition"]["root"];
        step["maxOutputBytes"] = json!(if size == 262_144 { 262_144 } else { 32_768 });
        step["outputSchema"] = json!({"type":if size==1024 {"array"}else{"object"}});
        if size == 262_144 {
            *step = json!({"kind":"sequence","id":"all","steps":[step,{"kind":"value","id":"end","value":{"kind":"literal","value":"ok"}}]});
        }
        let invalid = matches!(size, 1024 | 32_769);
        let id = submit_direct(&f, workflow).await?;
        tick(&f, 1).await?;
        let run = f.claim().await?;
        dispatch_direct(&f, &run).await?;
        if effect == Effect::Write {
            tool_calls::answer_write(
                &f,
                run.fence.run_id,
                patina_contracts::v1::AnswerRunInputRequest::Approve,
            )
            .await?;
            dispatch_direct(&f, &f.claim().await?).await?;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let state: String = query_scalar(
            "SELECT state FROM gateway_operation WHERE application_id=$1 AND run_id=$2",
        )
        .bind(f.app.0)
        .bind(run.fence.run_id.0)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(
            state,
            if invalid && effect == Effect::Read {
                "failed"
            } else {
                "succeeded"
            }
        );
        let result = f.snapshot(run.fence.run_id).await?;
        if invalid {
            assert_eq!(result.failure_code.as_deref(), Some("invalid_tool_output"));
        } else {
            assert_eq!(
                result.status, "succeeded",
                "size={size}, failure={:?}",
                result.failure_code
            );
        }
        tick(&f, 2).await?;
        if invalid && effect == Effect::Read {
            let retry = f.claim().await?;
            assert_ne!(retry.fence.run_id, run.fence.run_id);
            dispatch_direct(&f, &retry).await?;
            tick(&f, 3).await?;
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        }
        let done = get_workflow(&f.pool, f.scope(), id)
            .await?
            .ok_or("missing workflow")?;
        if invalid {
            assert!(
                matches!(done.status,WorkflowStatus::Failed{failure} if failure.code==patina_contracts::v1::WorkflowFailureCode::InvalidToolOutput)
            );
        } else if size == 262_144 {
            let bytes: i32 = query_scalar(
                "SELECT octet_length(result->>'text') FROM run WHERE application_id=$1 AND id=$2",
            )
            .bind(f.app.0)
            .bind(run.fence.run_id.0)
            .fetch_one(&f.pool)
            .await?;
            assert_eq!(bytes, 262_144);
            assert!(
                matches!(done.status,WorkflowStatus::Succeeded{result} if result==json!("ok")),
                "max result"
            );
        } else {
            assert!(matches!(done.status,WorkflowStatus::Succeeded{result} if result==expected));
        }
    }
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

#[tokio::test]
async fn chat_renewal_races_spawn_and_only_reseals_inheriting_steps() -> TestResult {
    use patina_store::gateway::{self, RotateOutcome};
    let (f, _, server, mut workflow) = direct_fixture(Effect::Read, tool_calls::ECHO_TOKEN).await?;
    let read = workflow["definition"]["root"].take();
    workflow["definition"]["root"] = json!({"kind":"parallel","id":"work","branches":[read,
        {"kind":"agent","id":"sibling","agent":{"type":"inline","definition":{
            "formatVersion":1,"profile":{"id":f.profile,"revision":1}}},"prompt":["Read"]}]});
    query("UPDATE application SET max_active_workflow_runs=3,max_active_runs_per_tenant=3 WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    let (parent, _) = park_gateway_workflow(&f, &server, workflow, 60).await?;
    let root = parent.fence.run_id;
    let authority = gateway::grant_authority(&f.pool, f.scope(), root)
        .await?
        .ok_or("no waiting grant")?;
    let change = patina_contracts::v1::RotateGatewayGrant {
        expected: authority.version(),
        product_fence: 2,
        token: "new-chat-workflow-grant".into(),
    };
    let (rotation, advanced) = tokio::join!(
        gateway::rotate_grant(&f.pool, f.scope(), root, &change),
        tick(&f, 1)
    );
    let RotateOutcome::Rotated(version) = rotation? else {
        return Err("rotation refused".into());
    };
    if advanced? == 0 {
        assert_eq!(tick(&f, 2).await?, 1);
    }
    let queued:Vec<Option<i32>>=query_scalar("SELECT gateway_grant_generation FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status='queued' ORDER BY gateway_grant_generation")
        .bind(f.app.0).bind(root.0).fetch_all(&f.pool).await?;
    assert_eq!(queued, vec![Some(2), None]);
    let change = patina_contracts::v1::RotateGatewayGrant {
        expected: version.version(),
        product_fence: 2,
        token: "third-chat-workflow-grant".into(),
    };
    assert!(matches!(
        gateway::rotate_grant(&f.pool, f.scope(), root, &change).await?,
        RotateOutcome::Rotated(_)
    ));
    let child = f.claim().await?;
    let live = gateway::live_gateway(&f.pool, child.fence)
        .await?
        .ok_or("child grant lost")?;
    assert_eq!(live.authority.grant_generation, 3);
    assert_eq!(live.token.as_str(), change.token);
    let flow = child.workflow_id.ok_or("missing workflow")?;
    assert!(
        gateway::workflow_grant_authority(&f.pool, f.scope(), flow)
            .await?
            .is_none()
    );
    let grants:Vec<Option<i32>>=query_scalar("SELECT gateway_grant_generation FROM run WHERE (application_id,execution_root_id)=($1,$2) ORDER BY gateway_grant_generation")
        .bind(f.app.0).bind(root.0).fetch_all(&f.pool).await?;
    assert_eq!(grants, vec![Some(3), Some(3), None]);
    Ok(())
}

#[tokio::test]
async fn standalone_renewal_revokes_direct_approval_even_when_answer_races() -> TestResult {
    use patina_store::{
        gateway::{self, RotateOutcome},
        run_inputs::{self, Decided},
    };
    for race in [false, true] {
        let (f, calls, _server, workflow) = direct_fixture(Effect::Write, "saved").await?;
        let id = submit_direct(&f, workflow).await?;
        tick(&f, 1).await?;
        let child = f.claim().await?;
        Box::pin(dispatch_direct(&f, &child)).await?;
        let run = child.fence.run_id;
        let input = query_scalar(
            "SELECT id FROM run_input WHERE (application_id,run_id)=($1,$2) AND state='open'",
        )
        .bind(f.app.0)
        .bind(run.0)
        .fetch_one(&f.pool)
        .await?;
        let expected = gateway::workflow_grant_authority(&f.pool, f.scope(), id)
            .await?
            .ok_or("missing grant")?;
        let change = patina_contracts::v1::RotateWorkflowGatewayGrant {
            expected,
            product_fence: 2,
            token: "renewed-approval-grant".into(),
        };
        let rotate = gateway::rotate_workflow_grant(&f.pool, f.scope(), id, &change);
        let answer = run_inputs::answer(
            &f.pool,
            f.scope(),
            run,
            input,
            &patina_contracts::v1::AnswerRunInputRequest::Approve,
        );
        let (result, decision) = if race {
            tokio::join!(rotate, answer)
        } else {
            (rotate.await, answer.await)
        };
        assert!(matches!(result?, RotateOutcome::Rotated(_)));
        match decision? {
            Decided::Closed => {}
            Decided::Recorded(_) if race => {}
            _ => return Err("unexpected approval decision".into()),
        }
        assert_eq!(f.snapshot(run).await?.status, "queued");
        let (state,resolution,retained):(String,String,bool)=query_as(
            "SELECT o.state::text,i.resolution,EXISTS(SELECT FROM gateway_approval_arguments WHERE (application_id,run_id,input_id)=($1,$2,$3))
             FROM gateway_operation o JOIN run_input i ON (i.application_id,i.run_id,i.id)=(o.application_id,o.run_id,o.input_id)
             WHERE (o.application_id,o.run_id,o.input_id)=($1,$2,$3)")
            .bind(f.app.0).bind(run.0).bind(input).fetch_one(&f.pool).await?;
        assert_eq!(state, "failed");
        if !race {
            assert_eq!(resolution, "revoked");
        }
        assert!(!retained);
        let resumed = f.claim().await?;
        assert_eq!(resumed.fence.run_id, run);
        let result = patina_store::mcp_tasks::take_resume(&f.pool, resumed.fence)
            .await?
            .ok_or("missing resume")?;
        assert!(matches!(
            serde_json::from_str::<patina_tools::InputResult>(&result.outcome)?,
            patina_tools::InputResult::Write {
                approved: false,
                ..
            }
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[tokio::test]
async fn renewal_during_agent_wait_keeps_the_question_and_resumes_with_the_new_grant() -> TestResult
{
    use patina_store::{
        gateway::{self, RotateOutcome},
        run_inputs::{self, Decided},
    };
    let (f, _, _server, mut workflow) =
        direct_fixture(Effect::Read, tool_calls::ECHO_TOKEN).await?;
    query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}', settings=settings || '{\"askUser\":true}' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    workflow["definition"]["root"] = json!({"kind":"agent","id":"record","gateway":true,"prompt":["Read"],
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},"tools":{"gateway":["Read-Record"]}}}});
    let id = submit_direct(&f, workflow).await?;
    tick(&f, 1).await?;
    let step = f.claim().await?;
    let input = park_agent_question(&f, &step).await?;
    let expected = gateway::workflow_grant_authority(&f.pool, f.scope(), id)
        .await?
        .ok_or("missing grant")?;
    let change = patina_contracts::v1::RotateWorkflowGatewayGrant {
        expected,
        product_fence: 1,
        token: "new-question-grant".into(),
    };
    assert!(matches!(
        gateway::rotate_workflow_grant(&f.pool, f.scope(), id, &change).await?,
        RotateOutcome::Rotated(_)
    ));
    let answer = serde_json::from_value(json!({"action":"answer","value":"Dock 17"}))?;
    assert!(matches!(
        run_inputs::answer(&f.pool, f.scope(), step.fence.run_id, input, &answer).await?,
        Decided::Recorded(_)
    ));
    let resumed = f.claim().await?;
    assert_eq!(resumed.fence.run_id, step.fence.run_id);
    let grant = gateway::live_gateway(&f.pool, resumed.fence)
        .await?
        .ok_or("missing resumed grant")?;
    assert_eq!(grant.token.as_str(), change.token);
    assert_eq!(grant.authority.grant_generation, 2);
    Ok(())
}
