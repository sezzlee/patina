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

mod approval_budgets;
mod authority;
mod cancellation;
mod direct_dispatch;
mod direct_results;
mod grant_renewal;

fn policy() -> Value {
    json!({"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"forward","gatewayApprovalKind":"gateway_tool"})
}

pub(super) async fn configure(f: &Fixture, url: &str) -> TestResult<Value> {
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

async fn drive_now(f: &Fixture) -> TestResult {
    let now = patina_store::workflows::database_now(&f.pool).await?;
    assert_eq!(
        advance_due_workflows(&f.pool, Some(f.app), now, 10, Duration::from_millis(1)).await?,
        1
    );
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

async fn submit_direct(f: &Fixture, workflow: Value) -> TestResult<WorkflowId> {
    submit(f,json!({
        "policy":{"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"forward","gatewayApprovalKind":"gateway_tool"},
        "toolGateway":{"mode":"fenced-v1","token":tool_calls::ECHO_TOKEN,"productFence":1,"grantGeneration":1},
        "definition":workflow
    })).await
}
