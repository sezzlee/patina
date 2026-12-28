// file-length-exemption: Gateway tests use the same registered tools and grants to check discovery, approval and recovery.
use patina_contracts::{
    RunStatus,
    v1::{AnswerRunInputRequest, Approvals, FencedGrant, RotateGatewayGrant},
};
use patina_store::{
    execution::{WorkerRegistration, claim_run},
    gateway::{self, RotateOutcome, catalog},
    runs::{AcceptRunOutcome, RequestedTools, accept_run_with_tools, request_run_cancel},
};
use serde_json::json;
use sqlx::{query, query_scalar};
use uuid::Uuid;

use super::{Fixture, TestResult};

async fn write_gateway_fixture(
    tenant: &str,
    boxed: bool,
) -> TestResult<(
    Fixture,
    patina_store::execution::RunFence,
    gateway::LiveGateway,
)> {
    write_fixture(tenant, boxed, Approvals::Forward).await
}

async fn write_policy(
    fixture: &Fixture,
    boxed: bool,
    approvals: Approvals,
) -> TestResult<serde_json::Value> {
    let native = if boxed { "full" } else { "none" };
    query("UPDATE application SET allow_approval_forwarding = $3, max_native_tools = $2, gateway_owns_writes = $4 WHERE id = $1")
        .bind(fixture.id.0)
        .bind(native)
        .bind(approvals == Approvals::Forward)
        .bind(approvals == Approvals::Gateway)
        .execute(&fixture.pool)
        .await?;
    if boxed {
        query("UPDATE profile_revision SET settings = settings || $2 WHERE profile_id = $1 AND revision = 1")
            .bind(&fixture.profile.0)
            .bind(json!({"sandboxMode":"always"}))
            .execute(&fixture.pool)
            .await?;
    }
    let mut policy = json!({
        "version": 1, "tools": {"native": native, "gateway": {"mode": "all"}},
        "approvals": approvals,
    });
    if approvals == Approvals::Forward {
        policy["gatewayApprovalKind"] = json!("gateway_tool");
    }
    Ok(policy)
}

async fn write_fixture(
    tenant: &str,
    boxed: bool,
    approvals: Approvals,
) -> TestResult<(
    Fixture,
    patina_store::execution::RunFence,
    gateway::LiveGateway,
)> {
    let fixture = Fixture::new(4, None).await?;
    register(&fixture).await?;
    let definition = json!({"description":"Cancel a test order","inputSchema":{"type":"object"},"outputSchema":null,"readOnly":false});
    discover(&fixture, &[("Cancel".into(), definition)]).await?;
    add_provider_key(&fixture).await?;
    let policy = write_policy(&fixture, boxed, approvals).await?;
    let created = patina_store::sessions::create_session(
        &fixture.pool,
        fixture.scope(tenant),
        &fixture.profile,
        1,
        Some(&policy),
    )
    .await?;
    let patina_store::sessions::CreateSessionOutcome::Created(session) = created else {
        return Err("expected a session with gateway approvals".into());
    };
    let input = json!({});
    let mut admission = fixture.admission(session.id, "writes", &[7; 32], &input);
    admission.deadline_ms = Some(60_000);
    assert!(
        matches!(
            accept_run_with_tools(&fixture.pool, &admission, with_gateway(&grant()?)).await?,
            AcceptRunOutcome::Accepted(_)
        ),
        "set the test GATEWAY_GRANT_KEY_HEX"
    );
    let run = if boxed {
        claim_boxed(&fixture).await?
    } else {
        claim(&fixture).await?
    }
    .fence;
    let live = gateway::live_gateway(&fixture.pool, run)
        .await?
        .ok_or("missing grant")?;
    let names = [("Cancel".into(), "mcp_fixture_cancel".into())]
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(
        pin(&fixture, run, live.registration, &names).await?.len(),
        1
    );
    Ok((fixture, run, live))
}

#[tokio::test]
async fn gateway_owned_write_rechecks_consent_and_cannot_be_sent_twice() -> TestResult {
    use gateway::writes::{self, Permission, WriteRequest};
    let (f, run, live) = write_fixture("tenant", false, Approvals::Gateway).await?;
    let request = WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: [1; 32],
    };
    let permit = || writes::permitted(&f.pool, run, request, None);
    let Some(Permission::Send(first)) = permit().await? else {
        return Err("expected gateway authorization".into());
    };
    let Some(Permission::Send(duplicate)) = permit().await? else {
        return Err("expected a concurrent request before either send".into());
    };
    for enabled in [false, true] {
        query("UPDATE application SET gateway_owns_writes=$2 WHERE id=$1")
            .bind(f.id.0)
            .bind(enabled)
            .execute(&f.pool)
            .await?;
        assert_eq!(
            writes::authorize_write(&f.pool, run, request, first, &live)
                .await?
                .is_some(),
            enabled
        );
    }
    let in_flight: Uuid =
        query_scalar("SELECT gateway_write_in_flight FROM run WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0)
            .bind(run.run_id.0)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(in_flight, first.operation_id);
    assert!(writes::settle(&f.pool, run, first.operation_id, true).await?);
    assert!(
        writes::authorize_write(&f.pool, run, request, duplicate, &live)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Exercise both attempts of the same write in one fixture"
)]
async fn gateway_approval_is_scoped_single_use_and_bound_to_arguments() -> TestResult {
    use patina_store::{
        events::list_run_events,
        gateway::writes::{self, WriteRequest},
    };
    let (fixture, run, live) = write_gateway_fixture("tenant", false).await?;
    let request = WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: [1; 32],
    };
    let pending = park_write(&fixture, run, request).await?;
    let events = list_run_events(&fixture.pool, fixture.id, run.run_id, 0, 100).await?;
    assert!(events.iter().any(|event| event.r#type == "input.requested"
        && event.payload["source"] == "gateway"
        && !event.payload.to_string().contains("Cancel")));
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            fixture.scope("other"),
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::NotFound
    ));
    let another_actor = patina_store::sessions::ActorScope {
        actor_id: "other-actor",
        ..fixture.scope("tenant")
    };
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            another_actor,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::NotFound
    ));
    assert!(
        writes::authorize_write(&fixture.pool, run, request, pending, &live)
            .await?
            .is_none()
    );
    let scope = fixture.scope("tenant");
    let (first, second) = tokio::join!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            scope,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        ),
        patina_store::run_inputs::answer(
            &fixture.pool,
            scope,
            run.run_id,
            pending.input_id.unwrap(),
            &AnswerRunInputRequest::Approve
        ),
    );
    let (
        patina_store::run_inputs::Decided::Recorded(first_at),
        patina_store::run_inputs::Decided::Recorded(second_at),
    ) = (first?, second?)
    else {
        return Err("a repeated approval must return the recorded decision".into());
    };
    assert_eq!(first_at, second_at);
    let resolved: i64 = query_scalar(
        "SELECT count(*) FROM run_event WHERE application_id = $1 AND run_id = $2 AND type = 'input.resolved'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(resolved, 1);
    let run = claim(&fixture).await?.fence;
    for mismatched in [
        writes::PendingWrite {
            input_id: Some(Uuid::now_v7()),
            ..pending
        },
        writes::PendingWrite {
            operation_id: Uuid::now_v7(),
            ..pending
        },
    ] {
        assert!(
            writes::permitted(&fixture.pool, run, request, Some(mismatched))
                .await?
                .is_none()
        );
        assert!(
            writes::authorize_write(&fixture.pool, run, request, mismatched, &live)
                .await?
                .is_none()
        );
    }
    let changed = WriteRequest {
        arguments_sha256: [2; 32],
        ..request
    };
    assert!(
        writes::authorize_write(&fixture.pool, run, changed, pending, &live)
            .await?
            .is_none()
    );
    assert!(
        writes::authorize_write(&fixture.pool, run, request, pending, &live)
            .await?
            .is_some()
    );
    assert!(
        writes::authorize_write(&fixture.pool, run, request, pending, &live)
            .await?
            .is_none()
    );
    assert!(writes::settle(&fixture.pool, run, pending.operation_id, true).await?);
    Ok(())
}

#[tokio::test]
async fn gateway_discovery_requires_the_same_application_registration_and_approval_path()
-> TestResult {
    let (fixture, run, live) = write_gateway_fixture("tenant", false).await?;
    let other = Fixture::new(4, None).await?;
    let wrong_app = patina_store::execution::RunFence {
        application_id: other.id,
        ..run
    };
    let eligible = || catalog::eligible(&fixture.pool, run, live.registration);
    assert!(eligible().await?.contains("Cancel"));
    assert!(
        catalog::eligible(&fixture.pool, wrong_app, live.registration)
            .await?
            .is_empty()
    );
    assert!(
        catalog::eligible(&fixture.pool, run, live.registration + 1)
            .await?
            .is_empty()
    );
    query("UPDATE application SET allow_approval_forwarding=false WHERE id=$1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    assert!(eligible().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn gateway_discovery_intersects_live_profile_session_and_server_selections() -> TestResult {
    let (fixture, run, live) = write_gateway_fixture("tenant", false).await?;
    let eligible = || catalog::eligible(&fixture.pool, run, live.registration);
    let excluded = json!({"mode":"allowlist","tools":["Other"]});
    let all = json!({"mode":"all"});
    for (profile, session, ceiling, visible) in [
        (&excluded, &all, &all, false),
        (&all, &excluded, &all, false),
        (&all, &all, &excluded, false),
        (&all, &all, &all, true),
    ] {
        query(
            "UPDATE profile_revision SET settings=jsonb_set(settings,'{toolPolicy,gateway}',$2)
               WHERE profile_id=$1 AND revision=1",
        )
        .bind(&fixture.profile.0)
        .bind(profile)
        .execute(&fixture.pool)
        .await?;
        query("UPDATE session SET execution_policy=jsonb_set(execution_policy,'{tools,gateway}',$3)
               WHERE application_id=$1 AND id=(SELECT session_id FROM run WHERE application_id=$1 AND id=$2)")
            .bind(fixture.id.0).bind(run.run_id.0).bind(session).execute(&fixture.pool).await?;
        query("UPDATE mcp_server_policy SET tool_ceiling=$2 WHERE application_id=$1")
            .bind(fixture.id.0)
            .bind(ceiling)
            .execute(&fixture.pool)
            .await?;
        assert_eq!(eligible().await?.contains("Cancel"), visible);
    }
    Ok(())
}

#[tokio::test]
async fn revocation_hides_a_discovered_write_and_invalidates_pending_approval() -> TestResult {
    use patina_store::gateway::writes::WriteRequest;
    let (fixture, run, live) = write_gateway_fixture("tenant", false).await?;
    let eligible = || catalog::eligible(&fixture.pool, run, live.registration);
    assert!(eligible().await?.contains("Cancel"));
    let request = WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: [1; 32],
    };
    let pending = park_write(&fixture, run, request).await?;
    query("UPDATE mcp_tool_policy SET enabled=false WHERE application_id=$1 AND original_name='Cancel'")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;

    patina_store::run_inputs::answer(
        &fixture.pool,
        fixture.scope("tenant"),
        run.run_id,
        pending.input_id.unwrap(),
        &AnswerRunInputRequest::Approve,
    )
    .await?;
    assert!(
        gateway::writes::authorize_write(&fixture.pool, run, request, pending, &live)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn approval_that_exhausts_its_restored_budget_in_queue_closes_without_sending() -> TestResult
{
    let (fixture, run, _) = write_fixture("tenant", false, Approvals::Forward).await?;
    let request = gateway::writes::WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: [3; 32],
    };
    let pending = park_write(&fixture, run, request).await?;
    patina_store::run_inputs::answer(
        &fixture.pool,
        fixture.scope("tenant"),
        run.run_id,
        pending.input_id.unwrap(),
        &AnswerRunInputRequest::Approve,
    )
    .await?;
    let queued=query("UPDATE execution_root SET execution_used_us=execution_limit_us WHERE (application_id,id)=($1,$2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(queued.rows_affected(), 1);
    assert_eq!(
        patina_store::ledger::sweep(&fixture.pool, Some(fixture.id)).await?,
        1
    );
    patina_store::ledger::drain(&fixture.pool, fixture.scope("tenant"), run.run_id.0).await?;
    let closed: serde_json::Value = query_scalar(
        "SELECT e.payload FROM run_event e JOIN gateway_operation o USING (application_id, run_id)
         WHERE (e.application_id, e.run_id, o.id) = ($1, $2, $3)
           AND e.type = 'tool.completed' AND o.state = 'failed'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .bind(pending.operation_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        closed,
        json!({"toolCallId": request.tool_call_id, "outcome": "failed"})
    );
    Ok(())
}

#[tokio::test]
async fn lost_approved_write_after_handover_needs_attention() -> TestResult {
    for settled in [true, false] {
        lose_approved_write(settled).await?;
    }
    Ok(())
}

pub(super) async fn assert_operation_root(
    fixture: &Fixture,
    operation: Uuid,
    root: Uuid,
) -> TestResult {
    let stored: Option<Uuid> = query_scalar(
        "SELECT execution_root_id FROM gateway_operation WHERE (application_id,id)=($1,$2)",
    )
    .bind(fixture.id.0)
    .bind(operation)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(stored, Some(root));
    Ok(())
}

async fn lose_approved_write(settled: bool) -> TestResult {
    use patina_store::{
        execution::recover_expired_runs,
        gateway::writes::{self, WriteRequest},
    };
    let (fixture, run, live) = write_gateway_fixture("tenant", false).await?;
    let scope = fixture.scope("tenant");
    let next = || WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: [3; 32],
    };
    let send = next();
    let pending = park_write(&fixture, run, send).await?;
    assert!(matches!(
        patina_store::run_inputs::answer(
            &fixture.pool,
            scope,
            run.run_id,
            pending.input_id.ok_or("missing approval input")?,
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Recorded(_)
    ));
    let run = claim(&fixture).await?.fence;
    let resume = patina_store::mcp_tasks::take_resume(&fixture.pool, run)
        .await?
        .ok_or("missing write approval")?;
    assert_eq!(resume.tool_call_id, send.tool_call_id);
    assert!(
        writes::authorize_write(&fixture.pool, run, send, pending, &live)
            .await?
            .is_some()
    );
    if settled {
        assert!(writes::settle(&fixture.pool, run, pending.operation_id, true).await?);
    } else {
        request_run_cancel(&fixture.pool, scope, run.run_id).await?;
    }
    query(
        "UPDATE run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.id)).await?,
        1
    );
    let state = patina_store::runs::find_run(&fixture.pool, scope, run.run_id)
        .await?
        .ok_or("run missing")?;
    assert_eq!(state.run.status, RunStatus::NeedsAttention);
    assert_operation_root(&fixture, pending.operation_id, run.run_id.0).await?;
    assert!(!writes::settle(&fixture.pool, run, pending.operation_id, true).await?);
    Ok(())
}

#[tokio::test]
async fn box_start_failures_stop_at_three_and_ignore_stale_fences() -> TestResult {
    use patina_store::{
        box_capacity::{BoxCandidate, record_box_start_failure},
        execution::RunFence,
    };
    let fixture = Fixture::new(4, None).await?;
    let input = json!({});
    let session = fixture.session("tenant").await?;
    let request = fixture.admission(session, "box-starts", &[8; 32], &input);
    let AcceptRunOutcome::Accepted(accepted) =
        patina_store::runs::accept_run(&fixture.pool, &request).await?
    else {
        return Err("run not accepted".into());
    };
    let run = RunFence {
        application_id: fixture.id,
        run_id: accepted.run.id,
        fence: 1,
    };
    let reserve = || async {
        let preparation_id = Uuid::now_v7();
        query(
            "UPDATE run SET box_preparation_id = $3,
                     box_preparation_expires_at = clock_timestamp() + interval '1 minute'
               WHERE application_id = $1 AND id = $2 AND status = 'queued'",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(preparation_id)
        .execute(&fixture.pool)
        .await?;
        Ok::<_, sqlx::Error>(BoxCandidate {
            identity: run,
            preparation_id,
            deadline_ms: Some(1000),
            execution_deadline_at: None,
            network_hosts: Vec::new(),
            session_box: None,
        })
    };
    let mut stale = reserve().await?;
    stale.identity.fence += 1;
    record_box_start_failure(&fixture.pool, &stale).await?;
    for _ in 0..2 {
        record_box_start_failure(&fixture.pool, &reserve().await?).await?;
    }
    let scope = fixture.scope("tenant");
    let get_run = || patina_store::runs::find_run(&fixture.pool, scope, run.run_id);
    assert_eq!(
        get_run().await?.ok_or("run missing")?.run.status,
        RunStatus::Queued
    );
    let candidate = reserve().await?;
    record_box_start_failure(&fixture.pool, &candidate).await?;
    record_box_start_failure(&fixture.pool, &candidate).await?;
    let failed = get_run().await?.ok_or("run missing")?;
    assert_eq!(failed.run.status, RunStatus::Failed);
    assert_eq!(failed.failure_code.as_deref(), Some("internal"));
    Ok(())
}

const TOKEN: &str = "gateway-test-grant-v1";

async fn add_provider_key(fixture: &Fixture) -> TestResult {
    query(
        "WITH credential AS (
        INSERT INTO provider_key(name,provider,hint,key_id,sealed_secret,updated_at)
        VALUES ($1,'openai','test','fixture','fixture',now()) RETURNING name)
        UPDATE profile_revision SET credential_ref='apikey:'||credential.name FROM credential
        WHERE profile_id=$1 AND revision=1",
    )
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    Ok(())
}

async fn register(fixture: &Fixture) -> TestResult {
    query("UPDATE application SET tool_gateway_name = 'fixture', tool_gateway_url = 'http://10.42.0.9/mcp' WHERE id = $1")
        .bind(fixture.id.0).execute(&fixture.pool).await?;
    query("UPDATE profile_revision SET settings = settings || '{\"toolPolicy\":{\"gateway\":{\"mode\":\"all\"}}}'
           WHERE profile_id = $1 AND revision = 1")
        .bind(&fixture.profile.0).execute(&fixture.pool).await?;
    discover(fixture, &[]).await
}

async fn park_write(
    fixture: &Fixture,
    run: patina_store::execution::RunFence,
    write: gateway::writes::WriteRequest<'_>,
) -> TestResult<patina_store::gateway::writes::PendingWrite> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    let wait = patina_tools::InputWait::Write {
        catalog_arguments: None,
        server: None,
        name: write.tool_name.into(),
        arguments: write.arguments_sha256,
        summary: "values hidden".into(),
    };
    assert_eq!(
        park_call(
            &fixture.pool,
            run,
            write.tool_call_id,
            "{}",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    let (input_id,operation_id)=sqlx::query_as("SELECT input_id,id FROM gateway_operation WHERE (application_id,run_id,tool_call_id)=($1,$2,$3)").bind(fixture.id.0).bind(run.run_id.0).bind(write.tool_call_id).fetch_one(&fixture.pool).await?;
    Ok(patina_store::gateway::writes::PendingWrite {
        input_id,
        operation_id,
    })
}

fn grant() -> Result<FencedGrant, serde_json::Error> {
    serde_json::from_value(
        json!({"mode":"fenced-v1","token":TOKEN,"productFence":2,"grantGeneration":4}),
    )
}

async fn claim_boxed(fixture: &Fixture) -> TestResult<patina_store::execution::ClaimedRun> {
    use patina_store::{
        box_capacity::Dispatch,
        execution::{claim_with_ready_box, dispatch_run},
    };
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("fixture".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 10_000).await?;
    let Dispatch::PrepareBox(candidate) = dispatch_run(
        &fixture.pool,
        &worker,
        Some(fixture.id),
        10_000,
        30_000,
        Some(patina_store::box_capacity::BoxHosting {
            max_lifetime_ms: 60_000,
            named_network: false,
        }),
    )
    .await?
    else {
        return Err("expected an offline box candidate".into());
    };
    assert!(candidate.network_hosts.is_empty());
    let claim = claim_with_ready_box(
        &fixture.pool,
        &worker,
        Some(fixture.id),
        10_000,
        30_000,
        candidate,
    )
    .await?
    .ok_or("expected an offline box claim")?;
    assert!(claim.box_tools.enabled());
    Ok(claim)
}

#[tokio::test]
async fn offline_box_with_native_tools_requests_gateway_write_approval() -> TestResult {
    use patina_store::{events::list_run_events, gateway::writes::WriteRequest};
    let (fixture, run, _) = write_gateway_fixture("tenant", true).await?;
    let args = [3; 32];
    let request = WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: args,
    };
    let pending = park_write(&fixture, run, request).await?;
    let events = list_run_events(&fixture.pool, run.application_id, run.run_id, 0, 100).await?;
    assert!(events.iter().any(|event| {
        event.r#type == "input.requested"
            && event
                .payload
                .to_string()
                .contains(&pending.input_id.unwrap().to_string())
    }));
    Ok(())
}

async fn claim(fixture: &Fixture) -> TestResult<patina_store::execution::ClaimedRun> {
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("fixture".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 10_000).await?;
    Ok(
        claim_run(&fixture.pool, &worker, Some(fixture.id), 10_000, 30_000)
            .await?
            .ok_or("expected gateway run to be claimed")?,
    )
}

#[tokio::test]
async fn gateway_grant_is_idempotent_scoped_and_rotates_once() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    register(&fixture).await?;
    let input = json!({"kind":"text","text":"hello"});
    let session = fixture.session("tenant").await?;
    let admission = fixture.admission(session, "gateway", &[4; 32], &input);
    let grant = grant()?;
    let AcceptRunOutcome::Accepted(accepted) =
        accept_run_with_tools(&fixture.pool, &admission, with_gateway(&grant)).await?
    else {
        return Err(
            "gateway acceptance requires GATEWAY_GRANT_KEY_HEX with a 32-byte hex test key".into(),
        );
    };
    let AcceptRunOutcome::Replayed(replayed) =
        accept_run_with_tools(&fixture.pool, &admission, with_gateway(&grant)).await?
    else {
        return Err("expected receipt replay".into());
    };
    assert_eq!(accepted.run.id, replayed.run.id);
    let envelope: String =
        query_scalar("SELECT gateway_fenced_token FROM run WHERE application_id = $1 AND id = $2")
            .bind(fixture.id.0)
            .bind(accepted.run.id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert!(envelope.starts_with("v1.") && !envelope.contains(TOKEN));
    let scope = fixture.scope("tenant");
    assert!(
        gateway::grant_authority(&fixture.pool, scope, accepted.run.id)
            .await?
            .is_none()
    );
    let run = claim(&fixture).await?;
    let live = gateway::grant_authority(&fixture.pool, scope, run.fence.run_id)
        .await?
        .ok_or("missing grant")?;
    assert_eq!(live.grant_generation, 4);
    assert!(live.workflow_id.is_none());
    assert!(
        gateway::grant_authority(&fixture.pool, fixture.scope("other"), run.fence.run_id)
            .await?
            .is_none()
    );
    let other_actor = patina_store::sessions::ActorScope {
        actor_id: "other-actor",
        ..scope
    };
    assert!(
        gateway::grant_authority(&fixture.pool, other_actor, run.fence.run_id)
            .await?
            .is_none()
    );
    let same = RotateGatewayGrant {
        expected: live.version(),
        product_fence: 3,
        token: TOKEN.into(),
    };
    assert!(matches!(
        gateway::rotate_grant(&fixture.pool, scope, run.fence.run_id, &same).await?,
        RotateOutcome::Conflict
    ));
    let first = RotateGatewayGrant {
        token: "new-gateway-grant-one".into(),
        ..same
    };
    let second = RotateGatewayGrant {
        token: "new-gateway-grant-two".into(),
        ..first
    };
    let (a, b) = tokio::join!(
        gateway::rotate_grant(&fixture.pool, scope, run.fence.run_id, &first),
        gateway::rotate_grant(&fixture.pool, scope, run.fence.run_id, &second),
    );
    assert!(matches!(
        (a?, b?),
        (RotateOutcome::Rotated(_), RotateOutcome::Conflict)
            | (RotateOutcome::Conflict, RotateOutcome::Rotated(_))
    ));
    request_run_cancel(&fixture.pool, scope, run.fence.run_id).await?;
    assert!(
        gateway::grant_authority(&fixture.pool, scope, run.fence.run_id)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn gateway_catalog_pins_and_rechecks_live_policy_lease_and_registration() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    register(&fixture).await?;
    let definition = json!({"description":"Read fixture records","inputSchema":{"type":"object"},"outputSchema":null,"readOnly":true});
    discover(&fixture, &[("List-Records".into(), definition)]).await?;
    let input = json!({});
    let admission = fixture.admission(
        fixture.session("tenant").await?,
        "catalog",
        &[5; 32],
        &input,
    );
    let accepted =
        accept_run_with_tools(&fixture.pool, &admission, with_gateway(&grant()?)).await?;
    assert!(
        matches!(accepted, AcceptRunOutcome::Accepted(_)),
        "set the test GATEWAY_GRANT_KEY_HEX"
    );
    let run = claim(&fixture).await?.fence;
    let live = gateway::live_gateway(&fixture.pool, run)
        .await?
        .ok_or("missing grant")?;
    let tools = catalog::list_tools(&fixture.pool, fixture.id)
        .await?
        .ok_or("missing list")?;
    let tool = &tools[0];
    assert!(tool.enabled);
    let names = [("List-Records".into(), "mcp_fixture_list_records".into())]
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    let pinned = pin(&fixture, run, live.registration, &names).await?;
    assert_eq!(pinned.len(), 1);
    assert!(
        gateway::authorize_read(&fixture.pool, run, "List-Records", Uuid::new_v4(), &live)
            .await?
            .is_some()
    );
    let patch = catalog::PatchTool {
        enabled: Some(false),
        effect_override: catalog::EffectPatch::Unchanged,
    };
    catalog::patch_tool(&fixture.pool, fixture.id, tool.id, patch).await?;
    assert_eq!(
        pin(&fixture, run, live.registration, &names).await?.len(),
        1
    );
    assert!(
        gateway::authorize_read(&fixture.pool, run, "List-Records", Uuid::new_v4(), &live)
            .await?
            .is_none()
    );
    query(
        "UPDATE run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert!(gateway::live_gateway(&fixture.pool, run).await?.is_none());
    query("UPDATE application SET tool_gateway_url = 'http://10.42.0.10/mcp' WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let rejected: Option<String> =
        query_scalar("SELECT gateway_fenced_token FROM run WHERE application_id = $1 AND id = $2")
            .bind(fixture.id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert!(rejected.is_none());
    Ok(())
}

#[tokio::test]
async fn operator_effect_override_decides_the_pinned_and_live_effect() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    register(&fixture).await?;
    let definition = json!({"description":"Look up an order","inputSchema":{"type":"object"},"outputSchema":null,"readOnly":false});
    discover(&fixture, &[("Get-Order".into(), definition)]).await?;
    let tools = catalog::list_tools(&fixture.pool, fixture.id)
        .await?
        .ok_or("missing list")?;
    let patch = catalog::PatchTool {
        enabled: Some(true),
        effect_override: catalog::EffectPatch::Set(Some(catalog::Effect::Read)),
    };
    catalog::patch_tool(&fixture.pool, fixture.id, tools[0].id, patch).await?;
    let input = json!({});
    let admission = fixture.admission(
        fixture.session("tenant").await?,
        "override",
        &[6; 32],
        &input,
    );
    let accepted =
        accept_run_with_tools(&fixture.pool, &admission, with_gateway(&grant()?)).await?;
    assert!(matches!(accepted, AcceptRunOutcome::Accepted(_)));
    let run = claim(&fixture).await?.fence;
    let live = gateway::live_gateway(&fixture.pool, run)
        .await?
        .ok_or("missing grant")?;
    let names = [("Get-Order".into(), "mcp_fixture_get_order".into())]
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    let pinned = pin(&fixture, run, live.registration, &names).await?;
    assert!(pinned.len() == 1 && pinned[0].effect == catalog::Effect::Read);
    assert!(
        gateway::authorize_read(&fixture.pool, run, "Get-Order", Uuid::new_v4(), &live)
            .await?
            .is_some()
    );
    Ok(())
}

fn with_gateway(grant: &FencedGrant) -> RequestedTools<'_> {
    RequestedTools {
        gateway: Some(grant),
        ..RequestedTools::default()
    }
}

#[tokio::test]
async fn rotated_gateway_recovers_expired_attempt_even_after_a_send() -> TestResult {
    use patina_store::execution::{recover_expired_runs, release_for_recovery};
    for sent in [false, true] {
        let (f, mut run, live) = write_gateway_fixture("tenant", false).await?;
        if sent {
            let request = gateway::writes::WriteRequest {
                tool_call_id: Uuid::now_v7(),
                tool_name: "Cancel",
                arguments_sha256: [1; 32],
            };
            let pending = park_write(&f, run, request).await?;
            patina_store::run_inputs::answer(
                &f.pool,
                f.scope("tenant"),
                run.run_id,
                pending.input_id.ok_or("missing approval input")?,
                &AnswerRunInputRequest::Approve,
            )
            .await?;
            run = claim(&f).await?.fence;
            assert!(
                gateway::writes::authorize_write(&f.pool, run, request, pending, &live)
                    .await?
                    .is_some()
            );
        }
        assert!(query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM provider_run_permit WHERE application_id=$1 AND run_id=$2 AND fence=$3)")
            .bind(f.id.0).bind(run.run_id.0).bind(run.fence).fetch_one(&f.pool).await?);
        query("UPDATE application SET tool_gateway_url='http://10.42.0.10/mcp' WHERE id=$1")
            .bind(f.id.0)
            .execute(&f.pool)
            .await?;
        release_for_recovery(&f.pool, run).await?;
        assert_eq!(recover_expired_runs(&f.pool, Some(f.id)).await?, 1);
        assert_eq!(recover_expired_runs(&f.pool, Some(f.id)).await?, 0);
        let (status, failure, closed): (String, Option<String>, bool) = sqlx::query_as(
            "SELECT status::text,failure_code,a.ended_at IS NOT NULL AND NOT EXISTS
             (SELECT FROM provider_run_permit WHERE application_id=$1 AND run_id=$2)
             FROM run r JOIN attempt a ON a.run_id=r.id AND a.fence=$3 WHERE (r.application_id,r.id)=($1,$2)")
            .bind(f.id.0).bind(run.run_id.0).bind(run.fence).fetch_one(&f.pool).await?;
        assert!(closed);
        assert_eq!(
            (status.as_str(), failure.as_deref()),
            if sent {
                ("needs_attention", None)
            } else {
                ("failed", Some("tool_gateway_unavailable"))
            }
        );
    }
    Ok(())
}

#[tokio::test]
async fn gateway_write_right_pins_only_the_permitted_effects() -> TestResult {
    for (policy, owned, expected_reads, expected_writes) in [
        (None, true, 10, 20),
        (None, false, 10, 0),
        (
            Some(json!({"version":1,"tools":{"native":"none"}})),
            true,
            10,
            20,
        ),
        (
            Some(json!({"version":1,"approvals":"decline"})),
            true,
            10,
            0,
        ),
        (
            Some(json!({"version":1,"approvals":"gateway"})),
            true,
            10,
            20,
        ),
        (
            Some(json!({"version":1,"tools":{"gateway":{"mode":"allowlist","tools":[]}}})),
            true,
            0,
            0,
        ),
    ] {
        check_gateway_pins(policy.as_ref(), owned, expected_reads, expected_writes).await?;
    }
    Ok(())
}

async fn check_gateway_pins(
    policy: Option<&serde_json::Value>,
    owned: bool,
    expected_reads: usize,
    expected_writes: usize,
) -> TestResult {
    use patina_runtime::authority::{Authority, Right};
    use patina_store::sessions::{CreateSessionOutcome, create_session};

    let f = setup_gateway_catalog(owned).await?;
    let mut tools = Vec::new();
    let mut names = std::collections::HashMap::new();
    for i in 0..30 {
        let name = format!("operation_{i}");
        names.insert(name.clone(), format!("mcp_fixture_{name}"));
        let definition = json!({"inputSchema":{"type":"object"},"readOnly":i<10});
        tools.push((name, definition));
    }
    discover(&f, &tools).await?;
    let CreateSessionOutcome::Created(session) =
        create_session(&f.pool, f.scope("mine"), &f.profile, 1, policy).await?
    else {
        return Err("session refused".into());
    };
    let input = json!({});
    let mut admission = f.admission(session.id, "catalog", &[5; 32], &input);
    admission.deadline_ms = Some(60_000);
    assert!(matches!(
        accept_run_with_tools(&f.pool, &admission, with_gateway(&grant()?)).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let run = claim(&f).await?.fence;
    let sqlx::types::Json(authority): sqlx::types::Json<Authority> = query_scalar(
            "SELECT effective FROM execution_authority WHERE (application_id,root_id,node_id)=($1,$2,$2)")
            .bind(f.id.0).bind(run.run_id.0).fetch_one(&f.pool).await?;
    assert_eq!(
        authority.permissions.rights.contains(&Right::GatewayWrites),
        owned && policy.is_none_or(|p| p["approvals"] != "decline")
    );
    assert!(
        !authority
            .permissions
            .rights
            .contains(&Right::ForwardApproval)
    );
    assert_eq!(
        catalog::inputs(&f.pool, run).await?.permits_gateway(),
        expected_reads != 0
    );
    let live = gateway::live_gateway(&f.pool, run)
        .await?
        .ok_or("missing grant")?;
    tools.push((
        "late".into(),
        json!({"inputSchema":{"type":"object"},"readOnly":true}),
    ));
    names.insert("late".into(), "mcp_fixture_late".into());
    discover(&f, &tools).await?;
    let pinned = pin(&f, run, live.registration, &names).await?;
    assert_eq!(
        pinned
            .iter()
            .filter(|t| t.effect == catalog::Effect::Read)
            .count(),
        expected_reads
    );
    assert_eq!(
        pinned
            .iter()
            .filter(|t| t.effect == catalog::Effect::Write)
            .count(),
        expected_writes
    );
    assert_eq!(
        catalog::eligible(&f.pool, run, live.registration)
            .await?
            .len(),
        expected_reads + expected_writes
    );
    Ok(())
}

pub(super) async fn discover(f: &Fixture, tools: &[(String, serde_json::Value)]) -> TestResult {
    let patch = catalog::PatchServer {
        enable_new_tools: Some(true),
        ..Default::default()
    };
    catalog::server(&f.pool, f.id, patch, true)
        .await?
        .ok_or("missing gateway registration")?;
    let pending = catalog::pending_discovery(&f.pool, f.id)
        .await?
        .ok_or("discovery was not requested")?;
    assert!(
        catalog::record_discovery(
            &f.pool,
            f.id,
            pending.registration,
            pending.revision,
            Some(tools)
        )
        .await?
    );
    Ok(())
}

async fn pin(
    f: &Fixture,
    run: patina_store::execution::RunFence,
    registration: i64,
    names: &std::collections::HashMap<String, String>,
) -> TestResult<Vec<catalog::PinnedTool>> {
    match catalog::pin(&f.pool, run, registration, names).await? {
        catalog::PinOutcome::Pinned(tools) => Ok(tools),
        catalog::PinOutcome::ContractChanged => Err("the tool contract changed".into()),
        catalog::PinOutcome::Unavailable => Err("missing pinned catalog".into()),
    }
}

async fn setup_gateway_catalog(owned: bool) -> TestResult<Fixture> {
    let f = Fixture::new(4, None).await?;
    register(&f).await?;
    query("UPDATE profile_revision SET settings=settings-'toolPolicy' WHERE profile_id=$1")
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    if !owned {
        query("UPDATE application SET gateway_owns_writes=false WHERE id=$1")
            .bind(f.id.0)
            .execute(&f.pool)
            .await?;
    }
    Ok(f)
}

#[tokio::test]
async fn only_runs_that_may_use_the_gateway_wait_for_discovery() -> TestResult {
    use patina_store::sessions::{CreateSessionOutcome, create_session};
    let denied = json!({"version":1,"tools":{"gateway":{"mode":"allowlist","tools":[]}}});
    for (policy, enabled, waits) in [
        (None, true, true),
        (Some(&denied), true, false),
        (None, false, false),
    ] {
        let f = Fixture::new(4, None).await?;
        register(&f).await?;
        let patch = catalog::PatchServer {
            enabled: Some(enabled),
            ..Default::default()
        };
        catalog::server(&f.pool, f.id, patch, true).await?;
        let CreateSessionOutcome::Created(session) =
            create_session(&f.pool, f.scope("tenant"), &f.profile, 1, policy).await?
        else {
            return Err("session refused".into());
        };
        let input = json!({});
        let admission = f.admission(session.id, "pending", &[8; 32], &input);
        let outcome = accept_run_with_tools(&f.pool, &admission, with_gateway(&grant()?)).await?;
        let runs: i64 = query_scalar("SELECT count(*) FROM run WHERE application_id = $1")
            .bind(f.id.0)
            .fetch_one(&f.pool)
            .await?;
        if waits {
            assert!(matches!(
                outcome,
                AcceptRunOutcome::GatewayDiscoveryRequired
            ));
        } else {
            assert!(matches!(outcome, AcceptRunOutcome::Accepted(_)));
        }
        assert_eq!(runs, i64::from(!waits));
    }
    Ok(())
}

#[tokio::test]
async fn discovery_started_before_a_newer_request_is_discarded() -> TestResult {
    let f = Fixture::new(4, None).await?;
    register(&f).await?;
    let request = || catalog::server(&f.pool, f.id, catalog::PatchServer::default(), true);
    request().await?;
    let stale = catalog::pending_discovery(&f.pool, f.id)
        .await?
        .ok_or("discovery was not requested")?;
    request().await?;
    let tools = [("Stale".into(), json!({"readOnly":true}))];
    assert!(
        !catalog::record_discovery(
            &f.pool,
            f.id,
            stale.registration,
            stale.revision,
            Some(&tools)
        )
        .await?
    );
    let listed = catalog::list_tools(&f.pool, f.id)
        .await?
        .ok_or("missing gateway registration")?;
    assert!(listed.is_empty());
    assert!(catalog::pending_discovery(&f.pool, f.id).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn queued_static_grant_blocks_catalog_switch_until_its_root_closes() -> TestResult {
    use gateway::user_catalog::{CatalogOutcome, CatalogPolicy, UpdateCatalogPolicy, settings};
    let f = setup_gateway_catalog(true).await?;
    discover(
        &f,
        &[(
            "lookup".into(),
            json!({"readOnly":true,"inputSchema":{"type":"object"}}),
        )],
    )
    .await?;
    let session = f.session("tenant").await?;
    let input = json!({"kind":"text","text":"hello"});
    let admission = f.admission(session, "queued", &[4; 32], &input);
    let AcceptRunOutcome::Accepted(accepted) =
        accept_run_with_tools(&f.pool, &admission, with_gateway(&grant()?)).await?
    else {
        return Err("expected queued gateway run".into());
    };
    let CatalogOutcome::Found(current) = settings(&f.pool, f.id, None).await? else {
        return Err("missing settings".into());
    };
    let switch = || {
        settings(
            &f.pool,
            f.id,
            Some(UpdateCatalogPolicy {
                expected_revision: current.revision.clone(),
                policy: CatalogPolicy::PerUser {
                    rules: gateway::user_catalog::CatalogRules::default(),
                },
            }),
        )
    };
    assert!(matches!(switch().await?, CatalogOutcome::DrainRequired));
    request_run_cancel(&f.pool, f.scope("tenant"), accepted.run.id).await?;
    assert!(matches!(switch().await?, CatalogOutcome::Found(_)));
    Ok(())
}

#[tokio::test]
async fn user_catalog_requires_execution_and_recovery_support_even_on_draining_workers()
-> TestResult {
    use patina_tools::mcp::user_catalog::Refusal;
    let f = Fixture::new(4, None).await?;
    register(&f).await?;
    let generation: i64 = query_scalar(
        "UPDATE application SET gateway_registration_generation=gateway_registration_generation+1
         WHERE id=$1 RETURNING gateway_registration_generation",
    )
    .bind(f.id.0)
    .fetch_one(&f.pool)
    .await?;
    query("UPDATE mcp_server_policy SET registration_generation=$2,user_catalog_rules='{}' WHERE application_id=$1")
        .bind(f.id.0).bind(generation).execute(&f.pool).await?;
    let session = f.session("tenant").await?;
    let input = json!({"kind":"text","text":"hello"});
    let admission = f.admission(session, "catalog", &[4; 32], &input);
    let grant: FencedGrant = serde_json::from_value(json!({
        "mode":"fenced-v1","token":TOKEN,"productFence":2,"grantGeneration":4,
        "catalogDigest":"a".repeat(64)
    }))?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    for missing in [
        "executionUserCatalogVersion",
        "maintenanceUserCatalogVersion",
    ] {
        worker.heartbeat(&f.pool, 120_000).await?;
        let mut tx = super::ledger::split_fleet::registration(&f.pool, f.id.0).await?;
        query("UPDATE worker_registration SET draining=true, adapters=adapters #- ARRAY['patina',$2::text] WHERE instance_id=$1")
            .bind(worker.instance_id).bind(missing).execute(&mut *tx).await?;
        tx.commit().await?;
        let outcome = accept_run_with_tools(&f.pool, &admission, with_gateway(&grant)).await?;
        worker.heartbeat(&f.pool, 120_000).await?;
        assert!(matches!(
            outcome,
            AcceptRunOutcome::CatalogRefused(Refusal::Disabled)
        ));
    }
    assert!(matches!(
        accept_run_with_tools(&f.pool, &admission, with_gateway(&grant)).await?,
        AcceptRunOutcome::CatalogRequired(_)
    ));
    Ok(())
}
