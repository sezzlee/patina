mod approval;
mod boxes;
mod catalogs;
mod discovery;
mod grants;

use patina_contracts::{
    RunStatus,
    v1::{AnswerRunInputRequest, Approvals, FencedGrant, RotateGatewayGrant},
};
use patina_store::{
    execution::WorkerRegistration,
    gateway::{self, RotateOutcome, catalog},
    runs::{AcceptRunOutcome, RequestedTools, accept_run_with_tools, request_run_cancel},
    test_support::claim_run,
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
        box_capacity::Dispatch, execution::claim_with_ready_box, test_support::dispatch_run,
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

fn with_gateway(grant: &FencedGrant) -> RequestedTools<'_> {
    RequestedTools {
        gateway: Some(grant),
        ..RequestedTools::default()
    }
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
