use patina_contracts::v1::{CallerBearer, McpAuthMode, McpServerSelection, McpToolSelection};
use patina_store::{
    execution::{FinishState, Finished, finish_run},
    runs::{AcceptRunOutcome, RequestedTools, RunAdmission, accept_run_with_tools},
};
use patina_tools::{DispatchContext, DispatchOutcome};
use tokio::time::Instant;
use zeroize::Zeroizing;

use super::*;
use crate::{
    gateway::{ExternalTools, Gateways},
    run_error::RunError,
};

mod authentication;
mod dispatch;
mod lease_renewal;
mod task_input;
mod write_settlement;

pub(super) async fn enqueue_with_server(fixture: &Fixture) -> TestResult<(ClaimedRun, Uuid)> {
    enqueue_docs(fixture, Vec::new()).await
}

async fn enqueue_docs(
    fixture: &Fixture,
    resources: Vec<patina_contracts::v1::McpResourceAttachment>,
) -> TestResult<(ClaimedRun, Uuid)> {
    enqueue_at(fixture, resources, "https://mcp.example/mcp", false).await
}

async fn enqueue_at(
    fixture: &Fixture,
    resources: Vec<patina_contracts::v1::McpResourceAttachment>,
    url: &str,
    forward: bool,
) -> TestResult<(ClaimedRun, Uuid)> {
    let server: Uuid = query_scalar(
        "INSERT INTO mcp_server(application_id,name,url) VALUES($1,'docs',$2) RETURNING id",
    )
    .bind(fixture.app.0)
    .bind(url)
    .fetch_one(&fixture.pool)
    .await?;
    let session_id = fixture.session().await?;
    if forward {
        enable_forwarding(fixture, session_id.0).await?;
    }
    let admission = RunAdmission {
        application_id: fixture.app,
        session_id,
        idempotency_key: "external-mcp",
        request_digest: &[2; 32],
        include_receipt: true,
        input: &json!({"kind": "text", "text": "search the docs"}),
        instructions: None,
        output_schema: None,
        deadline_ms: Some(60_000),
        max_output_tokens: 128,
        model: None,
        weight: 1,
        unsupported_limit: None,
        options: patina_store::runs::RunOptions::default(),
    };
    let selection = [McpServerSelection {
        server_id: server,
        auth_mode: McpAuthMode::CallerBearer,
        bearer: Some(CallerBearer {
            token: Zeroizing::new("caller-bearer".into()),
            expires_at: None,
        }),
        connection_id: None,
        tools: McpToolSelection::All,
        resources,
        prompt: None,
    }];
    let requested = RequestedTools {
        mcp_servers: &selection,
        ..Default::default()
    };
    let outcome = accept_run_with_tools(&fixture.pool, &admission, requested).await?;
    assert!(matches!(outcome, AcceptRunOutcome::Accepted(_)));
    let claim = fixture.claim().await?;
    assert_eq!(claim.external_servers, 1);
    Ok((claim, server))
}

async fn make_due(fixture: &Fixture, run: patina_contracts::RunId) -> TestResult {
    query("UPDATE run_mcp_task SET next_poll_at = clock_timestamp() WHERE (application_id, run_id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
    Ok(())
}

static TASK_SERVERS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, String>>,
> = std::sync::LazyLock::new(Default::default);

fn task_fixture<'a>(
    url: &'a str,
    auth: patina_tools::mcp::SessionAuth<'a>,
) -> futures_util::future::BoxFuture<
    'a,
    Result<patina_tools::mcp::Session, patina_tools::mcp::GatewayError>,
> {
    Box::pin(async move {
        let target = TASK_SERVERS
            .lock()
            .unwrap()
            .get(url)
            .cloned()
            .ok_or(patina_tools::mcp::GatewayError::Address)?;
        patina_tools::mcp::Session::unpinned_with_auth(
            patina_tools::mcp::Endpoint::External,
            &target,
            auth,
        )
    })
}

async fn enable_forwarding(fixture: &Fixture, session: Uuid) -> TestResult {
    query("UPDATE application SET allow_approval_forwarding = true WHERE id = $1")
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    query("UPDATE session SET execution_policy = $2 WHERE id = $1 AND application_id=$3")
        .bind(session)
        .bind(json!({"version": 1, "tools":{"native":"none","gateway":{"mode":"all"}}, "approvals": "forward", "gatewayApprovalKind": "gateway_tool"}))
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    Ok(())
}
