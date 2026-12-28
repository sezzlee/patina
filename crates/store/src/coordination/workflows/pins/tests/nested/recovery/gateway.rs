use super::super::{Fixture, Parked, RunFence, TestResult, Tree, caller, setup, step, workflow};
use crate::{
    coordination::workflows,
    execution::Finished,
    gateway::{self, RotateOutcome, writes},
    run::runs,
    session::sessions::ActorScope,
    test_support::workflow_gateway::Gateway,
    waits::{
        mcp_tasks::{Destination, park_call, take_resume},
        run_inputs::{self, Decided},
    },
};
use chrono::TimeDelta;
use patina_contracts::v1::{AnswerRunInputRequest, RotateGatewayGrant};
use patina_tools::{InputResult, InputWait};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::query;
use uuid::Uuid;

async fn enable_write(f: &Fixture, owned: bool, url: &str) -> TestResult {
    query(
        "UPDATE application SET tool_gateway_name='orders',tool_gateway_url=$3,
           allow_approval_forwarding=NOT $2, gateway_owns_writes=$2 WHERE id=$1",
    )
    .bind(f.app.0)
    .bind(owned)
    .bind(url)
    .execute(&f.pool)
    .await?;
    query("UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1")
        .bind(&f.profile)
        .bind(json!({"toolPolicy":{"gateway":{"mode":"all"}}}))
        .execute(&f.pool)
        .await?;
    query(
        "INSERT INTO mcp_server_policy(application_id,registration_generation,user_catalog_rules)
        SELECT id,gateway_registration_generation,$2 FROM application WHERE id=$1",
    )
    .bind(f.app.0)
    .bind(json!({"write":[{"exact":"cancel_order"}]}))
    .execute(&f.pool)
    .await?;
    Ok(())
}

async fn prepare_write(
    tree: &Tree,
    leaf: RunFence,
    request: writes::WriteRequest<'_>,
    owned: bool,
) -> TestResult<(RunFence, writes::PendingWrite)> {
    let f = &tree.f;
    let grant = gateway::live_gateway(&f.pool, leaf)
        .await?
        .ok_or("missing leaf grant")?;
    if owned {
        let Some(writes::Permission::Send(pending)) =
            writes::permitted(&f.pool, leaf, request, None).await?
        else {
            return Err("gateway write permission did not reach the nested agent".into());
        };
        assert!(pending.input_id.is_none());
        return Ok((leaf, pending));
    }
    let wait = InputWait::Write {
        catalog_arguments: Some(json!({})),
        server: None,
        name: request.tool_name.into(),
        arguments: request.arguments_sha256,
        summary: "Order cancellation".into(),
    };
    assert_eq!(
        park_call(
            &f.pool,
            leaf,
            request.tool_call_id,
            "checkpoint",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    assert!(
        gateway::grant_authority(&f.pool, f.scope(), leaf.run_id)
            .await?
            .is_some()
    );
    let step = tree
        .only_step(
            grant
                .authority
                .workflow_id
                .ok_or("missing workflow")?
                .into(),
        )
        .await?;
    let [approval] = step.pending_inputs.as_slice() else {
        return Err("expected one approval".into());
    };
    assert!(matches!(
        run_inputs::answer(
            &f.pool,
            f.scope(),
            leaf.run_id,
            approval.input_id,
            &AnswerRunInputRequest::Approve
        )
        .await?,
        Decided::Recorded(_)
    ));
    let resumed = tree.claim().await?;
    assert_eq!(resumed.run_id, leaf.run_id);
    assert!(resumed.fence > leaf.fence);
    let resume = take_resume(&f.pool, resumed)
        .await?
        .ok_or("missing approval")?;
    assert_eq!(resume.tool_call_id, request.tool_call_id);
    let InputResult::Write {
        input,
        operation,
        approved: true,
    } = serde_json::from_str(&resume.outcome)?
    else {
        return Err("expected approved write".into());
    };
    assert_eq!(input, approval.input_id);
    let pending = writes::PendingWrite {
        input_id: Some(input),
        operation_id: operation,
    };
    assert!(matches!(
        writes::permitted(&f.pool, resumed, request, Some(pending)).await?,
        Some(writes::Permission::Send(_))
    ));
    Ok((resumed, pending))
}

#[tokio::test]
async fn signed_gateway_can_verify_the_resumed_nested_step_before_receipt_loss() -> TestResult {
    nested_receipt_loss(false).await
}

#[tokio::test]
async fn nested_gateway_owned_write_blocks_replay_after_receipt_loss() -> TestResult {
    nested_receipt_loss(true).await
}

async fn write_reference(
    tree: &Tree,
    run: RunFence,
    cache: &patina_tools::mcp::user_catalog::CatalogCache,
) -> TestResult<String> {
    let mut initial = gateway::live_gateway(&tree.f.pool, run)
        .await?
        .ok_or("no grant")?;
    initial.confirm_catalog(cache).await?;
    let tools = gateway::user_catalog::eligible(&tree.f.pool, run, &initial)
        .await?
        .ok_or("no tools")?;
    let [tool] = tools.as_slice() else {
        return Err("wrong tools".into());
    };
    Ok(tool.reference.clone())
}

fn write_policy(owned: bool) -> serde_json::Value {
    let mut policy = json!({"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},
                            "approvals":"gateway"});
    if !owned {
        policy["approvals"] = json!("forward");
        policy["gatewayApprovalKind"] = json!("gateway_tool");
    }
    policy
}

async fn nested_write(
    owned: bool,
    scenario: impl AsyncFnOnce(Tree, RunFence) -> TestResult + 'static,
) -> TestResult {
    let (f, worker) = setup(3).await?;
    let server = Gateway::start().await?;
    enable_write(&f, owned, &server.url).await?;
    let now = workflows::database_now(&f.pool).await?;
    let mut outer = step("caller", &caller(&f));
    outer["gateway"] = json!(true);
    let request = serde_json::from_value(json!({
        "definition":workflow(&outer),"input":{},
        "limits":{"maxAttempts":1,"maxParallel":1,"maxInvocations":2},
        "deadlineAt":(now+TimeDelta::minutes(5)).to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
        "policy":write_policy(owned),
        "gatewayScopeId":Uuid::now_v7(),
        "toolGateway":{"catalogDigest":server.digest,"mode":"fenced-v1","token":"fixture-gateway-grant","productFence":7,"grantGeneration":2}
    }))?;
    Tree::admit_request(f, worker, request, now, true, scenario).await
}

async fn nested_receipt_loss(owned: bool) -> TestResult {
    nested_write(owned, async move |tree, parent| {
        assert_eq!(tree.park(parent, 2).await?, Parked::Parked);
        tree.tick().await?;
        let inner = tree.called_workflow(parent).await?;
        let run = tree.claim().await?;
        let cache = patina_tools::mcp::user_catalog::CatalogCache::default();
        let reference = write_reference(&tree, run, &cache).await?;
        let write = writes::WriteRequest {
            tool_call_id: Uuid::now_v7(),
            tool_name: &reference,
            arguments_sha256: Sha256::digest(b"{}").into(),
        };
        let (leaf, pending) = prepare_write(&tree, run, write, owned).await?;
        let f = &tree.f;
        let mut live = gateway::live_gateway(&f.pool, leaf)
            .await?
            .ok_or("missing nested grant")?;
        live.confirm_catalog(&cache).await?;
        let sent = writes::authorize_write(&f.pool, leaf, write, pending, &live)
            .await?
            .ok_or("write refused")?;

        // The gateway checks the signed metadata via GET /runs/{id}/gateway-grant.
        let scope = f.scope();
        let verified = gateway::grant_authority(&f.pool, scope, leaf.run_id)
            .await?
            .ok_or("live step grant hidden")?;
        assert_eq!(verified.workflow_id, Some(inner.0));
        assert_eq!(verified.run_id, leaf.run_id.0);
        assert_eq!(verified.router_fence, leaf.fence);
        assert_eq!(
            serde_json::to_value(&verified)?,
            serde_json::to_value(&sent.authority)?
        );
        assert!(
            gateway::grant_authority(&f.pool, scope, parent.run_id)
                .await?
                .is_none()
        );
        assert!(
            gateway::grant_authority(
                &f.pool,
                ActorScope {
                    actor_id: "other",
                    ..scope
                },
                leaf.run_id
            )
            .await?
            .is_none()
        );
        assert!(runs::find_run(&f.pool, scope, leaf.run_id).await?.is_none());
        let rotation = RotateGatewayGrant {
            expected: verified.version(),
            product_fence: 8,
            token: "another-test-grant".into(),
        };
        assert!(matches!(
            gateway::rotate_grant(&f.pool, scope, leaf.run_id, &rotation).await?,
            RotateOutcome::NotFound
        ));

        let root = patina_contracts::WorkflowId(tree.root);
        let expected = gateway::workflow_grant_authority(&f.pool, scope, root)
            .await?
            .ok_or("no root")?;
        let change = patina_contracts::v1::RotateWorkflowGatewayGrant {
            expected,
            product_fence: 8,
            token: rotation.token,
        };
        assert!(matches!(
            gateway::rotate_workflow_grant(&f.pool, scope, root, &change).await?,
            RotateOutcome::Rotated(_)
        ));
        assert!(
            writes::authorize_write(&f.pool, leaf, write, pending, &live)
                .await?
                .is_none()
        );
        tree.end(leaf, Finished::NeedsAttention).await?;
        tree.attention(leaf).await?;
        assert!(
            gateway::grant_authority(&f.pool, scope, leaf.run_id)
                .await?
                .is_none()
        );
        tree.tick().await?;
        tree.abandoned(parent).await?;
        tree.tick().await?;
        tree.blocked_retry().await?;
        tree.only_operation(leaf, pending.operation_id, "sent")
            .await?;
        tree.expire_attention(2).await?;
        tree.close().await
    })
    .await
}

#[tokio::test]
async fn nested_renewal_serializes_with_send_and_preserves_sent_operations() -> TestResult {
    use patina_contracts::{WorkflowId, v1::RotateWorkflowGatewayGrant};
    nested_write(false, async move |tree, parent| {
        let f = &tree.f;
        let root = WorkflowId(tree.root);
        let scope = f.scope();
        assert_eq!(tree.park(parent, 2).await?, Parked::Parked);
        let inner = tree.called_workflow(parent).await?;
        let expected = gateway::workflow_grant_authority(&f.pool, scope, root)
            .await?
            .ok_or("no root")?;
        let change = RotateWorkflowGatewayGrant {
            expected,
            product_fence: 8,
            token: "renewed-nested-grant".into(),
        };
        assert!(matches!(
            gateway::rotate_workflow_grant(&f.pool, scope, inner, &change).await?,
            RotateOutcome::NotFound
        ));
        let RotateOutcome::Rotated(expected) =
            gateway::rotate_workflow_grant(&f.pool, scope, root, &change).await?
        else {
            return Err("rotation failed".into());
        };
        tree.tick().await?;
        let run = tree.claim().await?;
        let cache = patina_tools::mcp::user_catalog::CatalogCache::default();
        let reference = write_reference(&tree, run, &cache).await?;
        let write = writes::WriteRequest {
            tool_call_id: Uuid::now_v7(),
            tool_name: &reference,
            arguments_sha256: Sha256::digest(b"{}").into(),
        };
        let (leaf, pending) = prepare_write(&tree, run, write, false).await?;
        let mut live = gateway::live_gateway(&f.pool, leaf)
            .await?
            .ok_or("no leaf")?;
        assert_eq!(live.token.as_str(), change.token);
        assert_eq!(live.authority.grant_generation, 3);
        live.confirm_catalog(&cache).await?;
        let change = RotateWorkflowGatewayGrant {
            expected,
            product_fence: 8,
            token: "third-nested-grant".into(),
        };
        let (sent, rotation) = tokio::join!(
            writes::authorize_write(&f.pool, leaf, write, pending, &live),
            gateway::rotate_workflow_grant(&f.pool, scope, root, &change)
        );
        assert!(matches!(rotation?, RotateOutcome::Rotated(_)));
        assert!(
            gateway::user_catalog::eligible(&f.pool, leaf, &live)
                .await?
                .is_none()
        );
        assert!(
            writes::authorize_write(&f.pool, leaf, write, pending, &live)
                .await?
                .is_none()
        );
        let mut fresh = gateway::live_gateway(&f.pool, leaf)
            .await?
            .ok_or("no renewed leaf")?;
        assert_eq!(fresh.token.as_str(), change.token);
        fresh.confirm_catalog(&cache).await?;
        assert!(
            writes::authorize_write(&f.pool, leaf, write, pending, &fresh)
                .await?
                .is_none()
        );
        if let Some(sent) = sent? {
            assert_eq!(sent.authority.grant_generation, 3);
            tree.only_operation(leaf, pending.operation_id, "sent")
                .await?;
            tree.end(leaf, Finished::NeedsAttention).await?;
            tree.tick().await?;
            tree.abandoned(parent).await?;
            tree.tick().await?;
            tree.blocked_retry().await?;
            tree.expire_attention(2).await?;
        } else {
            tree.only_operation(leaf, pending.operation_id, "failed")
                .await?;
            tree.finish(leaf).await?;
            let resumed = tree.resume(parent).await?;
            let renewed = gateway::live_gateway(&f.pool, resumed)
                .await?
                .ok_or("no resumed grant")?;
            assert_eq!(renewed.token.as_str(), change.token);
            tree.finish(resumed).await?;
        }
        tree.close().await
    })
    .await
}
