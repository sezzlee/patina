use super::*;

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
