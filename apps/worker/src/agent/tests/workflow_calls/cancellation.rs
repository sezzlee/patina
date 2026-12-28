use super::*;

#[tokio::test]
async fn cancelling_a_parked_workflow_prevents_delivery() -> TestResult {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    let f = Fixture::new(None).await?;
    sqlx::query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    let workflow = json!({"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"value","id":"echo","value":{"kind":"input","path":[]}}}});
    let selector = serde_json::from_value(
        json!({"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},"tools":{"workflows":[workflow]}}}),
    )?;
    let CreateSessionOutcome::Created(session) =
        create_agent_session(&f.pool, f.scope(), &selector, None).await?
    else {
        return Err("missing session".into());
    };
    allow_targets(&f, session.id).await?;
    f.submit(session.id, 60000).await?;
    let parent = f.claim().await?;
    let (snapshot, targets) = patina_store::workflows::workflow_targets(&f.pool, parent.fence)
        .await?
        .ok_or("no snapshot")?;
    let call = uuid::Uuid::now_v7();
    let park = |digest| {
        park_call(
            &f.pool,
            parent.fence,
            call,
            "checkpoint",
            Destination::Workflow {
                snapshot,
                index: 0,
                digest,
                input: &Value::Null,
            },
        )
    };
    assert_eq!(
        park("forged").await?,
        Parked::WorkflowRefused(patina_store::workflows::CallRefusal::Unavailable)
    );
    assert_eq!(
        park(targets[0]["digest"].as_str().ok_or("no digest")?).await?,
        Parked::Parked
    );
    patina_store::runs::request_run_cancel(&f.pool, f.scope(), parent.fence.run_id).await?;
    advance_due_workflows(
        &f.pool,
        Some(f.app),
        chrono::Utc::now(),
        10,
        Duration::from_millis(1),
    )
    .await?;
    assert_eq!(f.snapshot(parent.fence.run_id).await?.status, "cancelled");
    let events = f.events(parent.fence.run_id).await?;
    assert!(
        !events
            .iter()
            .any(|(_, kind, _)| kind == "workflow.call.completed")
    );
    assert_eq!(
        events
            .iter()
            .filter(|(_, kind, _)| kind == "tool.completed")
            .count(),
        1
    );
    // Neither the parked parent nor its child started a model call.
    Ok(())
}

#[tokio::test]
async fn chat_and_sdk_share_cancellation_and_bounded_failure_outcomes() -> TestResult {
    use patina_store::{
        mcp_tasks::{Destination, Parked, park_call, take_resume},
        workflows::{cancel_workflow, get_workflow, workflow_targets},
    };
    for (input, expected) in [
        (json!({"data":"cancel"}), "cancelled"),
        (json!({}), "evaluation_error"),
        (json!({"data":1}), "invalid_workflow_output"),
        (json!({"data":"a".repeat(65536)}), "invalid_workflow_output"),
    ] {
        let f = Fixture::new(None).await?;
        sqlx::query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
            .bind(&f.profile.0).execute(&f.pool).await?;
        let body = json!({"kind":"workflow","definition":{"formatVersion":1,
            "inputSchema":{},"outputSchema":{"type":"string"},
            "root":{"kind":"value","id":"read","value":{"kind":"input","path":["data"]}}}});
        let version = publish(
            &f.pool,
            f.app,
            "publish",
            Publisher::Operator,
            Publication::Create(serde_json::from_value(json!({
                "name":"read","displayName":"Read","body":body
            }))?),
        )
        .await?;
        let workflow = json!({"type":"catalog","id":version.entry_id,"version":1});
        let selector = serde_json::from_value(json!({"type":"inline","definition":{
            "formatVersion":1,"profile":{"id":f.profile,"revision":1},"tools":{"workflows":[workflow]}
        }}))?;
        let CreateSessionOutcome::Created(session) =
            create_agent_session(&f.pool, f.scope(), &selector, None).await?
        else {
            return Err("session refused".into());
        };
        allow_targets(&f, session.id).await?;
        f.submit(session.id, 60000).await?;
        let parent = f.claim().await?;
        let (snapshot, targets) = workflow_targets(&f.pool, parent.fence)
            .await?
            .ok_or("missing snapshot")?;
        let call = uuid::Uuid::now_v7();
        assert_eq!(
            park_call(
                &f.pool,
                parent.fence,
                call,
                "saved turn",
                Destination::Workflow {
                    snapshot,
                    index: 0,
                    digest: targets[0]["digest"].as_str().ok_or("missing digest")?,
                    input: &input
                }
            )
            .await?,
            Parked::Parked
        );
        let sdk = crate::tests::workflows::submit(&f, json!({"definition":workflow,"input":input}))
            .await?;
        if expected == "cancelled" {
            let child=sqlx::query_scalar("SELECT child_workflow_id FROM workflow_call WHERE application_id=$1 AND parent_run_id=$2")
                .bind(f.app.0).bind(parent.fence.run_id.0).fetch_one(&f.pool).await?;
            for id in [sdk, patina_contracts::WorkflowId(child)] {
                cancel_workflow(&f.pool, f.scope(), id).await?;
            }
        }
        advance_due_workflows(
            &f.pool,
            Some(f.app),
            chrono::Utc::now(),
            10,
            Duration::from_millis(1),
        )
        .await?;
        let actual = get_workflow(&f.pool, f.scope(), sdk)
            .await?
            .ok_or("missing SDK workflow")?;
        let resumed = f.claim().await?;
        let saved = take_resume(&f.pool, resumed.fence)
            .await?
            .ok_or("missing result")?;
        assert_eq!(saved.tool_call_id, call);
        let chat: Value = serde_json::from_str(&saved.outcome)?;
        assert_eq!(chat, serde_json::to_value(actual.status)?);
        if expected == "cancelled" {
            assert_eq!(chat, json!({"status":"cancelled"}));
        } else {
            assert_eq!(chat["failure"]["code"], expected);
        }
    }
    Ok(())
}

#[tokio::test]
async fn waiting_child_cannot_be_purged_and_delivers_one_failure_to_its_parent() -> TestResult {
    use patina_store::mcp_tasks::{Destination, Parked, park_call, take_resume};
    let f = Fixture::new(None).await?;
    sqlx::query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    let workflow = json!({"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
 "root":{"kind":"value","id":"echo","value":{"kind":"input","path":["missing"]}}}});
    let selector = serde_json::from_value(json!({"type":"inline","definition":{
        "formatVersion":1,"profile":{"id":f.profile,"revision":1},"tools":{"workflows":[workflow]}}}))?;
    let CreateSessionOutcome::Created(session) =
        create_agent_session(&f.pool, f.scope(), &selector, None).await?
    else {
        return Err("session refused".into());
    };
    allow_targets(&f, session.id).await?;
    f.submit(session.id, 60000).await?;
    let parent = f.claim().await?;
    let (snapshot, targets) = patina_store::workflows::workflow_targets(&f.pool, parent.fence)
        .await?
        .ok_or("missing snapshot")?;
    let call = uuid::Uuid::now_v7();
    assert_eq!(
        park_call(
            &f.pool,
            parent.fence,
            call,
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
    let child: uuid::Uuid = sqlx::query_scalar("SELECT id FROM workflow WHERE application_id=$1")
        .bind(f.app.0)
        .fetch_one(&f.pool)
        .await?;
    assert!(matches!(
        patina_store::workflows::delete_workflow(
            &f.pool,
            f.scope(),
            patina_contracts::WorkflowId(child)
        )
        .await?,
        patina_store::workflows::DeleteWorkflowOutcome::Running
    ));
    for _ in 0..2 {
        advance_due_workflows(
            &f.pool,
            Some(f.app),
            chrono::Utc::now(),
            10,
            Duration::from_millis(1),
        )
        .await?;
    }
    let resumed = f.claim().await?;
    assert_eq!(resumed.fence.run_id, parent.fence.run_id);
    let result = take_resume(&f.pool, resumed.fence)
        .await?
        .ok_or("no failure delivered")?;
    assert_eq!(result.tool_call_id, call);
    let outcome: Value = serde_json::from_str(&result.outcome)?;
    assert_eq!(outcome["status"], "failed");
    let events = f.events(parent.fence.run_id).await?;
    assert_eq!(
        events
            .iter()
            .filter(|(_, kind, p)| kind == "workflow.call.completed"
                && p["workflowId"] == json!(child)
                && p["status"] == "failed")
            .count(),
        1
    );
    Ok(())
}

async fn parked_agent_workflow(deadline: Option<i32>) -> TestResult<Fixture> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    let f = Fixture::new(None).await?;
    sqlx::query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    let agent = json!({"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}});
    let workflow = json!({"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
        "root":{"kind":"agent","id":"read","agent":agent,"prompt":["Read"]}}});
    let mut selector = agent;
    selector["definition"]["tools"] = json!({"workflows":[workflow]});
    let CreateSessionOutcome::Created(session) =
        create_agent_session(&f.pool, f.scope(), &serde_json::from_value(selector)?, None).await?
    else {
        return Err("missing session".into());
    };
    allow_targets(&f, session.id).await?;
    f.submit(session.id, deadline).await?;
    let parent = f.claim().await?;
    let (snapshot, targets) = patina_store::workflows::workflow_targets(&f.pool, parent.fence)
        .await?
        .ok_or("missing snapshot")?;
    assert_eq!(
        park_call(
            &f.pool,
            parent.fence,
            uuid::Uuid::now_v7(),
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
    Ok(f)
}

#[tokio::test]
async fn unbounded_parent_passes_the_node_wall_deadline_to_the_workflow() -> TestResult {
    let f = parked_agent_workflow(None).await?;
    let finite: bool = sqlx::query_scalar(
"SELECT w.deadline_at=date_trunc('milliseconds',n.wall_deadline_at)
                AND r.execution_deadline_at IS NULL
         FROM workflow w JOIN workflow_call c ON (c.application_id,c.child_workflow_id)=(w.application_id,w.id)
JOIN run r ON (r.application_id,r.id)=(c.application_id,c.parent_run_id)
JOIN execution_node n ON (n.application_id,n.root_id,n.id)=(w.application_id,w.execution_root_id,w.execution_node_id)
         WHERE w.application_id=$1",
    ).bind(f.app.0).fetch_one(&f.pool).await?;
    assert!(finite);
    Ok(())
}
