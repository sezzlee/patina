use super::*;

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
