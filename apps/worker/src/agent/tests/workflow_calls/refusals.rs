use super::*;

async fn refusal_session(
    reason: &patina_store::workflows::CallRefusal,
) -> TestResult<(Fixture, Value)> {
    use patina_store::workflows::CallRefusal;
    let f = Fixture::new(None).await?;
    sqlx::query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
            .bind(&f.profile.0).execute(&f.pool).await?;
    let profile = json!({"id":f.profile,"revision":1});
    let root = if matches!(reason, CallRefusal::PlanLimitExceeded(_)) {
        json!({"kind":"map","id":"docs","maxItems":101,"items":{"kind":"literal","value":[]},
                "body":{"kind":"agent","id":"child","prompt":["read"],
                    "agent":{"type":"inline","definition":{"formatVersion":1,"profile":profile}}}})
    } else if *reason == CallRefusal::Unavailable {
        json!({"kind":"agent","id":"child","gateway":true,"prompt":["read"],
                   "agent":{"type":"inline","definition":{"formatVersion":1,"profile":profile}}})
    } else {
        json!({"kind":"value","id":"echo","value":{"kind":"input","path":[]}})
    };
    let workflow = json!({"type":"inline","definition":{"formatVersion":1,"inputSchema":{"type":"object"},
                            "outputSchema":{},"root":root}});
    let selector = serde_json::from_value(json!({"type":"inline","definition":{
            "formatVersion":1,"profile":profile,"tools":{"workflows":[workflow]}}}))?;
    let CreateSessionOutcome::Created(session) =
        create_agent_session(&f.pool, f.scope(), &selector, None).await?
    else {
        return Err("session refused".into());
    };
    allow_targets(&f, session.id).await?;
    let worker = f.worker();
    f.submit(session.id, 60000).await?;
    let search = RecordingProvider::new(
        "openai",
        [
            (vec![turn(&[("search", "search_tools", json!({}))])], None),
            (vec![Message::assistant().with_text("Found")], None),
        ],
    );
    run_with_platform(&worker, &f.claim().await?, None, &search, false).await;
    let page: Value = serde_json::from_str(
        &search.recorded()[1].last_content().unwrap().content[0]
            .as_tool_response_text()
            .unwrap(),
    )?;
    f.submit_input(session.id, 60000, "call", "use it").await?;
    Ok((f, page))
}

#[tokio::test]
async fn only_workflow_destinations_spend_workflow_allowance() -> TestResult {
    use patina_store::mcp_tasks::{Destination, Parked, park_call, take_resume};
    use patina_store::workflows::CallRefusal;
    let (f, session, _) = quote_session().await?;
    f.submit(session, 60000).await?;
    let run = f.claim().await?.fence;
    // Leave exactly one workflow slot. Counting even one other wait would refuse the call.
    sqlx::query(
        "WITH split AS (
             INSERT INTO execution_split(application_id,root_id,parent_run_id,group_key,request_digest)
             VALUES ($1,$2,$2,'past',sha256('past'::bytea)) RETURNING id
         )
         INSERT INTO workflow_call(application_id,parent_run_id,tool_call_id,wait_generation,
             target_digest,request_digest,reserved_attempts,purged_workflow_id,member_tasks,split_group_id,
             split_tasks,execution_root_id,execution_node_id,state)
         SELECT $1::uuid,$2::uuid,uuidv7(),uuidv7(),'past','past',1,uuidv7(),NULL::uuid[],NULL::uuid,
                NULL::uuid[],NULL::uuid,NULL::uuid,'consumed' FROM generate_series(1,15)
         UNION ALL
         SELECT $1,$2,uuidv7(),uuidv7(),'member','past',0,NULL,ARRAY[uuidv7()],NULL,NULL,NULL,NULL,'consumed'
         UNION ALL
         SELECT $1,$2,uuidv7(),uuidv7(),'split','past',0,NULL,NULL,id,ARRAY[uuidv7()],$2,$2,'consumed' FROM split",
    )
    .bind(f.app.0)
    .bind(run.run_id.0)
    .execute(&f.pool)
    .await?;
    let (snapshot, targets) = patina_store::workflows::workflow_targets(&f.pool, run)
        .await?
        .ok_or("missing snapshot")?;
    let digest = targets[0]["digest"].as_str().ok_or("missing digest")?;
    let workflow = || Destination::Workflow {
        snapshot,
        index: 0,
        digest,
        input: &Value::Null,
    };
    assert_eq!(
        park_call(&f.pool, run, uuid::Uuid::now_v7(), "checkpoint", workflow()).await?,
        Parked::Parked
    );
    advance_due_workflows(
        &f.pool,
        Some(f.app),
        patina_store::workflows::database_now(&f.pool).await?,
        10,
        Duration::ZERO,
    )
    .await?;
    let resumed = f.claim().await?.fence;
    assert_eq!(resumed.run_id, run.run_id);
    take_resume(&f.pool, resumed)
        .await?
        .ok_or("missing checkpoint")?;
    assert_eq!(
        park_call(
            &f.pool,
            resumed,
            uuid::Uuid::now_v7(),
            "checkpoint",
            workflow()
        )
        .await?,
        Parked::WorkflowRefused(CallRefusal::CallLimit)
    );
    Ok(())
}

#[tokio::test]
async fn workflow_refusals_are_tool_results_and_leave_no_child() -> TestResult {
    use patina_store::workflows::CallRefusal;
    for (count, attempts, reason) in [
        (16, 1, CallRefusal::CallLimit),
        (10, 100, CallRefusal::AttemptLimit),
        (0, 0, CallRefusal::Unavailable),
        (0, 0, CallRefusal::InvalidInput),
        (
            0,
            0,
            CallRefusal::PlanLimitExceeded(patina_contracts::v1::PlanLimitExceeded {
                limit: "maxInvocations",
                bound: Some(101_usize.into()),
                effective_limit: 100,
                path: "/root".into(),
            }),
        ),
    ] {
        let (f, page) = refusal_session(&reason).await?;
        let worker = f.worker();
        let parent = f.claim().await?;
        let id = parent.fence.run_id;
        // Previously consumed calls still count after child retention.
        sqlx::query("INSERT INTO workflow_call(application_id,parent_run_id,tool_call_id,wait_generation,
                    purged_workflow_id,target_digest,reserved_attempts,request_digest,state)
                    SELECT $1,$2,uuidv7(),uuidv7(),uuidv7(),'past',$4,'past','consumed' FROM generate_series(1,$3)")
            .bind(f.app.0).bind(id.0).bind(count).bind(attempts).execute(&f.pool).await?;
        let args = if reason == CallRefusal::InvalidInput {
            r#"{"bad":"\u0000"}"#
        } else {
            "{}"
        };
        let call = RecordingProvider::new(
            "openai",
            [(
                vec![turn(&[(
                    "invoke",
                    "call_tool",
                    json!({"ref":page["tools"][0]["ref"],"arguments_json":args}),
                )])],
                None,
            )],
        );
        run_with_platform(&worker, &parent, None, &call, false).await;
        assert_eq!(f.snapshot(id).await?.status, "queued", "{reason}");
        let answer = RecordingProvider::new(
            "openai",
            [(vec![Message::assistant().with_text("Continue")], None)],
        );
        let resumed = f.claim().await?;
        assert_eq!(resumed.fence.run_id, id);
        run_with_platform(&worker, &resumed, None, &answer, false).await;
        assert_eq!(f.snapshot(id).await?.status, "succeeded");
        let result = answer.recorded()[0]
            .last_content()
            .ok_or("tool results")?
            .content[0]
            .as_tool_response_text()
            .ok_or("refusal")?;
        if let CallRefusal::PlanLimitExceeded(details) = reason {
            assert_eq!(
                serde_json::from_str::<Value>(&result)?,
                json!({"code":"plan_limit_exceeded","details":details})
            );
        } else {
            assert_eq!(result, reason.to_string());
        }
        let events = f.events(id).await?;
        assert_eq!(
            events
                .iter()
                .filter(|(_, kind, p)| kind == "tool.completed" && p["outcome"] == "rejected")
                .count(),
            1
        );
        assert!(
            !events
                .iter()
                .any(|(_, kind, _)| kind == "workflow.call.started")
        );
        let children: i64 =
            sqlx::query_scalar("SELECT count(*) FROM workflow WHERE application_id=$1")
                .bind(f.app.0)
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(children, 0);
    }
    Ok(())
}
