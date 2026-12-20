use super::*;

mod steps;
use crate::tests::tool_calls::turn;
use patina_store::{
    catalog::{Publication, Publisher, publish},
    sessions::{CreateSessionOutcome, create_agent_session},
    workflows::advance_due_workflows,
};

#[tokio::test]
async fn discovery_publication_park_and_resume_preserve_wire_bytes_and_deliver_once() -> TestResult
{
    Box::pin(discovery_turn(false)).await
}

#[tokio::test]
async fn revoked_profile_delivers_sealed_result_without_fresh_provider_work() -> TestResult {
    Box::pin(discovery_turn(true)).await
}

async fn allow_targets(f: &Fixture, session: patina_contracts::SessionId) -> TestResult {
    sqlx::query("UPDATE profile_revision p SET settings=settings||jsonb_build_object('callModels',jsonb_build_array('scripted'::text),
         'callTargets',jsonb_path_query_array(x.manifest,'$.targets[*].digest') || jsonb_path_query_array(x.manifest,'$.targets[*].targets.*.agent.digest'))
         FROM session s JOIN execution_snapshot x ON (s.application_id,s.snapshot_id)=(x.application_id,x.id)
         WHERE (s.application_id,s.id)=($1,$2) AND p.profile_id=s.profile_id AND p.revision=1")
       .bind(f.app.0).bind(session.0).execute(&f.pool).await?;
    Ok(())
}

fn quote(price: i32) -> Value {
    json!({"kind":"workflow","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{"type":"integer"},"root":{"kind":"value","id":"quote","value":{"kind":"literal","value":price}}}})
}

fn quote_agent(f: &Fixture, entry: uuid::Uuid) -> Value {
    json!({"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},
        "tools":{"workflows":[{"type":"catalog","id":entry,"version":1}]}}})
}

async fn quote_session() -> TestResult<(
    Fixture,
    patina_contracts::SessionId,
    patina_contracts::v1::CatalogVersion,
)> {
    let f = Fixture::new(None).await?;
    sqlx::query("UPDATE profile_revision SET settings=settings || '{\"sandboxMode\":\"off\"}', capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
      .bind(&f.profile.0).execute(&f.pool).await?;
    sqlx::query("UPDATE application SET catalog_management=true, max_web_search='off' WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    let version = publish(
        &f.pool,
        f.app,
        "create",
        Publisher::Application,
        Publication::Create(serde_json::from_value(
            json!({"body":quote(42),"name":"quote","displayName":"Quote"}),
        )?),
    )
    .await?;
    let selector = serde_json::from_value(quote_agent(&f, version.entry_id))?;
    let CreateSessionOutcome::Created(session) =
        create_agent_session(&f.pool, f.scope(), &selector, None).await?
    else {
        return Err("session refused".into());
    };
    allow_targets(&f, session.id).await?;
    Ok((f, session.id, version))
}

#[tokio::test]
async fn team_creation_rejects_a_member_with_a_workflow_tool() -> TestResult {
    use patina_store::catalog::{CatalogError, Refusal};
    let (f, _, version) = quote_session().await?;
    let request = serde_json::from_value(json!({
        "members":[
            {"name":"lead","agent":{"type":"inline","definition":{"formatVersion":1,
                "profile":{"id":f.profile,"revision":1}}},"send":true,"wake":true,"assign":true},
            {"name":"member","agent":quote_agent(&f, version.entry_id),"send":true,"wake":false,"assign":false}
        ],
        "limits":{"maxParallel":2,"maxMessages":2,"maxTasks":2,"maxTurns":10,"credits":100,"durationMs":60000}
    }))?;
    assert!(matches!(
        patina_store::teams::create(&f.pool, f.scope(), &request).await,
        Err(CatalogError::Refused(Refusal::Unsupported))
    ));
    Ok(())
}

#[tokio::test]
async fn gemini_schema_refuses_a_pinned_workflow_before_generation() -> TestResult {
    let (f, session, _) = quote_session().await?;
    f.submit(session, 60000).await?;
    let mut run = f.claim().await?;
    run.model = Some("gemini-2.5-flash".into());
    run.output_schema = Some(json!({"type":"object"}));
    let provider = RecordingProvider::new(
        "google",
        [(
            vec![Message::assistant().with_text("{}")],
            Some(usage_with_finish(Some("STOP"))),
        )],
    );
    run_with_platform(&f.worker(), &run, None, &provider, false).await;
    assert_eq!(
        f.snapshot(run.fence.run_id).await?.failure_code.as_deref(),
        Some("unsupported_capability")
    );
    assert!(provider.recorded().is_empty());
    Ok(())
}

async fn workflow_turn_with_small_context(
    worker: &crate::worker::Worker,
    run: &ClaimedRun,
    provider: &dyn Provider,
) {
    worker
        .supervise(run, &CancellationToken::new(), |mut agent| async move {
            agent.test_context_limit = Some(65_536);
            agent
                .execute_for_box(
                    ModelSource::ApiKey(provider),
                    None,
                    RemoteTools {
                        gateway: None,
                        external: None,
                        platform: None,
                    },
                )
                .await
        })
        .await;
}

#[expect(
    clippy::too_many_lines,
    reason = "Verify one uninterrupted provider transcript across park and subsequent turns."
)]
async fn discovery_turn(revoke: bool) -> TestResult {
    let (f, session, version) = quote_session().await?;
    if revoke {
        // Legacy delivers the sealed response before it rechecks the grant.
        f.pin_legacy().await?;
    }
    let worker = f.worker();
    f.submit(session, 60000).await?;
    let search = RecordingProvider::new(
        "openai",
        [
            (vec![turn(&[("search", "search_tools", json!({}))])], None),
            (vec![Message::assistant().with_text("Found")], None),
        ],
    );
    workflow_turn_with_small_context(&worker, &f.claim().await?, &search).await;
    let prior = search.recorded();
    assert_eq!(
        prior.len(),
        2,
        "chat should start and discover an unconstrained workflow"
    );
    let page: Value = serde_json::from_str(
        &prior[1].last_content().unwrap().content[0]
            .as_tool_response_text()
            .unwrap(),
    )?;
    assert_eq!(page["tools"][0]["version"], 1);
    publish(
        &f.pool,
        f.app,
        "second",
        Publisher::Application,
        Publication::Version(
            version.entry_id,
            serde_json::from_value(json!({"body":quote(99)}))?,
        ),
    )
    .await?;
    f.submit_input(session, 60000, "call", "use it").await?;
    let call = RecordingProvider::new(
        "openai",
        [(
            vec![turn(&[(
                "quote",
                "call_tool",
                json!({"ref":page["tools"][0]["ref"],"arguments_json":"{}"}),
            )])],
            None,
        )],
    );
    let parent = f.claim().await?;
    workflow_turn_with_small_context(&worker, &parent, &call).await;
    assert_eq!(
        f.snapshot(parent.fence.run_id).await?.status,
        "waiting_mcp_task"
    );
    let released: bool = sqlx::query_scalar(
        "SELECT (execution_deadline_at IS NULL)=(execution_policy_version='root-ledger-v2') AND lease_owner IS NULL
        AND NOT EXISTS(SELECT FROM provider_run_permit WHERE application_id=$1 AND run_id=$2)
        FROM run WHERE application_id=$1 AND id=$2",
    )
    .bind(f.app.0)
    .bind(parent.fence.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(released);
    let receipt = patina_store::run_messages::enqueue(
        &f.pool,
        f.scope(),
        parent.fence.run_id,
        "parked",
        &patina_contracts::v1::SendRunMessageRequest {
            text: "after workflow".into(),
        },
    )
    .await?;
    assert!(matches!(
        receipt,
        patina_store::run_messages::EnqueueOutcome::Accepted(_)
    ));
    let tick = || {
        advance_due_workflows(
            &f.pool,
            Some(f.app),
            chrono::Utc::now(),
            10,
            Duration::from_millis(1),
        )
    };
    if revoke {
        sqlx::query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
            .bind(f.app.0)
            .bind(&f.profile.0)
            .execute(&f.pool)
            .await?;
    }
    tokio::try_join!(tick(), tick())?;
    tick().await?;
    let resumed = f.claim().await?;
    assert_eq!(resumed.fence.run_id, parent.fence.run_id);
    let answer = RecordingProvider::new(
        "openai",
        [(vec![Message::assistant().with_text("Done")], None)],
    );
    workflow_turn_with_small_context(&worker, &resumed, &answer).await;
    let done = answer.recorded();
    if revoke {
        assert!(done.is_empty());
        let events = f.events(parent.fence.run_id).await?;
        assert_eq!(
            events
                .iter()
                .filter(|(_, kind, p)| kind == "tool.completed" && p["outcome"] == "succeeded")
                .count(),
            1
        );
        assert_eq!(
            f.snapshot(parent.fence.run_id)
                .await?
                .failure_code
                .as_deref(),
            Some("unsupported_capability")
        );
        return Ok(());
    }
    assert!(format!("{:?}", done[0].last_content()).contains("after workflow"));
    let result: Value = serde_json::from_str(
        &done[0]
            .messages
            .iter()
            .filter(|m| !crate::agent::resources::is_observation(m))
            .nth_back(1)
            .unwrap()
            .content[0]
            .as_tool_response_text()
            .unwrap(),
    )?;
    assert_eq!(result, json!({"status":"succeeded","result":42}));
    let sdk_id = crate::tests::workflows::submit(
        &f,
        json!({"definition":{"type":"catalog","id":version.entry_id,"version":1},"input":{}}),
    )
    .await?;
    tick().await?;
    let sdk = patina_store::workflows::get_workflow(&f.pool, f.scope(), sdk_id)
        .await?
        .ok_or("missing SDK workflow")?;
    assert_eq!(result, serde_json::to_value(sdk.status)?);
    assert_eq!(f.snapshot(parent.fence.run_id).await?.status, "succeeded");
    let events:i64=sqlx::query_scalar("SELECT count(*) FROM run_event WHERE application_id=$1 AND run_id=$2 AND type='workflow.call.completed'").bind(f.app.0).bind(parent.fence.run_id.0).fetch_one(&f.pool).await?;
    assert_eq!(events, 1);
    f.submit_input(session, 60000, "next", "again").await?;
    let next = RecordingProvider::new(
        "openai",
        [(vec![Message::assistant().with_text("OK")], None)],
    );
    run_with_platform(&worker, &f.claim().await?, None, &next, false).await;
    let calls = call.recorded();
    let next = next.recorded();
    let requests = [&prior[0], &prior[1], &calls[0], &done[0], &next[0]];
    for pair in requests.windows(2) {
        assert!(pair[1].wire.starts_with(&pair[0].wire));
    }
    Ok(())
}

#[tokio::test]
async fn cancelling_a_parked_workflow_returns_its_hold_and_prevents_delivery() -> TestResult {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    let f = Fixture::legacy().await?;
    sqlx::query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    sqlx::query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
                 VALUES ($1,'tenant',1,100000,20000,1,1,0,false)")
        .bind(f.app.0).execute(&f.pool).await?;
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
    // This fixture parks directly, before a first model request could
    // exchange the ordinary run hold for per-call accounting.
    let balance = || {
        sqlx::query_as::<_,(i64,i64)>(
        "SELECT held,committed FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant'",
    ).bind(f.app.0).fetch_one(&f.pool)
    };
    let before = balance().await?;
    assert_eq!(before, (20000, 0));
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
    // Insufficient child credit must roll back the tentative workflow and checkpoint.
    sqlx::query("UPDATE application SET workflow_credit_limit=100000 WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        park(targets[0]["digest"].as_str().ok_or("no digest")?).await?,
        Parked::WorkflowRefused(patina_store::workflows::CallRefusal::Credit)
    );
    assert_eq!(balance().await?, before);
    sqlx::query("UPDATE application SET workflow_credit_limit=NULL WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        park(targets[0]["digest"].as_str().ok_or("no digest")?).await?,
        Parked::Parked
    );
    let hold = || {
        sqlx::query_as::<_, (i64, bool)>(
            "SELECT ceiling,closed FROM workflow_credit_reservation WHERE application_id=$1",
        )
        .bind(f.app.0)
        .fetch_one(&f.pool)
    };
    assert_eq!(hold().await?, (20000, false));
    assert_eq!(balance().await?, (before.0 + 20000, before.1));
    patina_store::runs::request_run_cancel(&f.pool, f.scope(), parent.fence.run_id).await?;
    advance_due_workflows(
        &f.pool,
        Some(f.app),
        chrono::Utc::now(),
        10,
        Duration::from_millis(1),
    )
    .await?;
    assert_eq!(hold().await?, (20000, true));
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
    assert_eq!(balance().await?, (0, 0));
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
    } else if *reason == CallRefusal::GatewayUnavailable {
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
        (0, 0, CallRefusal::GatewayUnavailable),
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
        } else if reason == CallRefusal::GatewayUnavailable {
            assert_eq!(result, "The workflow is unavailable.");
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

#[tokio::test]
async fn purging_a_waiting_child_delivers_one_failure_to_its_parent() -> TestResult {
    use patina_store::mcp_tasks::{Destination, Parked, park_call, take_resume};
    let f = Fixture::legacy().await?;
    sqlx::query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    let workflow = json!({"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
        "root":{"kind":"value","id":"echo","value":{"kind":"input","path":[]}}}});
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
    let child: uuid::Uuid =
        sqlx::query_scalar("DELETE FROM workflow WHERE application_id=$1 RETURNING id")
            .bind(f.app.0)
            .fetch_one(&f.pool)
            .await?;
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

#[tokio::test]
async fn deferred_credit_reauthorizes_the_same_request_without_another_attempt() -> TestResult {
    use crate::tests::workflows::{submit, tick};
    use patina_contracts::v1::WorkflowStatus;
    use patina_store::workflows::get_workflow;
    // Both estimates are 128. Under a ceiling of 130 the first actual
    // charge (4) makes the second unaffordable, even after settlement.
    for (limit, queued, tenant_only) in [
        (200, true, true),
        (200, true, false),
        (200, false, false),
        (130, false, false),
    ] {
        let f = Fixture::legacy().await?;
        sqlx::query(
            "UPDATE application SET workflow_credit_limit=$2,max_active_workflow_runs=2,
            max_active_runs_per_tenant=2,max_web_search='off' WHERE id=$1",
        )
        .bind(f.app.0)
        .bind((!tenant_only).then_some(limit))
        .execute(&f.pool)
        .await?;
        sqlx::query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
              VALUES ($1,'tenant',1,$3,$2,0,1,0,false)")
            .bind(f.app.0).bind(limit/2).bind(if tenant_only {limit} else {1000}).execute(&f.pool).await?;
        let branch = |id: &str| {
            json!({"kind":"agent","id":id,"agent":{"type":"inline","definition":{
             "formatVersion":1,"profile":{"id":f.profile,"revision":1}}},"prompt":["Read"]})
        };
        let id=submit(&f,json!({"definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
            "root":{"kind":"parallel","id":"both","branches":[branch("first"),branch("second")]}}}})).await?;
        tick(&f, 1).await?;
        let a = f.claim().await?;
        let worker = f.worker();
        let provider = || {
            RecordingProvider::new(
                "openai",
                [(
                    vec![Message::assistant().with_text("ok")],
                    Some(usage_with_finish(Some("stop"))),
                )],
            )
        };
        let first = provider();
        let second = provider();
        let run_first = run_with_platform(&worker, &a, None, &first, false);
        if queued {
            // The first run must be able to release the only worker slot.
            tokio::time::timeout(Duration::from_secs(5), run_first).await?;
            run_with_platform(&worker, &f.claim().await?, None, &second, false).await;
        } else {
            let b = f.claim().await?;
            let run_second = async {
                // Wait for the first authorization to return its provisional
                // hold before letting the sibling spend the released credit.
                while !sqlx::query_scalar::<_, bool>(
                    "SELECT remaining=$3 FROM workflow_credit_reservation
                        WHERE application_id=$1 AND workflow_id=$2",
                )
                .bind(f.app.0)
                .bind(id.0)
                .bind(limit / 2)
                .fetch_one(&f.pool)
                .await?
                {
                    tokio::task::yield_now().await;
                }
                run_with_platform(&worker, &b, None, &second, false).await;
                Ok::<_, sqlx::Error>(())
            };
            let ((), result) = Box::pin(tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(Box::pin(run_first), Box::pin(run_second))
            }))
            .await?;
            result?;
        }
        assert_eq!(second.recorded().len(), 1);
        assert_eq!(first.recorded().len(), usize::from(limit == 200));
        if limit == 130 {
            let run = a.fence.run_id;
            extend_workflow_credit(&f, run).await?;
            let resumed = f.claim().await?;
            assert_eq!(resumed.fence.run_id, run);
            run_with_platform(&worker, &resumed, None, &first, false).await;
            assert_eq!(first.recorded().len(), 1);
        }
        tick(&f, 3).await?;
        let done = get_workflow(&f.pool, f.scope(), id)
            .await?
            .ok_or("missing workflow")?;
        assert!(matches!(done.status, WorkflowStatus::Succeeded { .. }));
        let ledger:(i64,i64,i64)=sqlx::query_as("SELECT held,committed,
            (SELECT sum(attempts) FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2)
            FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant'")
            .bind(f.app.0).bind(id.0).fetch_one(&f.pool).await?;
        assert_eq!(ledger, (0, 8, 2));
    }
    Ok(())
}

async fn extend_workflow_credit(f: &Fixture, run: patina_contracts::RunId) -> TestResult {
    use patina_store::limit_waits::{Resume, resume};
    let body = patina_contracts::v1::ResumeRunRequest {
        extra_credit: Some(10),
        ..Default::default()
    };
    assert_eq!(
        f.events(run).await?.last().unwrap().2["limit"]["reason"],
        "credit"
    );
    assert_eq!(
        resume(&f.pool, f.scope(), run, "more", body).await?,
        Resume::Accepted
    );
    Ok(())
}

#[tokio::test]
async fn revoked_profile_blocks_queued_invocation() -> TestResult {
    revoked_profile(false).await
}

#[tokio::test]
async fn revoked_profile_blocks_claimed_model_spend() -> TestResult {
    revoked_profile(true).await
}

async fn revoked_profile(claim_first: bool) -> TestResult {
    let (f, id) = queued_workflow(100_000).await?;
    let claimed = if claim_first {
        Some(f.claim().await?)
    } else {
        None
    };
    sqlx::query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
        .bind(f.app.0)
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    let provider = RecordingProvider::new(
        "openai",
        [(
            vec![Message::assistant().with_text("unexpected")],
            Some(usage_with_finish(Some("stop"))),
        )],
    );
    if let Some(claim) = claimed {
        run_with_platform(&f.worker(), &claim, None, &provider, false).await;
    } else {
        assert!(f.claim().await.is_err(), "revoked invocation claimed");
    }
    assert!(provider.recorded().is_empty());
    let state:(String,Option<String>,i64)=sqlx::query_as("SELECT status::text,failure_code,
        (SELECT count(*) FROM operator_model_call WHERE application_id=$1) FROM run WHERE application_id=$1 AND workflow_id=$2")
        .bind(f.app.0).bind(id.0).fetch_one(&f.pool).await?;
    assert_eq!(
        state,
        ("failed".into(), Some("unsupported_capability".into()), 0)
    );
    crate::tests::workflows::tick(&f, 3).await?;
    let balance: (i64, i64) =
        sqlx::query_as("SELECT held,committed FROM credit_budget WHERE application_id=$1")
            .bind(f.app.0)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(balance, (0, 0));
    Ok(())
}

async fn parked_agent_workflow(deadline: Option<i32>, legacy: bool) -> TestResult<Fixture> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    let f = Fixture::new(None).await?;
    if legacy {
        f.pin_legacy().await?;
    }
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
async fn unbounded_parent_uses_the_called_agent_profile_deadline() -> TestResult {
    let f = parked_agent_workflow(None, true).await?;
    let finite: bool = sqlx::query_scalar(
        "SELECT w.deadline_at - w.created_at BETWEEN interval '59 seconds' AND interval '61 seconds'
                AND r.execution_deadline_at IS NULL
         FROM workflow w JOIN workflow_call c ON (c.application_id,c.child_workflow_id)=(w.application_id,w.id)
         JOIN run r ON (r.application_id,r.id)=(c.application_id,c.parent_run_id)
         WHERE w.application_id=$1",
    ).bind(f.app.0).fetch_one(&f.pool).await?;
    assert!(finite);
    Ok(())
}

#[tokio::test]
async fn chat_workflow_refuses_new_metering_without_default_ceiling() -> TestResult {
    let f = parked_agent_workflow(Some(60_000), true).await?;
    sqlx::query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
        VALUES ($1,'tenant',1,1000,100,1,1,0,false)").bind(f.app.0).execute(&f.pool).await?;
    crate::tests::workflows::tick(&f, 1).await?;
    let result:(String,i64)=sqlx::query_as("SELECT status::text,(SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id=w.id)
        FROM workflow w WHERE application_id=$1").bind(f.app.0).fetch_one(&f.pool).await?;
    assert_eq!(result, ("failed".into(), 0));
    Ok(())
}

#[tokio::test]
async fn workflow_evidence_survives_compaction_recovery_delegation_and_loop_stop() -> TestResult {
    use patina_store::workflows::{SubmitWorkflowOutcome, submit_workflow};
    let f = Fixture::legacy().await?;
    let now = chrono::Utc::now();
    let request = serde_json::from_value(json!({
        "experimentVariantId":"variant-canary",
        "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
            "root":{"kind":"agent","id":"read","agent":{"type":"inline","definition":{"formatVersion":1,
                "profile":{"id":f.profile.0,"revision":1}}},"prompt":["payload-canary"]}}},
        "limits":{"maxInvocations":1,"maxParallel":1,"maxAttempts":1},
        "deadlineAt":(now+chrono::TimeDelta::minutes(2)).to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
    }))?;
    let SubmitWorkflowOutcome::Accepted(flow) =
        submit_workflow(&f.pool, f.scope(), "flow", &request, now).await?
    else {
        return Err("workflow refused".into());
    };
    sqlx::query("UPDATE application SET execution_policy_version='fixture-v2' WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    advance_due_workflows(
        &f.pool,
        Some(f.app),
        now + chrono::TimeDelta::seconds(1),
        1,
        Duration::from_secs(1),
    )
    .await?;
    let mut claim = f.claim().await?;
    claim.settings["delegate"] = json!(true);
    let script = |message: Message, reason: &str, input: i64| {
        let mut usage = usage_with_finish(Some(reason));
        usage.usage.input_tokens = Some(input);
        usage.usage.cache_read_input_tokens = Some(3);
        usage.usage.cache_write_input_tokens = Some(1);
        (vec![message], Some(usage))
    };
    let provider = RecordingProvider::new(
        "openai",
        [
            script(Message::assistant().with_text("private-draft"), "length", 8),
            script(
                turn(&[("d", "delegate", json!({"task":"private-task"}))]),
                "tool_calls",
                55_000,
            ),
            script(Message::assistant().with_text("child-answer"), "stop", 8),
            script(Message::assistant().with_text("summary-canary"), "stop", 8),
        ]
        .into_iter()
        .chain((1..=5).map(|n| {
            script(
                turn(&[(&format!("poll-{n}"), "search_tools", json!({}))]),
                "tool_calls",
                8,
            )
        }))
        .chain([script(
            Message::assistant().with_text("loop-summary-canary"),
            "stop",
            8,
        )]),
    );
    let worker = f.worker();
    let logs = Box::pin(capture_trace_logs(workflow_turn_with_small_context(
        &worker, &claim, &provider,
    )))
    .await;
    verify_private_evidence(&logs, &provider);
    let trace = patina_store::evidence::tree(
        &f.pool,
        patina_store::evidence::Access::Actor(f.scope()),
        flow.id.0,
    )
    .await?
    .unwrap();
    verify_workflow_trace(&json!(trace), flow.id.0);
    Ok(())
}

async fn capture_trace_logs<F: Future>(run: F) -> String {
    use std::sync::{Arc, Mutex};
    use tracing::instrument::WithSubscriber as _;
    struct Writer(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Writer {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let bytes = Arc::new(Mutex::new(Vec::new()));
    let output = bytes.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || Writer(output.clone()))
        .finish();
    async {
        tracing::info!("capture_started");
        run.await;
    }
    .with_subscriber(subscriber)
    .await;
    String::from_utf8(bytes.lock().unwrap().clone()).unwrap()
}

fn verify_workflow_trace(tree: &Value, root: uuid::Uuid) {
    assert_eq!(tree["executionPolicyVersion"], "legacy-v1");
    assert_eq!(tree["experimentVariantId"], "variant-canary");
    let spans = tree["spans"].as_array().unwrap();
    let attrs = |name: &str| {
        spans
            .iter()
            .filter(|s| s["name"] == name)
            .map(|s| &s["attributes"])
            .collect::<Vec<_>>()
    };
    let delegate = spans
        .iter()
        .find(|s| s["attributes"]["gen_ai.tool.name"] == "delegate")
        .unwrap();
    assert!(
        spans
            .iter()
            .any(|s| s["attributes"]["patina.request.purpose"] == "delegate"
                && s["parentId"] == delegate["id"])
    );
    let calls = attrs("chat");
    let tools = attrs("execute_tool");
    assert_eq!(calls.len(), 10);
    verify_evidence_totals(tree, &calls, &tools);
    assert_eq!(tools.len(), 6);
    for item in calls.iter().chain(&tools) {
        assert_eq!(item["patina.root.id"], json!(root));
        assert_eq!(item["patina.execution_policy_version"], "legacy-v1");
        assert!(item["patina.attempt.id"].is_string());
    }
    for call in &calls {
        assert_eq!(call["patina.prefix.sha256"].as_str().unwrap().len(), 64);
        assert!(call["patina.prefix.bytes"].as_u64().unwrap() > 0);
        assert_eq!(call["gen_ai.usage.cache_read.input_tokens"], 3);
        assert_eq!(call["gen_ai.usage.cache_write.input_tokens"], 1);
        assert_eq!(call["gen_ai.usage.output_tokens"], 4);
        assert_eq!(
            call["patina.usage.uncached_input_tokens"],
            call["gen_ai.usage.input_tokens"].as_i64().unwrap() - 4
        );
        assert!(call["gen_ai.response.finish_reasons"].is_array());
        assert_eq!(call["patina.cost.status"], "missing");
    }
    assert!(
        calls
            .iter()
            .any(|c| c["patina.truncated"] == true && c["patina.stop_reason"] == "output_limit")
    );
    for purpose in [
        "workflow_step",
        "truncation_recovery",
        "delegate",
        "compaction",
        "loop_summary",
    ] {
        assert!(
            calls.iter().any(|c| c["patina.request.purpose"] == purpose),
            "{purpose}"
        );
    }
    let step = attrs("workflow_step")[0];
    for kind in [
        "output_recovery",
        "loop_warned",
        "loop_stopped",
        "loop_summary",
    ] {
        assert_eq!(step["patina.interventions"][kind], 1, "{kind}");
    }
    assert_eq!(
        tools
            .iter()
            .filter(|t| t["patina.tool.repeat"] == true)
            .count(),
        4
    );
    for tool in tools {
        for kind in ["arguments", "outcome"] {
            assert_eq!(
                tool[format!("patina.tool.{kind}.sha256")]
                    .as_str()
                    .unwrap()
                    .len(),
                64
            );
            assert!(tool[format!("patina.tool.{kind}.bytes")].as_u64().unwrap() > 0);
        }
        assert_ne!(tool["patina.tool.status"], "unknown");
    }
    for hidden in [
        "payload-canary",
        "private-draft",
        "private-task",
        "child-answer",
        "summary-canary",
    ] {
        assert!(!tree.to_string().contains(hidden));
    }
}

fn verify_private_evidence(logs: &str, provider: &RecordingProvider) {
    assert!(logs.contains("capture_started"));
    for secret in [
        "payload-canary",
        "private-draft",
        "private-task",
        "child-answer",
        "summary-canary",
    ] {
        assert!(!logs.contains(secret));
    }
    let requests = provider.recorded();
    for request in &requests {
        for hidden in [
            "legacy-v1",
            "variant-canary",
            "fixture-v2",
            "executionPolicyVersion",
            "experimentVariantId",
        ] {
            assert!(
                !request
                    .wire
                    .windows(hidden.len())
                    .any(|bytes| bytes == hidden.as_bytes())
            );
        }
    }
    assert_eq!(requests.len(), 10);
}

fn verify_evidence_totals(tree: &Value, calls: &[&Value], tools: &[&Value]) {
    let totals = &tree["totals"][0];
    assert_eq!(totals["modelCalls"], 10);
    assert_eq!(totals["generations"], 9);
    assert_eq!(totals["inputTokens"], 55_072);
    assert_eq!(totals["outputTokens"], 40);
    assert_eq!(totals["cacheReadTokens"], 30);
    assert_eq!(totals["cacheWriteTokens"], 10);
    assert!(
        calls
            .iter()
            .any(|c| c["patina.prefix.change"] == "compaction")
    );
    assert!(tools.iter().all(|t| t["patina.model_call.id"].is_string()));
    assert!(
        tree["spans"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["attributes"]["patina.interventions"]["context_summarized"] == 1)
    );
}

async fn coordinated_quote(
    depth: i32,
    allowed: bool,
) -> TestResult<(Fixture, patina_contracts::SessionId)> {
    use patina_store::admin::applications::{UpdateApplication, update_application};
    let (f, session, _) = quote_session().await?;
    f.registration(true).await?;
    let defaults = json!({"executionPolicyVersion":"root-ledger-v2","rootDefaults":{
        "serviceLimit":1_000_000,"serviceInputTokenRate":1,"serviceOutputTokenRate":1,
        "limits":{"executionMs":60000,"wallMs":120_000,"maxParallel":1,"maxDepth":depth,
                  "maxModelAttempts":20,"maxModelTurns":20}
    }});
    assert!(matches!(
        update_application(&f.pool, f.app, serde_json::from_value(defaults)?).await?,
        UpdateApplication::Updated(_)
    ));
    sqlx::query("UPDATE profile_revision p SET settings=settings || jsonb_build_object('callModels',jsonb_build_array('scripted'::text),
        'callTargets',CASE WHEN $3 THEN jsonb_build_array(x.manifest#>>'{targets,0,digest}') ELSE '[]'::jsonb END)
        FROM session s JOIN execution_snapshot x ON (x.application_id,x.id)=(s.application_id,s.snapshot_id)
        WHERE (s.application_id,s.id)=($1,$2) AND p.profile_id=s.profile_id AND p.revision=1")
        .bind(f.app.0).bind(session.0).bind(allowed).execute(&f.pool).await?;
    Ok((f, session))
}

#[tokio::test]
async fn workflow_delivers_one_sealed_result_across_driver_restarts() -> TestResult {
    let (f, session) = coordinated_quote(2, true).await?;
    let worker = f.worker();
    f.submit(session, 60000).await?;
    let search = RecordingProvider::new(
        "openai",
        [
            (
                vec![turn(&[("search", "search_tools", json!({}))])],
                Some(usage_with_finish(None)),
            ),
            (
                vec![Message::assistant().with_text("Found")],
                Some(usage_with_finish(None)),
            ),
        ],
    );
    workflow_turn_with_small_context(&worker, &f.claim().await?, &search).await;
    let prior = search.recorded();
    assert_eq!(prior.len(), 2);
    let page: Value = serde_json::from_str(
        &prior[1]
            .messages
            .iter()
            .rev()
            .flat_map(|message| &message.content)
            .find_map(MessageContentBlock::as_tool_response_text)
            .ok_or("missing discovery response")?,
    )?;
    assert_eq!(page["tools"][0]["version"], 1);
    f.submit_input(session, 60000, "call", "use it").await?;
    let call = RecordingProvider::new(
        "openai",
        [(
            vec![turn(&[(
                "quote",
                "call_tool",
                json!({"ref":page["tools"][0]["ref"],"arguments_json":"{}"}),
            )])],
            Some(usage_with_finish(None)),
        )],
    );
    let parent = f.claim().await?;
    let id = parent.fence.run_id;
    workflow_turn_with_small_context(&worker, &parent, &call).await;
    assert_eq!(f.snapshot(id).await?.status, "waiting_mcp_task");
    let parked:bool=sqlx::query_scalar("SELECT n.wait_kind='children' AND n.slot_state IS NULL AND n.wait_generation=c.wait_generation AND c.execution_node_id=c.child_workflow_id
        FROM workflow_call c JOIN execution_node n ON (n.application_id,n.root_id,n.id)=(c.application_id,c.execution_root_id,c.parent_run_id)
        WHERE (c.application_id,c.parent_run_id)=($1,$2)").bind(f.app.0).bind(id.0).fetch_one(&f.pool).await?;
    assert!(parked);
    let tick =
        || advance_due_workflows(&f.pool, Some(f.app), chrono::Utc::now(), 10, Duration::ZERO);
    tokio::try_join!(tick(), tick())?;
    tick().await?;
    let resumed = f.claim().await?;
    assert_eq!(resumed.fence.run_id, id);
    let answer = RecordingProvider::new(
        "openai",
        [(
            vec![Message::assistant().with_text("Done")],
            Some(usage_with_finish(None)),
        )],
    );
    workflow_turn_with_small_context(&worker, &resumed, &answer).await;
    let transcript = answer.recorded();
    assert_eq!(transcript.len(), 1);
    let result: Value = serde_json::from_str(
        &transcript[0]
            .messages
            .iter()
            .rev()
            .flat_map(|message| &message.content)
            .find_map(MessageContentBlock::as_tool_response_text)
            .ok_or("missing workflow result")?,
    )?;
    assert_eq!(result, json!({"status":"succeeded","result":42}));
    assert_eq!(
        f.events(id)
            .await?
            .iter()
            .filter(|(_, kind, _)| kind == "workflow.call.completed")
            .count(),
        1
    );
    assert_eq!(f.snapshot(id).await?.status, "succeeded");
    Ok(())
}

#[tokio::test]
async fn workflow_depth_and_authority_refusals_leave_no_child_and_cancellation_stops_it()
-> TestResult {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    for (depth, allowed) in [(0, true), (2, false), (2, true)] {
        let (f, session) = coordinated_quote(depth, allowed).await?;
        f.submit(session, 60000).await?;
        let parent = f.claim().await?;
        let (snapshot, targets) = patina_store::workflows::workflow_targets(&f.pool, parent.fence)
            .await?
            .ok_or("missing snapshot")?;
        let outcome = park_call(
            &f.pool,
            parent.fence,
            uuid::Uuid::now_v7(),
            "checkpoint",
            Destination::Workflow {
                snapshot,
                index: 0,
                digest: targets[0]["digest"]
                    .as_str()
                    .ok_or("missing workflow digest")?,
                input: &json!({}),
            },
        )
        .await?;
        if depth == 0 || !allowed {
            assert!(matches!(outcome, Parked::WorkflowRefused(_)));
            let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM workflow WHERE application_id=$1),
                (SELECT count(*) FROM run_agent_checkpoint WHERE application_id=$1),consumed FROM execution_counter
                WHERE (application_id,node_id,dimension)=($1,$2,'workflow_calls')").bind(f.app.0).bind(parent.fence.run_id.0).fetch_one(&f.pool).await?;
            assert_eq!(counts, (0, 0, 0));
        } else {
            assert_eq!(outcome, Parked::Parked);
            patina_store::runs::request_run_cancel(&f.pool, f.scope(), parent.fence.run_id).await?;
            advance_due_workflows(&f.pool, Some(f.app), chrono::Utc::now(), 10, Duration::ZERO)
                .await?;
            let stopped:bool=sqlx::query_scalar("SELECT w.status='cancelled' AND c.state='abandoned' FROM workflow w JOIN workflow_call c
                ON (w.application_id,w.id)=(c.application_id,c.child_workflow_id) WHERE w.application_id=$1").bind(f.app.0).fetch_one(&f.pool).await?;
            assert!(stopped);
        }
    }
    Ok(())
}

#[tokio::test]
async fn workflow_refuses_an_ancestor_revision_before_park() -> TestResult {
    use patina_store::ledger::{Outcome, Spawn, SpawnLimits, SpawnParent, Work, spawn_batch};
    let (f, _) = coordinated_quote(2, true).await?;
    let (entry, agent) = publish_review_cycle(&f).await?;
    for cyclic in [true, false] {
        let selector = serde_json::from_value(if cyclic {
            json!({"type":"catalog","id":entry,"version":2})
        } else {
            json!({"type":"inline","definition":agent["definition"]})
        })?;
        let CreateSessionOutcome::Created(session) =
            create_agent_session(&f.pool, f.scope(), &selector, None).await?
        else {
            return Err("session refused".into());
        };
        sqlx::query("UPDATE profile_revision p SET settings=settings || jsonb_build_object('callTargets',
              jsonb_build_array(x.manifest#>>'{targets,0,digest}',x.manifest#>>'{targets,0,targets,step,agent,digest}'))
            FROM session s JOIN execution_snapshot x ON (x.application_id,x.id)=(s.application_id,s.snapshot_id)
            WHERE (s.application_id,s.id)=($1,$2) AND p.profile_id=s.profile_id AND p.revision=1")
            .bind(f.app.0).bind(session.id.0).execute(&f.pool).await?;
        f.submit(session.id, 60000).await?;
        let parent = f.claim().await?;
        let (snapshot, targets) = patina_store::workflows::workflow_targets(&f.pool, parent.fence)
            .await?
            .ok_or("missing snapshot")?;
        let digest = targets[0]["digest"].as_str().ok_or("missing digest")?;
        if cyclic {
            let request = Spawn {
                key: "review",
                work: Work::WorkflowCall {
                    snapshot,
                    index: 0,
                    digest,
                },
                input: &json!({}),
                restrictions: &patina_runtime::authority::Restrictions::default(),
                limits: SpawnLimits::default(),
            };
            let mut tx = f.pool.begin().await?;
            let outcome = spawn_batch(
                &mut tx,
                f.scope(),
                parent.fence.run_id.0,
                SpawnParent::Run(parent.fence),
                &[request],
            )
            .await?;
            tx.commit().await?;
            assert_eq!(outcome, Outcome::CallCycle);
            let children: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM execution_node WHERE application_id=$1 AND parent_id=$2",
            )
            .bind(f.app.0)
            .bind(parent.fence.run_id.0)
            .fetch_one(&f.pool)
            .await?;
            assert_eq!(children, 0);
            patina_store::execution::finish_run(
                &f.pool,
                parent.fence,
                patina_store::execution::Finished::Cancelled,
            )
            .await?;
        } else {
            use patina_store::mcp_tasks::{Destination, Parked, park_call};
            assert_eq!(
                park_call(
                    &f.pool,
                    parent.fence,
                    uuid::Uuid::now_v7(),
                    "checkpoint",
                    Destination::Workflow {
                        snapshot,
                        index: 0,
                        digest,
                        input: &json!({})
                    }
                )
                .await?,
                Parked::Parked
            );
            verify_revocation_after_first_step(&f).await?;
        }
    }
    Ok(())
}

async fn publish_review_cycle(f: &Fixture) -> TestResult<(uuid::Uuid, Value)> {
    let profile = json!({"id":f.profile,"revision":1});
    let mut agent = json!({"kind":"agent","definition":{"formatVersion":1,"profile":profile}});
    let first = publish(
        &f.pool,
        f.app,
        "first",
        Publisher::Operator,
        Publication::Create(serde_json::from_value(
            json!({"name":"writer","displayName":"Writer","body":agent}),
        )?),
    )
    .await?;
    let step = |id| json!({"kind":"agent","id":id,"agent":{"type":"catalog","id":first.entry_id,"version":1},"prompt":["Read"]});
    let definition = json!({"formatVersion":1,"inputSchema":{},"outputSchema":{},
        "root":{"kind":"sequence","id":"review","steps":[step("step"),step("next")] }});
    let flow = publish(&f.pool,f.app,"review",Publisher::Operator,Publication::Create(
        serde_json::from_value(json!({"name":"review","displayName":"Review","body":{"kind":"workflow","definition":definition}}))?
    )).await?;
    agent["definition"]["tools"] =
        json!({"workflows":[{"type":"catalog","id":flow.entry_id,"version":1}]});
    publish(
        &f.pool,
        f.app,
        "second",
        Publisher::Operator,
        Publication::Version(
            first.entry_id,
            serde_json::from_value(json!({"body":agent}))?,
        ),
    )
    .await?;
    Ok((first.entry_id, agent))
}

async fn verify_revocation_after_first_step(f: &Fixture) -> TestResult {
    advance_due_workflows(&f.pool, Some(f.app), chrono::Utc::now(), 10, Duration::ZERO).await?;
    let child = f.claim().await?;
    assert!(child.workflow_id.is_some());
    assert_eq!(child.input["text"], "Read");
    patina_store::execution::finish_run(
        &f.pool,
        child.fence,
        patina_store::execution::Finished::Succeeded(patina_contracts::v1::RunResult::Text {
            text: "done".into(),
            citations: vec![],
        }),
    )
    .await?;
    sqlx::query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
        .bind(f.app.0)
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    advance_due_workflows(&f.pool, Some(f.app), chrono::Utc::now(), 10, Duration::ZERO).await?;
    let stopped:bool=sqlx::query_scalar("SELECT w.status='cancelled' AND 1=(
                SELECT count(*) FROM run WHERE application_id=w.application_id AND workflow_id=w.id) FROM workflow w WHERE w.application_id=$1")
                .bind(f.app.0).fetch_one(&f.pool).await?;
    assert!(stopped);
    Ok(())
}

#[tokio::test]
async fn readiness_checks_the_workflow_digest_against_the_caller() -> TestResult {
    for (allowed, missing) in [(true, false), (false, false), (true, true)] {
        let (f, session) = coordinated_quote(2, allowed).await?;
        if missing {
            sqlx::query("UPDATE session SET agent_body=NULL WHERE (application_id,id)=($1,$2)")
                .bind(f.app.0)
                .bind(session.0)
                .execute(&f.pool)
                .await?;
        }
        let entry = patina_store::admin::readiness::check(&f.pool)
            .await?
            .applications
            .into_iter()
            .find(|row| row.application_id == f.app)
            .ok_or("missing readiness result")?;
        assert_eq!(
            entry
                .blockers
                .iter()
                .any(|s| s.contains(&session.0.to_string())),
            !allowed || missing,
            "{:?}",
            entry.blockers
        );
    }
    Ok(())
}

#[tokio::test]
async fn workflow_call_pin_survives_catalog_republication() -> TestResult {
    let (f, session, original) = quote_session().await?;
    let newer = publish(
        &f.pool,
        f.app,
        "new",
        Publisher::Application,
        Publication::Version(
            original.entry_id,
            serde_json::from_value(json!({"body":quote(99)}))?,
        ),
    )
    .await?;
    assert_ne!(newer.digest, original.digest);
    patina_store::catalog::archive(&f.pool, f.app, original.entry_id, Publisher::Application)
        .await?;
    f.submit(session, 60000).await?;
    let run = f.claim().await?;
    let (_, targets) = patina_store::workflows::workflow_targets(&f.pool, run.fence)
        .await?
        .ok_or("pinned workflow missing")?;
    assert_eq!(
        targets[0]["identity"],
        json!({"type":"catalog","id":original.entry_id,
        "version":1,"digest":original.digest})
    );
    assert_eq!(targets[0]["body"], quote(42)["definition"]);
    let mut stale = run.fence;
    stale.fence -= 1;
    assert!(
        patina_store::workflows::workflow_targets(&f.pool, stale)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn root_agent_workflow_tool_bytes_are_unchanged() -> TestResult {
    use sha2::{Digest, Sha256};
    let (f, session, version) = quote_session().await?;
    let (snapshot, manifest): (uuid::Uuid,Value) = sqlx::query_as(
        "SELECT x.id,x.manifest FROM session s JOIN execution_snapshot x ON
         (x.application_id,x.id)=(s.application_id,s.snapshot_id) WHERE (s.application_id,s.id)=($1,$2)")
        .bind(f.app.0).bind(session.0).fetch_one(&f.pool).await?;
    let mut agent = quote_agent(&f, version.entry_id)["definition"].take();
    agent["model"] = json!("scripted");
    let digest = patina_runtime::workflow::canonical_digest("patina/agent/v1", &agent)?;
    let expected_manifest = json!({"formatVersion":1,"root":{"type":"inline","digest":digest},
        "profiles":[[f.profile,1]],"definitions":[["workflow",version.digest],["agent",digest]],
        "targets":[{"body":quote(42)["definition"],"name":"quote","targets":{},"digest":version.digest,
            "identity":{"type":"catalog","id":version.entry_id,"version":1,"digest":version.digest}}]});
    assert_eq!(
        serde_json::to_vec(&manifest)?,
        serde_json::to_vec(&expected_manifest)?
    );
    f.submit(session, 60000).await?;
    let provider = RecordingProvider::new(
        "openai",
        [
            (vec![turn(&[("search", "search_tools", json!({}))])], None),
            (vec![Message::assistant().with_text("Found")], None),
        ],
    );
    workflow_turn_with_small_context(&f.worker(), &f.claim().await?, &provider).await;
    let requests = provider.recorded();
    assert_eq!(requests.len(), 2);
    let golden: Value = serde_json::from_str(include_str!("golden/root-ledger-v2/fresh.json"))?;
    let discovery = |tools: &Value| {
        tools
            .as_array()
            .unwrap()
            .iter()
            .filter(|t| matches!(t["name"].as_str(), Some("search_tools" | "call_tool")))
            .map(|t| serde_json::to_vec(t).unwrap())
            .collect::<Vec<_>>()
    };
    let tools = serde_json::Deserializer::from_slice(&requests[0].wire)
        .into_iter::<Value>()
        .next()
        .unwrap()?;
    assert_eq!(discovery(&tools), discovery(&golden[0]["tools"]));
    assert!(requests[1].wire.starts_with(&requests[0].wire));

    // Reconstruct the original reference with the fixture's dynamic ids.
    let schema = Sha256::digest(br#"{"description":"Run workflow quote","inputSchema":{"type":"object"},"outputSchema":{"type":"integer"},"readOnly":false}"#);
    let source = patina_tools::mcp::discovery::Source::Workflow {
        caller_session: None,
        snapshot,
        index: 0,
        digest: version.digest.clone(),
        identity: json!({"type":"catalog","id":version.entry_id,"version":1,"digest":version.digest}),
        output: json!({"type":"integer"}),
    };
    assert!(
        serde_json::to_value(&source)?["Workflow"]
            .get("caller_session")
            .is_none()
    );
    let hash = Sha256::digest(serde_json::to_vec(&(
        f.app,
        source,
        "workflows",
        "quote",
        true,
        schema.as_slice(),
    ))?);
    let mut reference = String::new();
    for byte in hash {
        use std::fmt::Write as _;
        write!(&mut reference, "{byte:02x}")?;
    }
    let expected = format!(
        r#"{{"next_cursor":null,"tools":[{{"description":"Run workflow quote","effect":"write","inputSchema":{{"type":"object"}},"kind":"workflow","name":"quote","outputSchema":{{"type":"integer"}},"ref":"{reference}","server":"workflows","version":1}}]}}"#
    );
    let page = requests[1].last_content().unwrap().content[0]
        .as_tool_response_text()
        .unwrap();
    assert_eq!(page.as_bytes(), expected.as_bytes());
    Ok(())
}
