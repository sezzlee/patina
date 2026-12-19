use patina_store::execution::{recover_expired_runs, release_for_recovery};

use super::*;

fn call(name: &'static str, input: Value) -> CallToolRequestParams {
    let mut request = CallToolRequestParams::new(name);
    let Value::Object(arguments) = input else {
        panic!("expected object")
    };
    request.arguments = Some(arguments);
    request
}

fn delegate(task: &str) -> CallToolRequestParams {
    call("delegate", json!({"task":task}))
}

fn calls(message: Message) -> (Vec<Message>, Option<ProviderUsage>) {
    (vec![message], Some(usage_with_finish(Some("tool_calls"))))
}

fn text(answer: &str) -> (Vec<Message>, Option<ProviderUsage>) {
    (
        vec![Message::assistant().with_text(answer)],
        Some(usage_with_finish(Some("stop"))),
    )
}

async fn funded() -> TestResult<(Fixture, ClaimedRun)> {
    let (fixture, mut claim, _) = workflow_fixture(100_000).await?;
    claim.settings["delegate"] = json!(true);
    Ok((fixture, claim))
}

async fn ordinary() -> TestResult<(Fixture, ClaimedRun)> {
    let fixture = Fixture::new(None).await?;
    fixture.pin_legacy().await?;
    sqlx::query("UPDATE application SET max_web_search='off' WHERE id=$1")
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
                 VALUES ($1,'tenant',1,100000,20000,1,1,0,false)")
        .bind(fixture.app.0).execute(&fixture.pool).await?;
    fixture.enqueue(60_000).await?;
    let mut claim = fixture.claim().await?;
    claim.settings["delegate"] = json!(true);
    Ok((fixture, claim))
}

#[tokio::test]
async fn delegate_returns_unused_tenant_credit_to_the_parent() -> TestResult {
    let (fixture, claim) = ordinary().await?;
    let provider = RecordingProvider::new(
        "openai",
        [
            calls(Message::assistant().with_tool_request("ask", Ok(delegate("solve")))),
            text("solution"),
            text("done"),
        ],
    );
    run_with_platform(&fixture.worker(), &claim, None, &provider, false).await;
    let requests = provider.recorded();
    assert_eq!(requests.len(), 3);
    assert!(format!("{:?}", requests[1].messages).contains("20000 credits"));
    let balance: (i64, i64) = sqlx::query_as(
        "SELECT held, committed FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant'",
    )
    .bind(fixture.app.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(balance, (0, 36));
    Ok(())
}

fn delegation_provider(write_reference: &str) -> RecordingProvider {
    RecordingProvider::new(
        "openai",
        [
            calls(
                Message::assistant()
                    .with_text("parent-only")
                    .with_tool_request(
                        "prior",
                        Ok(call(
                            "report_problem",
                            json!({"category":"other","message":"example"}),
                        )),
                    ),
            ),
            calls(Message::assistant().with_tool_request(
                "ask",
                Ok(call(
                    "delegate",
                    json!({"task":"private-task","references":["prior"]}),
                )),
            )),
            calls(
                Message::assistant()
                    .with_text("private-draft")
                    .with_tool_request("search", Ok(call("search_tools", json!({}))))
                    .with_tool_request(
                        "forged",
                        Ok(call(
                            "call_tool",
                            json!({"ref":write_reference,"arguments_json":"{}"}),
                        )),
                    )
                    .with_tool_request("forbidden", Ok(call("mcp_fixture_write", json!({}))))
                    .with_tool_request(
                        "child-ask",
                        Ok(call(
                            "ask_user",
                            json!({"questions":[{"kind":"text","question":"Where?"}]}),
                        )),
                    ),
            ),
            text("child-answer"),
            text("done"),
        ],
    )
}

#[tokio::test]
async fn delegate_keeps_child_private_and_bills_parent_for_read_only_turns() -> TestResult {
    let (fixture, mut claim) = funded().await?;
    claim.settings["askUser"] = json!(true);
    let gateway = GatewayTools::mixed_effects(&fixture.pool, claim.fence);
    let registry = gateway.catalog().map_err(|_| "gateway registry")?;
    let write = registry.get("mcp_fixture_write").unwrap().remote().unwrap();
    let provider = delegation_provider(&write.reference);
    run_with_platform(&fixture.worker(), &claim, Some(&gateway), &provider, false).await;
    let requests = provider.recorded();
    assert_eq!(requests.len(), 5);
    assert!(requests[0].tools.iter().any(|name| name == "delegate"));
    assert!(requests[0].tools.iter().any(|name| name == "ask_user"));
    assert!(
        !requests[0]
            .tools
            .iter()
            .any(|name| name.starts_with("mcp_"))
    );
    assert!(requests[3].wire.starts_with(&requests[2].wire));
    for (request, remaining) in requests[2..4].iter().zip([49_988, 49_976]) {
        let mut tools = request.tools.clone();
        tools.sort();
        assert_eq!(tools, ["call_tool", "report_problem", "search_tools"]);
        let prompt = format!("{:?}", request.messages);
        assert!(prompt.contains("Problem reported."));
        assert!(prompt.contains("private-task"));
        assert!(!prompt.contains("parent-only"));
        let latest = request.messages.last().unwrap().content[0]
            .as_text()
            .unwrap();
        assert!(latest.contains("time remaining:"));
        assert!(latest.contains(&format!("reserved budget remaining: {remaining} credits")));
    }
    let results: Vec<_> = requests[3]
        .messages
        .iter()
        .flat_map(|message| &message.content)
        .filter_map(MessageContentBlock::as_tool_response_text)
        .collect();
    assert_eq!(results.len(), 4);
    assert!(!results[0].contains(&write.reference));
    assert!(results[1].contains("Tool unavailable"));
    assert!(results[2].contains("no tools available"));
    assert!(results[3].contains("no tools available"));
    let parent = format!("{:?}", requests[4].messages);
    assert!(parent.contains("child-answer"));
    assert!(!parent.contains("private-draft"));
    assert!(parent.contains("root budget remaining: 99952 credits"));
    let history: String = sqlx::query_scalar("SELECT jsonb_agg(to_jsonb(item))::text FROM session_history_item item WHERE application_id=$1 AND session_id=$2")
        .bind(fixture.app.0).bind(claim.session_id.0).fetch_one(&fixture.pool).await?;
    assert!(history.contains("child-answer"));
    for hidden in ["private-draft", "forbidden", "reserved budget remaining"] {
        assert!(!history.contains(hidden));
    }
    let events = fixture.events(claim.fence.run_id).await?;
    assert!(!events.iter().any(|event| event.1 == "input.requested"));
    let children: Vec<_> = events
        .iter()
        .filter(|event| event.1.starts_with("subagent."))
        .collect();
    assert_eq!(children.len(), 2);
    assert_eq!(children[0].2["reservedCredits"], 49_988);
    assert_eq!(children[1].2["costCredits"], 24);
    assert_eq!(children[1].2["status"], "succeeded");
    for hidden in ["private-task", "private-draft", "child-answer"] {
        assert!(!json!(events).to_string().contains(hidden));
    }
    let row = fixture.snapshot(claim.fence.run_id).await?;
    assert_eq!((row.input_tokens, row.output_tokens), (Some(40), Some(20)));
    Ok(())
}

#[tokio::test]
async fn delegate_rejects_missing_references_and_invalid_output() -> TestResult {
    let (fixture, claim) = funded().await?;
    let provider = RecordingProvider::new(
        "openai",
        [
            calls(
                Message::assistant()
                    .with_tool_request(
                        "unknown",
                        Ok(call(
                            "delegate",
                            json!({"task":"read","references":["unknown"]}),
                        )),
                    )
                    .with_tool_request(
                        "schema",
                        Ok(call(
                            "delegate",
                            json!({"task":"number","outputSchema":{"type":"integer"}}),
                        )),
                    ),
            ),
            text("\"wrong-kind\""),
            text("done"),
        ],
    );
    run_with_platform(&fixture.worker(), &claim, None, &provider, false).await;
    let requests = provider.recorded();
    assert_eq!(requests.len(), 3);
    let parent = format!("{:?}", requests[2].messages);
    assert!(parent.contains("invalid_reference") && parent.contains("invalid_output"));
    assert!(!parent.contains("wrong-kind"));
    Ok(())
}

#[tokio::test]
async fn delegate_defaults_off_and_unmetered_child_records_usage() -> TestResult {
    for enabled in [false, true] {
        let fixture = Fixture::new(None).await?;
        if enabled {
            sqlx::query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1")
                .bind(&fixture.profile.0)
                .bind(json!({"delegate":true,"callModels":["scripted"]}))
                .execute(&fixture.pool)
                .await?;
        }
        fixture.enqueue(60_000).await?;
        let mut claim = fixture.claim().await?;
        if enabled {
            claim.settings["delegate"] = json!(true);
        }
        let provider = RecordingProvider::new(
            "openai",
            [
                calls(Message::assistant().with_tool_request("ask", Ok(delegate("solve")))),
                text("child-answer"),
                text("done"),
            ],
        );
        run_with_platform(&fixture.worker(), &claim, None, &provider, false).await;
        let requests = provider.recorded();
        assert_eq!(requests.len(), if enabled { 3 } else { 2 });
        assert_eq!(
            requests[0].tools.iter().any(|name| name == "delegate"),
            enabled
        );
        if enabled {
            assert!(!format!("{:?}", requests[1].messages).contains("reserved budget"));
            assert!(format!("{:?}", requests[2].messages).contains("child-answer"));
            let snapshot = fixture.snapshot(claim.fence.run_id).await?;
            assert_eq!(snapshot.input_tokens, Some(24));
            assert_eq!(snapshot.output_tokens, Some(12));
        } else {
            assert!(format!("{:?}", requests[1].messages).contains("no tools available"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn delegate_turn_backstop_is_not_a_credit_shortage() -> TestResult {
    let fixture = Fixture::new(None).await?;
    sqlx::query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1")
        .bind(&fixture.profile.0)
        .bind(json!({"delegate":true,"callModels":["scripted"]}))
        .execute(&fixture.pool)
        .await?;
    fixture.enqueue(60_000).await?;
    let claim = fixture.claim().await?;
    let mut turns = vec![calls(
        Message::assistant().with_tool_request("ask", Ok(delegate("solve"))),
    )];
    for index in 0..16 {
        turns.push(calls(Message::assistant().with_tool_request(
            format!("read-{index}"),
            Ok(call("missing", json!({}))),
        )));
    }
    turns.push(text("done"));
    let provider = RecordingProvider::new("openai", turns);
    run_with_platform(&fixture.worker(), &claim, None, &provider, false).await;
    let events = fixture.events(claim.fence.run_id).await?;
    let finished = events
        .iter()
        .find(|event| event.1 == "subagent.finished")
        .ok_or("missing outcome")?;
    assert_eq!(finished.2["status"], "turn_limit");
    Ok(())
}

#[tokio::test]
async fn delegate_cancellation_and_deadline_stop_a_pending_child() -> TestResult {
    for cancel in [true, false] {
        let (fixture, mut claim) = ordinary().await?;
        if !cancel {
            claim.deadline_ms = Some(600);
        }
        let mut provider = RecordingProvider::new(
            "openai",
            [calls(
                Message::assistant().with_tool_request("ask", Ok(delegate("wait"))),
            )],
        );
        provider.pending = Some(tokio::sync::Notify::new());
        let worker = fixture.worker();
        let execution = Box::pin(run_with_platform(&worker, &claim, None, &provider, false));
        let stop = async {
            provider.pending.as_ref().unwrap().notified().await;
            if cancel {
                assert!(
                    patina_store::runs::request_run_cancel(
                        &fixture.pool,
                        fixture.scope(),
                        claim.fence.run_id,
                    )
                    .await?
                    .is_some()
                );
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        // A lease renewal can hold the run lock when the child signals readiness.
        // Keep polling it while cancellation waits for that same row.
        let ((), stopped) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(execution, stop)
        })
        .await?;
        stopped?;
        let row = fixture.snapshot(claim.fence.run_id).await?;
        if cancel {
            assert_eq!(row.status, "cancelled");
        } else {
            assert_eq!(row.failure_code.as_deref(), Some("deadline_exceeded"));
        }
        assert_eq!(provider.recorded().len(), 2);
    }
    Ok(())
}

#[tokio::test]
async fn delegate_checks_lease_after_reservation_before_calling_the_model() -> TestResult {
    use patina_store::costs::delegation::{Reservation, reserve};
    let (fixture, claim) = funded().await?;
    let fence = claim.fence;
    let estimate = CallCreditEstimate {
        input_tokens: 10,
        output_tokens: 5,
        search_microusd: 0,
    };
    let ModelCall::Started(call) =
        patina_store::costs::authorize_model_call(&fixture.pool, fence, "gpt-4.1", estimate)
            .await?
    else {
        return Err("parent denied".into());
    };
    finish_model_call(
        &fixture.pool,
        call,
        &ModelCallUsage {
            input_tokens: Some(8),
            output_tokens: Some(4),
            ..Default::default()
        },
    )
    .await?;
    let id = uuid::Uuid::now_v7();
    assert!(matches!(
        reserve(&fixture.pool, fence, id).await?,
        Reservation::Reserved(_)
    ));
    let provider = RecordingProvider::new("openai", []);
    let task = patina_tools::delegate::parse(&json!({"task":"read"})).unwrap();
    let worker = fixture.worker();
    let provider = &provider;
    Box::pin(
        worker.supervise(&claim, &CancellationToken::new(), |agent| async move {
            let mut parent = crate::agent::delegation::Parent {
                source: &ModelSource::ApiKey(provider),
                gateway: None,
                usage: &mut UsageTotals::default(),
            };
            assert_eq!(
                release_for_recovery(agent.pool, fence).await?,
                LeaseState::Active
            );
            let result = agent
                .child_loop(
                    &mut parent,
                    (id, "ask"),
                    &task,
                    task.task.clone(),
                    1024,
                    true,
                )
                .await;
            assert!(matches!(result, Err(RunError::FenceLost)));
            Err(RunError::FenceLost)
        }),
    )
    .await;
    assert!(provider.recorded().is_empty());
    Ok(())
}

#[tokio::test]
async fn workflow_report_recovery_does_not_repeat_the_logical_call() -> TestResult {
    let (fixture, claim, workflow) = workflow_fixture(100_000).await?;
    let mut provider = RecordingProvider::new(
        "openai",
        [calls(Message::assistant().with_tool_request(
            "problem",
            Ok(call(
                "report_problem",
                json!({"category":"missing_input","message":"No title"}),
            )),
        ))],
    );
    provider.pending = Some(tokio::sync::Notify::new());
    let worker = fixture.worker();
    let mut execution = Box::pin(run_with_platform(&worker, &claim, None, &provider, false));
    tokio::select! {
        () = &mut execution => return Err("next turn did not start".into()),
        () = provider.pending.as_ref().unwrap().notified() => {}
    }
    drop(execution);
    let run = claim.fence.run_id;
    sqlx::query("WITH boundary AS (SELECT max(sequence) AS seq FROM run_step WHERE application_id=$1 AND run_id=$2 AND kind='model_response'),
        lost AS (DELETE FROM run_step USING boundary WHERE application_id=$1 AND run_id=$2 AND sequence>boundary.seq)
        UPDATE run SET step_sequence=boundary.seq FROM boundary WHERE application_id=$1 AND id=$2")
        .bind(fixture.app.0).bind(run.0).execute(&fixture.pool).await?;
    release_for_recovery(&fixture.pool, claim.fence).await?;
    recover_expired_runs(&fixture.pool, Some(fixture.app)).await?;
    let retry = fixture.claim().await?;
    assert!(retry.resumed);
    let next = RecordingProvider::new("openai", [text("done")]);
    run_with_platform(&worker, &retry, None, &next, false).await;
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    assert_eq!(
        fixture
            .events(run)
            .await?
            .iter()
            .filter(|(_, kind, _)| kind == "problem.reported")
            .count(),
        1
    );
    check_problem_counts(&fixture, &claim, workflow, 1).await?;
    Ok(())
}

#[tokio::test]
async fn delegate_recovery_replays_only_the_interrupted_child() -> TestResult {
    let (fixture, claim) = funded().await?;
    let mut provider = RecordingProvider::new(
        "openai",
        [
            calls(
                Message::assistant()
                    .with_tool_request("first", Ok(delegate("completed")))
                    .with_tool_request("second", Ok(delegate("interrupted"))),
            ),
            text("first-answer"),
            calls(
                Message::assistant()
                    .with_text("lost-draft")
                    .with_tool_request("read", Ok(delegate("not allowed"))),
            ),
        ],
    );
    provider.pending = Some(tokio::sync::Notify::new());
    let worker = fixture.worker();
    let mut execution = Box::pin(run_with_platform(&worker, &claim, None, &provider, false));
    tokio::select! {
        () = &mut execution => return Err("second child did not start".into()),
        () = provider.pending.as_ref().unwrap().notified() => {}
    }
    drop(execution);
    assert_eq!(
        release_for_recovery(&fixture.pool, claim.fence).await?,
        LeaseState::Active
    );
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let mut retry = fixture.claim().await?;
    assert!(retry.resumed);
    retry.settings["delegate"] = json!(true);
    let next = RecordingProvider::new("openai", [text("second-answer"), text("done")]);
    run_with_platform(&worker, &retry, None, &next, false).await;
    let requests = next.recorded();
    assert_eq!(requests.len(), 2);
    assert!(format!("{:?}", requests[0].messages).contains("interrupted"));
    assert!(!format!("{:?}", requests[0].messages).contains("lost-draft"));
    let parent = format!("{:?}", requests[1].messages);
    assert!(parent.contains("first-answer") && parent.contains("second-answer"));
    let row = fixture.snapshot(claim.fence.run_id).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(row.input_tokens, Some(40));
    Ok(())
}
