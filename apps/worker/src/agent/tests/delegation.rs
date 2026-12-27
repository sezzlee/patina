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
    let (fixture, _) = queued_workflow(true).await?;
    let claim = fixture.claim().await?;
    Ok((fixture, claim))
}

async fn ordinary(deadline_ms: i32) -> TestResult<(Fixture, ClaimedRun)> {
    let fixture = Fixture::new(None).await?;
    sqlx::query("UPDATE application SET max_web_search='off' WHERE id=$1")
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    sqlx::query("UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1")
        .bind(&fixture.profile.0)
        .bind(json!({"delegate":true,"callModels":["scripted"]}))
        .execute(&fixture.pool)
        .await?;
    fixture.enqueue(deadline_ms).await?;
    let claim = fixture.claim().await?;
    Ok((fixture, claim))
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
    for request in &requests[2..4] {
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
    let history: String = sqlx::query_scalar("SELECT jsonb_agg(to_jsonb(item))::text FROM session_history_item item WHERE application_id=$1 AND session_id=$2")
        .bind(fixture.app.0).bind(claim.session_id.0).fetch_one(&fixture.pool).await?;
    assert!(history.contains("child-answer"));
    for hidden in ["private-draft", "forbidden"] {
        assert!(!history.contains(hidden));
    }
    let events = fixture.events(claim.fence.run_id).await?;
    assert!(!events.iter().any(|event| event.1 == "input.requested"));
    let children: Vec<_> = events
        .iter()
        .filter(|event| event.1.starts_with("subagent."))
        .collect();
    assert_eq!(children.len(), 2);
    assert!(children[0].2["executionNodeId"].is_string());
    assert_eq!(children[0].2["toolCallId"], children[1].2["toolCallId"]);
    assert_eq!(children[1].2["status"], "succeeded");
    for hidden in ["private-task", "private-draft", "child-answer"] {
        assert!(!json!(events).to_string().contains(hidden));
    }
    let row = fixture.snapshot(claim.fence.run_id).await?;
    assert_eq!((row.input_tokens, row.output_tokens), (Some(40), Some(20)));
    Ok(())
}

#[tokio::test]
async fn delegate_searches_share_remaining_context_for_the_next_turn() -> TestResult {
    use crate::tests::tool_calls::{claim_gateway_session, configure_gateway_schema};

    let fixture = Fixture::new(None).await?;
    sqlx::query("UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1")
        .bind(&fixture.profile.0)
        .bind(json!({"delegate":true,"callModels":["scripted"]}))
        .execute(&fixture.pool)
        .await?;
    let policy = configure_gateway_schema(
        &fixture,
        "https://fixture.example/mcp",
        json!({"type":"object","description":"x".repeat(3000)}),
    )
    .await?;
    let session = fixture.session_with_policy(Some(&policy)).await?;
    let mut claim = claim_gateway_session(&fixture, session).await?;
    let caps = &mut claim.pinned.as_mut().unwrap().capabilities;
    caps.context_window = Some(96_000);
    caps.max_output_tokens = Some(96);
    let gateway = crate::gateway::Gateways::default()
        .prepare(&fixture.pool, claim.fence, None)
        .await
        .map_err(|_| "gateway preparation failed")?
        .ok_or("missing gateway")?;
    let budget = context::Budget::from_limit(96_000, 96);
    let mut searches = Message::assistant().with_text("x".repeat(budget.input - 28_000));
    for index in 0..10 {
        searches = searches.with_tool_request(
            format!("search-{index}"),
            Ok(call("search_tools", json!({"query":"record"}))),
        );
    }
    let provider = RecordingProvider::new(
        "openai",
        [
            calls(Message::assistant().with_tool_request("ask", Ok(delegate("find records")))),
            calls(searches),
            text("child-answer"),
            text("done"),
        ],
    );
    run_with_platform(&fixture.worker(), &claim, Some(&gateway), &provider, false).await;
    let requests = provider.recorded();
    assert_eq!(requests.len(), 4);
    assert!(requests.iter().all(|r| r.config.max_tokens == Some(96)));
    let results: Vec<_> = requests[2]
        .messages
        .iter()
        .flat_map(|m| &m.content)
        .filter_map(MessageContentBlock::as_tool_response_text)
        .collect();
    assert_eq!(results.len(), 10);
    assert!(results[0].contains("Read-Record") && results[0].contains("inputSchema"));
    assert!(results[9].contains("definition_too_large"));
    assert!(format!("{:?}", requests[3].messages).contains("child-answer"));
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
async fn delegate_turn_backstop_stops_the_child() -> TestResult {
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
        // The root clock runs from the claim, so the budget must outlast the child's start.
        let (fixture, claim) = ordinary(if cancel { 60_000 } else { 4_000 }).await?;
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
            assert_eq!(row.failure_code.as_deref(), Some("resource_exhausted"));
        }
        assert_eq!(provider.recorded().len(), 2);
    }
    Ok(())
}

#[tokio::test]
async fn workflow_report_recovery_does_not_repeat_the_logical_call() -> TestResult {
    let (fixture, claim, workflow) = workflow_fixture().await?;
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
    release_for_recovery(&fixture.pool, claim.fence).await?;
    recover_expired_runs(&fixture.pool, Some(fixture.app)).await?;
    let retry = fixture.claim().await?;
    assert!(retry.resumed);
    assert!(matches!(
        patina_store::workflows::report_problem(
            &fixture.pool,
            retry.fence,
            &json!([null, "problem"]).to_string(),
            patina_contracts::v1::ProblemCategory::MissingInput,
            "No title".into()
        )
        .await?,
        patina_store::workflows::ReportProblemOutcome::Recorded
    ));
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
    assert_eq!(
        format!("{:?}", requests[0].messages)
            .matches("lost-draft")
            .count(),
        1
    );
    let parent = format!("{:?}", requests[1].messages);
    assert!(!parent.contains("lost-draft"));
    assert!(parent.contains("first-answer") && parent.contains("second-answer"));
    let row = fixture.snapshot(claim.fence.run_id).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(row.input_tokens, Some(40));
    Ok(())
}

#[tokio::test]
async fn delegate_checks_lease_after_admission_before_calling_the_model() -> TestResult {
    use patina_store::ledger::{Outcome, delegate};
    let (f, claim) = ordinary(60_000).await?;
    let fence = claim.fence;
    let Outcome::Applied(saved) = delegate::open(
        &f.pool,
        fence,
        "ask",
        &json!({"task":"read"}),
        b"{}",
        "masked",
    )
    .await?
    else {
        return Err("delegate admission refused".into());
    };
    assert_eq!(
        delegate::check(&f.pool, fence, saved.node).await?,
        Outcome::Applied(())
    );
    assert_eq!(
        release_for_recovery(&f.pool, fence).await?,
        LeaseState::Active
    );
    assert_eq!(
        delegate::check(&f.pool, fence, saved.node).await?,
        Outcome::FenceLost
    );
    Ok(())
}

#[tokio::test]
async fn user_catalog_delegate_cannot_discover_writes_or_dispatch_a_parent_write_reference()
-> TestResult {
    let case = crate::tests::tool_calls::user_catalog::Case::new(false).await?;
    let gateway = case.prepare(&case.claim).await?;
    let invoke = |write| {
        call(
            "call_tool",
            json!({"ref":case.reference(write),"arguments_json":"{}"}),
        )
    };
    let provider = RecordingProvider::new(
        "openai",
        [
            calls(Message::assistant().with_tool_request("ask", Ok(delegate("read record")))),
            calls(
                Message::assistant().with_tool_request("find", Ok(call("search_tools", json!({})))),
            ),
            calls(
                Message::assistant()
                    .with_tool_request("forged", Ok(invoke(true)))
                    .with_tool_request("read", Ok(invoke(false))),
            ),
            text("child answer"),
            text("done"),
        ],
    );
    run_with_platform(
        &case.f.worker(),
        &case.claim,
        Some(&gateway),
        &provider,
        false,
    )
    .await;
    let requests = provider.recorded();
    assert_eq!(requests.len(), 5);
    let child = format!("{:?}", requests[3].messages);
    assert!(
        child.contains("read-sentinel")
            && child.contains("record found")
            && child.contains("Tool unavailable")
    );
    assert!(!child.contains("write-sentinel") && !child.contains("deny-sentinel"));
    assert!(!format!("{:?}", requests[4].messages).contains("read-sentinel"));
    case.check_call(false);
    Ok(())
}
