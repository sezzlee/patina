use super::*;

#[tokio::test]
async fn workflow_evidence_survives_compaction_recovery_delegation_and_loop_stop() -> TestResult {
    use patina_store::workflows::{SubmitWorkflowOutcome, submit_workflow};
    let f = Fixture::new(None).await?;
    sqlx::query("UPDATE profile_revision SET settings=settings||'{\"delegate\":true,\"callModels\":[\"scripted\"]}' WHERE profile_id=$1").bind(&f.profile.0).execute(&f.pool).await?;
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
        })),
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
    assert_eq!(tree["executionPolicyVersion"], "root-ledger-v2");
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
    assert_eq!(calls.len(), 9);
    verify_evidence_totals(tree, &calls, &tools);
    assert_eq!(tools.len(), 6);
    for item in calls.iter().chain(&tools) {
        assert_eq!(item["patina.root.id"], json!(root));
        assert_eq!(item["patina.execution_policy_version"], "root-ledger-v2");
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
    ] {
        assert!(
            calls.iter().any(|c| c["patina.request.purpose"] == purpose),
            "{purpose}"
        );
    }
    let step = attrs("workflow_step")[0];
    for kind in ["output_recovery", "loop_warned", "loop_stopped"] {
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
            "root-ledger-v2",
            "variant-canary",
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
    assert_eq!(requests.len(), 9);
}

fn verify_evidence_totals(tree: &Value, calls: &[&Value], tools: &[&Value]) {
    let totals = &tree["totals"][0];
    assert_eq!(totals["modelCalls"], 9);
    assert_eq!(totals["generations"], 8);
    assert_eq!(totals["inputTokens"], 55_064);
    assert_eq!(totals["outputTokens"], 36);
    assert_eq!(totals["cacheReadTokens"], 27);
    assert_eq!(totals["cacheWriteTokens"], 9);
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
