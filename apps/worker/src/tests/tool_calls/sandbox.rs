use super::*;

mod box_loss;
mod gateway_delivery;
mod job_copies;
mod jobs;
mod on_demand;
mod result_objects;
mod skills;

struct GatewayDelivery<'a>(Option<&'a patina_worker::box_tools::BoxTools<'a>>);

impl Dispatcher for GatewayDelivery<'_> {
    fn permits(&self, _: &str, _: &Value) -> bool {
        true
    }

    async fn dispatch(&self, _: &str, _: &Value, context: &DispatchContext<'_>) -> DispatchOutcome {
        crate::delivery::fit_result(gateway_result_fixture(), context, self.0).await
    }
}

fn gateway_result_fixture() -> String {
    json!({"orders": [{"id": "private-order-first"}, {"id": "private-order-last", "note": "x".repeat(40_000)}]}).to_string()
}

#[tokio::test]
async fn boxless_override_narrows_workspace_tools_and_refuses_workspace_access() -> TestResult {
    let (fixture, claim) = claim_box_tool_run("full").await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let (client, runner) = fake_box_tool_client_for(claim.fence, deadline, vec![], false).await?;
    let client = tokio::sync::Mutex::new(client);
    let tools = patina_worker::box_tools::BoxTools::new(&client, deadline);
    let catalog = with_agent_tools(patina_tools::box_tools::catalog()?)?;
    let provider = ProviderScript::new(&catalog, [Ok(Message::assistant().with_text("ready"))]);
    let provider = &provider;
    fixture
        .worker()
        .supervise(&claim, &CancellationToken::new(), |agent| async move {
            agent
                .execute_for_box(
                    ModelSource::ApiKey(provider),
                    Some(&tools),
                    RemoteTools::default(),
                )
                .await
        })
        .await;
    drop(client);
    runner.await?;
    let overrides = serde_json::from_value(json!({"native":"none"}))?;
    let admission = RunAdmission {
        application_id: fixture.app,
        session_id: claim.session_id,
        idempotency_key: "boxless",
        request_digest: &[2; 32],
        include_receipt: false,
        input: &json!({"kind":"text","text":"continue"}),
        instructions: Some(
            &json!({"system":"system instruction","developer":"developer instruction"}),
        ),
        output_schema: None,
        deadline_ms: Some(60_000),
        max_output_tokens: 128,
        model: None,
        weight: 1,
        unsupported_limit: None,
        options: patina_store::runs::RunOptions {
            tools: Some(&overrides),
            ..Default::default()
        },
    };
    assert!(matches!(
        accept_run(&fixture.pool, &admission).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let next = fixture.claim().await?;
    let prior = provider.prompts.lock().unwrap()[0].messages.clone();
    let narrowed = ProviderScript::new(
        &with_agent_tools(Catalog::default())?,
        [
            Ok(turn(&box_mutation_calls())),
            Ok(Message::assistant().with_text("denied")),
        ],
    );
    let provider = &narrowed;
    fixture
        .worker()
        .supervise(&next, &CancellationToken::new(), |agent| async move {
            agent
                .execute_for_box(ModelSource::ApiKey(provider), None, RemoteTools::default())
                .await
        })
        .await;
    assert_events(&fixture, next.fence.run_id, &["rejected"; 3]).await?;
    let prompts = provider.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[0].messages.starts_with(&prior));
    Ok(())
}

#[tokio::test]
async fn box_tools_model_round_trip_policy_and_lost_mutations() -> TestResult {
    for (maximum, lost_tool) in [
        ("none", None),
        ("full", None),
        ("full", Some("read")),
        ("full", Some("write")),
        ("full", Some("bash")),
    ] {
        let (fixture, claim) = claim_box_tool_run(maximum).await?;
        let enabled = maximum == "full";
        let lose_after_send = lost_tool.is_some();
        let mutation_lost = matches!(lost_tool, Some("write" | "bash"));
        assert_eq!(claim.box_tools.enabled(), enabled);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        let expected = match lost_tool {
            Some(name) => vec![name],
            None if enabled => vec!["read", "grep", "glob", "write", "edit", "bash"],
            None => Vec::new(),
        };
        let (client, runner) =
            fake_box_tool_client_for(claim.fence, deadline, expected, lose_after_send).await?;
        let client = tokio::sync::Mutex::new(client);
        let tools = patina_worker::box_tools::BoxTools::new(&client, deadline);
        let catalog = with_agent_tools(if enabled {
            patina_tools::box_tools::catalog()?
        } else {
            Catalog::default()
        })?;
        let provider = ProviderScript::new(&catalog, box_model_steps(enabled, lost_tool));
        fixture
            .worker()
            .supervise(&claim, &CancellationToken::new(), |agent| {
                let (provider, tools) = (&provider, &tools);
                async move {
                    agent
                        .execute_for_box(
                            ModelSource::ApiKey(provider),
                            Some(tools),
                            RemoteTools::default(),
                        )
                        .await
                }
            })
            .await;
        drop(client);
        runner.await?;
        let row = fixture.snapshot(claim.fence.run_id).await?;
        assert_eq!(
            row.status,
            if mutation_lost {
                "needs_attention"
            } else if lose_after_send {
                "failed"
            } else {
                "succeeded"
            }
        );
        if mutation_lost {
            assert_eq!(row.attention.as_deref(), Some("recovery_unsupported"));
        }
        let events = fixture.events(claim.fence.run_id).await?;
        let outcomes: Vec<_> = events
            .iter()
            .filter(|(_, kind, _)| kind == "tool.completed")
            .collect();
        if enabled && matches!(lost_tool, None | Some("bash")) {
            assert_bash_events(&events, lose_after_send)?;
        }
        if lose_after_send {
            assert_eq!(outcomes.len(), 1);
            assert_eq!(outcomes[0].2["outcome"], "uncertain");
        } else if enabled {
            assert_box_tool_responses(&provider, outcomes.len());
            verify_file_evidence(&fixture, &claim).await?;
        } else {
            assert!(outcomes.is_empty());
        }
    }
    Ok(())
}

async fn verify_file_evidence(fixture: &Fixture, claim: &ClaimedRun) -> TestResult {
    let trace = patina_store::evidence::tree(
        &fixture.pool,
        patina_store::evidence::Access::Operator(fixture.app),
        claim.fence.run_id.0,
    )
    .await?
    .unwrap();
    let encoded = serde_json::to_string(&trace)?;
    assert!(!encoded.contains("example.txt") && !encoded.contains("private-bash-command"));
    let file = |name: &str| {
        &trace
            .spans
            .iter()
            .find(|s| s.attributes.get("gen_ai.tool.name") == Some(&json!(name)))
            .unwrap()
            .attributes
    };
    assert_eq!(file("read")["patina.operation"], "file_read");
    assert_eq!(file("write")["patina.operation"], "file_write");
    assert_eq!(
        file("read")["patina.file.path_sha256"],
        file("edit")["patina.file.path_sha256"]
    );
    assert_eq!(
        file("read")["patina.file.path_sha256"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    Ok(())
}

const SKILL_FILES: &[(&str, &[u8])] = &[
    (
        "SKILL.md",
        b"---\nname: invoice\ndescription: Read invoices.\n---\nRead the invoice.\n",
    ),
    ("scripts/check.sh", b"printf 'invoice checked\\n'\n"),
];

fn box_model_steps(enabled: bool, lost_tool: Option<&str>) -> Vec<Result<Message, ProviderError>> {
    let mut steps = Vec::new();
    let mut mutations = box_mutation_calls();
    if let Some(name) = lost_tool.filter(|name| *name != "read") {
        let first = mutations
            .iter()
            .position(|(_, tool, _)| *tool == name)
            .unwrap();
        mutations.swap(0, first);
        steps.push(Ok(turn(&mutations)));
    } else if enabled {
        let mut calls = vec![
            ("read-id", "read", json!({"path":"example.txt"})),
            ("grep-id", "grep", json!({"pattern":"needle"})),
            ("glob-id", "glob", json!({"pattern":"**"})),
        ];
        calls.extend(mutations);
        steps.push(Ok(turn(&calls)));
    }
    if lost_tool.is_none() {
        steps.push(Ok(Message::assistant().with_text("complete")));
    }
    steps
}

fn assert_bash_events(events: &[(i32, String, Value)], lost: bool) -> TestResult {
    let (_, _, request) = events
        .iter()
        .find(|(_, kind, event)| kind == "tool.requested" && event["name"] == "bash")
        .unwrap();
    assert_eq!(request["input"], "[redacted]");
    assert!(!request.to_string().contains("private-bash-command"));
    let (_, _, completion) = events
        .iter()
        .find(|(_, kind, event)| {
            kind == "tool.completed" && event["toolCallId"] == request["toolCallId"]
        })
        .unwrap();
    if lost {
        assert_eq!(completion["outcome"], "uncertain");
    } else {
        let summary: Value = serde_json::from_str(completion["output"].as_str().unwrap())?;
        assert_eq!(
            summary,
            json!({
                "status": "exited", "exit_code": 0, "duration_ms": 12,
                "stdout": {"observed_bytes":18, "stored_bytes":18},
                "stderr": {"observed_bytes":18, "stored_bytes":18}
            })
        );
    }
    Ok(())
}

fn box_mutation_calls() -> [(&'static str, &'static str, Value); 3] {
    [
        (
            "write-id",
            "write",
            json!({"path":"example.txt","text":"a"}),
        ),
        (
            "edit-id",
            "edit",
            json!({"path":"example.txt","old_string":"a","new_string":"ab","expected_revision":"fixture"}),
        ),
        (
            "bash-id",
            "bash",
            json!({"command":"printf private-bash-command"}),
        ),
    ]
}

fn assert_box_tool_responses(provider: &ProviderScript, outcomes: usize) {
    assert_eq!(outcomes, 6);
    let responses = provider.responses.lock().unwrap();
    let ids = responses[0]
        .iter()
        .map(|(id, error, _)| (id.as_str(), *error))
        .collect::<Vec<_>>();
    assert_eq!(
        ids[..3],
        [("read-id", false), ("grep-id", false), ("glob-id", false)]
    );
    assert!(responses[0][2].2.contains("example.txt"));
    assert_eq!(
        ids[3..],
        [("write-id", false), ("edit-id", false), ("bash-id", false)]
    );
    assert_bash_previews(&responses[0][5].2);
}

fn assert_bash_previews(model_text: &str) {
    let bash: Value = serde_json::from_str(model_text).unwrap();
    assert_eq!(bash["stdout"]["preview"], "private-bash-out-1");
    assert_eq!(bash["stderr"]["preview"], "private-bash-err-2");
    assert_eq!(bash["tool"], "bash");
}

#[tokio::test]
async fn bash_provider_view_preserves_both_stream_previews() -> TestResult {
    use rmcp::model::{CallToolResult, ContentBlock};

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let fence = RunFence {
        application_id: ApplicationId(Uuid::now_v7()),
        run_id: RunId(Uuid::now_v7()),
        fence: 1,
    };
    let (client, runner) = fake_box_tool_client_for(fence, deadline, vec!["bash"], false).await?;
    let client = tokio::sync::Mutex::new(client);
    let tools = patina_worker::box_tools::BoxTools::new(&client, deadline);
    let catalog = patina_tools::box_tools::catalog()?;
    let budget = catalog.get("bash").unwrap().budget();
    let cancel = CancellationToken::new();
    let context = DispatchContext::new(&cancel).with_output_limit(budget.model_bytes());
    let DispatchOutcome::Succeeded(output) = tools
        .dispatch(
            "bash",
            &json!({"command":"printf private-bash-command"}),
            &context,
        )
        .await
    else {
        panic!("expected successful Bash tool output");
    };
    let response = Message::user().with_tool_response(
        "bash-id",
        Ok(CallToolResult::success(vec![ContentBlock::text(
            budget.model_text(&output.model),
        )])),
    );
    let provider = ProviderScript::new(&catalog, [Ok(Message::assistant().with_text("complete"))]);
    drop(
        provider
            .stream(
                &ModelConfig::new("scripted"),
                "",
                &[response],
                &catalog.provider_tools(),
            )
            .await?,
    );
    let responses = provider.responses.into_inner().unwrap();
    let [(id, is_error, text)] = responses[0].as_slice() else {
        panic!("expected a single tool response");
    };
    assert_eq!(id, "bash-id");
    assert!(!is_error);
    assert_bash_previews(text);
    drop(client);
    runner.await?;
    Ok(())
}

pub(crate) async fn claim_box_tool_run(
    maximum: &str,
) -> TestResult<(Fixture, patina_store::execution::ClaimedRun)> {
    use super::{LEASE, QUEUE};
    use patina_store::{
        box_capacity::Dispatch,
        execution::claim_with_ready_box,
        sessions::{CreateSessionOutcome, create_session},
        test_support::dispatch_run,
    };

    let fixture = Fixture::new(None).await?;
    let pool = &fixture.pool;
    sqlx::query("UPDATE application SET max_native_tools = $2 WHERE id = $1")
        .bind(fixture.app.0)
        .bind(maximum)
        .execute(pool)
        .await?;
    sqlx::query(
        "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter,
           capabilities, settings, credential_ref, deadline_ms, max_output_tokens)
         VALUES ($1, 2, 'agent', 'patina', '{}', $2, $3, 60000, 128)",
    )
    .bind(&fixture.profile.0)
    .bind(json!({"model": "scripted", "sandboxMode": "always"}))
    .bind(format!("apikey:{}", fixture.profile.0))
    .execute(pool)
    .await?;
    let CreateSessionOutcome::Created(session) =
        create_session(pool, fixture.scope(), &fixture.profile, 2, None).await?
    else {
        return Err("box profile session was not created".into());
    };
    fixture.submit(session.id, 30_000).await?;
    let worker = fixture.registration(true).await?;
    let Dispatch::PrepareBox(candidate) = dispatch_run(
        pool,
        &worker,
        Some(fixture.app),
        LEASE,
        QUEUE,
        Some(patina_store::box_capacity::BoxHosting {
            max_lifetime_ms: 60_000,
            named_network: false,
        }),
    )
    .await?
    else {
        return Err("box run was not selected".into());
    };
    let claim = claim_with_ready_box(pool, &worker, Some(fixture.app), LEASE, QUEUE, candidate)
        .await?
        .ok_or("box run was not claimed")?;
    Ok((fixture, claim))
}

#[expect(
    clippy::too_many_lines,
    reason = "Keep the fake lease handshake and scripted operations together"
)]
async fn fake_box_tool_client_for(
    fence: patina_store::execution::RunFence,
    deadline: tokio::time::Instant,
    expected: Vec<&'static str>,
    lose_after_send: bool,
) -> TestResult<(patina_execution::Client, tokio::task::JoinHandle<()>)> {
    use patina_execution::{
        Client, ClientMessage, FrameCodec, LeaseIdentity, LeaseToken, Limits, OperationOutcome,
        ServerMessage, receive, send,
    };
    use tokio::io::{duplex, split};
    use tokio_util::codec::{FramedRead, FramedWrite};

    let identity = LeaseIdentity {
        launcher_incarnation: Uuid::now_v7(),
        lease_id: Uuid::now_v7(),
        application_id: fence.application_id.0,
        run_id: fence.run_id.0,
        fence: i64::from(fence.fence),
    };
    let token = LeaseToken::new([41; 32]);
    let (worker_io, runner_io) = duplex(4096);
    let runner_token = token.clone();
    let runner = tokio::spawn(async move {
        let (read, write) = split(runner_io);
        let mut reader = FramedRead::new(read, FrameCodec::default());
        let mut writer = FramedWrite::new(write, FrameCodec::default());
        assert!(
            matches!(receive(&mut reader, identity, deadline).await.unwrap(),
            ClientMessage::Hello { token } if runner_token.matches(&token))
        );
        send(&mut writer, identity, ServerMessage::Ready, deadline)
            .await
            .unwrap();
        for expected in expected {
            let (operation_id, operation) = loop {
                match receive(&mut reader, identity, deadline).await.unwrap() {
                    ClientMessage::Execute {
                        operation_id,
                        operation,
                        ..
                    } => break (operation_id, operation),
                    ClientMessage::Heartbeat => {}
                    _ => panic!("expected workspace operation"),
                }
            };
            send(
                &mut writer,
                identity,
                ServerMessage::Accepted { operation_id },
                deadline,
            )
            .await
            .unwrap();
            let gateway;
            let delivery = match &operation {
                patina_execution::Operation::DeliverResult { size_bytes, sha256 } => {
                    assert_eq!(expected, "deliver_result");
                    gateway = gateway_result_fixture();
                    Some((*size_bytes, *sha256, gateway.as_bytes()))
                }
                patina_execution::Operation::InstallSkillFile(file) => {
                    let expected = match expected {
                        "standalone" => {
                            assert_eq!(file.name, "invoice");
                            "SKILL.md"
                        }
                        "reject_plugin" => {
                            assert_eq!(file.name, "finance:invoice");
                            "SKILL.md"
                        }
                        path => {
                            assert_eq!(file.name, "finance:invoice");
                            path
                        }
                    };
                    assert_eq!(file.path, expected);
                    let (_, bytes) = SKILL_FILES
                        .iter()
                        .find(|(path, _)| *path == expected)
                        .unwrap();
                    Some((file.size_bytes, file.sha256, *bytes))
                }
                _ => None,
            };
            if let Some((size_bytes, sha256, expected_bytes)) = delivery {
                use sha2::{Digest, Sha256};

                let mut bytes = Vec::new();
                loop {
                    match receive(&mut reader, identity, deadline).await.unwrap() {
                        ClientMessage::ResultChunk {
                            operation_id: id,
                            offset,
                            data,
                        } => {
                            assert_eq!(id, operation_id);
                            assert_eq!(offset, bytes.len());
                            bytes.extend(data.into_bytes());
                        }
                        ClientMessage::ResultEnd { operation_id: id } => {
                            assert_eq!(id, operation_id);
                            break;
                        }
                        ClientMessage::Heartbeat => {}
                        _ => panic!("expected a result transfer"),
                    }
                }
                assert_eq!(bytes.len(), size_bytes);
                assert_eq!(Sha256::digest(&bytes).as_slice(), sha256);
                assert_eq!(bytes, expected_bytes);
                send(
                    &mut writer,
                    identity,
                    ServerMessage::Result {
                        operation_id,
                        sequence: 0,
                        truncated: false,
                        outcome: if expected == "reject_plugin" {
                            OperationOutcome::ResultFailed
                        } else {
                            OperationOutcome::ResultDelivered
                        },
                    },
                    deadline,
                )
                .await
                .unwrap();
                continue;
            }
            let result = scripted_box_tool_result(&operation);
            assert_eq!(serde_json::to_value(&result).unwrap()["tool"], expected);
            if lose_after_send {
                return;
            }
            send(
                &mut writer,
                identity,
                ServerMessage::Result {
                    operation_id,
                    sequence: 0,
                    truncated: false,
                    outcome: if matches!(expected, "write" | "edit" | "bash") {
                        OperationOutcome::Mutation { result }
                    } else {
                        OperationOutcome::ReadOnly { result }
                    },
                },
                deadline,
            )
            .await
            .unwrap();
        }
        while let Ok(message) = receive(&mut reader, identity, deadline).await {
            assert!(matches!(message, ClientMessage::Heartbeat));
        }
    });
    let client = Client::attach(
        worker_io,
        identity,
        token,
        deadline,
        Limits::default(),
        256 * 1024,
    )
    .await?;
    Ok((client, runner))
}

fn scripted_box_tool_result(
    operation: &patina_execution::Operation,
) -> patina_execution::box_tools::ToolResult {
    use patina_execution::{
        Operation,
        box_tools::{BashStatus, BashStream, ToolResult},
    };
    match operation {
        Operation::Read(_) => ToolResult::Read {
            revision: "fixture".into(),
            lines: vec![],
            cursor: None,
            truncated: false,
        },
        Operation::Grep(_) => ToolResult::Grep {
            matches: vec![],
            cursor: None,
            truncated: false,
            scan_limited: false,
        },
        Operation::Glob(_) => ToolResult::Glob {
            paths: vec!["example.txt".into()],
            cursor: None,
            truncated: false,
            scan_limited: false,
        },
        Operation::Write(_) => ToolResult::Write {
            revision: "fixture".to_owned().into(),
            size_bytes: 1,
            created: true,
        },
        Operation::Edit(_) => ToolResult::Edit {
            revision: "fixture".to_owned().into(),
            size_bytes: 2,
            replacements: 1,
        },
        Operation::Bash(_) | Operation::BashOrJob { .. } => {
            let stream = |preview: &str| BashStream {
                preview: preview.to_owned(),
                capture_complete: true,
                preview_truncated: false,
                observed_bytes: 18,
                stored_bytes: 18,
                saved_path: None,
            };
            ToolResult::Bash {
                promotion_error: None,
                status: BashStatus::Exited,
                exit_code: Some(0),
                signal: None,
                duration_ms: 12,
                stdout: stream("private-bash-out-1"),
                stderr: stream("private-bash-err-2"),
            }
        }
        Operation::Diagnostic
        | Operation::DeliverResult { .. }
        | Operation::CacheResult { .. }
        | Operation::FetchResult { .. }
        | Operation::Job(_)
        | Operation::InstallSkillFile(_) => panic!("unexpected operation"),
    }
}
