use super::*;
use patina_execution::{
    Client, ClientMessage, FrameCodec, LeaseIdentity, LeaseToken, Limits, Operation,
    OperationOutcome, OutputChunk, ServerMessage,
    box_tools::ToolResult,
    jobs::{JobCursor, JobRequest, JobState, JobStatus, JobStream},
    receive, send,
};
use patina_worker::box_tools::BoxTools;
use tokio::{
    io::{duplex, split},
    time::Instant,
};
use tokio_util::codec::{FramedRead, FramedWrite};

#[expect(
    clippy::too_many_lines,
    reason = "Exercise the execution client against one stateful lease, including cancellation frames"
)]
pub(super) async fn runner(
    fence: RunFence,
    deadline: Instant,
    waiting: Arc<Notify>,
    lose_stop: bool,
) -> TestResult<(Client, tokio::task::JoinHandle<()>)> {
    let identity = LeaseIdentity {
        launcher_incarnation: Uuid::now_v7(),
        lease_id: Uuid::now_v7(),
        application_id: fence.application_id.0,
        run_id: fence.run_id.0,
        fence: i64::from(fence.fence),
    };
    let token = LeaseToken::new([41; 32]);
    let (worker, peer) = duplex(4096);
    let task = tokio::spawn(async move {
        let (read, write) = split(peer);
        let mut reader = FramedRead::new(read, FrameCodec::default());
        let mut writer = FramedWrite::new(write, FrameCodec::default());
        assert!(matches!(
            receive(&mut reader, identity, deadline).await.unwrap(),
            ClientMessage::Hello { .. }
        ));
        send(&mut writer, identity, ServerMessage::Ready, deadline)
            .await
            .unwrap();
        let mut entries: Vec<JobStatus> = vec![];
        let mut outputs = std::collections::HashMap::new();
        let mut exited = None;
        let mut promoted = None;
        while let Ok(msg) = receive(&mut reader, identity, deadline).await {
            let ClientMessage::Execute {
                operation_id,
                operation,
                timeout_ms,
                ..
            } = msg
            else {
                continue;
            };
            send(
                &mut writer,
                identity,
                ServerMessage::Accepted { operation_id },
                deadline,
            )
            .await
            .unwrap();
            let outcome = match operation {
                Operation::Job(JobRequest::Start { id, bash }) => {
                    assert!(entries.iter().all(|s| s.id != id));
                    let status = JobStatus {
                        id,
                        state: JobState::Running,
                        elapsed_ms: 1,
                        remaining_ms: bash.timeout_ms.unwrap(),
                    };
                    outputs.insert(
                        id,
                        format!(
                            "@results/{}",
                            patina_execution::run_result_filename(
                                identity.run_id,
                                operation_id,
                                "stdout"
                            )
                        ),
                    );
                    if bash.command == "exit 4" {
                        exited = Some(id);
                    }
                    entries.push(status);
                    OperationOutcome::Mutation {
                        result: ToolResult::Job { status },
                    }
                }
                Operation::Job(JobRequest::List) => {
                    if let Some(id) = exited.take() {
                        let job = entries.iter_mut().find(|s| s.id == id).unwrap();
                        job.state = JobState::Exited { code: 4 };
                        job.remaining_ms = 0;
                    }
                    OperationOutcome::ReadOnly {
                        result: ToolResult::Jobs {
                            jobs: entries.clone(),
                        },
                    }
                }
                Operation::Job(JobRequest::Stop { id }) => {
                    if lose_stop {
                        return;
                    }
                    let status = entries.iter_mut().find(|s| s.id == id).unwrap();
                    status.state = JobState::Stopped;
                    status.remaining_ms = 0;
                    OperationOutcome::Mutation {
                        result: ToolResult::Job { status: *status },
                    }
                }
                Operation::Job(JobRequest::Poll {
                    id,
                    cursor,
                    wait_ms,
                }) => {
                    let status = *entries.iter().find(|s| s.id == id).unwrap();
                    if wait_ms > 0 && status.state == JobState::Running {
                        waiting.notify_one();
                        loop {
                            match receive(&mut reader, identity, deadline).await {
                                Ok(ClientMessage::Cancel { .. }) => break,
                                Ok(ClientMessage::Heartbeat) => {}
                                _ => return,
                            }
                        }
                        OperationOutcome::Cancelled
                    } else {
                        let split = promoted == Some(id) && cursor.stdout >= 11;
                        let shown = if wait_ms > 0 { 2 } else { 4 };
                        let stdout = JobStream {
                            data: match cursor.stdout {
                                0 => Some(&b"once"[..shown]),
                                11 if split => Some("ç".as_bytes()),
                                _ => None,
                            }
                            .map(|bytes| OutputChunk::new(bytes.to_vec()).unwrap()),
                            skipped_bytes: if cursor.stdout == 0 { 7 } else { 0 },
                            observed_bytes: if split { 13 } else { 11 },
                            saved_path: (status.state != JobState::Running)
                                .then(|| outputs[&id].clone()),
                        };
                        let stderr = JobStream {
                            data: None,
                            skipped_bytes: 0,
                            observed_bytes: 0,
                            saved_path: None,
                        };
                        OperationOutcome::ReadOnly {
                            result: ToolResult::JobOutput {
                                status,
                                cursor: JobCursor {
                                    stdout: match cursor.stdout {
                                        0 => 7 + shown as u64,
                                        11 if split => 13,
                                        seen => seen,
                                    },
                                    stderr: 0,
                                },
                                stdout,
                                stderr,
                            },
                        }
                    }
                }
                Operation::FetchResult { name } => {
                    use sha2::{Digest, Sha256};
                    assert!(outputs.values().any(|s| s == &format!("@results/{name}")));
                    let bytes = b"prefix-once";
                    let sha256 = Sha256::digest(bytes).into();
                    send(
                        &mut writer,
                        identity,
                        ServerMessage::SavedOutput {
                            operation_id,
                            sequence: 0,
                            data: OutputChunk::new(bytes.to_vec()).unwrap(),
                            sha256,
                        },
                        deadline,
                    )
                    .await
                    .unwrap();
                    send(
                        &mut writer,
                        identity,
                        ServerMessage::Result {
                            operation_id,
                            sequence: 1,
                            truncated: false,
                            outcome: OperationOutcome::ResultFetched { sha256 },
                        },
                        deadline,
                    )
                    .await
                    .unwrap();
                    continue;
                }
                Operation::BashOrJob { id, bash, wait_ms }
                    if matches!(bash.command.as_str(), "long" | "cross" | "lost") =>
                {
                    if bash.command != "long" {
                        waiting.notify_one();
                        loop {
                            match receive(&mut reader, identity, deadline).await {
                                Ok(ClientMessage::Cancel {
                                    operation_id: id, ..
                                }) if id == operation_id => break,
                                Ok(ClientMessage::Heartbeat) => {}
                                _ => return,
                            }
                        }
                        if bash.command == "lost" {
                            return;
                        }
                    }
                    assert_eq!(wait_ms, 30_000);
                    assert!(
                        bash.timeout_ms.is_none() && timeout_ms > wait_ms && timeout_ms <= 60_000
                    );
                    assert!(entries.iter().all(|s| s.id != id));
                    let status = JobStatus {
                        id,
                        state: JobState::Running,
                        elapsed_ms: wait_ms,
                        remaining_ms: timeout_ms - wait_ms,
                    };
                    entries.push(status);
                    promoted = Some(id);
                    outputs.insert(
                        id,
                        format!(
                            "@results/{}",
                            patina_execution::run_result_filename(
                                identity.run_id,
                                operation_id,
                                "stdout"
                            )
                        ),
                    );
                    OperationOutcome::Mutation {
                        result: ToolResult::JobOutput {
                            status,
                            cursor: JobCursor {
                                stdout: 12,
                                stderr: 0,
                            },
                            stdout: JobStream {
                                data: Some(OutputChunk::new(b"prefix-once\xc3".to_vec()).unwrap()),
                                skipped_bytes: 0,
                                observed_bytes: 12,
                                saved_path: None,
                            },
                            stderr: JobStream {
                                data: None,
                                skipped_bytes: 0,
                                observed_bytes: 0,
                                saved_path: None,
                            },
                        },
                    }
                }
                Operation::BashOrJob { .. } | Operation::Bash(_) => OperationOutcome::Mutation {
                    result: scripted_box_tool_result(&operation),
                },
                _ => panic!("unexpected operation"),
            };
            send(
                &mut writer,
                identity,
                ServerMessage::Result {
                    operation_id,
                    sequence: 0,
                    truncated: false,
                    outcome,
                },
                deadline,
            )
            .await
            .unwrap();
        }
    });
    Ok((
        Client::attach(
            worker,
            identity,
            token,
            deadline,
            Limits::default(),
            256 * 1024,
        )
        .await?,
        task,
    ))
}

pub(super) fn start(id: &str) -> (&str, &str, Value) {
    (
        id,
        "bash",
        json!({"command":"background","run_in_background":true}),
    )
}

#[tokio::test]
async fn jobs_share_the_box_report_unread_bytes_once_and_stop_before_success() -> TestResult {
    let (f, mut claim) = claim_box_tool_run("full").await?;
    claim.effective_deadline = None;
    claim.deadline_ms = Some(60_000);
    let deadline = Instant::now() + Duration::from_secs(90);
    let (client, task) = runner(claim.fence, deadline, Arc::default(), false).await?;
    let client = tokio::sync::Mutex::new(client);
    let provider = ProviderScript::new(
        &with_agent_tools(patina_tools::box_tools::catalog()?)?,
        [
            Ok(turn(&[
                start("one"),
                (
                    "fg",
                    "bash",
                    json!({"command":"pwd","run_in_background":false}),
                ),
                ("status", "job_status", json!({"id":"job_1"})),
            ])),
            Ok(turn(&[
                ("stop", "job_stop", json!({"id":"job_1"})),
                start("two"),
                (
                    "short",
                    "bash",
                    json!({"command":"exit 4","run_in_background":true}),
                ),
                ("list", "job_status", json!({})),
                ("promote", "bash", json!({"command":"long"})),
                ("next", "job_wait", json!({"id":"job_4","wait_ms":0})),
                ("hard", "bash", json!({"command":"long","timeout_ms":500})),
                ("ended", "job_wait", json!({"id":"job_3","wait_ms":1000})),
            ])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    let tools = BoxTools::new(&client, deadline);
    let p = &provider;
    f.worker_with_grace(None, Duration::from_secs(6))
        .supervise(&claim, &CancellationToken::new(), |agent| async move {
            agent
                .execute_for_box(ModelSource::ApiKey(p), Some(&tools), RemoteTools::default())
                .await
        })
        .await;
    drop(client);
    task.await?;
    assert_eq!(
        f.snapshot(claim.fence.run_id).await?.status,
        "succeeded",
        "{:?}",
        f.events(claim.fence.run_id).await?
    );
    let rows: Vec<(i32, String, Option<String>)> = query_as(
        "SELECT number, final_status->>'state',stop_reason FROM box_job
         WHERE (application_id,run_id)=($1,$2) ORDER BY number",
    )
    .bind(f.app.0)
    .bind(claim.fence.run_id.0)
    .fetch_all(&f.pool)
    .await?;
    assert_eq!(
        rows,
        [
            (1, "stopped".into(), None),
            (2, "stopped".into(), Some("run ended".into())),
            (3, "exited".into(), None),
            (4, "stopped".into(), Some("run ended".into()))
        ]
    );
    let responses = provider.responses.lock().unwrap();
    let data = |step: usize, index: usize| {
        serde_json::from_str::<Value>(&responses[step][index].2).unwrap()
    };
    assert_eq!(data(0, 0)["id"], "job_1");
    assert_eq!(data(0, 1)["status"], "exited");
    assert_eq!(data(0, 2)["state"], "running");
    assert_eq!(data(0, 2)["stdout"]["text"], "once");
    assert_eq!(data(0, 2)["stdout"]["skipped_bytes"], 7);
    assert_eq!(data(1, 0)["stdout"]["text"], "");
    assert_eq!(data(1, 1)["id"], "job_2");
    assert_eq!(data(1, 3)["jobs"][2]["code"], 4);
    assert_eq!(data(1, 4)["id"], "job_4");
    assert_eq!(data(1, 4)["stdout"]["text"], "prefix-once");
    assert_eq!(data(1, 4)["stdout"]["unread_bytes"], 1);
    assert_eq!(data(1, 5)["stdout"]["text"], "ç");
    assert_eq!(data(1, 6)["status"], "exited");
    assert_eq!(data(1, 7)["stdout"]["text"], "once");
    assert_eq!(data(1, 7)["stdout"]["unread_bytes"], 0);
    let prompts = provider.prompts.lock().unwrap();
    assert!(
        prompts
            .windows(2)
            .all(|pair| pair[1].wire.starts_with(&pair[0].wire))
    );
    let notes = provider.control_requests.lock().unwrap();
    assert!(!notes[0].contains("Background jobs"));
    assert!(notes[1].contains("1 of 4 running"), "{notes:?}");
    assert!(notes[2].contains("job_1") && notes[2].contains("stopped"));
    assert!(notes[2].contains("job_3") && notes[2].contains("exited"));
    Ok(())
}

#[tokio::test]
async fn promotion_crossing_cancel_is_stopped_or_left_uncertain_without_a_reply() -> TestResult {
    for (command, expected) in [("cross", "cancelled"), ("lost", "needs_attention")] {
        let (f, mut claim) = claim_box_tool_run("full").await?;
        claim.effective_deadline = None;
        claim.deadline_ms = Some(60_000);
        let deadline = Instant::now() + Duration::from_secs(90);
        let waiting = Arc::new(Notify::new());
        let (client, task) = runner(claim.fence, deadline, waiting.clone(), false).await?;
        let client = tokio::sync::Mutex::new(client);
        let tools = BoxTools::new(&client, deadline);
        let provider = ProviderScript::new(
            &with_agent_tools(patina_tools::box_tools::catalog()?)?,
            [Ok(turn(&[("one", "bash", json!({"command":command}))]))],
        );
        let worker = f.worker_with_grace(None, Duration::from_secs(6));
        let interrupt = CancellationToken::new();
        let run = worker.supervise(&claim, &interrupt, |agent| async move {
            agent
                .execute_for_box(
                    ModelSource::ApiKey(&provider),
                    Some(&tools),
                    RemoteTools::default(),
                )
                .await
        });
        let id = claim.fence.run_id;
        let cancel = async {
            waiting.notified().await;
            request_run_cancel(&f.pool, f.scope(), id).await.unwrap();
        };
        timeout(Duration::from_secs(12), async { tokio::join!(run, cancel) }).await?;
        drop(client);
        task.await?;
        assert_eq!(f.snapshot(id).await?.status, expected);
        let rows: Vec<(Option<String>, Option<String>)> = query_as(
            "SELECT final_status->>'state',stop_reason FROM box_job
             WHERE (application_id,run_id)=($1,$2)",
        )
        .bind(f.app.0)
        .bind(id.0)
        .fetch_all(&f.pool)
        .await?;
        if command == "cross" {
            assert_eq!(rows, [(Some("stopped".into()), Some("run ended".into()))]);
        } else {
            assert!(rows.is_empty());
        }
    }
    Ok(())
}

#[tokio::test]
async fn job_wait_releases_the_client_for_cancel_and_handover_and_requires_stop_confirmation()
-> TestResult {
    for (handover, lost, expected) in [
        (false, false, "cancelled"),
        (false, true, "needs_attention"),
        (true, false, "queued"),
        (false, false, "failed"),
    ] {
        let (f, mut claim) = claim_box_tool_run("full").await?;
        let expire = expected == "failed";
        if expire {
            claim.effective_deadline = None;
            claim.deadline_ms = Some(2000);
        }
        let deadline = Instant::now() + Duration::from_secs(20);
        let waiting = Arc::new(Notify::new());
        let (client, task) = runner(claim.fence, deadline, waiting.clone(), lost).await?;
        let client = tokio::sync::Mutex::new(client);
        let objects = MemoryObjects::default();
        let tools = BoxTools::new(&client, deadline).with_durable_results(
            patina_worker::box_tools::DurableResults {
                pool: &f.pool,
                run: claim.fence,
                session: claim.session_id,
                objects: &objects,
            },
        );
        let provider = ProviderScript::new(
            &with_agent_tools(patina_tools::box_tools::catalog()?)?,
            [Ok(turn(&[
                start("start"),
                ("wait", "job_wait", json!({"id":"job_1","wait_ms":120_000})),
            ]))],
        );
        let interrupt = CancellationToken::new();
        let worker = f.worker_with_grace(None, Duration::from_secs(6));
        let run = worker.supervise(&claim, &interrupt, |agent| async move {
            agent
                .execute_for_box(
                    ModelSource::ApiKey(&provider),
                    Some(&tools),
                    RemoteTools::default(),
                )
                .await
        });
        let id = claim.fence.run_id;
        let signal = async {
            waiting.notified().await;
            if handover {
                interrupt.cancel();
            } else if !expire {
                request_run_cancel(&f.pool, f.scope(), id).await.unwrap();
            }
        };
        timeout(Duration::from_secs(12), async { tokio::join!(run, signal) }).await?;
        drop(client);
        task.await?;
        if handover {
            recover_expired_runs(&f.pool, Some(f.app)).await?;
        }
        assert_eq!(
            f.snapshot(id).await?.status,
            expected,
            "{:?}",
            f.events(id).await?
        );
        if expire {
            assert_eq!(
                f.snapshot(id).await?.failure_code.as_deref(),
                Some("deadline_exceeded")
            );
        }
        if !lost {
            let saved: bool = query_scalar(
                "SELECT EXISTS (SELECT FROM run_result WHERE (application_id,run_id)=($1,$2)
                 AND published AND referenced AND size_bytes=11)",
            )
            .bind(f.app.0)
            .bind(id.0)
            .fetch_one(&f.pool)
            .await?;
            assert!(saved, "missing job output after {expected}");
        }
        let row: (Option<String>, Option<String>) = query_as(
            "SELECT final_status->>'state',stop_reason FROM box_job WHERE (application_id,run_id)=($1,$2)",
        )
        .bind(f.app.0)
        .bind(id.0)
        .fetch_one(&f.pool)
        .await?;
        let reason = if handover {
            "worker moved"
        } else {
            "run ended"
        };
        assert_eq!(row.0.as_deref(), (!lost).then_some("stopped"));
        assert_eq!(row.1.as_deref(), (!lost).then_some(reason));
        if handover {
            resume_after_move(&f).await?;
        }
    }
    Ok(())
}

async fn resume_after_move(f: &Fixture) -> TestResult {
    let claim = on_demand::ready_native(f).await?;
    let deadline = Instant::now() + Duration::from_secs(15);
    let (client, task) = fake_box_tool_client_for(claim.fence, deadline, vec![], false).await?;
    let client = tokio::sync::Mutex::new(client);
    let provider = ProviderScript::new(
        &with_agent_tools(patina_tools::box_tools::catalog()?)?,
        [Ok(Message::assistant().with_text("done"))],
    );
    on_demand::run_native(
        f,
        &claim,
        &provider,
        Some(&BoxTools::new(&client, deadline)),
    )
    .await;
    drop(client);
    task.await?;
    assert_eq!(f.snapshot(claim.fence.run_id).await?.status, "succeeded");
    let notes = provider.control_requests.lock().unwrap();
    assert!(
        notes[0].contains("worker moved") && notes[0].contains("job_1"),
        "{notes:?}"
    );
    Ok(())
}

#[tokio::test]
async fn on_demand_job_stops_for_input_and_resume_explains_it_without_reusing_its_name()
-> TestResult {
    use super::on_demand::{ready_native, run_native};
    use patina_contracts::v1::{AnswerRunInputRequest, QuestionAnswer};
    use patina_store::run_inputs::{Decided, answer};
    let f = sandbox_fixture("on_demand").await?;
    query(r#"UPDATE profile_revision SET settings=settings || '{"askUser":true}' WHERE profile_id=$1"#)
        .bind(&f.profile.0).execute(&f.pool).await?;
    let run = f.enqueue(60_000).await?;
    let first = f.claim().await?;
    let defs = patina_tools::box_tools::catalog()?
        .into_definitions()
        .chain([patina_tools::ask_user::definition()?]);
    let provider = ProviderScript::new(
        &with_agent_tools(Catalog::new(defs)?)?,
        [
            Ok(turn(&[
                ("one", "bash", json!({"command":"long"})),
                (
                    "ask",
                    "ask_user",
                    json!({"questions":[{"kind":"text","question":"Where?"}]}),
                ),
            ])),
            Ok(turn(&[start("two")])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    run_native(&f, &first, &provider, None).await;
    for resumed in [false, true] {
        let claim = ready_native(&f).await?;
        let deadline = Instant::now() + Duration::from_secs(90);
        let (client, task) = runner(claim.fence, deadline, Arc::default(), false).await?;
        let client = tokio::sync::Mutex::new(client);
        let tools = BoxTools::new(&client, deadline);
        let p = &provider;
        f.worker_with_grace(None, Duration::from_secs(6))
            .supervise(&claim, &CancellationToken::new(), |agent| async move {
                agent
                    .execute_for_box(ModelSource::ApiKey(p), Some(&tools), RemoteTools::default())
                    .await
            })
            .await;
        drop(client);
        task.await?;
        if !resumed {
            assert_eq!(
                f.snapshot(run).await?.status,
                "waiting_mcp_task",
                "{:?}",
                f.events(run).await?
            );
            let stopped: bool = query_scalar(
                "SELECT final_status->>'state'='stopped' AND stop_reason='run waited'
                 FROM box_job WHERE (application_id,run_id)=($1,$2)",
            )
            .bind(f.app.0)
            .bind(run.0)
            .fetch_one(&f.pool)
            .await?;
            assert!(stopped);
            let id = query_scalar(
                "SELECT id FROM run_input WHERE (application_id,run_id)=($1,$2) AND state='open'",
            )
            .bind(f.app.0)
            .bind(run.0)
            .fetch_one(&f.pool)
            .await?;
            let reply = AnswerRunInputRequest::Answer {
                value: QuestionAnswer::Single("here".into()),
            };
            assert!(matches!(
                answer(&f.pool, f.scope(), run, id, &reply).await?,
                Decided::Recorded(_)
            ));
        }
    }
    assert_eq!(f.snapshot(run).await?.status, "succeeded");
    let notes = provider.control_requests.lock().unwrap();
    assert!(
        notes[1].contains("job_1") && notes[1].contains("run waited"),
        "{notes:?}"
    );
    assert!(!notes[2].contains("run waited"));
    let replies = provider.responses.lock().unwrap();
    assert!(replies[1][0].2.contains("job_2"));
    Ok(())
}

#[tokio::test]
async fn an_invalid_mutating_call_is_answered_and_does_not_cancel_the_run() -> TestResult {
    let (f, claim) = claim_box_tool_run("full").await?;
    let deadline = Instant::now() + Duration::from_secs(30);
    let (client, task) = runner(claim.fence, deadline, Arc::default(), false).await?;
    let client = tokio::sync::Mutex::new(client);
    let provider = ProviderScript::new(
        &with_agent_tools(patina_tools::box_tools::catalog()?)?,
        [
            Ok(turn(&[
                ("stop", "job_stop", json!({})),
                ("write", "write", json!({"path":"a.txt"})),
            ])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    let tools = BoxTools::new(&client, deadline);
    let p = &provider;
    f.worker()
        .supervise(&claim, &CancellationToken::new(), |agent| async move {
            agent
                .execute_for_box(ModelSource::ApiKey(p), Some(&tools), RemoteTools::default())
                .await
        })
        .await;
    drop(client);
    task.await?;
    assert_eq!(
        f.snapshot(claim.fence.run_id).await?.status,
        "succeeded",
        "{:?}",
        f.events(claim.fence.run_id).await?
    );
    let responses = provider.responses.lock().unwrap();
    assert!(
        responses[0].len() == 2 && responses[0].iter().all(|(_, failed, _)| *failed),
        "{responses:?}"
    );
    Ok(())
}
