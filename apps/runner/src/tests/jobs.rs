use patina_execution::{
    box_tools::{Bash, BashStatus, ErrorCode, ToolResult, WorkspacePath},
    jobs::{JobCursor, JobError, JobId, JobRequest, JobState, JobStatus},
};
use rustix::{
    io::Errno,
    process::{Pid, test_kill_process},
};

use super::*;

fn id(n: u128) -> JobId {
    JobId(Uuid::from_u128(n))
}

fn bash(command: &str) -> Bash {
    Bash {
        command: command.to_owned(),
        cwd: WorkspacePath::default(),
        timeout_ms: Some(300_000),
    }
}

fn foreground(n: u128, command: &str, wait_ms: u64) -> Operation {
    Operation::BashOrJob {
        id: id(n),
        bash: Bash {
            timeout_ms: None,
            ..bash(command)
        },
        wait_ms,
    }
}

async fn run(worker: &mut Client, operation: Operation) -> ToolResult {
    let output = worker
        .execute(
            operation,
            Instant::now() + Duration::from_secs(5),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let OperationOutcome::Mutation { result } = output.outcome else {
        panic!("unexpected foreground outcome {:?}", output.outcome)
    };
    result
}

fn start(n: u128, command: &str) -> JobRequest {
    JobRequest::Start {
        id: id(n),
        bash: bash(command),
    }
}

fn poll(n: u128, cursor: JobCursor) -> JobRequest {
    JobRequest::Poll {
        id: id(n),
        cursor,
        wait_ms: 5000,
    }
}

async fn request(worker: &mut Client, request: JobRequest) -> ToolResult {
    let mutation = matches!(request, JobRequest::Start { .. } | JobRequest::Stop { .. });
    let before = worker.remaining_output_budget();
    let output = worker
        .execute(
            Operation::Job(request),
            Instant::now() + Duration::from_secs(4),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let result = match output.outcome {
        OperationOutcome::Mutation { result } if mutation => result,
        OperationOutcome::ReadOnly { result } if !mutation => result,
        other => panic!("unexpected job outcome {other:?}"),
    };
    assert_eq!(before, worker.remaining_output_budget());
    result
}

fn status(result: &ToolResult) -> JobStatus {
    let ToolResult::Job { status } = result else {
        panic!("expected job status, got {result:?}")
    };
    *status
}

async fn running_pid(worker: &mut Client, n: u128) -> Pid {
    let ToolResult::JobOutput { stdout, status, .. } =
        request(worker, poll(n, JobCursor::default())).await
    else {
        panic!()
    };
    assert_eq!(status.state, JobState::Running);
    let data = stdout.data.unwrap();
    Pid::from_raw(
        std::str::from_utf8(data.as_bytes())
            .unwrap()
            .parse()
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn four_jobs_survive_foreground_bash_and_a_fifth_is_refused() {
    let (mut worker, runner) =
        FakeLauncher::launch_for(child::diagnostic, limits(), Duration::from_secs(400))
            .attach(MAX_CAPTURE_BYTES)
            .await;
    let mut pids = Vec::new();
    for n in 1..=4 {
        let job = status(&request(&mut worker, start(n, "printf %s $$; exec sleep 30")).await);
        assert!(job.remaining_ms > 120_000);
        pids.push(running_pid(&mut worker, n).await);
    }
    let fifth = request(&mut worker, start(5, "true")).await;
    let denied = run(
        &mut worker,
        foreground(5, "printf %s $$; exec sleep 5", 300),
    )
    .await;
    let confirmed = match &denied {
        ToolResult::Bash { stdout, .. } => stdout
            .preview
            .parse()
            .ok()
            .and_then(Pid::from_raw)
            .map(test_kill_process),
        _ => None,
    };
    let foreground = worker
        .execute(
            foreground(6, "exit 23", 1000),
            Instant::now() + Duration::from_secs(2),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let list = request(&mut worker, JobRequest::List).await;
    let live = pids.iter().all(|&pid| test_kill_process(pid).is_ok());
    let first = request(&mut worker, JobRequest::Stop { id: id(1) }).await;
    assert_eq!(
        first,
        request(&mut worker, JobRequest::Stop { id: id(1) }).await
    );
    assert_eq!(status(&first).state, JobState::Stopped);
    assert_eq!(test_kill_process(pids[0]), Err(Errno::SRCH));
    drop(worker);
    assert!(matches!(
        runner.await.unwrap(),
        Err(RunnerError::Wire(WireError::Disconnected))
    ));
    for pid in pids {
        assert_eq!(test_kill_process(pid), Err(Errno::SRCH));
    }
    let ToolResult::Bash {
        status: BashStatus::TimedOut,
        promotion_error: Some(JobError::RunningLimit { limit: 4 }),
        ..
    } = denied
    else {
        panic!("missing running limit: {denied:?}")
    };
    assert_eq!(confirmed, Some(Err(Errno::SRCH)));
    assert_eq!(
        fifth,
        ToolResult::JobError {
            error: JobError::RunningLimit { limit: 4 }
        }
    );
    assert!(matches!(
        foreground.outcome,
        OperationOutcome::Mutation {
            result: ToolResult::Bash {
                status: BashStatus::Exited,
                exit_code: Some(23),
                ..
            }
        }
    ));
    let ToolResult::Jobs { jobs } = list else {
        panic!()
    };
    assert_eq!(jobs.len(), 4);
    assert!(live && jobs.iter().all(|job| job.state == JobState::Running));
}

#[tokio::test]
async fn retries_keep_the_original_job_and_reject_conflicts() {
    let workspace = tempfile::tempdir().unwrap();
    let file = workspace.path().join("runs");
    let (mut worker, _runner) = FakeLauncher::launch_with(
        child::diagnostic,
        limits(),
        Duration::from_secs(10),
        workspace,
        None,
        None,
    )
    .attach(MAX_CAPTURE_BYTES)
    .await;
    let short = run(
        &mut worker,
        foreground(1, "printf out; printf err >&2; exit 7", 1000),
    )
    .await;
    let ordinary = run(
        &mut worker,
        Operation::Bash(bash("printf out; printf err >&2; exit 7")),
    )
    .await;
    let without_duration = |result| {
        let mut value = serde_json::to_value(result).unwrap();
        value.as_object_mut().unwrap().remove("duration_ms");
        value
    };
    assert_eq!(without_duration(short), without_duration(ordinary));
    assert!(
        matches!(request(&mut worker, JobRequest::List).await, ToolResult::Jobs { jobs } if jobs.is_empty())
    );
    let command = start(1, "printf x >> runs; exit 7");
    request(&mut worker, command.clone()).await;
    let ToolResult::JobOutput {
        status: finished, ..
    } = request(&mut worker, poll(1, JobCursor::default())).await
    else {
        panic!()
    };
    assert_eq!(finished.state, JobState::Exited { code: 7 });
    let retried = status(&request(&mut worker, command.clone()).await);
    assert_eq!(retried, finished);
    assert_eq!(
        request(&mut worker, start(1, "true")).await,
        ToolResult::JobError {
            error: JobError::JobIdConflict
        }
    );
    assert_eq!(
        request(&mut worker, JobRequest::Stop { id: id(2) }).await,
        ToolResult::JobError {
            error: JobError::UnknownJob
        }
    );
    for n in 2..=32 {
        request(&mut worker, start(n, "true")).await;
        let ToolResult::JobOutput { status, .. } =
            request(&mut worker, poll(n, JobCursor::default())).await
        else {
            panic!()
        };
        assert_eq!(status.state, JobState::Exited { code: 0 });
    }
    assert_eq!(
        request(&mut worker, start(33, "true")).await,
        ToolResult::JobError {
            error: JobError::LeaseLimit { limit: 32 }
        }
    );
    let refused = run(&mut worker, foreground(33, "exec sleep 5", 100)).await;
    assert!(
        matches!(
            refused,
            ToolResult::Bash {
                status: BashStatus::TimedOut,
                promotion_error: Some(JobError::LeaseLimit { limit: 32 }),
                ..
            }
        ),
        "{refused:?}"
    );
    assert_eq!(status(&request(&mut worker, command).await), finished);
    assert_eq!(std::fs::read(file).unwrap(), b"x");
}

#[tokio::test]
async fn polling_pages_both_streams_and_counts_bytes_drained_past_the_cap() {
    let root = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let resume = workspace.path().join("resume");
    let starts = workspace.path().join("starts");
    let (mut worker, _runner) = FakeLauncher::launch_with(
        child::diagnostic,
        limits(),
        Duration::from_secs(30),
        workspace,
        Some(root.path().to_owned()),
        None,
    )
    .attach(3 * MAX_CAPTURE_BYTES)
    .await;
    let command = "printf x >> starts; printf prefix:; printf before >&2
        yes é | tr -d '\n' | head -c 2097152; printf edge
        while [[ ! -e resume && $SECONDS -lt 4 ]]; do :; done
        printf suffix; printf done >&2";
    let before = worker.remaining_output_budget();
    let first = run(&mut worker, foreground(1, command, 500)).await;
    assert_eq!(
        before - worker.remaining_output_budget(),
        serde_json::to_vec(&first).unwrap().len()
    );
    std::fs::write(resume, []).unwrap();
    let mut page = Some(first);
    let mut cursor = JobCursor::default();
    let mut received = [Vec::new(), Vec::new()];
    let mut skipped = 0;
    loop {
        let ToolResult::JobOutput {
            status,
            stdout,
            stderr,
            cursor: next,
        } = (match page.take() {
            Some(first) => first,
            None => request(&mut worker, poll(1, cursor)).await,
        })
        else {
            panic!("expected a job output page")
        };
        if cursor == JobCursor::default() {
            assert_eq!(status.state, JobState::Running);
            assert!(
                stdout
                    .data
                    .as_ref()
                    .is_some_and(|data| data.as_bytes().starts_with(b"prefix"))
            );
            assert_eq!(stderr.data.as_ref().unwrap().as_bytes(), b"before");
        }
        skipped += stdout.skipped_bytes;
        assert_eq!(stderr.skipped_bytes, 0);
        for (bytes, stream) in received.iter_mut().zip([&stdout, &stderr]) {
            if let Some(chunk) = &stream.data {
                bytes.extend_from_slice(chunk.as_bytes());
            }
        }
        cursor = next;
        if status.state != JobState::Running
            && next.stdout == stdout.observed_bytes
            && next.stderr == stderr.observed_bytes
        {
            assert_eq!(status.state, JobState::Exited { code: 0 });
            // The cap falls inside a two-byte character.
            let saved =
                std::fs::read_to_string(root.path().join(stdout.saved_path.unwrap())).unwrap();
            assert_eq!(saved.as_bytes(), &received[0][..MAX_CAPTURE_BYTES - 1]);
            break;
        }
    }
    assert!(skipped > 0);
    assert_eq!(received[0].len() as u64 + skipped, 2_097_169);
    assert!(received[0].starts_with(b"prefix"));
    assert!(received[0].ends_with(b"edgesuffix"));
    assert_eq!(received[1], b"beforedone");
    assert_eq!(std::fs::read(starts).unwrap(), b"x");
    let ToolResult::JobOutput {
        stdout,
        stderr,
        cursor: next,
        ..
    } = request(&mut worker, poll(1, cursor)).await
    else {
        panic!()
    };
    assert_eq!(next, cursor);
    assert!(stdout.data.is_none() && stderr.data.is_none());
    assert_eq!(stdout.skipped_bytes, 0);
}

#[tokio::test]
async fn cancelling_an_accepted_poll_leaves_the_job_running() {
    let workspace = tempfile::tempdir().unwrap();
    let resume = workspace.path().join("resume");
    let (mut worker, runner) = FakeLauncher::launch_with(
        child::diagnostic,
        limits(),
        Duration::from_secs(10),
        workspace,
        None,
        None,
    )
    .raw()
    .await;
    for (operation_id, request) in [
        (1, start(1, "while [[ ! -e resume ]]; do :; done; exit 19")),
        (2, poll(1, JobCursor::default())),
        (3, poll(1, JobCursor::default())),
    ] {
        worker
            .send(ClientMessage::Execute {
                operation_id,
                operation: Operation::Job(request),
                timeout_ms: 4000,
                max_output_bytes: 4096,
            })
            .await;
        assert!(matches!(
            worker.receive().await,
            ServerMessage::Accepted { .. }
        ));
        if operation_id == 2 {
            worker
                .send(ClientMessage::Cancel {
                    operation_id,
                    reason: CancelReason::Cancelled,
                })
                .await;
        }
        let ServerMessage::Result { outcome, .. } = worker.receive().await else {
            panic!()
        };
        if operation_id == 2 {
            assert_eq!(outcome, OperationOutcome::Cancelled);
            std::fs::write(&resume, []).unwrap();
        } else if operation_id == 3 {
            let OperationOutcome::ReadOnly {
                result: ToolResult::JobOutput { status, .. },
            } = outcome
            else {
                panic!()
            };
            assert_eq!(status.state, JobState::Exited { code: 19 });
        } else {
            let OperationOutcome::Mutation { result } = outcome else {
                panic!()
            };
            assert_eq!(status(&result).state, JobState::Running);
        }
    }
    drop(worker);
    assert!(matches!(
        runner.await.unwrap(),
        Err(RunnerError::Wire(WireError::Disconnected))
    ));
}

#[tokio::test]
async fn lease_expiry_reaps_a_job_while_the_client_is_idle() {
    let (mut worker, runner) =
        FakeLauncher::launch_for(child::diagnostic, limits(), Duration::from_secs(2))
            .attach(MAX_CAPTURE_BYTES)
            .await;
    request(
        &mut worker,
        start(1, "trap '' TERM; printf %s $$; exec sleep 30"),
    )
    .await;
    let pid = running_pid(&mut worker, 1).await;
    let result = timeout(Duration::from_secs(4), runner)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            result,
            Err(RunnerError::Wire(
                WireError::Timeout | WireError::Disconnected
            ))
        ),
        "{result:?}"
    );
    let at_shutdown = test_kill_process(pid);
    if at_shutdown.is_ok() {
        timeout(Duration::from_secs(2), async {
            while test_kill_process(pid).is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(at_shutdown, Err(Errno::SRCH));
}

#[tokio::test]
async fn job_end_states_are_stable_and_a_rejected_start_names_its_cause() {
    let (mut worker, _runner) = FakeLauncher::launch(child::diagnostic, limits())
        .attach(MAX_CAPTURE_BYTES)
        .await;
    let hard = run(
        &mut worker,
        Operation::BashOrJob {
            id: id(1),
            bash: Bash {
                timeout_ms: Some(150),
                ..bash("exec sleep 5")
            },
            wait_ms: 50,
        },
    )
    .await;
    let empty = request(&mut worker, JobRequest::List).await;
    if matches!(hard, ToolResult::JobOutput { .. }) {
        request(&mut worker, JobRequest::Stop { id: id(1) }).await;
    }
    assert!(
        matches!(
            hard,
            ToolResult::Bash {
                status: BashStatus::TimedOut,
                promotion_error: None,
                ..
            }
        ),
        "{hard:?}"
    );
    assert!(matches!(empty, ToolResult::Jobs { jobs } if jobs.is_empty()));
    for (n, command, ms, expected) in [
        (1, "exec sleep 30", 150, JobState::TimedOut),
        (2, "kill -KILL $$", 3000, JobState::Signalled { signal: 9 }),
    ] {
        let mut input = bash(command);
        input.timeout_ms = Some(ms);
        request(
            &mut worker,
            JobRequest::Start {
                id: id(n),
                bash: input,
            },
        )
        .await;
        let ToolResult::JobOutput {
            status: finished, ..
        } = request(&mut worker, poll(n, JobCursor::default())).await
        else {
            panic!()
        };
        assert_eq!(finished.state, expected);
        assert_eq!(finished.remaining_ms, 0);
        assert_eq!(
            status(&request(&mut worker, JobRequest::Stop { id: id(n) }).await),
            finished
        );
    }
    for (cwd, timeout_ms, code) in [
        ("missing", Some(3000), ErrorCode::NotFound),
        (".", Some(0), ErrorCode::InvalidTimeout),
        (".", None, ErrorCode::InvalidTimeout),
    ] {
        let mut input = bash("true");
        input.cwd = WorkspacePath::try_from(cwd.to_owned()).unwrap();
        input.timeout_ms = timeout_ms;
        assert_eq!(
            request(
                &mut worker,
                JobRequest::Start {
                    id: id(3),
                    bash: input
                }
            )
            .await,
            ToolResult::Error { code }
        );
    }
    let accepted = request(&mut worker, start(3, "sleep 30")).await;
    assert_eq!(status(&accepted).state, JobState::Running);
}

#[tokio::test]
async fn cancel_crossing_promotion_then_disconnect_reaps_the_same_process() {
    let (mut worker, runner) = FakeLauncher::launch(child::diagnostic, limits())
        .raw()
        .await;
    worker
        .send(ClientMessage::Execute {
            operation_id: 1,
            operation: foreground(1, "printf %s $$; exec sleep 5", 300),
            timeout_ms: 4000,
            max_output_bytes: 4096,
        })
        .await;
    assert!(matches!(
        worker.receive().await,
        ServerMessage::Accepted { .. }
    ));
    let ServerMessage::Result {
        outcome:
            OperationOutcome::Mutation {
                result: ToolResult::JobOutput { stdout, .. },
            },
        ..
    } = worker.receive().await
    else {
        panic!("missing promotion")
    };
    let pid = Pid::from_raw(
        std::str::from_utf8(stdout.data.unwrap().as_bytes())
            .unwrap()
            .parse()
            .unwrap(),
    )
    .unwrap();
    worker
        .send(ClientMessage::Cancel {
            operation_id: 1,
            reason: CancelReason::Cancelled,
        })
        .await;
    worker
        .send(ClientMessage::Execute {
            operation_id: 2,
            operation: Operation::Job(JobRequest::List),
            timeout_ms: 2000,
            max_output_bytes: 4096,
        })
        .await;
    assert!(matches!(
        worker.receive().await,
        ServerMessage::Accepted { .. }
    ));
    let list = worker.receive().await;
    let live = test_kill_process(pid);
    drop(worker);
    let result = timeout(Duration::from_secs(3), runner)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(test_kill_process(pid), Err(Errno::SRCH));
    assert!(live.is_ok());
    let ServerMessage::Result {
        outcome:
            OperationOutcome::ReadOnly {
                result: ToolResult::Jobs { jobs },
            },
        ..
    } = list
    else {
        panic!("expected the job list")
    };
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].id, id(1));
    assert_eq!(jobs[0].state, JobState::Running);
    assert!(matches!(
        result,
        Err(RunnerError::Wire(WireError::Disconnected))
    ));
}

#[tokio::test]
async fn promotion_with_only_room_for_metadata_leaves_output_unread_and_stop_available() {
    let (mut worker, runner) = FakeLauncher::launch(child::diagnostic, limits())
        .attach(512)
        .await;
    let reply = run(
        &mut worker,
        foreground(1, "printf early; exec sleep 5", 300),
    )
    .await;
    let remaining = worker.remaining_output_budget();
    let stopped = request(&mut worker, JobRequest::Stop { id: id(1) }).await;
    let page = request(&mut worker, poll(1, JobCursor::default())).await;
    drop(worker);
    assert!(matches!(
        runner.await.unwrap(),
        Err(RunnerError::Wire(WireError::Disconnected))
    ));
    assert!(remaining < patina_execution::box_tools::MIN_PAGE_BYTES);
    let ToolResult::JobOutput { cursor, stdout, .. } = reply else {
        panic!("expected a promotion")
    };
    assert_eq!(cursor, JobCursor::default());
    assert_eq!(stdout.observed_bytes, 5);
    assert_eq!(status(&stopped).state, JobState::Stopped);
    let ToolResult::JobOutput { stdout, .. } = page else {
        panic!("expected unread output")
    };
    assert_eq!(stdout.data.unwrap().as_bytes(), b"early");
}
