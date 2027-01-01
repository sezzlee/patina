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
    assert_eq!(
        before - worker.remaining_output_budget(),
        serde_json::to_vec(&result).unwrap().len()
    );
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
    let foreground = worker
        .execute(
            Operation::Bash(bash("exit 23")),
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
    assert_eq!(status(&request(&mut worker, command).await), finished);
    assert_eq!(std::fs::read(file).unwrap(), b"x");
}

#[tokio::test]
async fn polling_pages_both_streams_and_counts_bytes_drained_past_the_cap() {
    let root = tempfile::tempdir().unwrap();
    let (mut worker, _runner) = FakeLauncher::launch_with(
        child::diagnostic,
        limits(),
        Duration::from_secs(30),
        tempfile::tempdir().unwrap(),
        Some(root.path().to_owned()),
        None,
    )
    .attach(3 * MAX_CAPTURE_BYTES)
    .await;
    request(
        &mut worker,
        start(
            1,
            "printf prefix; head -c 2097152 /dev/zero; printf suffix; printf done >&2",
        ),
    )
    .await;
    let mut cursor = JobCursor::default();
    let mut received = [Vec::new(), Vec::new()];
    let mut skipped = 0;
    loop {
        let ToolResult::JobOutput {
            status,
            stdout,
            stderr,
            cursor: next,
        } = request(&mut worker, poll(1, cursor)).await
        else {
            panic!()
        };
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
            assert_eq!(
                std::fs::read(root.path().join(stdout.saved_path.unwrap())).unwrap(),
                received[0][..MAX_CAPTURE_BYTES]
            );
            break;
        }
    }
    assert!(skipped > 0);
    assert_eq!(received[0].len() as u64 + skipped, 2_097_164);
    assert!(received[0].starts_with(b"prefix"));
    assert!(received[0].ends_with(b"suffix"));
    assert_eq!(received[1], b"done");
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
