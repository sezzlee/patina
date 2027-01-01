use patina_execution::{
    box_tools::{Bash, BashStatus, ToolResult, WorkspacePath},
    jobs::{JobCursor, JobId, JobRequest, JobState},
};
use rustix::{
    io::Errno,
    process::{Pid, Signal, kill_process, test_kill_process},
};
use tokio::process::Child;

use super::*;

async fn launch() -> (Child, Client) {
    let limits = Limits {
        kill_grace: Duration::from_millis(50),
        ..Limits::default()
    };
    let lease = LeaseIdentity {
        launcher_incarnation: Uuid::new_v4(),
        lease_id: Uuid::new_v4(),
        application_id: Uuid::new_v4(),
        run_id: Uuid::new_v4(),
        fence: 1,
    };
    let mut runner = Command::new(env!("CARGO_BIN_EXE_patina-runner"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = runner.stdin.take().unwrap();
    let token = LeaseToken::new([3; 32]);
    Bootstrap {
        socket: None,
        lease,
        token: token.clone(),
        lease_ms: 20000,
        limits,
    }
    .write(&mut input)
    .await
    .unwrap();
    let stream = join(runner.stdout.take().unwrap(), input);
    let worker = Client::attach(
        stream,
        lease,
        token,
        Instant::now() + Duration::from_secs(20),
        limits,
        128 * 1024,
    )
    .await
    .unwrap();
    (runner, worker)
}

fn bash(command: &str) -> Bash {
    Bash {
        command: command.to_owned(),
        cwd: WorkspacePath::default(),
        timeout_ms: Some(15000),
    }
}

async fn execute(worker: &mut Client, operation: Operation) -> ToolResult {
    let output = worker
        .execute(
            operation,
            Instant::now() + Duration::from_secs(5),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    match output.outcome {
        OperationOutcome::ReadOnly { result } | OperationOutcome::Mutation { result } => result,
        other => panic!("unexpected outcome {other:?}"),
    }
}

async fn start(worker: &mut Client, id: JobId, command: &str) -> Pid {
    let result = execute(
        worker,
        Operation::Job(JobRequest::Start {
            id,
            bash: bash(command),
        }),
    )
    .await;
    assert!(matches!(result,ToolResult::Job{status} if status.state==JobState::Running));
    let result = execute(
        worker,
        Operation::Job(JobRequest::Poll {
            id,
            cursor: JobCursor::default(),
            wait_ms: 3000,
        }),
    )
    .await;
    let ToolResult::JobOutput { stdout, .. } = result else {
        panic!()
    };
    let data = stdout.data.unwrap();
    Pid::from_raw(
        std::str::from_utf8(data.as_bytes())
            .unwrap()
            .trim()
            .parse()
            .unwrap(),
    )
    .unwrap()
}

const ESCAPE: &str = r#"if kill -0 "$PPID" 2>/dev/null; then exit 1; fi
setsid bash -c 'trap "" TERM; printf "%s\n" "$$"; exec sleep 30' & wait"#;

#[tokio::test]
async fn escaped_children_belong_to_their_job_through_exit_stop_and_disconnect() {
    let (runner, mut worker) = launch().await;
    let id = JobId(Uuid::new_v4());
    let live = start(&mut worker, id, ESCAPE).await;
    let result = execute(&mut worker, Operation::Bash(bash("exit 17"))).await;
    assert!(matches!(
        result,
        ToolResult::Bash {
            status: BashStatus::Exited,
            exit_code: Some(17),
            ..
        }
    ));
    assert!(test_kill_process(live).is_ok());

    let second = JobId(Uuid::new_v4());
    let orphan = start(
        &mut worker,
        second,
        r#"read -r pid < <(setsid bash -c 'printf "%s\n" "$$"; exec sleep 30'); printf %s "$pid""#,
    )
    .await;
    let result = execute(
        &mut worker,
        Operation::Job(JobRequest::Poll {
            id: second,
            cursor: JobCursor {
                stdout: orphan.as_raw_pid().to_string().len() as u64,
                stderr: 0,
            },
            wait_ms: 3000,
        }),
    )
    .await;
    assert!(
        matches!(result,ToolResult::JobOutput{status,..} if status.state==JobState::Exited{code:0})
    );
    assert_eq!(test_kill_process(orphan), Err(Errno::SRCH));
    assert!(test_kill_process(live).is_ok());
    let result = execute(&mut worker, Operation::Job(JobRequest::Stop { id })).await;
    assert!(matches!(result,ToolResult::Job{status} if status.state==JobState::Stopped));
    assert_eq!(test_kill_process(live), Err(Errno::SRCH));
    let promoted = JobId(Uuid::new_v4());
    let result = execute(
        &mut worker,
        Operation::BashOrJob {
            id: promoted,
            bash: Bash {
                timeout_ms: None,
                ..bash(ESCAPE)
            },
            wait_ms: 500,
        },
    )
    .await;
    let ToolResult::JobOutput { status, stdout, .. } = result else {
        panic!("missing promotion")
    };
    assert_eq!(status.id, promoted);
    let data = stdout.data.unwrap();
    let last = Pid::from_raw(
        std::str::from_utf8(data.as_bytes())
            .unwrap()
            .trim()
            .parse()
            .unwrap(),
    )
    .unwrap();
    assert!(test_kill_process(last).is_ok());
    let listed = execute(&mut worker, Operation::Job(JobRequest::List)).await;
    assert!(
        matches!(listed,ToolResult::Jobs{jobs} if jobs.iter().any(|j| j.id==promoted && j.state==JobState::Running))
    );
    assert!(test_kill_process(last).is_ok());
    drop(worker);
    let output = timeout(Duration::from_secs(5), runner.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(test_kill_process(last), Err(Errno::SRCH));
}

#[tokio::test]
async fn supervisor_death_revokes_the_lease_and_reaps_the_orphan() {
    let (runner, mut worker) = launch().await;
    let orphan = start(&mut worker, JobId(Uuid::new_v4()), ESCAPE).await;
    // The supervisor is the runner's only direct child.
    let pid = runner.id().unwrap();
    let children = std::fs::read_to_string(format!("/proc/{pid}/task/{pid}/children")).unwrap();
    let supervisor = Pid::from_raw(children.trim().parse().unwrap()).unwrap();
    kill_process(supervisor, Signal::KILL).unwrap();
    let output = timeout(Duration::from_secs(5), runner.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Cleanup"));
    assert_eq!(test_kill_process(orphan), Err(Errno::SRCH));
    drop(worker);
}

#[tokio::test]
async fn foreground_exit_and_timeout_reap_other_groups_without_touching_a_job() {
    let (runner, mut worker) = launch().await;
    let live = start(&mut worker, JobId(Uuid::new_v4()), ESCAPE).await;
    for (command, timeout_ms, expected) in [
        (
            r#"set -m; sleep 100 & printf '%s' "$!""#,
            None,
            BashStatus::Exited,
        ),
        (
            r#"setsid bash -c 'trap "" TERM; sleep 100 & printf "%s" "$!"; wait' & wait"#,
            Some(1000),
            BashStatus::TimedOut,
        ),
        (
            r"exec perl -e '$| = 1; my $other = fork;
                if (!$other) { setpgrp(0, 0); sleep 100; exit }
                select(undef, undef, undef, 0.2);
                setpgrp(0, $other) or exit 3;
                print $$; sleep 100'",
            Some(1000),
            BashStatus::TimedOut,
        ),
    ] {
        let mut input = bash(command);
        input.timeout_ms = timeout_ms;
        let ToolResult::Bash { status, stdout, .. } =
            execute(&mut worker, Operation::Bash(input)).await
        else {
            panic!()
        };
        assert_eq!(status, expected);
        let pid = Pid::from_raw(stdout.preview.parse().unwrap()).unwrap();
        assert_eq!(test_kill_process(pid), Err(Errno::SRCH));
        assert!(test_kill_process(live).is_ok());
    }
    let runner_pid = Pid::from_raw(i32::try_from(runner.id().unwrap()).unwrap()).unwrap();
    kill_process(runner_pid, Signal::TERM).unwrap();
    let output = timeout(Duration::from_secs(5), runner.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(test_kill_process(live), Err(Errno::SRCH));
}
