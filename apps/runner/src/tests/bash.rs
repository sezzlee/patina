use std::fs;

use patina_execution::box_tools::{
    BASH_COMMAND_BYTES, BASH_MAX_TIMEOUT_MS, BASH_PREVIEW_BYTES, Bash, BashStatus, BashStream,
    ErrorCode, ToolResult, WorkspacePath,
};
use rustix::{
    io::Errno,
    process::{Pid, test_kill_process},
};
use serde_json::json;

use super::*;

fn bash(command: impl Into<String>, timeout_ms: Option<u64>) -> Bash {
    Bash {
        command: command.into(),
        cwd: WorkspacePath::default(),
        timeout_ms,
    }
}

async fn execute(worker: &mut Client, input: Bash) -> ToolResult {
    let output = worker
        .execute(
            Operation::Bash(input),
            Instant::now() + Duration::from_secs(4),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    unpack(output.outcome)
}

fn unpack(outcome: OperationOutcome) -> ToolResult {
    let OperationOutcome::Mutation { result } = outcome else {
        panic!("expected Bash mutation result, got {outcome:?}");
    };
    result
}

fn streams(result: ToolResult, expected: BashStatus) -> (BashStream, BashStream) {
    let ToolResult::Bash {
        status,
        stdout,
        stderr,
        ..
    } = result
    else {
        panic!("expected Bash result");
    };
    assert_eq!(status, expected);
    (stdout, stderr)
}

#[tokio::test]
async fn bash_preserves_streams_and_exit_status() {
    let (mut worker, _runner) = FakeLauncher::launch(child::diagnostic, limits())
        .attach(128 * 1024)
        .await;
    let success = execute(&mut worker, bash("printf out; printf err >&2", None)).await;
    assert!(matches!(
        success,
        ToolResult::Bash {
            exit_code: Some(0),
            signal: None,
            ..
        }
    ));
    let (stdout, stderr) = streams(success, BashStatus::Exited);
    for (stream, expected) in [(stdout, "out"), (stderr, "err")] {
        assert_eq!(stream.preview, expected);
        assert_eq!((stream.observed_bytes, stream.stored_bytes), (3, 3));
        assert!(stream.capture_complete);
        assert!(!stream.preview_truncated);
    }
    let result = execute(&mut worker, bash("exit 23", None)).await;
    assert!(matches!(
        result,
        ToolResult::Bash {
            status: BashStatus::Exited,
            exit_code: Some(23),
            signal: None,
            ..
        }
    ));
    let result = execute(&mut worker, bash("kill -TERM $$", None)).await;
    assert!(matches!(
        result,
        ToolResult::Bash {
            status: BashStatus::Signalled,
            exit_code: None,
            signal: Some(15),
            ..
        }
    ));
}

#[tokio::test]
async fn bash_checks_cwd_and_command_limits() {
    let (mut worker, _runner) = FakeLauncher::launch(child::diagnostic, limits())
        .attach(128 * 1024)
        .await;
    for path in ["/", "../outside", "some/../outside"] {
        assert!(serde_json::from_value::<Bash>(json!({"cwd":path,"command":"pwd"})).is_err());
    }
    assert_eq!(bash("", None).timeout(), Duration::from_secs(30));
    assert_eq!(
        bash("", Some(u64::MAX)).timeout(),
        Duration::from_millis(BASH_MAX_TIMEOUT_MS)
    );
    assert_eq!(
        execute(
            &mut worker,
            bash("é".repeat(BASH_COMMAND_BYTES / 2 + 1), None)
        )
        .await,
        ToolResult::Error {
            code: ErrorCode::InvalidCommand
        }
    );
    let (stdout, _) = streams(
        execute(
            &mut worker,
            bash("mkdir actual; ln -s actual link; touch entry", None),
        )
        .await,
        BashStatus::Exited,
    );
    assert!(stdout.capture_complete);
    for cwd in ["link", "link/descendant", "entry", "missing"] {
        let mut input = bash("printf should-not-run", None);
        input.cwd = cwd.to_owned().try_into().unwrap();
        assert!(matches!(
            execute(&mut worker, input).await,
            ToolResult::Error {
                code: ErrorCode::InvalidPath | ErrorCode::NotDirectory | ErrorCode::NotFound
            }
        ));
    }
    let mut input = bash(r#"printf '%s' "$PWD""#, None);
    input.cwd = "actual".to_owned().try_into().unwrap();
    let (stdout, _) = streams(execute(&mut worker, input).await, BashStatus::Exited);
    assert!(stdout.preview.ends_with("/actual"));
}

#[tokio::test]
async fn bash_caps_output_to_head_and_tail_and_reports_coverage_per_stream() {
    let (mut worker, _runner) = FakeLauncher::launch(child::diagnostic, limits())
        .attach(128 * 1024)
        .await;
    let (stdout, stderr) = streams(
        execute(
            &mut worker,
            bash(
                "printf HEAD; printf '%20000s' ''; printf TAIL; printf '%21000s' y >&2",
                None,
            ),
        )
        .await,
        BashStatus::Exited,
    );
    assert_eq!(
        (stdout.observed_bytes, stderr.observed_bytes),
        (20_008, 21_000)
    );
    assert!(stdout.preview.len() + stderr.preview.len() <= BASH_PREVIEW_BYTES);
    assert!(stdout.preview.starts_with("HEAD"));
    assert!(stdout.preview.ends_with("TAIL"));
    for stream in [stdout, stderr] {
        assert!(stream.preview_truncated);
        assert!(!stream.capture_complete);
        assert_eq!(stream.saved_path, None);
        let omitted = stream.observed_bytes - stream.stored_bytes as u64;
        assert!(
            stream
                .preview
                .contains(&format!("\n[... {omitted} bytes omitted. ...]\n"))
        );
    }
    let bounded = worker
        .execute_bounded(
            Operation::Bash(bash(
                r"printf '%1000s' x | tr ' ' '\000'; printf ok >&2",
                None,
            )),
            Instant::now() + Duration::from_secs(4),
            &CancellationToken::new(),
            512,
        )
        .await
        .unwrap();
    let (stdout, stderr) = streams(unpack(bounded.outcome), BashStatus::Exited);
    assert_eq!(stdout.observed_bytes, 1000);
    assert!(stdout.preview_truncated);
    assert!(!stdout.capture_complete);
    assert_eq!(stderr.preview, "ok");
    assert!(stderr.capture_complete);
    assert!(!stderr.preview_truncated);
}

#[tokio::test]
async fn bash_isolates_the_environment_and_cleans_up_children() {
    const MARKER: &str = "PATINA_TEST_BASH_PARENT";
    if std::env::var_os(MARKER).is_none() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::bash::bash_isolates_the_environment_and_cleans_up_children",
            ])
            .env(MARKER, "private-parent-value")
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        return;
    }
    #[cfg(target_os = "linux")]
    rustix::process::set_child_subreaper(Some(Pid::INIT)).unwrap();
    let (mut worker, _runner) = FakeLauncher::launch(child::diagnostic, limits())
        .attach(128 * 1024)
        .await;
    let (stdout, _) = streams(execute(&mut worker, bash(
        r#"if read -r unwanted; then exit 1; fi; printf '%s\n%s\n%s\n%s\n' "$PATINA_TEST_BASH_PARENT" "$HOME" "$LANG" "$TERM"; export PRIVATE_SHELL_STATE=1"#,
        None,
    )).await, BashStatus::Exited);
    assert_eq!(stdout.preview, "\n/home/run\nC.UTF-8\ndumb\n");
    let (stdout, _) = streams(
        execute(
            &mut worker,
            bash(r#"printf '%s' "$PRIVATE_SHELL_STATE""#, None),
        )
        .await,
        BashStatus::Exited,
    );
    assert!(stdout.preview.is_empty());

    for (command, outer_timeout, timeout_ms, status) in [
        (
            r#"sleep 100 >/dev/null 2>&1 & printf '%s' "$!"; exit 0"#,
            Duration::from_secs(4),
            None,
            BashStatus::Exited,
        ),
        (
            r#"trap '' TERM; sleep 100 & printf '%s' "$!"; wait"#,
            Duration::from_secs(4),
            Some(200),
            BashStatus::TimedOut,
        ),
        (
            r#"sleep 100 & printf '%s' "$!"; wait"#,
            Duration::from_millis(200),
            Some(BASH_MAX_TIMEOUT_MS),
            BashStatus::TimedOut,
        ),
    ] {
        let output = worker
            .execute(
                Operation::Bash(bash(command, timeout_ms)),
                Instant::now() + outer_timeout,
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        let (stdout, _) = streams(unpack(output.outcome), status);
        assert_stopped(&stdout.preview);
    }

    let temp = tempfile::tempdir().unwrap();
    let pid_file = temp.path().join("background-pid");
    assert_cancel_reaps_child(&mut worker, &pid_file).await;

    #[cfg(target_os = "linux")]
    detached_child_makes_operation_uncertain(&mut worker, &pid_file).await;
}

async fn assert_cancel_reaps_child(worker: &mut Client, pid_file: &std::path::Path) {
    let command = format!(
        r#"sleep 100 & printf '%s' "$!" > '{}'; wait"#,
        pid_file.display()
    );
    let cancellation = CancellationToken::new();
    let call = worker.execute(
        Operation::Bash(bash(command, None)),
        Instant::now() + Duration::from_secs(4),
        &cancellation,
    );
    let cancel = async {
        let pid = timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(pid) = fs::read_to_string(pid_file)
                    && pid.parse::<i32>().is_ok()
                {
                    break pid;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        cancellation.cancel();
        pid
    };
    let (output, pid) = tokio::join!(call, cancel);
    streams(unpack(output.unwrap().outcome), BashStatus::Cancelled);
    assert_stopped(&pid);
}

fn assert_stopped(pid: &str) {
    let pid = Pid::from_raw(pid.parse().unwrap()).unwrap();
    assert_eq!(test_kill_process(pid), Err(Errno::SRCH));
}

#[cfg(target_os = "linux")]
async fn detached_child_makes_operation_uncertain(worker: &mut Client, pid_file: &std::path::Path) {
    use rustix::process::{Signal, WaitOptions, kill_process, waitpid};
    fs::remove_file(pid_file).unwrap();
    let command = format!(
        r#"set -m; sleep 100 </dev/null >/dev/null 2>&1 & printf '%s' "$!" > '{}'"#,
        pid_file.display()
    );
    let result = worker
        .execute(
            Operation::Bash(bash(command, None)),
            Instant::now() + Duration::from_secs(4),
            &CancellationToken::new(),
        )
        .await;
    let pid: i32 = fs::read_to_string(pid_file).unwrap().parse().unwrap();
    let pid = Pid::from_raw(pid).unwrap();
    let _ = kill_process(pid, Signal::KILL);
    waitpid(Some(pid), WaitOptions::empty()).unwrap();
    assert!(matches!(result, Err(ClientError::UnknownOutcome { .. })));
}
