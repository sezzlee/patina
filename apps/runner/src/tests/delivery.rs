use std::{
    fs,
    os::unix::fs::{MetadataExt as _, PermissionsExt as _, symlink},
    path::Path,
    time::Duration,
};

use patina_execution::{
    Client, ClientMessage, MAX_CHUNK_BYTES, MAX_RESULT_BYTES, Operation, OperationOutcome,
    OutputChunk, RESULTS_DIRECTORY, ServerMessage,
    box_tools::{Bash, Edit, Glob, Grep, Read, ToolResult, WorkspacePath, Write},
    skill,
};
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{FakeLauncher, child, limits};

fn launch(results: &Path, agent: Option<crate::workspace::Agent>) -> FakeLauncher {
    let workspace = tempfile::tempdir().unwrap();
    #[cfg(target_os = "linux")]
    if let Some(agent) = agent {
        rustix::fs::chown(
            workspace.path(),
            Some(rustix::process::Uid::from_raw(agent.uid)),
            Some(rustix::process::Gid::from_raw(agent.gid)),
        )
        .unwrap();
    }
    FakeLauncher::launch_with(
        child::diagnostic,
        limits(),
        Duration::from_secs(20),
        workspace,
        Some(results.to_owned()),
        agent,
    )
}

#[tokio::test]
async fn skill_install_is_atomic_idempotent_and_read_only() {
    let root = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    fs::create_dir_all(workspace.path().join("@skills/invoice/scripts")).unwrap();
    fs::write(
        workspace.path().join("@skills/invoice/scripts/check.sh"),
        "legacy collision",
    )
    .unwrap();
    fs::write(workspace.path().join("@skills/legacy.txt"), "old notes").unwrap();
    let fake = FakeLauncher::launch_with(
        child::diagnostic,
        limits(),
        Duration::from_secs(20),
        workspace,
        Some(root.path().to_owned()),
        None,
    );
    let deadline = fake.deadline;
    let (mut client, runner) = fake.attach(128 * 1024).await;
    let cancel = CancellationToken::new();
    let script = b"printf '%s\\n' skill-ready\n".to_vec();
    let file = skill::SkillFile {
        name: "invoice".into(),
        path: "scripts/check.sh".into(),
        size_bytes: script.len(),
        sha256: Sha256::digest(&script).into(),
    };
    assert_plugin_skill(&mut client, root.path(), deadline, &cancel, &file, &script).await;
    let path = root.path().join("skills/invoice/scripts/check.sh");
    let mut wrong_digest = file.clone();
    wrong_digest.sha256 = [0; 32];
    let output = client
        .install_skill_file(wrong_digest, script.clone(), deadline, &cancel)
        .await
        .unwrap();
    assert_eq!(output.outcome, OperationOutcome::ResultFailed);
    assert!(!path.exists());
    let output = client
        .install_skill_file(file.clone(), script.clone(), deadline, &cancel)
        .await
        .unwrap();
    assert_eq!(output.outcome, OperationOutcome::ResultDelivered);
    assert_eq!(fs::read(&path).unwrap(), script);
    let metadata = fs::metadata(&path).unwrap();
    assert_eq!(metadata.mode() & 0o777, 0o444);
    assert_eq!(metadata.uid(), rustix::process::geteuid().as_raw());
    for directory in ["skills", "skills/invoice", "skills/invoice/scripts"] {
        let metadata = fs::metadata(root.path().join(directory)).unwrap();
        assert_eq!(metadata.mode() & 0o777, 0o555);
        assert_eq!(metadata.uid(), rustix::process::geteuid().as_raw());
    }
    let output = client
        .install_skill_file(file.clone(), script.clone(), deadline, &cancel)
        .await
        .unwrap();
    assert_eq!(output.outcome, OperationOutcome::ResultDelivered);
    assert_eq!(fs::metadata(&path).unwrap().ino(), metadata.ino());

    let invalid = skill::SkillFile {
        path: "../escaped".into(),
        ..file.clone()
    };
    assert!(
        client
            .install_skill_file(invalid, script.clone(), deadline, &cancel)
            .await
            .is_err()
    );
    let outside = root.path().join("outside");
    fs::create_dir(&outside).unwrap();
    let link = root.path().join("skills/invoice/link");
    fs::set_permissions(link.parent().unwrap(), fs::Permissions::from_mode(0o755)).unwrap();
    symlink(&outside, &link).unwrap();
    fs::set_permissions(link.parent().unwrap(), fs::Permissions::from_mode(0o555)).unwrap();
    let mut escaped = file.clone();
    escaped.path = "link/escaped".into();
    let output = client
        .install_skill_file(escaped, script, deadline, &cancel)
        .await
        .unwrap();
    assert_eq!(output.outcome, OperationOutcome::ResultFailed);
    assert!(!outside.join("escaped").exists());

    assert_empty_skill_file(&mut client, root.path(), deadline, &cancel).await;
    assert_skill_tools(&mut client, &path, deadline, &cancel).await;
    assert_legacy_skill_path(&mut client, deadline, &cancel).await;
    drop(client);
    let _ = runner.await.unwrap();
    assert!(!root.path().join("skills").exists());
}

async fn assert_empty_skill_file(
    client: &mut Client,
    root: &Path,
    deadline: Instant,
    cancel: &CancellationToken,
) {
    let empty = skill::SkillFile {
        name: "invoice".into(),
        path: "assets/empty".into(),
        size_bytes: 0,
        sha256: Sha256::digest([]).into(),
    };
    let output = client
        .install_skill_file(empty, Vec::new(), deadline, cancel)
        .await
        .unwrap();
    assert_eq!(output.outcome, OperationOutcome::ResultDelivered);
    assert_eq!(
        fs::metadata(root.join("skills/invoice/assets/empty"))
            .unwrap()
            .len(),
        0
    );
}
async fn assert_plugin_skill(
    client: &mut Client,
    root: &std::path::Path,
    deadline: Instant,
    cancel: &CancellationToken,
    file: &skill::SkillFile,
    script: &[u8],
) {
    let standalone = skill::SkillFile {
        name: "finance".into(),
        path: "invoice".into(),
        ..file.clone()
    };
    client
        .install_skill_file(standalone, script.to_vec(), deadline, cancel)
        .await
        .unwrap();
    let namespaced = skill::SkillFile {
        name: "finance:invoice".into(),
        ..file.clone()
    };
    client
        .install_skill_file(namespaced, script.to_vec(), deadline, cancel)
        .await
        .unwrap();
    assert_eq!(
        fs::read(root.join("skills/finance/invoice")).unwrap(),
        script
    );
    let read = Operation::Read(Read {
        path: "@skills/finance:invoice/scripts/check.sh"
            .to_owned()
            .try_into()
            .unwrap(),
        start_line: None,
        max_lines: None,
        cursor: None,
    });
    let output = client.execute(read, deadline, cancel).await.unwrap();
    assert!(matches!(output.outcome, OperationOutcome::ReadOnly {
        result: ToolResult::Read {lines,..}
    } if lines[0].text.contains("skill-ready")));
    assert_eq!(
        fs::read(root.join("skills/finance:invoice/scripts/check.sh")).unwrap(),
        script
    );
}
async fn assert_legacy_skill_path(
    client: &mut Client,
    deadline: Instant,
    cancel: &CancellationToken,
) {
    let legacy_path: WorkspacePath = "@skills/legacy.txt".to_owned().try_into().unwrap();
    let legacy = client
        .execute(
            Operation::Read(Read {
                path: legacy_path.clone(),
                start_line: None,
                max_lines: None,
                cursor: None,
            }),
            deadline,
            cancel,
        )
        .await
        .unwrap();
    assert!(
        matches!(legacy.outcome, OperationOutcome::ReadOnly { result: ToolResult::Read { lines, .. } } if lines[0].text == "old notes")
    );
    let write = client
        .execute(
            Operation::Write(Write {
                path: legacy_path,
                text: "overwrite".into(),
                expected_revision: None,
            }),
            deadline,
            cancel,
        )
        .await
        .unwrap();
    assert!(matches!(
        write.outcome,
        OperationOutcome::Mutation {
            result: ToolResult::Error {
                code: patina_execution::box_tools::ErrorCode::InvalidPath
            }
        }
    ));
}

async fn assert_skill_tools(
    client: &mut Client,
    installed_path: &Path,
    deadline: tokio::time::Instant,
    cancel: &CancellationToken,
) {
    let bash = Operation::Bash(Bash {
        command: format!("/bin/bash '{}'", installed_path.display()),
        cwd: WorkspacePath::default(),
        timeout_ms: None,
    });
    let output = client.execute(bash, deadline, cancel).await.unwrap();
    assert!(matches!(
        output.outcome,
        OperationOutcome::Mutation {
            result: ToolResult::Bash { exit_code: Some(0), stdout, .. }
        } if stdout.preview.trim() == "skill-ready"
    ));
    let path: WorkspacePath = "@skills/invoice/scripts/check.sh"
        .to_owned()
        .try_into()
        .unwrap();
    let read = Operation::Read(Read {
        path: path.clone(),
        start_line: None,
        max_lines: None,
        cursor: None,
    });
    let output = client.execute(read, deadline, cancel).await.unwrap();
    assert!(
        matches!(output.outcome, OperationOutcome::ReadOnly { result: ToolResult::Read { lines, .. } } if lines[0].text.contains("skill-ready"))
    );
    let grep = Operation::Grep(Grep {
        path: path.clone(),
        pattern: "skill-ready".into(),
        include: None,
        literal: true,
        cursor: None,
    });
    let output = client.execute(grep, deadline, cancel).await.unwrap();
    assert!(
        matches!(output.outcome, OperationOutcome::ReadOnly { result: ToolResult::Grep { matches, .. } } if matches.len() == 1)
    );
    let glob = Operation::Glob(Glob {
        path: "@skills/invoice".to_owned().try_into().unwrap(),
        pattern: "**/*.sh".into(),
        cursor: None,
    });
    let output = client.execute(glob, deadline, cancel).await.unwrap();
    assert!(
        matches!(output.outcome, OperationOutcome::ReadOnly { result: ToolResult::Glob { paths, .. } } if paths == [path.as_path().to_str().unwrap()])
    );
    let write = Operation::Write(Write {
        path,
        text: "overwrite".into(),
        expected_revision: None,
    });
    let output = client.execute(write, deadline, cancel).await.unwrap();
    assert!(matches!(
        output.outcome,
        OperationOutcome::Mutation {
            result: ToolResult::Error { .. }
        }
    ));
}

#[tokio::test]
async fn run_global_result_can_be_cached_under_the_same_name_on_a_new_lease() {
    let root = tempfile::tempdir().unwrap();
    let first = launch(root.path(), None);
    let run = first.identity.run_id;
    let deadline = first.deadline;
    let (mut client, runner) = first.attach(32 * 1024).await;
    client.use_run_operation_ids();
    let cancel = CancellationToken::new();
    let output = client
        .execute(
            Operation::Bash(Bash {
                command: "head -c 40000 /dev/zero | tr '\\000' x".to_owned(),
                cwd: WorkspacePath::default(),
                timeout_ms: None,
            }),
            deadline,
            &cancel,
        )
        .await
        .unwrap();
    let OperationOutcome::Mutation {
        result: ToolResult::Bash { stdout, .. },
    } = output.outcome
    else {
        panic!("expected a Bash result");
    };
    let name = patina_execution::run_result_filename(run, output.operation_id, "stdout");
    let path = format!("{RESULTS_DIRECTORY}/{name}");
    assert_eq!(stdout.saved_path.as_deref(), Some(path.as_str()));
    let fetched = client
        .execute(
            Operation::FetchResult { name: name.clone() },
            deadline,
            &cancel,
        )
        .await
        .unwrap();
    assert!(matches!(
        fetched.outcome,
        OperationOutcome::ResultFetched { .. }
    ));
    assert_eq!(fetched.stdout, vec![b'x'; 40_000]);
    drop(client);
    let _ = runner.await;

    let empty = tempfile::tempdir().unwrap();
    let next = launch(empty.path(), None);
    let deadline = next.deadline;
    let (mut client, runner) = next.attach(32 * 1024).await;
    let cached = client
        .cache_result(name, fetched.stdout, deadline, &cancel)
        .await
        .unwrap();
    assert_eq!(cached.outcome, OperationOutcome::ResultDelivered);
    assert_eq!(
        fs::read(empty.path().join(path)).unwrap(),
        vec![b'x'; 40_000]
    );
    drop(client);
    let _ = runner.await;
}

#[tokio::test]
async fn gateway_delivery_round_trip_is_read_only_and_lease_local() {
    let root = tempfile::tempdir().unwrap();
    let fake = launch(root.path(), None);
    let deadline = fake.deadline;
    let (mut client, runner) = fake.attach(32 * 1024).await;
    let cancel = CancellationToken::new();
    let data = format!(
        "[\"{}\",\n\"tail-marker\"]",
        "x".repeat(2 * MAX_CHUNK_BYTES)
    )
    .into_bytes();
    let output = client
        .deliver_result(data.clone(), deadline, &cancel)
        .await
        .unwrap();
    assert_eq!(output.outcome, OperationOutcome::ResultDelivered);
    assert_eq!(client.remaining_output_budget(), 32 * 1024);
    let path = client.result_path(output.operation_id);
    assert_eq!(fs::read(root.path().join(&path)).unwrap(), data);
    assert_eq!(
        fs::metadata(root.path().join(&path))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o444
    );
    let path = WorkspacePath::try_from(path).unwrap();
    let calls = [
        Operation::Read(Read {
            path: path.clone(),
            start_line: Some(2),
            max_lines: None,
            cursor: None,
        }),
        Operation::Grep(Grep {
            path: path.clone(),
            pattern: "tail-marker".into(),
            include: None,
            literal: true,
            cursor: None,
        }),
        Operation::Glob(Glob {
            path: RESULTS_DIRECTORY.to_owned().try_into().unwrap(),
            pattern: "**/*.json".into(),
            cursor: None,
        }),
        Operation::Write(Write {
            path: path.clone(),
            text: "overwrite".into(),
            expected_revision: None,
        }),
        Operation::Edit(Edit {
            path: path.clone(),
            old_string: "tail-marker".into(),
            new_string: "overwrite".into(),
            expected_revision: "unused".to_owned().into(),
            replace_all: false,
        }),
    ];
    for (index, operation) in calls.into_iter().enumerate() {
        let output = client.execute(operation, deadline, &cancel).await.unwrap();
        match (index, output.outcome) {
            (
                0,
                OperationOutcome::ReadOnly {
                    result: ToolResult::Read { lines, .. },
                },
            ) => {
                assert!(lines[0].text.contains("tail-marker"));
            }
            (
                1,
                OperationOutcome::ReadOnly {
                    result: ToolResult::Grep { matches, .. },
                },
            ) => assert_eq!(matches.len(), 1),
            (
                2,
                OperationOutcome::ReadOnly {
                    result: ToolResult::Glob { paths, .. },
                },
            ) => assert_eq!(paths.len(), 1),
            (
                3 | 4,
                OperationOutcome::Mutation {
                    result:
                        ToolResult::Error {
                            code: patina_execution::box_tools::ErrorCode::InvalidPath,
                        },
                },
            ) => {}
            (_, outcome) => panic!("unexpected result for call {index}: {outcome:?}"),
        }
    }
    assert_eq!(fs::read(root.path().join(path.as_path())).unwrap(), data);
    drop(client);
    let _ = runner.await.unwrap();
    assert!(fs::read_dir(root.path()).unwrap().next().is_none());

    let next = launch(root.path(), None);
    let deadline = next.deadline;
    let (mut client, runner) = next.attach(4096).await;
    let output = client
        .deliver_result(b"null".to_vec(), deadline, &cancel)
        .await
        .unwrap();
    assert_ne!(
        client.result_path(output.operation_id),
        path.as_path().to_str().unwrap()
    );
    let read = client
        .execute(
            Operation::Read(Read {
                path,
                start_line: None,
                max_lines: None,
                cursor: None,
            }),
            deadline,
            &cancel,
        )
        .await
        .unwrap();
    assert!(matches!(
        read.outcome,
        OperationOutcome::ReadOnly {
            result: ToolResult::Error {
                code: patina_execution::box_tools::ErrorCode::NotFound
            },
        }
    ));
    drop(client);
    let _ = runner.await.unwrap();
}

#[tokio::test]
async fn gateway_delivery_discards_bad_digest_short_cancelled_and_disconnected_uploads() {
    let root = tempfile::tempdir().unwrap();
    let (mut client, runner) = launch(root.path(), None).raw().await;
    let data = b"abc";
    for (id, size, sha256, resolution) in [
        (1, data.len(), [0; 32], Some(OperationOutcome::ResultFailed)),
        (
            2,
            data.len() + 1,
            Sha256::digest(data).into(),
            Some(OperationOutcome::ResultFailed),
        ),
        (
            3,
            data.len() + 1,
            Sha256::digest(data).into(),
            Some(OperationOutcome::Cancelled),
        ),
        (4, data.len() + 1, Sha256::digest(data).into(), None),
    ] {
        client
            .send(ClientMessage::Execute {
                operation_id: id,
                operation: Operation::DeliverResult {
                    size_bytes: size,
                    sha256,
                },
                timeout_ms: 2_000,
                max_output_bytes: 0,
            })
            .await;
        assert!(
            matches!(client.receive().await, ServerMessage::Accepted { operation_id } if operation_id == id)
        );
        client
            .send(ClientMessage::ResultChunk {
                operation_id: id,
                offset: 0,
                data: OutputChunk::new(data.to_vec()).unwrap(),
            })
            .await;
        assert!(
            fs::read_dir(root.path().join(RESULTS_DIRECTORY))
                .unwrap()
                .next()
                .is_none()
        );
        let Some(outcome) = resolution else { break };
        let end = if outcome == OperationOutcome::Cancelled {
            ClientMessage::Cancel {
                operation_id: id,
                reason: patina_execution::CancelReason::Cancelled,
            }
        } else {
            ClientMessage::ResultEnd { operation_id: id }
        };
        client.send(end).await;
        assert!(
            matches!(client.receive().await, ServerMessage::Result { outcome: actual, .. } if actual == outcome)
        );
        for directory in [RESULTS_DIRECTORY, "staging"] {
            assert!(
                fs::read_dir(root.path().join(directory))
                    .unwrap()
                    .next()
                    .is_none()
            );
        }
    }
    drop(client);
    let _ = runner.await.unwrap();
    assert!(fs::read_dir(root.path()).unwrap().next().is_none());
}

#[tokio::test]
async fn gateway_delivery_client_rejects_oversized_or_cancelled_results() {
    let root = tempfile::tempdir().unwrap();
    let fake = launch(root.path(), None);
    let deadline = fake.deadline;
    let (mut client, runner) = fake.attach(0).await;
    let cancel = CancellationToken::new();
    assert!(matches!(
        client
            .deliver_result(vec![0; MAX_RESULT_BYTES + 1], deadline, &cancel)
            .await,
        Err(patina_execution::ClientError::ResultLimit)
    ));
    cancel.cancel();
    assert!(matches!(
        client
            .deliver_result(b"null".to_vec(), deadline, &cancel)
            .await,
        Err(patina_execution::ClientError::Cancelled)
    ));
    assert!(
        fs::read_dir(root.path().join(RESULTS_DIRECTORY))
            .unwrap()
            .next()
            .is_none()
    );
    drop(client);
    let _ = runner.await.unwrap();
}

#[tokio::test]
async fn gateway_delivery_enforces_the_per_run_budget() {
    let root = tempfile::tempdir().unwrap();
    let fake = launch(root.path(), None);
    let deadline = fake.deadline;
    let (mut client, runner) = fake.attach(0).await;
    let cancel = CancellationToken::new();
    for _ in 0..2 {
        let result = client
            .deliver_result(vec![b' '; MAX_RESULT_BYTES], deadline, &cancel)
            .await
            .unwrap();
        assert_eq!(result.outcome, OperationOutcome::ResultDelivered);
    }
    assert!(matches!(
        client
            .deliver_result(b"null".to_vec(), deadline, &cancel)
            .await,
        Err(patina_execution::ClientError::ResultLimit)
    ));
    assert_eq!(
        fs::read_dir(root.path().join(RESULTS_DIRECTORY))
            .unwrap()
            .count(),
        2
    );
    drop(client);
    let _ = runner.await.unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires a Linux runner with root and setpriv"]
async fn gateway_delivery_bash_cannot_write_replace_link_or_chmod_results() {
    use patina_execution::box_tools::{Bash, BashStatus};

    let root = tempfile::tempdir().unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o755)).unwrap();
    let fake = launch(
        root.path(),
        Some(crate::workspace::Agent {
            uid: 65534,
            gid: 65534,
        }),
    );
    let deadline = fake.deadline;
    let (mut client, runner) = fake.attach(16 * 1024).await;
    let cancel = CancellationToken::new();
    let data = br#"{"verified":true}"#.to_vec();
    let output = client
        .deliver_result(data.clone(), deadline, &cancel)
        .await
        .unwrap();
    let path = root.path().join(client.result_path(output.operation_id));
    let command = format!(
        r#"set -e
        p='{}'
        test "$(id -u)" = 65534
        test "$(cat "$p")" = '{{"verified":true}}'
        test "$(id -G)" = 65534
        test ! -w "$p"
        test ! -w "$(dirname "$p")"
        echo workspace > write-ok
        if (echo overwritten > "$p") || rm "$p" || mv write-ok "$p" || chmod u+w "$p"; then exit 1; fi
        ln -s "$p" workspace-link
        if (echo overwritten > workspace-link); then exit 1; fi"#,
        path.display()
    );
    let output = client
        .execute(
            Operation::Bash(Bash {
                command,
                cwd: WorkspacePath::default(),
                timeout_ms: None,
            }),
            deadline,
            &cancel,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            output.outcome,
            OperationOutcome::Mutation {
                result: ToolResult::Bash {
                    status: BashStatus::Exited,
                    exit_code: Some(0),
                    ..
                },
            }
        ),
        "{:?}",
        output.outcome
    );
    assert_eq!(fs::read(&path).unwrap(), data);
    drop(client);
    let _ = runner.await.unwrap();
    assert!(!path.exists());
}

#[tokio::test]
async fn bash_output_beyond_the_preview_is_saved_read_only_and_readable() {
    let root = tempfile::tempdir().unwrap();
    let fake = launch(root.path(), None);
    let deadline = fake.deadline;
    let (mut client, _runner) = fake.attach(128 * 1024).await;
    let cancel = CancellationToken::new();
    let bash = |command: &str| {
        Operation::Bash(Bash {
            command: command.into(),
            cwd: WorkspacePath::default(),
            timeout_ms: None,
        })
    };
    let streams = |outcome| {
        let OperationOutcome::Mutation {
            result: ToolResult::Bash { stdout, stderr, .. },
        } = outcome
        else {
            panic!("expected Bash result, got {outcome:?}");
        };
        (stdout, stderr)
    };

    let output = client
        .execute(bash("seq 1 20000; printf small >&2"), deadline, &cancel)
        .await
        .unwrap();
    let (stdout, stderr) = streams(output.outcome);
    let path = stdout.saved_path.clone().unwrap();
    assert!(path.starts_with(&format!("{RESULTS_DIRECTORY}/")));
    assert!(
        stdout
            .preview
            .contains(&format!("Full output: {path}; read it with Read or Grep."))
    );
    assert!(stdout.preview.ends_with("19999\n20000\n"));
    let expected = (1..=20_000).fold(String::new(), |mut text, n| {
        use std::fmt::Write as _;
        let _ = writeln!(text, "{n}");
        text
    });
    assert_eq!(
        fs::read_to_string(root.path().join(&path)).unwrap(),
        expected
    );
    assert_eq!(
        fs::metadata(root.path().join(&path))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o444
    );
    assert_eq!(
        (stderr.preview.as_str(), stderr.saved_path),
        ("small", None)
    );
    assert_eq!(
        read_line(&mut client, &path, 15_000, deadline, &cancel).await,
        "15000"
    );

    // 31-byte lines put the first byte of a 3-byte character at offset 1 MiB - 1, so the saved
    // prefix stops one byte short to stay readable.
    let output = client
        .execute(
            bash("yes '€€€€€€€€€€' | head -c 1200000"),
            deadline,
            &cancel,
        )
        .await
        .unwrap();
    let (stdout, _) = streams(output.outcome);
    let path = stdout.saved_path.clone().unwrap();
    assert_eq!(stdout.observed_bytes, 1_200_000);
    assert!(stdout.preview.ends_with("\n€€€€€€€"));
    assert!(stdout.preview.contains(&format!(
        "The first 1048575 bytes are saved in {path}; the rest was not kept."
    )));
    assert_eq!(
        fs::metadata(root.path().join(&path)).unwrap().len(),
        1024 * 1024 - 1
    );
    assert_eq!(
        read_line(&mut client, &path, 1, deadline, &cancel).await,
        "€€€€€€€€€€"
    );
}

#[tokio::test]
async fn saved_bash_paths_fit_the_output_budget_and_cover_every_cut_stream() {
    let root = tempfile::tempdir().unwrap();
    let fake = launch(root.path(), None);
    let deadline = fake.deadline;
    let (mut client, _runner) = fake.attach(128 * 1024).await;
    let cancel = CancellationToken::new();
    let bash = |command: &str| {
        Operation::Bash(Bash {
            command: command.into(),
            cwd: WorkspacePath::default(),
            timeout_ms: None,
        })
    };

    // Saving stderr's path shrinks stdout's share below the 8 KiB that fitted without it.
    let output = client
        .execute(
            bash(
                "head -c 8192 /dev/zero | tr '\\000' a; head -c 20000 /dev/zero | tr '\\000' b >&2",
            ),
            deadline,
            &cancel,
        )
        .await
        .unwrap();
    let OperationOutcome::Mutation {
        result: ToolResult::Bash { stdout, stderr, .. },
    } = output.outcome
    else {
        panic!("expected Bash result, got {:?}", output.outcome);
    };
    for stream in [&stdout, &stderr] {
        assert!(stream.preview_truncated);
        assert!(stream.saved_path.is_some());
    }

    let output = client
        .execute_bounded(
            bash("printf '%1000s' a; printf '%1000s' b >&2"),
            deadline,
            &cancel,
            512,
        )
        .await
        .unwrap();
    let OperationOutcome::Mutation { result } = output.outcome else {
        panic!(
            "expected a Bash result within 512 bytes, got {:?}",
            output.outcome
        );
    };
    assert!(serde_json::to_vec(&result).unwrap().len() <= 512);
    let ToolResult::Bash { stdout, stderr, .. } = result else {
        panic!("expected Bash result");
    };
    assert_eq!((stdout.observed_bytes, stderr.observed_bytes), (1000, 1000));
    assert!(stdout.preview_truncated && stderr.preview_truncated);
}

async fn read_line(
    client: &mut Client,
    path: &str,
    line: u64,
    deadline: Instant,
    cancel: &CancellationToken,
) -> String {
    let read = client
        .execute(
            Operation::Read(Read {
                path: WorkspacePath::try_from(path.to_owned()).unwrap(),
                start_line: Some(line),
                max_lines: Some(1),
                cursor: None,
            }),
            deadline,
            cancel,
        )
        .await
        .unwrap();
    let OperationOutcome::ReadOnly {
        result: ToolResult::Read { mut lines, .. },
    } = read.outcome
    else {
        panic!("expected Read result, got {:?}", read.outcome);
    };
    lines.remove(0).text
}
