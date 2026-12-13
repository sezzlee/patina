use std::{fs, path::Path, time::Duration};

use super::*;
use patina_execution::box_tools::{
    GLOB_PATHS, GREP_MATCHES, Glob, Grep, LINE_PREVIEW_BYTES, LineEnding, Read, ReadLine,
    SCAN_BYTES, SCAN_PATHS, WorkspacePath,
};

pub(super) fn scan() -> Scan {
    Scan {
        deadline: Instant::now() + Duration::from_secs(5),
        cancellation: CancellationToken::new(),
        page_bytes: PAGE_BYTES,
    }
}

fn read(path: &str) -> Read {
    Read {
        path: path.to_owned().try_into().unwrap(),
        start_line: None,
        max_lines: None,
        cursor: None,
    }
}

fn grep(pattern: &str) -> Grep {
    Grep {
        pattern: pattern.to_owned(),
        path: WorkspacePath::default(),
        include: None,
        literal: false,
        cursor: None,
    }
}

fn glob(pattern: &str) -> Glob {
    Glob {
        pattern: pattern.to_owned(),
        path: WorkspacePath::default(),
        cursor: None,
    }
}

#[test]
fn read_preserves_endings_pages_and_exact_revision() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("text");
    let bytes = b"a\r\nb\nc";
    fs::write(&file, bytes).unwrap();
    let mut input = read("text");
    input.max_lines = Some(2);
    let ToolResult::Read {
        revision,
        lines,
        cursor,
        truncated,
    } = scan()
        .execute(dir.path(), &Operation::Read(input.clone()))
        .unwrap()
    else {
        panic!("expected read page");
    };
    assert!(truncated);
    assert_eq!(revision, hex::encode(Sha256::digest(bytes)));
    assert_eq!(
        lines
            .iter()
            .map(|line| (line.line, line.text.as_str(), line.ending))
            .collect::<Vec<_>>(),
        [(1, "a", LineEnding::CrLf), (2, "b", LineEnding::Lf),]
    );
    input.cursor = Some(cursor.unwrap());
    let ToolResult::Read { lines, cursor, .. } = scan()
        .execute(dir.path(), &Operation::Read(input.clone()))
        .unwrap()
    else {
        panic!("expected last read page");
    };
    assert_eq!(
        lines,
        [ReadLine {
            line: 3,
            byte_offset: 0,
            text: "c".to_owned(),
            ending: LineEnding::None,
            truncated: false
        }]
    );
    assert!(cursor.is_none());
    fs::write(file, b"a\nb\nc").unwrap();
    assert_eq!(
        scan().execute(dir.path(), &Operation::Read(input)),
        Err(ErrorCode::InvalidCursor)
    );
}

#[test]
fn empty_workspace_and_empty_file() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    assert!(
        matches!(scan().execute(root, &Operation::Glob(glob("**"))).unwrap(),
        ToolResult::Glob { paths, truncated: false, scan_limited: false, .. } if paths.is_empty())
    );
    assert!(
        matches!(scan().execute(root, &Operation::Grep(grep("text"))).unwrap(),
        ToolResult::Grep { matches, truncated: false, scan_limited: false, .. } if matches.is_empty())
    );
    assert_eq!(
        scan().execute(root, &Operation::Read(read("empty"))),
        Err(ErrorCode::NotFound)
    );
    fs::write(root.join("empty"), []).unwrap();
    assert!(
        matches!(scan().execute(root, &Operation::Read(read("empty"))).unwrap(),
        ToolResult::Read { lines, cursor: None, truncated: false, .. } if lines.is_empty())
    );
}

#[test]
fn read_rejects_non_text_and_unsafe_paths_and_file_types() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let root = dir.path();
    for path in ["/tmp", "../outside", "nested/../outside", "nul\0path"] {
        assert!(WorkspacePath::try_from(path.to_owned()).is_err());
    }
    fs::write(outside.path().join("secret"), b"outside").unwrap();
    fs::write(root.join("inside"), b"text").unwrap();
    symlink(outside.path(), root.join("external")).unwrap();
    symlink("inside", root.join("internal")).unwrap();
    fs::hard_link(root.join("inside"), root.join("hardlink")).unwrap();
    #[cfg(target_os = "linux")]
    rustix::fs::mkfifoat(rustix::fs::CWD, root.join("fifo"), rustix::fs::Mode::RUSR).unwrap();
    #[cfg(target_os = "macos")]
    assert!(
        std::process::Command::new("/usr/bin/mkfifo")
            .arg(root.join("fifo"))
            .status()
            .unwrap()
            .success()
    );
    let socket = std::os::unix::net::UnixListener::bind(root.join("socket")).unwrap();
    fs::write(root.join("invalid"), [0xff]).unwrap();
    fs::write(root.join("nul"), b"a\0b").unwrap();

    for (path, error) in [
        ("external/secret", ErrorCode::InvalidPath),
        ("internal", ErrorCode::InvalidPath),
        ("inside", ErrorCode::UnsupportedFile),
        ("fifo", ErrorCode::UnsupportedFile),
        ("socket", ErrorCode::UnsupportedFile),
        ("invalid", ErrorCode::NotText),
        ("nul", ErrorCode::NotText),
    ] {
        let result = scan().execute(root, &Operation::Read(read(path)));
        if cfg!(target_os = "macos") && path == "external/secret" {
            assert!(matches!(
                result,
                Err(ErrorCode::InvalidPath | ErrorCode::UnsupportedFile)
            ));
        } else {
            assert_eq!(result, Err(error), "{path}");
        }
    }
    drop(socket);
}

#[test]
fn read_marks_long_lines_and_limits_encoded_bytes() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("text"),
        "\x01".repeat(LINE_PREVIEW_BYTES + 3) + "\r\n" + &"\x02".repeat(LINE_PREVIEW_BYTES),
    )
    .unwrap();
    let result = scan()
        .execute(dir.path(), &Operation::Read(read("text")))
        .unwrap();
    assert!(encoded_bytes(&result) <= PAGE_BYTES);
    let ToolResult::Read {
        lines,
        cursor,
        truncated: true,
        ..
    } = result
    else {
        panic!("expected truncated read");
    };
    assert_eq!(lines.len(), 1);
    assert!(lines[0].truncated);
    assert_eq!(lines[0].ending, LineEnding::CrLf);
    let mut input = read("text");
    input.cursor = cursor;
    let ToolResult::Read { lines, cursor, .. } = scan()
        .execute(dir.path(), &Operation::Read(input.clone()))
        .unwrap()
    else {
        panic!("expected continuation");
    };
    assert_eq!(lines[0].line, 1);
    assert_eq!(lines[0].byte_offset, LINE_PREVIEW_BYTES);
    assert_eq!(lines[0].text, "\x01".repeat(3));
    assert!(!lines[0].truncated);
    assert_eq!(lines[1].line, 2);
    assert!(cursor.is_none());
}

#[test]
fn grep_observes_ignore_globs_literal_and_byte_columns() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("sub")).unwrap();
    fs::write(root.join(".gitignore"), "/skipped.txt\nsub/ignored.txt\n").unwrap();
    fs::write(root.join("sub/.ignore"), "local.txt\n").unwrap();
    for path in [
        "skipped.txt",
        "sub/ignored.txt",
        "sub/local.txt",
        "sub/keep.md",
    ] {
        fs::write(root.join(path), "a.b").unwrap();
    }
    fs::write(root.join("sub/keep.txt"), "é a.b a.b\r\naxby\n").unwrap();
    let mut input = grep("a.b");
    input.literal = true;
    input.include = Some("*.txt".to_owned());
    let ToolResult::Grep {
        matches,
        truncated: false,
        ..
    } = scan().execute(root, &Operation::Grep(input)).unwrap()
    else {
        panic!("expected grep matches");
    };
    assert_eq!(
        matches
            .iter()
            .map(|row| (row.path.as_str(), row.line, row.column))
            .collect::<Vec<_>>(),
        [("sub/keep.txt", 1, 4), ("sub/keep.txt", 1, 8)]
    );
}

#[test]
fn grep_pages_by_match_and_distinguishes_scan_cap() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("a"), "ok\n".repeat(GREP_MATCHES + 1)).unwrap();
    let mut input = grep("ok");
    let ToolResult::Grep {
        matches,
        cursor,
        truncated: true,
        scan_limited: false,
    } = scan()
        .execute(root, &Operation::Grep(input.clone()))
        .unwrap()
    else {
        panic!("expected a full grep page");
    };
    assert_eq!(matches.len(), GREP_MATCHES);
    input.cursor = cursor;
    assert!(
        matches!(scan().execute(root, &Operation::Grep(input)).unwrap(),
        ToolResult::Grep { matches, cursor: None, .. } if matches[0].line == 101)
    );
    fs::write(root.join("b"), "prefix\n").unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(root.join("b"))
        .unwrap()
        .set_len(u64::try_from(SCAN_BYTES).unwrap() + 1)
        .unwrap();
    assert!(
        matches!(scan().execute(root, &Operation::Grep(grep("unmatched"))).unwrap(),
        ToolResult::Grep { matches, truncated: true, scan_limited: true, .. } if matches.is_empty())
    );
    assert!(
        matches!(scan().execute(root, &Operation::Grep(grep("prefix"))).unwrap(),
        ToolResult::Grep { matches, truncated: true, scan_limited: true, .. } if matches.len() == 1 && matches[0].path == "b")
    );
}

#[test]
fn glob_returns_sorted_pages_and_reports_partial_walk() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for index in (0..=GLOB_PATHS).rev() {
        fs::write(root.join(format!("{index:04}.txt")), []).unwrap();
    }
    let mut input = glob("**/*.txt");
    let ToolResult::Glob {
        paths,
        cursor,
        truncated: true,
        scan_limited: false,
    } = scan()
        .execute(root, &Operation::Glob(input.clone()))
        .unwrap()
    else {
        panic!("expected a full glob page");
    };
    assert_eq!(paths.len(), GLOB_PATHS);
    assert!(paths.is_sorted());
    assert_eq!(paths[0], "0000.txt");
    input.cursor = cursor;
    assert!(
        matches!(scan().execute(root, &Operation::Glob(input)).unwrap(),
        ToolResult::Glob { paths, cursor: None, .. } if paths == ["0200.txt"])
    );
    for index in 0..SCAN_PATHS {
        fs::write(root.join(format!("{index:04}.rs")), []).unwrap();
    }
    assert!(
        matches!(scan().execute(root, &Operation::Glob(glob("*.none"))).unwrap(),
        ToolResult::Glob { paths, cursor: None, truncated: true, scan_limited: true } if paths.is_empty())
    );
}

#[test]
fn exhausted_output_and_cancelled_scan_are_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let mut scan = scan();
    scan.page_bytes = 1;
    assert_eq!(
        scan.outcome(
            scan.execute(dir.path(), &Operation::Glob(glob("**"))),
            false
        ),
        OperationOutcome::OutputLimit,
    );
    scan.cancellation.cancel();
    assert_eq!(
        scan.outcome(
            scan.execute(Path::new("."), &Operation::Glob(glob("**"))),
            false
        ),
        OperationOutcome::Cancelled,
    );
}

#[test]
fn search_pages_stay_within_a_small_model_budget() {
    let dir = tempfile::tempdir().unwrap();
    for index in 0..20 {
        let name = format!("{index:02}-{}.txt", "long".repeat(20));
        fs::write(dir.path().join(name), "match ".repeat(150)).unwrap();
    }
    let mut scan = scan();
    scan.page_bytes = 512;
    for operation in [Operation::Grep(grep("match")), Operation::Glob(glob("**"))] {
        let result = scan.execute(dir.path(), &operation).unwrap();
        assert!(encoded_bytes(&result) <= scan.page_bytes);
        assert!(matches!(
            result,
            ToolResult::Grep {
                cursor: Some(_),
                truncated: true,
                scan_limited: false,
                ..
            } | ToolResult::Glob {
                cursor: Some(_),
                truncated: true,
                scan_limited: false,
                ..
            }
        ));
    }
}
