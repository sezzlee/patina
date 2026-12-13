use patina_contracts::{
    SessionId,
    v1::{DroppedFileReason, DroppedSessionFile},
};
use patina_store::session_files::WorkspaceFile;

use super::*;

fn archive(entries: &[(&str, u8, &[u8])], listed: Option<&[u8]>) -> Vec<u8> {
    let mut builder = Builder::default();
    let mut headers = Vec::new();
    let mut offset = 0;
    for (path, kind, data) in entries {
        builder.append(path, data).unwrap();
        headers.push((offset, *kind));
        offset += 512 + data.len().div_ceil(512) * 512;
    }
    if let Some(listed) = listed {
        builder.append(WORKSPACE_LISTING, listed).unwrap();
    }
    let mut archive = builder.finish();
    for (offset, kind) in headers {
        let header = &mut archive[offset..offset + 512];
        header[156] = kind;
        header[148..156].fill(b' ');
        let sum: usize = header.iter().map(|&byte| usize::from(byte)).sum();
        header[148..154].copy_from_slice(format!("{sum:06o}").as_bytes());
        header[154] = 0;
    }
    archive
}

#[test]
fn workspace_export_ignores_unsafe_paths_and_special_files() {
    let bytes = archive(
        &[
            ("workspace/ok", b'0', b"ok"),
            ("/workspace/absolute", b'0', b"x"),
            ("workspace/../escape", b'0', b"x"),
            ("workspace/link", b'2', b""),
            ("workspace/hard", b'1', b""),
            ("workspace/device", b'3', b""),
            ("workspace/.git/config", b'0', b"x"),
        ],
        Some(b"workspace/ok\0workspace/link\0workspace/hard\0workspace/device\0"),
    );
    let export = read_export(&bytes).unwrap();
    assert_eq!(
        export.files,
        BTreeMap::from([("ok".to_owned(), b"ok".as_slice())])
    );
}

#[test]
fn listed_hardlink_prevents_reusing_the_workspace() {
    let files = [("workspace/a.txt", b'0', &b"new"[..])];
    let regular = archive(&files, Some(b"workspace/a.txt\0"));
    assert!(read_export(&regular).unwrap().is_exact());
    let hardlink = archive(
        &[files[0], ("workspace/b.txt", b'1', b"")],
        Some(b"workspace/a.txt\0workspace/b.txt\0"),
    );
    let export = read_export(&hardlink).unwrap();
    assert!(!export.is_exact());
    assert!(export.listed.contains("b.txt"));
}

#[test]
fn workspace_export_requires_a_final_listing_and_complete_trailer() {
    let entries = [("workspace/ok", b'0', b"ok".as_slice())];
    assert!(read_export(&archive(&entries, None)).is_err());
    assert!(read_export(&archive(&entries, Some(b"workspace/ok"))).is_err());
    assert!(read_export(&archive(&entries, Some(b"workspace/other\0"))).is_err());
    let whole = archive(&entries, Some(b"workspace/ok\0"));
    for end in [whole.len() - 512, whole.len() - 1, 512] {
        assert!(read_export(&whole[..end]).is_err());
    }
}

#[test]
fn workspace_diff_writes_changes_and_preserves_listed_unreadable_and_pruned_files() {
    let old = |path: &str, bytes: &[u8]| WorkspaceFile {
        path: path.to_owned(),
        object_key: String::new(),
        size: i32::try_from(bytes.len()).unwrap(),
        sha256: Sha256::digest(bytes).to_vec(),
    };
    let snapshot = WorkspaceSnapshot {
        session: SessionId(Uuid::new_v4()),
        files: vec![
            old("changed", b"old"),
            old("same", b"same"),
            old("gone", b"gone"),
            old("unreadable", b"kept"),
            old("a/node_modules/ignored", b"kept"),
        ],
    };
    let large = vec![0; SESSION_FILE_MAX_BYTES + 1];
    let bytes = archive(&[
        ("workspace/changed", b'0', b"changed"),
        ("workspace/new", b'0', b"new"),
        ("workspace/same", b'0', b"same"),
        ("workspace/large", b'0', &large),
    ], Some(b"workspace/changed\0workspace/new\0workspace/same\0workspace/large\0workspace/unreadable\0"));
    let (changed, removed, too_large) = difference(read_export(&bytes).unwrap(), &snapshot);
    assert_eq!(
        changed
            .iter()
            .map(|change| change.path.as_str())
            .collect::<Vec<_>>(),
        ["changed", "new"]
    );
    assert_eq!(
        removed
            .iter()
            .map(SessionFilePath::as_str)
            .collect::<Vec<_>>(),
        ["gone"]
    );
    assert_eq!(
        too_large
            .iter()
            .map(SessionFilePath::as_str)
            .collect::<Vec<_>>(),
        ["large"]
    );
}

#[test]
fn workspace_saved_log_contains_counts_only() {
    use std::{
        io,
        sync::{Arc, Mutex},
    };

    struct Writer(Arc<Mutex<Vec<u8>>>);
    impl io::Write for Writer {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let bytes = Arc::new(Mutex::new(Vec::new()));
    let output = Arc::clone(&bytes);
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || Writer(Arc::clone(&output)))
        .json()
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        log_saved(&WorkspaceStored {
            stored: 2,
            removed: 1,
            dropped: vec![DroppedSessionFile {
                path: SessionFilePath::try_from("big.bin".to_owned()).unwrap(),
                reason: DroppedFileReason::FileTooLarge,
            }],
            discard: vec!["private/object-key".to_owned()],
        });
    });
    let event: serde_json::Value = serde_json::from_slice(&bytes.lock().unwrap()).unwrap();
    assert_eq!(
        event["fields"],
        serde_json::json!({"message":"workspace_saved", "stored":2, "removed":1, "dropped":1})
    );
}
