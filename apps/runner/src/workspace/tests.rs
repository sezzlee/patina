use std::{os::unix::fs::symlink, path::PathBuf};

use patina_execution::workspace::{Builder, WORKSPACE_LISTING};
use uuid::Uuid;

use super::*;

struct Home(PathBuf);

impl Home {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("air-workspace-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn workspace_archive_round_trip_prunes_and_appends_sorted_listing() {
    let gnu_tar = Command::new("tar")
        .env_clear()
        .env("PATH", TOOL_PATH)
        .env("LC_ALL", "C")
        .arg("--version")
        .output()
        .is_ok_and(|output| {
            output.status.success()
                && String::from_utf8_lossy(&output.stdout)
                    .lines()
                    .next()
                    .is_some_and(|line| line.contains("GNU tar"))
        });
    if !gnu_tar {
        eprintln!("Skipping workspace export round trip: the runner's PATH needs GNU tar.");
        return;
    }
    let home = Home::new();
    let mut archive = Builder::default();
    for path in [
        "z.txt",
        "a/b.txt",
        "node_modules/a",
        "a/.venv/b",
        "venv/a",
        "__pycache__/a",
        ".git/a",
    ] {
        archive
            .append(&format!("workspace/{path}"), b"bytes")
            .unwrap();
    }
    import(&home.0, &archive.finish()).unwrap();
    symlink("z.txt", home.0.join("workspace/link")).unwrap();
    fs::create_dir(home.0.join("@results")).unwrap();
    fs::write(home.0.join("@results/private.json"), "gateway result").unwrap();
    symlink(
        "../@results/private.json",
        home.0.join("workspace/gateway-link"),
    )
    .unwrap();
    let output = export_command(&home.0).output().unwrap();
    assert!(output.status.success());
    let mut entries = Vec::new();
    workspace::read(&output.stdout, |entry| {
        assert!(entry.regular);
        entries.push((entry.path.unwrap(), entry.data));
        Ok(())
    })
    .unwrap();
    assert_eq!(
        entries,
        [
            ("workspace/a/b.txt".to_owned(), b"bytes".as_slice()),
            ("workspace/z.txt".to_owned(), b"bytes".as_slice()),
            (
                WORKSPACE_LISTING.to_owned(),
                b"workspace/a/b.txt\0workspace/z.txt\0".as_slice()
            ),
        ]
    );
}

#[test]
fn workspace_import_rejects_escape_and_discards_partial_import() {
    let home = Home::new();
    for path in [
        "/workspace/escape",
        "workspace/../escape",
        "workspace/a/../../escape",
    ] {
        let mut archive = Builder::default();
        archive.append("workspace/ok", b"ok").unwrap();
        archive.append(path, b"no").unwrap();
        assert!(import(&home.0, &archive.finish()).is_err());
        assert!(!home.0.join("workspace").exists());
        assert!(!home.0.join("escape").exists());
    }
}
