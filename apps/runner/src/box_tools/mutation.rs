use std::{ffi::OsStr, fs::File, io::Write as _, path::Path};

use patina_execution::box_tools::{Edit, ErrorCode, Revision, SCAN_BYTES, ToolResult, Write};
use rustix::{
    fd::OwnedFd,
    fs::{self, AtFlags, Mode, OFlags, RenameFlags},
    io::Errno,
};
use uuid::Uuid;

use super::{
    Result, Scan, encoded_bytes,
    files::{self, Root, path_error},
    revision,
};
use crate::workspace::Agent;

// Read and Edit share the same ceiling so every editable file can yield a Read revision.
const MUTATION_FILE_BYTES: usize = SCAN_BYTES;

pub(super) fn error(code: ErrorCode) -> ErrorCode {
    match code {
        ErrorCode::UnsupportedFile => ErrorCode::NotRegularFile,
        code => code,
    }
}

pub(super) fn write(
    scan: &Scan,
    root: &Root,
    input: &Write,
    agent: Option<Agent>,
) -> Result<ToolResult> {
    input.validate()?;
    let target = Target::open(root, input.path.as_path())?;
    let destination = match &input.expected_revision {
        Some(expected) => Destination::Replace(expected),
        None => Destination::Create,
    };
    let mode = match destination {
        Destination::Replace(expected) => target.current(scan, expected)?.1,
        Destination::Create => {
            target.check_absent()?;
            Mode::RUSR | Mode::WUSR
        }
    };
    let bytes = input.text.as_bytes();
    let result = ToolResult::Write {
        revision: revision(bytes).into(),
        size_bytes: bytes.len(),
        created: matches!(destination, Destination::Create),
    };
    target.apply(scan, destination, bytes, (mode, agent), result)
}

pub(super) fn edit(
    scan: &Scan,
    root: &Root,
    input: &Edit,
    agent: Option<Agent>,
) -> Result<ToolResult> {
    input.validate()?;
    let target = Target::open(root, input.path.as_path())?;
    let (current, mode) = target.current(scan, &input.expected_revision)?;
    let (edited, replacements) = replace_matches(scan, &current, input)?;
    let result = ToolResult::Edit {
        revision: revision(edited.as_bytes()).into(),
        size_bytes: edited.len(),
        replacements,
    };
    target.apply(
        scan,
        Destination::Replace(&input.expected_revision),
        edited.as_bytes(),
        (mode, agent),
        result,
    )
}

fn replace_matches(scan: &Scan, text: &str, input: &Edit) -> Result<(String, usize)> {
    let mut matches = text.match_indices(&input.old_string);
    let first = matches.next().ok_or(ErrorCode::NoMatch)?;
    if !input.replace_all {
        let mut after_start = text[first.0..].chars();
        after_start.next();
        if after_start.as_str().contains(&input.old_string) {
            return Err(ErrorCode::MultipleMatches);
        }
    }
    let mut edited = String::new();
    let mut end = 0;
    let mut count = 0;
    for (start, matched) in std::iter::once(first).chain(matches) {
        scan.check()?;
        let suffix = start + matched.len();
        if edited.len() + (start - end) + input.new_string.len() + (text.len() - suffix)
            > MUTATION_FILE_BYTES
        {
            return Err(ErrorCode::TooLarge);
        }
        edited.push_str(&text[end..start]);
        edited.push_str(&input.new_string);
        end = suffix;
        count += 1;
    }
    edited.push_str(&text[end..]);
    Ok((edited, count))
}

#[derive(Clone, Copy)]
enum Destination<'a> {
    Create,
    Replace(&'a Revision),
}

struct Target<'a> {
    root: &'a Root,
    path: &'a Path,
    parent: &'a Path,
    directory: OwnedFd,
    name: &'a OsStr,
}

impl<'a> Target<'a> {
    fn open(root: &'a Root, path: &'a Path) -> Result<Self> {
        let name = path.file_name().ok_or(ErrorCode::UnsupportedFile)?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty());
        let parent = parent.unwrap_or_else(|| Path::new("."));
        Ok(Self {
            root,
            path,
            parent,
            directory: root.directory(parent)?,
            name,
        })
    }

    fn current(&self, scan: &Scan, expected: &Revision) -> Result<(String, Mode)> {
        let mut file = self.root.file(self.path)?;
        let (bytes, extra) = files::prefix(scan, &mut file, MUTATION_FILE_BYTES)?;
        if extra {
            return Err(ErrorCode::TooLarge);
        }
        if bytes.contains(&0) {
            return Err(ErrorCode::NotText);
        }
        let text = String::from_utf8(bytes).map_err(|_| ErrorCode::NotText)?;
        if &Revision::from(revision(text.as_bytes())) != expected {
            return Err(ErrorCode::StaleRevision);
        }
        let stat = fs::fstat(&file).map_err(path_error)?;
        Ok((
            text,
            Mode::from_raw_mode(stat.st_mode) & (Mode::RWXU | Mode::RWXG | Mode::RWXO),
        ))
    }

    fn check_absent(&self) -> Result<()> {
        match fs::statat(&self.directory, self.name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => {
                files::regular(&stat)?;
                Err(ErrorCode::Exists)
            }
            Err(Errno::NOENT) => Ok(()),
            Err(error) => Err(path_error(error)),
        }
    }

    fn apply(
        &self,
        scan: &Scan,
        destination: Destination<'_>,
        bytes: &[u8],
        (mode, agent): (Mode, Option<Agent>),
        result: ToolResult,
    ) -> Result<ToolResult> {
        if encoded_bytes(&result) > scan.page_bytes {
            return Err(ErrorCode::OutputLimit);
        }
        scan.check()?;
        let staged = StagedFile::new(&self.directory, bytes, mode, agent)?;
        self.commit(scan, destination, staged)?;
        Ok(result)
    }

    fn commit(
        &self,
        scan: &Scan,
        destination: Destination<'_>,
        staged: StagedFile<'_>,
    ) -> Result<()> {
        if let Destination::Replace(expected) = destination {
            self.current(scan, expected)?;
        }
        // Confirm the pinned directory still corresponds to the requested workspace path.
        let parent = self.root.directory(self.parent)?;
        let current = fs::fstat(&parent).map_err(path_error)?;
        let pinned = fs::fstat(&self.directory).map_err(path_error)?;
        if (current.st_dev, current.st_ino) != (pinned.st_dev, pinned.st_ino) {
            return Err(ErrorCode::InvalidPath);
        }
        scan.check()?;
        staged.install(self.name, destination)
    }
}

struct StagedFile<'a> {
    directory: &'a OwnedFd,
    name: String,
}

impl<'a> StagedFile<'a> {
    fn new(directory: &'a OwnedFd, bytes: &[u8], mode: Mode, agent: Option<Agent>) -> Result<Self> {
        let name = format!(".patina-{}.tmp", Uuid::new_v4());
        let fd = fs::openat(
            directory,
            name.as_str(),
            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )
        .map_err(path_error)?;
        let staged = Self { directory, name };
        let mut file = File::from(fd);
        file.write_all(bytes).map_err(|_| ErrorCode::Io)?;
        if let Some(agent) = agent {
            fs::fchown(
                &file,
                Some(rustix::process::Uid::from_raw(agent.uid)),
                Some(rustix::process::Gid::from_raw(agent.gid)),
            )
            .map_err(path_error)?;
        }
        fs::fchmod(&file, mode).map_err(path_error)?;
        file.sync_all().map_err(|_| ErrorCode::Io)?;
        Ok(staged)
    }

    fn install(self, target: &OsStr, destination: Destination<'_>) -> Result<()> {
        let directory = self.directory;
        match destination {
            // rustix uses renameat2 on Linux and renameatx_np with RENAME_EXCL on macOS.
            Destination::Create => fs::renameat_with(
                directory,
                self.name.as_str(),
                directory,
                target,
                RenameFlags::NOREPLACE,
            ),
            Destination::Replace(_) => {
                fs::renameat(directory, self.name.as_str(), directory, target)
            }
        }
        .map_err(|error| match error {
            Errno::EXIST => ErrorCode::Exists,
            _ => path_error(error),
        })?;
        // The staging name is gone. Disarm cleanup so it cannot unlink a reused name.
        let mut installed = self;
        installed.name.clear();
        Ok(())
    }
}

impl Drop for StagedFile<'_> {
    fn drop(&mut self) {
        if !self.name.is_empty() {
            let _ = fs::unlinkat(self.directory, self.name.as_str(), AtFlags::empty());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::fs::symlink};

    use super::*;
    use crate::box_tools::{applied, prefer_applied, tests::scan};
    use patina_execution::{
        Operation, OperationOutcome,
        box_tools::{MUTATION_TEXT_BYTES, Read},
    };

    fn write(scan: &Scan, workspace: &Root, input: &Write) -> Result<ToolResult> {
        super::write(scan, workspace, input, None)
    }

    fn edit(scan: &Scan, workspace: &Root, input: &Edit) -> Result<ToolResult> {
        super::edit(scan, workspace, input, None)
    }

    fn write_input(path: &str, text: &str, expected: Option<Revision>) -> Write {
        Write {
            path: path.to_owned().try_into().unwrap(),
            text: text.to_owned(),
            expected_revision: expected,
        }
    }

    fn edit_input(old: &str, new: &str, bytes: &[u8], replace_all: bool) -> Edit {
        Edit {
            path: "file".to_owned().try_into().unwrap(),
            old_string: old.to_owned(),
            new_string: new.to_owned(),
            expected_revision: revision(bytes).into(),
            replace_all,
        }
    }

    #[test]
    fn write_creates_only_and_replaces_at_the_read_revision() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let workspace = Root::open(root).unwrap();
        let scan = scan();
        let create = write_input("file", "", None);
        assert_eq!(
            write(&scan, &workspace, &create).unwrap(),
            ToolResult::Write {
                revision: revision(b"").into(),
                size_bytes: 0,
                created: true
            }
        );
        assert_eq!(write(&scan, &workspace, &create), Err(ErrorCode::Exists));
        let ToolResult::Read {
            revision: before, ..
        } = scan
            .execute(
                root,
                &Operation::Read(Read {
                    path: create.path,
                    start_line: None,
                    max_lines: None,
                    cursor: None,
                }),
            )
            .unwrap()
        else {
            panic!("expected a Read result");
        };
        let replace = write_input("file", "new", Some(before.into()));
        assert_eq!(
            write(&scan, &workspace, &replace).unwrap(),
            ToolResult::Write {
                revision: revision(b"new").into(),
                size_bytes: 3,
                created: false
            }
        );
        assert_eq!(
            write(&scan, &workspace, &replace),
            Err(ErrorCode::StaleRevision)
        );
        assert_eq!(fs::read(root.join("file")).unwrap(), b"new");
        assert_eq!(fs::read_dir(root).unwrap().count(), 1);
        assert_eq!(
            write(&scan, &workspace, &write_input("missing/child", "", None)),
            Err(ErrorCode::NotFound)
        );
        assert_eq!(
            write(
                &scan,
                &workspace,
                &write_input("absent", "", Some(revision(b"").into()))
            ),
            Err(ErrorCode::NotFound)
        );
    }

    #[test]
    fn edit_preserves_long_lines_and_line_endings() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Root::open(dir.path()).unwrap();
        let path = dir.path().join("file");
        let prefix = "é".repeat(24_000);
        let text = format!("{prefix}\r\nalpha\r\n");
        fs::write(&path, &text).unwrap();
        let input = edit_input("alpha", "β", text.as_bytes(), false);
        let expected = format!("{prefix}\r\nβ\r\n");
        assert_eq!(
            edit(&scan(), &workspace, &input).unwrap(),
            ToolResult::Edit {
                revision: revision(expected.as_bytes()).into(),
                size_bytes: expected.len(),
                replacements: 1,
            }
        );
        assert_eq!(fs::read(&path).unwrap(), expected.as_bytes());
        assert_eq!(
            edit(&scan(), &workspace, &input),
            Err(ErrorCode::StaleRevision)
        );
    }

    #[test]
    fn edit_requires_an_exact_unambiguous_match_unless_replace_all() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Root::open(dir.path()).unwrap();
        let path = dir.path().join("file");
        let text = b"cat\ncat\n";
        fs::write(&path, text).unwrap();
        for (old, error) in [
            ("", ErrorCode::EmptySearch),
            ("Cat", ErrorCode::NoMatch),
            ("cat", ErrorCode::MultipleMatches),
        ] {
            assert_eq!(
                edit(&scan(), &workspace, &edit_input(old, "", text, false)),
                Err(error)
            );
            assert_eq!(fs::read(&path).unwrap(), text);
        }
        let output = edit(&scan(), &workspace, &edit_input("cat", "dog", text, true)).unwrap();
        assert!(matches!(
            output,
            ToolResult::Edit {
                replacements: 2,
                ..
            }
        ));
        assert_eq!(fs::read(&path).unwrap(), b"dog\ndog\n");

        let overlapping = "ééé";
        fs::write(&path, overlapping).unwrap();
        let input = edit_input("éé", "a", overlapping.as_bytes(), false);
        assert_eq!(
            edit(&scan(), &workspace, &input),
            Err(ErrorCode::MultipleMatches)
        );
        let output = edit(
            &scan(),
            &workspace,
            &Edit {
                replace_all: true,
                ..input
            },
        )
        .unwrap();
        assert!(matches!(
            output,
            ToolResult::Edit {
                replacements: 1,
                ..
            }
        ));
        assert_eq!(fs::read(&path).unwrap(), "aé".as_bytes());
    }

    #[test]
    fn mutations_reject_unsafe_targets_and_non_text() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::write(outside.path().join("file"), b"safe").unwrap();
        symlink(outside.path().join("file"), root.join("link")).unwrap();
        symlink(outside.path(), root.join("parent")).unwrap();
        fs::create_dir(root.join("directory")).unwrap();
        let _socket = std::os::unix::net::UnixListener::bind(root.join("socket")).unwrap();
        fs::write(root.join("invalid"), [0xff]).unwrap();
        for bad in ["../file", "/file", "a/../file"] {
            let input = serde_json::json!({"path": bad, "text": "content"});
            assert!(serde_json::from_value::<Write>(input).is_err());
            let input = serde_json::json!({"path": bad, "old_string": "a", "new_string": "b", "expected_revision": "revision"});
            assert!(serde_json::from_value::<Edit>(input).is_err());
        }
        for (name, expected) in [
            ("link", ErrorCode::InvalidPath),
            ("parent/file", ErrorCode::InvalidPath),
            ("socket", ErrorCode::NotRegularFile),
            ("directory", ErrorCode::NotRegularFile),
            ("invalid", ErrorCode::NotText),
        ] {
            let input = write_input(name, "unsafe", Some(revision(b"safe").into()));
            let mut edit = edit_input("safe", "unsafe", b"safe", false);
            edit.path = input.path.clone();
            for operation in [Operation::Write(input), Operation::Edit(edit)] {
                let result = scan().execute(root, &operation);
                if cfg!(target_os = "macos") && name == "parent/file" {
                    assert!(matches!(
                        result,
                        Err(ErrorCode::InvalidPath | ErrorCode::NotRegularFile)
                    ));
                } else {
                    assert_eq!(result, Err(expected), "{name}");
                }
            }
        }
        assert_eq!(fs::read(outside.path().join("file")).unwrap(), b"safe");
    }

    #[test]
    fn limits_are_byte_based_and_bound_edit_growth() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Root::open(dir.path()).unwrap();
        let limit = "é".repeat(MUTATION_TEXT_BYTES / 2);
        let over = format!("{limit}é");
        assert_eq!(
            write(&scan(), &workspace, &write_input("file", &over, None)),
            Err(ErrorCode::TooLarge)
        );
        let text = "a".repeat(2048);
        let path = dir.path().join("file");
        fs::write(&path, &text).unwrap();
        for replacement in [&limit, &"b".repeat(MUTATION_TEXT_BYTES / 2 + 1)] {
            let input = edit_input("a", replacement, text.as_bytes(), true);
            assert_eq!(edit(&scan(), &workspace, &input), Err(ErrorCode::TooLarge));
        }
        assert_eq!(fs::read(&path).unwrap(), text.as_bytes());
    }

    #[test]
    fn cancel_before_rename_cleans_up_and_cancel_after_rename_reports_applied() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        fs::write(&path, b"before").unwrap();
        let workspace = Root::open(dir.path()).unwrap();
        let target = Target::open(&workspace, Path::new("file")).unwrap();
        let expected = revision(b"before").into();
        let active = scan();
        let mode = Mode::RUSR | Mode::WUSR;
        let staged = StagedFile::new(&target.directory, b"after", mode, None).unwrap();
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
        active.cancellation.cancel();
        let stopped = target.commit(&active, Destination::Replace(&expected), staged);
        assert_eq!(
            active.outcome(stopped.map(|()| unreachable!()), true),
            OperationOutcome::Cancelled
        );
        assert_eq!(fs::read(&path).unwrap(), b"before");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);

        let active = scan();
        let result = write(
            &active,
            &workspace,
            &write_input("file", "after", Some(expected)),
        );
        assert!(result.as_ref().is_ok_and(applied));
        active.cancellation.cancel();
        let completed = prefer_applied(active.outcome(result, true), OperationOutcome::Cancelled);
        assert!(matches!(
            completed,
            OperationOutcome::Mutation {
                result: ToolResult::Write { .. }
            }
        ));
        assert_eq!(fs::read(&path).unwrap(), b"after");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn install_rechecks_destination_and_never_overwrites_a_concurrent_create() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Root::open(dir.path()).unwrap();
        let target = Target::open(&workspace, Path::new("file")).unwrap();
        let mode = Mode::RUSR | Mode::WUSR;
        let staged = StagedFile::new(&target.directory, b"ours", mode, None).unwrap();
        target.check_absent().unwrap();
        let path = dir.path().join("file");
        fs::write(&path, b"theirs").unwrap();
        assert_eq!(
            target.commit(&scan(), Destination::Create, staged),
            Err(ErrorCode::Exists)
        );
        let staged = StagedFile::new(&target.directory, b"ours", mode, None).unwrap();
        let expected = revision(b"theirs").into();
        fs::write(&path, b"changed").unwrap();
        assert_eq!(
            target.commit(&scan(), Destination::Replace(&expected), staged),
            Err(ErrorCode::StaleRevision)
        );
        assert_eq!(fs::read(&path).unwrap(), b"changed");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn install_rejects_a_symlink_swapped_in_after_staging() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        let external = outside.path().join("file");
        fs::write(&path, b"before").unwrap();
        fs::write(&external, b"before").unwrap();
        let workspace = Root::open(dir.path()).unwrap();
        let target = Target::open(&workspace, Path::new("file")).unwrap();
        let expected = revision(b"before").into();
        let staged =
            StagedFile::new(&target.directory, b"after", Mode::RUSR | Mode::WUSR, None).unwrap();
        fs::remove_file(&path).unwrap();
        symlink(&external, &path).unwrap();
        assert_eq!(
            target.commit(&scan(), Destination::Replace(&expected), staged),
            Err(ErrorCode::InvalidPath)
        );
        assert_eq!(fs::read_link(&path).unwrap(), external);
        assert_eq!(fs::read(&external).unwrap(), b"before");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
