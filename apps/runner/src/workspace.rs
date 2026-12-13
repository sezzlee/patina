//! Fixed guest-side commands invoked by the launcher.

use std::{
    ffi::OsStr,
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::Command,
};

use patina_execution::workspace::{self, ArchiveError, MAX_WORKSPACE_BYTES, WORKSPACE};
use thiserror::Error;

const HOME: &str = "/home/run";

#[derive(Clone, Copy)]
pub(crate) struct Agent {
    pub(crate) uid: u32,
    pub(crate) gid: u32,
}

#[cfg_attr(
    not(target_os = "linux"),
    expect(
        clippy::unnecessary_wraps,
        reason = "Production validates the runner user and workspace"
    )
)]
pub(crate) fn prepare() -> io::Result<(PathBuf, Option<Agent>, Option<PathBuf>)> {
    let root = Path::new(HOME).join(WORKSPACE);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt};

        let home = fs::metadata(HOME)?;
        let agent = Agent {
            uid: home.uid(),
            gid: home.gid(),
        };
        if agent.uid == 0 || agent.gid == 0 || !rustix::process::geteuid().is_root() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        match fs::DirBuilder::new().mode(0o700).create(&root) {
            Ok(()) => rustix::fs::chown(
                &root,
                Some(rustix::process::Uid::from_raw(agent.uid)),
                Some(rustix::process::Gid::from_raw(agent.gid)),
            )
            .map_err(io::Error::from)?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        Ok((
            root,
            Some(agent),
            Some(PathBuf::from(patina_execution::RESULTS_PARENT)),
        ))
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok((root, None, None))
    }
}
const EXPORT: &str = include_str!("workspace-export.sh");
const TOOL_PATH: &str = "/usr/bin:/bin";

#[derive(Debug, Error)]
pub enum WorkspaceError {
    #[error(transparent)]
    Archive(#[from] ArchiveError),
    #[error("workspace I/O failed")]
    Io(#[from] io::Error),
    #[error("unknown runner mode")]
    Mode,
    #[error("workspace export failed")]
    Export,
}

/// Run the requested guest workspace transfer on stdio.
///
/// # Errors
///
/// Returns an error for an unknown mode, invalid import, or failed transfer.
pub fn run(mode: &OsStr) -> Result<(), WorkspaceError> {
    let home = Path::new(HOME);
    match mode.to_str() {
        Some("--workspace-import") => {
            let mut archive = Vec::new();
            io::stdin()
                .lock()
                .take(u64::try_from(MAX_WORKSPACE_BYTES + 1).unwrap_or(u64::MAX))
                .read_to_end(&mut archive)?;
            import(home, &archive)
        }
        Some("--workspace-export") if export_command(home).status()?.success() => Ok(()),
        Some("--workspace-export") => Err(WorkspaceError::Export),
        _ => Err(WorkspaceError::Mode),
    }
}

fn import(home: &Path, archive: &[u8]) -> Result<(), WorkspaceError> {
    let staging = home.join(".workspace-import");
    fs::create_dir(&staging)?;
    let mut io_failure = None;
    let decoded = workspace::read(archive, |entry| {
        let path = entry
            .path
            .as_deref()
            .and_then(workspace::relative_path)
            .filter(|_| entry.regular)
            .ok_or(ArchiveError::Invalid)?;
        let target = staging.join(path);
        put_file(&target, entry.data).map_err(|error| {
            io_failure = Some(error);
            ArchiveError::Invalid
        })
    });
    let result = if let Some(error) = io_failure {
        Err(error.into())
    } else {
        decoded
            .map_err(WorkspaceError::from)
            .and_then(|()| fs::rename(&staging, home.join(WORKSPACE)).map_err(Into::into))
    };
    if result.is_err() {
        let _ = fs::remove_dir_all(&staging);
    }
    result
}

fn put_file(path: &Path, data: &[u8]) -> io::Result<()> {
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    fs::create_dir_all(parent)?;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?
        .write_all(data)
}

fn export_command(home: &Path) -> Command {
    let mut cmd = Command::new("/bin/sh");
    cmd.env_clear()
        .env("PATH", TOOL_PATH)
        .env("LC_ALL", "C")
        .args(["-c", EXPORT, "workspace-export"])
        .arg(home)
        .arg(workspace::WORKSPACE_LISTING)
        .args(workspace::PRUNED_NAMES);
    cmd
}

#[cfg(test)]
mod tests;
