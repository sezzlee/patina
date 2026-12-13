use std::{
    ffi::OsStr,
    fs::{self, File, Permissions, TryLockError},
    io,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

use rustix::fs::{Mode, OFlags};
use thiserror::Error;
use tokio::net::{UnixListener, UnixStream};

const LOCK_FILE: &str = "launcher.lock";

#[derive(Debug, Error)]
pub(crate) enum SocketError {
    #[error(
        "launcher socket requires a launcher-owned deployment directory without group write or world access"
    )]
    Directory,
    #[error("launcher lock path is not a private, launcher-owned regular file")]
    LockPath,
    #[error("another launcher holds the deployment lock")]
    Locked,
    #[error("launcher socket path is not a socket")]
    NotSocket,
    #[error("launcher socket may still be live")]
    Live,
    #[error("launcher socket setup failed")]
    Io(#[from] io::Error),
}

pub(crate) struct LockedSocket {
    pub listener: UnixListener,
    path: PathBuf,
    inode: (u64, u64),
    _lock: File,
}

impl LockedSocket {
    pub async fn bind(path: &Path) -> Result<Self, SocketError> {
        let directory = path.parent().ok_or(SocketError::Directory)?;
        let metadata = fs::symlink_metadata(directory)?;
        let uid = rustix::process::geteuid().as_raw();
        if !metadata.is_dir() || metadata.uid() != uid || metadata.mode() & 0o027 != 0 {
            return Err(SocketError::Directory);
        }
        if path.file_name() == Some(OsStr::new(LOCK_FILE)) {
            return Err(SocketError::LockPath);
        }

        let lock = open_lock(&directory.join(LOCK_FILE), uid)?;
        clear_stale_socket(path).await?;
        let listener = UnixListener::bind(path)?;
        let metadata = fs::symlink_metadata(path)?;
        let bound = Self {
            listener,
            path: path.to_owned(),
            inode: (metadata.dev(), metadata.ino()),
            _lock: lock,
        };
        fs::set_permissions(path, Permissions::from_mode(0o660))?;
        Ok(bound)
    }
}

fn open_lock(path: &Path, uid: u32) -> Result<File, SocketError> {
    let fd = rustix::fs::open(
        path,
        OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )
    .map_err(io::Error::from)?;
    let lock = File::from(fd);
    let metadata = lock.metadata()?;
    if !metadata.is_file()
        || metadata.uid() != uid
        || metadata.mode() & 0o077 != 0
        || metadata.nlink() != 1
    {
        return Err(SocketError::LockPath);
    }
    lock.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => SocketError::Locked,
        TryLockError::Error(error) => SocketError::Io(error),
    })?;
    Ok(lock)
}

async fn clear_stale_socket(path: &Path) -> Result<(), SocketError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.file_type().is_socket() => return Err(SocketError::NotSocket),
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    match tokio::time::timeout(Duration::from_secs(1), UnixStream::connect(path)).await {
        Ok(Err(error)) if error.kind() == io::ErrorKind::ConnectionRefused => {
            fs::remove_file(path)?;
            Ok(())
        }
        _ => Err(SocketError::Live),
    }
}

impl Drop for LockedSocket {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path).is_ok_and(|metadata| {
            metadata.file_type().is_socket() && (metadata.dev(), metadata.ino()) == self.inode
        }) {
            let _ = fs::remove_file(&self.path);
        }
    }
}
