use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use patina_execution::{
    LeaseIdentity, OperationId, RESULTS_DIRECTORY, RUN_OPERATION_RANGE, parse_result_filename,
    run_result_filename, skill,
};
use sha2::{Digest, Sha256};

// `/run` is tmpfs, so saved Bash output is charged against the box's memory.
const MAX_SAVED_OUTPUT_BYTES: usize = 64 * 1024 * 1024;

pub(crate) struct Results {
    published: PathBuf,
    staging: PathBuf,
    skills: PathBuf,
    remaining_saved_bytes: AtomicUsize,
}

impl Results {
    pub(crate) fn new(parent: &Path) -> io::Result<Self> {
        let published = parent.join(RESULTS_DIRECTORY);
        let staging = parent.join("staging");
        // `/run` is a fresh tmpfs at boot, so the parent cannot come from the image.
        match DirBuilder::new().mode(0o755).create(parent) {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
            _ => {}
        }
        let owner = fs::symlink_metadata(parent)?;
        if !owner.is_dir()
            || owner.uid() != rustix::process::geteuid().as_raw()
            || owner.mode() & 0o022 != 0
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        DirBuilder::new().mode(0o700).create(&staging)?;
        let skills = parent.join(skill::DIRECTORY);
        // The staging directory excludes another live lease from this cache.
        if let Err(error) = remove_skill_tree(&skills) {
            let _ = fs::remove_dir(&staging);
            return Err(error);
        }
        DirBuilder::new()
            .mode(0o755)
            .create(&published)
            .inspect_err(|_| {
                let _ = fs::remove_dir(&staging);
            })?;
        Ok(Self {
            published,
            staging,
            skills,
            remaining_saved_bytes: AtomicUsize::new(MAX_SAVED_OUTPUT_BYTES),
        })
    }

    /// Publishes `bytes` read-only and returns the box path the model can read.
    pub(crate) fn save_output(
        &self,
        lease: LeaseIdentity,
        operation_id: OperationId,
        stream: &str,
        bytes: &[u8],
    ) -> Option<String> {
        self.remaining_saved_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(bytes.len())
            })
            .ok()?;
        let path = self.publish_output(lease, operation_id, stream, bytes);
        if path.is_none() {
            self.remaining_saved_bytes
                .fetch_add(bytes.len(), Ordering::Relaxed);
        }
        path
    }

    pub(crate) fn reserve_output(&self, count: usize) -> usize {
        self.remaining_saved_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                Some(remaining.saturating_sub(count))
            })
            .unwrap_or_default()
            .min(count)
    }

    pub(crate) fn saved_file(
        &self,
        lease: LeaseIdentity,
        operation: OperationId,
        stream: &str,
    ) -> io::Result<File> {
        File::open(self.published.join(output_name(lease, operation, stream)))
    }

    pub(crate) fn publish_output(
        &self,
        lease: LeaseIdentity,
        operation_id: OperationId,
        stream: &str,
        bytes: &[u8],
    ) -> Option<String> {
        let name = output_name(lease, operation_id, stream);
        let path = self.staging.join(&name);
        let written = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o444)
            .open(&path)
            .and_then(|mut file| file.write_all(bytes))
            .and_then(|()| fs::rename(&path, self.published.join(&name)));
        if written.is_err() {
            let _ = fs::remove_file(&path);
            return None;
        }
        Some(output_path(lease, operation_id, stream))
    }

    pub(crate) fn stage(&self, name: &str, size_bytes: usize) -> io::Result<Staged> {
        Self::stage_at(
            self.staging.join(name),
            self.published.join(name),
            size_bytes,
        )
    }

    fn stage_at(path: PathBuf, destination: PathBuf, size_bytes: usize) -> io::Result<Staged> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        Ok(Staged::new(
            Some((path, file)),
            destination,
            size_bytes,
            false,
        ))
    }

    pub(crate) fn stage_skill(&self, file: &skill::SkillFile) -> io::Result<Staged> {
        if !file.is_valid() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        protected_dir(&self.skills, None)?;
        let path = Path::new(&file.path);
        let (parent, name) = path
            .parent()
            .zip(path.file_name())
            .ok_or(io::ErrorKind::InvalidInput)?;
        let mut directory = self.skills.clone();
        for component in Path::new(&file.name).iter().chain(parent.iter()) {
            let child = directory.join(component);
            protected_dir(&child, Some(&directory))?;
            directory = child;
        }
        let destination = directory.join(name);
        match fs::symlink_metadata(&destination) {
            Ok(metadata) => {
                if !metadata.is_file() || !runner_owned(&metadata, 0o444) || metadata.nlink() != 1 {
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                if usize::try_from(metadata.len()) == Ok(file.size_bytes)
                    && Sha256::digest(fs::read(&destination)?).as_slice() == file.sha256
                {
                    return Ok(Staged::new(None, destination, file.size_bytes, true));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let mut staged = Self::stage_at(
            self.staging.join("skill-file"),
            destination,
            file.size_bytes,
        )?;
        staged.skill = true;
        Ok(staged)
    }

    pub(crate) fn open_output(&self, lease: LeaseIdentity, name: &str) -> io::Result<fs::File> {
        match parse_result_filename(name) {
            Some((run, _, "stdout" | "stderr")) if run == lease.run_id => {
                fs::File::open(self.published.join(name))
            }
            _ => Err(io::ErrorKind::NotFound.into()),
        }
    }
}

impl Drop for Results {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.published);
        let _ = remove_skill_tree(&self.skills);
        let _ = fs::remove_dir_all(&self.staging);
    }
}

fn runner_owned(metadata: &fs::Metadata, mode: u32) -> bool {
    metadata.uid() == rustix::process::geteuid().as_raw() && metadata.mode() & 0o7777 == mode
}

fn protected_dir(path: &Path, parent: Option<&Path>) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if !metadata.is_dir() || !runner_owned(&metadata, 0o555) {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let create = || {
                DirBuilder::new().mode(0o555).create(path)?;
                fs::set_permissions(path, fs::Permissions::from_mode(0o555))
            };
            if let Some(parent) = parent {
                with_owner_write(parent, create)
            } else {
                create()
            }
        }
        Err(error) => Err(error),
    }
}

fn with_owner_write<T>(path: &Path, operation: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
    if rustix::process::geteuid().is_root() {
        return operation();
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
    let result = operation();
    fs::set_permissions(path, fs::Permissions::from_mode(0o555))?;
    result
}

fn remove_skill_tree(path: &Path) -> io::Result<()> {
    // Production runs as root. An unprivileged runner needs owner write access to remove entries.
    fn allow_removal(path: &Path) -> io::Result<()> {
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
        for child in fs::read_dir(path)? {
            let child = child?;
            if child.file_type()?.is_dir() {
                allow_removal(&child.path())?;
            }
        }
        Ok(())
    }
    if !rustix::process::geteuid().is_root()
        && fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir())
    {
        allow_removal(path)?;
    }
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub(crate) fn output_path(lease: LeaseIdentity, operation_id: OperationId, stream: &str) -> String {
    format!(
        "{RESULTS_DIRECTORY}/{}",
        output_name(lease, operation_id, stream)
    )
}

fn output_name(lease: LeaseIdentity, operation_id: OperationId, stream: &str) -> String {
    if operation_id < RUN_OPERATION_RANGE {
        format!("{}-{operation_id}.{stream}", lease.lease_id)
    } else {
        run_result_filename(lease.run_id, operation_id, stream)
    }
}

pub(crate) struct Staged {
    temporary: Option<(PathBuf, File)>,
    destination: PathBuf,
    skill: bool,
    size_bytes: usize,
    written: usize,
    digest: Sha256,
}

impl Staged {
    fn new(
        temporary: Option<(PathBuf, File)>,
        destination: PathBuf,
        size_bytes: usize,
        skill: bool,
    ) -> Self {
        Self {
            temporary,
            destination,
            size_bytes,
            skill,
            written: 0,
            digest: Sha256::new(),
        }
    }

    pub(crate) fn needs_write(&self) -> bool {
        self.temporary.is_some()
    }

    pub(crate) fn append(&mut self, offset: usize, bytes: &[u8]) -> io::Result<()> {
        if offset != self.written || bytes.len() > self.size_bytes - self.written {
            return Err(io::ErrorKind::InvalidData.into());
        }
        if let Some((_, file)) = &mut self.temporary {
            file.write_all(bytes)?;
        }
        self.digest.update(bytes);
        self.written += bytes.len();
        Ok(())
    }

    pub(crate) fn publish(self, sha256: [u8; 32]) -> io::Result<()> {
        if self.written != self.size_bytes || self.digest.clone().finalize().as_slice() != sha256 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let Some((path, file)) = &self.temporary else {
            return Ok(());
        };
        file.set_permissions(fs::Permissions::from_mode(0o444))?;
        let rename = || fs::rename(path, &self.destination);
        if self.skill {
            let parent = self
                .destination
                .parent()
                .ok_or(io::ErrorKind::InvalidInput)?;
            with_owner_write(parent, rename)
        } else {
            rename()
        }
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if let Some((path, _)) = &self.temporary {
            let _ = fs::remove_file(path);
        }
    }
}
