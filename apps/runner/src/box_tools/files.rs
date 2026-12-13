use std::{fs::File, io::Read, path::Path};

use patina_execution::{box_tools::ErrorCode, skill};
use rustix::{
    fd::OwnedFd,
    fs::{self, CWD, FileType, Mode, OFlags, Stat},
    io::Errno,
};

use super::{Result, Scan};

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC);
const NONBLOCKING: OFlags = OFlags::RDONLY
    .union(OFlags::NONBLOCK)
    .union(OFlags::CLOEXEC);

pub(super) struct Root {
    fd: OwnedFd,
    skill_alias: bool,
    #[cfg(not(target_os = "linux"))]
    stat: Stat,
}

impl Root {
    pub(super) fn open(path: &Path) -> Result<Self> {
        let fd = fs::openat(CWD, path, DIRECTORY | OFlags::NOFOLLOW, Mode::empty())
            .map_err(path_error)?;
        Ok(Self {
            #[cfg(not(target_os = "linux"))]
            stat: fs::fstat(&fd).map_err(path_error)?,
            fd,
            skill_alias: false,
        })
    }

    pub(super) fn open_skills(parent: &Path) -> Result<Self> {
        let mut root = Self::open(&parent.join(skill::DIRECTORY))?;
        root.skill_alias = true;
        Ok(root)
    }

    fn physical_path<'a>(&self, path: &'a Path) -> &'a Path {
        if self.skill_alias
            && let Ok(path) = path.strip_prefix(skill::ALIAS)
        {
            return if path.as_os_str().is_empty() {
                Path::new(".")
            } else {
                path
            };
        }
        path
    }

    #[cfg(target_os = "linux")]
    fn open_beneath(&self, path: &Path, flags: OFlags) -> Result<OwnedFd> {
        use fs::ResolveFlags;
        fs::openat2(
            &self.fd,
            self.physical_path(path),
            flags,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_XDEV,
        )
        .map_err(path_error)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn directory(&self, path: &Path) -> Result<OwnedFd> {
        self.open_beneath(path, DIRECTORY)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn file(&self, path: &Path) -> Result<File> {
        // Pin and check the inode before reopening it for content I/O.
        use rustix::fd::AsRawFd;
        let entry = self.regular_entry(path)?;
        let fd = fs::openat(
            CWD,
            format!("/proc/self/fd/{}", entry.as_raw_fd()),
            NONBLOCKING,
            Mode::empty(),
        )
        .map_err(path_error)?;
        regular(&fs::fstat(&fd).map_err(path_error)?)?;
        Ok(File::from(fd))
    }

    #[cfg(target_os = "linux")]
    fn regular_entry(&self, path: &Path) -> Result<OwnedFd> {
        let entry = self.open_beneath(path, OFlags::PATH | OFlags::CLOEXEC)?;
        regular(&fs::fstat(&entry).map_err(path_error)?)?;
        Ok(entry)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn check_file(&self, path: &Path) -> Result<()> {
        self.regular_entry(path).map(drop)
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn directory(&self, path: &Path) -> Result<OwnedFd> {
        let fd = self.open_beneath(path, DIRECTORY)?;
        self.same_device(&fs::fstat(&fd).map_err(path_error)?)?;
        Ok(fd)
    }

    #[cfg(not(target_os = "linux"))]
    fn open_beneath(&self, path: &Path, flags: OFlags) -> Result<OwnedFd> {
        use std::path::Component;
        if path
            .components()
            .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
        {
            return Err(ErrorCode::InvalidPath);
        }
        fs::openat(
            &self.fd,
            self.physical_path(path),
            flags | OFlags::NOFOLLOW_ANY,
            Mode::empty(),
        )
        .map_err(path_error)
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn file(&self, path: &Path) -> Result<File> {
        let before = self.regular_entry(path)?;
        let fd = self.open_beneath(path, NONBLOCKING)?;
        let after = fs::fstat(&fd).map_err(path_error)?;
        regular(&after)?;
        self.same_device(&after)?;
        if before.st_ino != after.st_ino {
            return Err(ErrorCode::InvalidPath);
        }
        Ok(File::from(fd))
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn check_file(&self, path: &Path) -> Result<()> {
        self.regular_entry(path).map(drop)
    }

    #[cfg(not(target_os = "linux"))]
    fn regular_entry(&self, path: &Path) -> Result<Stat> {
        use fs::AtFlags;
        if self.skill_alias && path == Path::new(skill::ALIAS) {
            return Err(ErrorCode::UnsupportedFile);
        }
        let name = path.file_name().ok_or(ErrorCode::UnsupportedFile)?;
        let parent = path.parent().filter(|path| !path.as_os_str().is_empty());
        let directory = self.directory(parent.unwrap_or_else(|| Path::new(".")))?;
        let stat = fs::statat(&directory, name, AtFlags::SYMLINK_NOFOLLOW).map_err(path_error)?;
        regular(&stat)?;
        self.same_device(&stat)?;
        Ok(stat)
    }

    #[cfg(not(target_os = "linux"))]
    fn same_device(&self, stat: &Stat) -> Result<()> {
        if stat.st_dev != self.stat.st_dev {
            return Err(ErrorCode::InvalidPath);
        }
        Ok(())
    }
}

pub(super) fn regular(stat: &Stat) -> Result<()> {
    match FileType::from_raw_mode(stat.st_mode) {
        FileType::Symlink => Err(ErrorCode::InvalidPath),
        FileType::RegularFile if stat.st_nlink == 1 => Ok(()),
        _ => Err(ErrorCode::UnsupportedFile),
    }
}

pub(super) fn path_error(error: Errno) -> ErrorCode {
    match error {
        Errno::NOENT => ErrorCode::NotFound,
        Errno::LOOP | Errno::XDEV | Errno::NAMETOOLONG => ErrorCode::InvalidPath,
        Errno::NOTDIR => ErrorCode::UnsupportedFile,
        _ => ErrorCode::Io,
    }
}

pub(super) fn bytes(scan: &Scan, file: &mut File, limit: usize) -> Result<Vec<u8>> {
    let (data, partial) = prefix(scan, file, limit)?;
    if partial {
        Err(ErrorCode::ScanLimit)
    } else {
        Ok(data)
    }
}

pub(super) fn prefix(scan: &Scan, file: &mut File, limit: usize) -> Result<(Vec<u8>, bool)> {
    let mut buffer = Vec::new();
    let mut chunk = [0; 8192];
    loop {
        scan.check()?;
        let size = (limit + 1 - buffer.len()).min(chunk.len());
        let read = match file.read(&mut chunk[..size]) {
            Ok(0) => return Ok((buffer, false)),
            Ok(read) => read,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(ErrorCode::Io),
        };
        if buffer.len() + read > limit {
            buffer.extend_from_slice(&chunk[..limit - buffer.len()]);
            return Ok((buffer, true));
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}
