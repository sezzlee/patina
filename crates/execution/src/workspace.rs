//! Bounded ustar framing for lease workspaces.

use core::ops::Range;

use thiserror::Error;

pub const MAX_WORKSPACE_BYTES: usize = 48 * 1024 * 1024;
pub const WORKSPACE: &str = "workspace";
pub const WORKSPACE_LISTING: &str = ".workspace-export/listed";
pub const PRUNED_NAMES: [&str; 5] = ["node_modules", ".venv", "venv", "__pycache__", ".git"];
pub const WORKSPACE_CONTENT_TYPE: &str = "application/x-tar";

const BLOCK: usize = 512;
const END: usize = 2 * BLOCK;
const CHECKSUM: Range<usize> = 148..156;

#[derive(Clone, Copy, Debug, Error)]
pub enum ArchiveError {
    #[error("workspace archive exceeds its size limit")]
    Limit,
    #[error("invalid workspace archive")]
    Invalid,
}

#[must_use]
pub fn excluded(path: &str) -> bool {
    path.split('/').any(|part| PRUNED_NAMES.contains(&part))
}

#[must_use]
pub fn relative_path(path: &str) -> Option<&str> {
    let (root, tail) = path.split_once('/')?;
    (root == WORKSPACE
        && !tail.chars().any(|c| c == '\\' || c.is_control())
        && tail.split('/').all(|part| !matches!(part, "" | "." | "..")))
    .then_some(tail)
}

pub struct Entry<'a> {
    pub path: Option<String>,
    pub regular: bool,
    pub data: &'a [u8],
}

/// Read every entry and require a complete, zero-padded ustar trailer.
///
/// # Errors
///
/// Rejects oversized, malformed, or incomplete input, or a rejected entry.
pub fn read<'a>(
    mut remaining: &'a [u8],
    mut visit: impl FnMut(Entry<'a>) -> Result<(), ArchiveError>,
) -> Result<(), ArchiveError> {
    if remaining.len() > MAX_WORKSPACE_BYTES {
        return Err(ArchiveError::Limit);
    }
    if !remaining.len().is_multiple_of(BLOCK) {
        return Err(ArchiveError::Invalid);
    }
    loop {
        let header = remaining.get(..BLOCK).ok_or(ArchiveError::Invalid)?;
        if header.iter().all(|&byte| byte == 0) {
            return if remaining.len() >= END && remaining.iter().all(|&byte| byte == 0) {
                Ok(())
            } else {
                Err(ArchiveError::Invalid)
            };
        }
        if &header[257..263] != b"ustar\0" || octal(&header[CHECKSUM])? != checksum(header) {
            return Err(ArchiveError::Invalid);
        }
        let size = octal(&header[124..136])?;
        let data = remaining
            .get(BLOCK..BLOCK.checked_add(size).ok_or(ArchiveError::Invalid)?)
            .ok_or(ArchiveError::Invalid)?;
        let padded = BLOCK + size.div_ceil(BLOCK) * BLOCK;
        remaining = remaining.get(padded..).ok_or(ArchiveError::Invalid)?;
        let name = field(&header[..100]);
        let prefix = field(&header[345..500]);
        let path = match (prefix, name) {
            (Some(""), Some(name)) => Some(name.to_owned()),
            (Some(prefix), Some(name)) => Some(format!("{prefix}/{name}")),
            _ => None,
        };
        visit(Entry {
            path,
            regular: matches!(header[156], 0 | b'0'),
            data,
        })?;
    }
}

fn field(bytes: &[u8]) -> Option<&str> {
    std::str::from_utf8(bytes.split(|&byte| byte == 0).next()?).ok()
}

fn octal(bytes: &[u8]) -> Result<usize, ArchiveError> {
    let value = std::str::from_utf8(bytes).map_err(|_| ArchiveError::Invalid)?;
    let value = value.trim_matches([' ', '\0']);
    if !value.bytes().all(|byte| matches!(byte, b'0'..=b'7')) {
        return Err(ArchiveError::Invalid);
    }
    usize::from_str_radix(value, 8).map_err(|_| ArchiveError::Invalid)
}

fn checksum(header: &[u8]) -> usize {
    header
        .iter()
        .enumerate()
        .map(|(i, &byte)| usize::from(if CHECKSUM.contains(&i) { b' ' } else { byte }))
        .sum()
}

#[derive(Default)]
pub struct Builder(Vec<u8>);

impl Builder {
    /// Add one regular file.
    ///
    /// # Errors
    ///
    /// Rejects an unrepresentable path or an archive that would exceed the limit.
    pub fn append(&mut self, path: &str, data: &[u8]) -> Result<(), ArchiveError> {
        if data.len() > MAX_WORKSPACE_BYTES {
            return Err(ArchiveError::Limit);
        }
        let padded = data.len().div_ceil(BLOCK) * BLOCK;
        if self.0.len() + BLOCK + padded + END > MAX_WORKSPACE_BYTES {
            return Err(ArchiveError::Limit);
        }
        let (prefix, name) = if path.len() <= 100 {
            ("", path)
        } else {
            let (index, _) = path
                .rmatch_indices('/')
                .find(|(index, _)| *index <= 155 && path.len() - index - 1 <= 100)
                .ok_or(ArchiveError::Invalid)?;
            (&path[..index], &path[index + 1..])
        };
        if name.is_empty() || path.as_bytes().contains(&0) {
            return Err(ArchiveError::Invalid);
        }
        let mut header = [0; BLOCK];
        header[..name.len()].copy_from_slice(name.as_bytes());
        header[345..345 + prefix.len()].copy_from_slice(prefix.as_bytes());
        header[100..107].copy_from_slice(b"0000600");
        header[108..115].copy_from_slice(b"0000000");
        header[116..123].copy_from_slice(b"0000000");
        header[124..135].copy_from_slice(format!("{:011o}", data.len()).as_bytes());
        header[136..147].copy_from_slice(b"00000000000");
        header[156] = b'0';
        header[257..263].copy_from_slice(b"ustar\0");
        header[263..265].copy_from_slice(b"00");
        let sum = checksum(&header);
        header[148..154].copy_from_slice(format!("{sum:06o}").as_bytes());
        header[155] = b' ';
        self.0.extend_from_slice(&header);
        self.0.extend_from_slice(data);
        self.0.resize(self.0.len() + padded - data.len(), 0);
        Ok(())
    }

    #[must_use]
    pub fn finish(mut self) -> Vec<u8> {
        self.0.resize(self.0.len() + END, 0);
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_archive_bounds_include_headers_padding_and_trailer() {
        let mut builder = Builder::default();
        let data = vec![42; MAX_WORKSPACE_BYTES - 3 * BLOCK];
        builder.append("workspace/large", &data).unwrap();
        assert!(matches!(
            builder.append("extra", &[]),
            Err(ArchiveError::Limit)
        ));
        let archive = builder.finish();
        assert_eq!(archive.len(), MAX_WORKSPACE_BYTES);
        read(&archive, |entry| {
            assert_eq!(entry.path.as_deref(), Some("workspace/large"));
            assert_eq!(entry.data, data);
            Ok(())
        })
        .unwrap();
        assert!(matches!(
            read(&archive[..archive.len() - BLOCK], |_| Ok(())),
            Err(ArchiveError::Invalid)
        ));
        assert!(matches!(
            read(&vec![0; MAX_WORKSPACE_BYTES + 1], |_| Ok(())),
            Err(ArchiveError::Limit)
        ));
    }
}
