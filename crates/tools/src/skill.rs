pub mod lock;
pub mod source;

use std::{
    collections::BTreeMap,
    io::{Cursor, Read},
    str,
};

use bytes::Bytes;
use serde::{Deserialize, Deserializer};
use serde_path_to_error::Segment;
use serde_saphyr::MergeKeyPolicy;
use sha2::{Digest, Sha256};
use thiserror::Error;
use zip::{CompressionMethod, ZipArchive};

pub const MAX_ZIP_BYTES: usize = 8 * 1024 * 1024;
use patina_execution::skill::{MANIFEST as SKILL_MD, valid_name, valid_path};
pub use patina_execution::skill::{
    MAX_FILE_BYTES, MAX_FILES, MAX_PACKAGE_BYTES, MAX_PATH_BYTES, MAX_SKILL_MD_BYTES,
};
pub const MAX_ENTRIES: usize = 1024;

const DIGEST_DOMAIN: &[u8] = b"patina-skill-package-v1";
const UNIX_TYPE_MASK: u32 = 0o170_000;
const UNIX_DIRECTORY: u32 = 0o040_000;
const UNIX_REGULAR: u32 = 0o100_000;
const UNIX_SYMLINK: u32 = 0o120_000;

#[derive(Debug, Error)]
pub enum PackageError {
    #[error("ZIP upload exceeds the size limit")]
    ZipTooLarge,
    #[error("invalid ZIP archive")]
    InvalidZip,
    #[error("too many package entries")]
    TooManyEntries,
    #[error("too many package files")]
    TooManyFiles,
    #[error("package exceeds the uncompressed size limit")]
    PackageTooLarge,
    #[error("file {path:?} exceeds the size limit")]
    FileTooLarge { path: String },
    #[error("SKILL.md exceeds the size limit")]
    SkillMdTooLarge,
    #[error("ZIP entry path is not UTF-8")]
    InvalidPathEncoding,
    #[error("invalid package path {path:?}")]
    InvalidPath { path: String },
    #[error("package contains duplicate paths")]
    DuplicatePath,
    #[error("ZIP entry {path:?} is encrypted")]
    EncryptedEntry { path: String },
    #[error("ZIP entry {path:?} uses an unsupported compression method")]
    UnsupportedCompression { path: String },
    #[error("ZIP entry {path:?} is a symbolic link")]
    Symlink { path: String },
    #[error("ZIP entry {path:?} has an unsupported file type")]
    UnsupportedFileType { path: String },
    #[error("could not read ZIP entry {path:?}")]
    UnreadableEntry { path: String },
    #[error("package is missing SKILL.md")]
    MissingSkillMd,
    #[error("package has an ambiguous root directory")]
    AmbiguousRoot,
    #[error("SKILL.md is not UTF-8")]
    InvalidSkillMdEncoding,
    #[error("SKILL.md is missing a frontmatter delimiter")]
    MissingFrontmatter,
    #[error("SKILL.md frontmatter must be a valid YAML mapping")]
    InvalidFrontmatter,
    #[error("SKILL.md frontmatter is missing {field}")]
    MissingField { field: &'static str },
    #[error("SKILL.md frontmatter has an invalid {field} field")]
    InvalidField { field: &'static str },
    #[error("SKILL.md name must match the enclosing directory")]
    NameDirectoryMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillName(String);

impl SkillName {
    fn parse(name: String) -> Result<Self, PackageError> {
        if !valid_name(&name) {
            return Err(PackageError::InvalidField { field: "name" });
        }
        Ok(Self(name))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug)]
pub struct SkillManifest {
    name: SkillName,
    description: String,
    license: Option<String>,
    compatibility: Option<String>,
    metadata: BTreeMap<String, String>,
    allowed_tools: Option<String>,
}

impl SkillManifest {
    #[must_use]
    pub fn name(&self) -> &SkillName {
        &self.name
    }

    #[must_use]
    pub fn description(&self) -> &str {
        &self.description
    }

    #[must_use]
    pub fn license(&self) -> Option<&str> {
        self.license.as_deref()
    }

    #[must_use]
    pub fn compatibility(&self) -> Option<&str> {
        self.compatibility.as_deref()
    }

    #[must_use]
    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }

    #[must_use]
    pub fn allowed_tools(&self) -> Option<&str> {
        self.allowed_tools.as_deref()
    }
}

#[derive(Debug)]
pub struct SkillFile {
    path: String,
    bytes: Bytes,
    sha256: [u8; 32],
}

impl SkillFile {
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    #[must_use]
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    #[must_use]
    pub fn sha256(&self) -> [u8; 32] {
        self.sha256
    }
}

#[derive(Debug)]
pub struct SkillPackage {
    manifest: SkillManifest,
    body: String,
    files: Vec<SkillFile>,
    digest: [u8; 32],
}

impl SkillPackage {
    pub fn from_zip(bytes: &[u8]) -> Result<Self, PackageError> {
        if bytes.len() > MAX_ZIP_BYTES {
            return Err(PackageError::ZipTooLarge);
        }
        let mut archive =
            ZipArchive::new(Cursor::new(bytes)).map_err(|_| PackageError::InvalidZip)?;
        if archive.has_duplicate_names() {
            return Err(PackageError::DuplicatePath);
        }
        if archive.len() > MAX_ENTRIES {
            return Err(PackageError::TooManyEntries);
        }

        let mut entries = BTreeMap::new();
        for index in 0..archive.len() {
            let entry = archive
                .by_index_data(index)
                .map_err(|_| PackageError::InvalidZip)?;
            let path =
                str::from_utf8(entry.name_raw()).map_err(|_| PackageError::InvalidPathEncoding)?;
            if entry.encrypted() {
                return Err(PackageError::EncryptedEntry { path: path.into() });
            }
            if !matches!(
                entry.compression(),
                CompressionMethod::Stored | CompressionMethod::Deflated
            ) {
                return Err(PackageError::UnsupportedCompression { path: path.into() });
            }
            let file_type = entry.unix_mode().unwrap_or_default() & UNIX_TYPE_MASK;
            match file_type {
                UNIX_SYMLINK => return Err(PackageError::Symlink { path: path.into() }),
                UNIX_DIRECTORY | UNIX_REGULAR | 0 => {}
                _ => return Err(PackageError::UnsupportedFileType { path: path.into() }),
            }
            if file_type == UNIX_DIRECTORY || path.ends_with('/') {
                validate_path(path.strip_suffix('/').unwrap_or(path))?;
                continue;
            }
            insert_entry(&mut entries, path.into(), index)?;
        }
        archive
            .validate_header_consistency()
            .map_err(|_| PackageError::InvalidZip)?;
        build_package(entries, |index, path, limit| {
            let unreadable = |_| PackageError::UnreadableEntry { path: path.into() };
            let mut entry = archive
                .by_index(index)
                .map_err(|_| PackageError::UnreadableEntry { path: path.into() })?;
            let mut bytes = Vec::new();
            let mut bounded = (&mut entry).take(limit as u64);
            bounded.read_to_end(&mut bytes).map_err(unreadable)?;
            // Probe separately so crossing the limit cannot grow a full output buffer.
            if entry.read(&mut [0]).map_err(unreadable)? != 0 {
                return Ok(None);
            }
            Ok(Some(bytes.into()))
        })
    }

    pub fn from_files(
        files: impl IntoIterator<Item = (String, Bytes)>,
    ) -> Result<Self, PackageError> {
        let mut entries = BTreeMap::new();
        let mut remaining = MAX_PACKAGE_BYTES;
        for (index, (path, bytes)) in files.into_iter().enumerate() {
            if index == MAX_ENTRIES {
                return Err(PackageError::TooManyEntries);
            }
            let size = bytes.len();
            if insert_entry(&mut entries, path, bytes)? {
                remaining = remaining
                    .checked_sub(size)
                    .ok_or(PackageError::PackageTooLarge)?;
            }
        }
        build_package(entries, |bytes, _, limit| {
            Ok((bytes.len() <= limit).then_some(bytes))
        })
    }

    #[must_use]
    pub fn manifest(&self) -> &SkillManifest {
        &self.manifest
    }

    #[must_use]
    pub fn body(&self) -> &str {
        &self.body
    }

    #[must_use]
    pub fn files(&self) -> &[SkillFile] {
        &self.files
    }

    #[must_use]
    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }
}

fn validate_path(path: &str) -> Result<(), PackageError> {
    if !valid_path(path) {
        return Err(PackageError::InvalidPath { path: path.into() });
    }
    Ok(())
}

fn insert_entry<T>(
    entries: &mut BTreeMap<String, T>,
    path: String,
    source: T,
) -> Result<bool, PackageError> {
    validate_path(&path)?;
    let (parent, filename) = path.rsplit_once('/').unwrap_or(("", &path));
    if filename == ".DS_Store" || parent.split('/').any(|part| part == "__MACOSX") {
        return Ok(false);
    }
    if entries.len() == MAX_FILES {
        return Err(PackageError::TooManyFiles);
    }
    if entries.insert(path, source).is_some() {
        return Err(PackageError::DuplicatePath);
    }
    Ok(true)
}

fn package_root<T>(entries: &BTreeMap<String, T>) -> Result<Option<String>, PackageError> {
    if entries.contains_key(SKILL_MD) {
        return Ok(None);
    }
    let root = entries
        .keys()
        .filter_map(|path| path.split_once('/'))
        .find_map(|(root, path)| (path == SKILL_MD).then_some(root))
        .ok_or(PackageError::MissingSkillMd)?;
    if entries
        .keys()
        .any(|path| path.split_once('/').is_none_or(|(top, _)| top != root))
    {
        return Err(PackageError::AmbiguousRoot);
    }
    Ok(Some(root.into()))
}

fn build_package<T>(
    entries: BTreeMap<String, T>,
    mut read: impl FnMut(T, &str, usize) -> Result<Option<Bytes>, PackageError>,
) -> Result<SkillPackage, PackageError> {
    for path in entries.keys() {
        for (separator, _) in path.match_indices('/') {
            if entries.contains_key(&path[..separator]) {
                return Err(PackageError::InvalidPath { path: path.clone() });
            }
        }
    }
    let root = package_root(&entries)?;
    let mut remaining = MAX_PACKAGE_BYTES;
    let mut files = Vec::with_capacity(entries.len());
    let mut digest = Sha256::new();
    digest.update(DIGEST_DOMAIN);
    for (mut path, source) in entries {
        if let Some(root) = &root {
            path.drain(..=root.len());
            validate_path(&path)?;
        }
        let file_limit = if path == SKILL_MD {
            MAX_SKILL_MD_BYTES
        } else {
            MAX_FILE_BYTES
        };
        let bytes = read(source, &path, remaining.min(file_limit))?.ok_or_else(|| {
            if remaining < file_limit {
                PackageError::PackageTooLarge
            } else if path == SKILL_MD {
                PackageError::SkillMdTooLarge
            } else {
                PackageError::FileTooLarge { path: path.clone() }
            }
        })?;
        remaining -= bytes.len();
        digest.update((path.len() as u64).to_be_bytes());
        digest.update(path.as_bytes());
        digest.update((bytes.len() as u64).to_be_bytes());
        digest.update(&bytes);
        let sha256 = Sha256::digest(&bytes).into();
        files.push(SkillFile {
            path,
            bytes,
            sha256,
        });
    }
    let skill_md = files
        .iter()
        .find(|file| file.path == SKILL_MD)
        .ok_or(PackageError::MissingSkillMd)?;
    let (manifest, body) = parse_skill_md(&skill_md.bytes)?;
    if root.is_some_and(|root| root != manifest.name.as_str()) {
        return Err(PackageError::NameDirectoryMismatch);
    }
    let body = body.to_owned();
    Ok(SkillPackage {
        manifest,
        body,
        files,
        digest: digest.finalize().into(),
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Frontmatter {
    #[serde(default, deserialize_with = "present_field")]
    name: Option<String>,
    #[serde(default, deserialize_with = "present_field")]
    description: Option<String>,
    #[serde(default, deserialize_with = "present_field")]
    license: Option<String>,
    #[serde(default, deserialize_with = "present_field")]
    compatibility: Option<String>,
    #[serde(default, deserialize_with = "present_field")]
    metadata: Option<BTreeMap<String, String>>,
    #[serde(default, deserialize_with = "present_field")]
    allowed_tools: Option<String>,
}

fn present_field<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

fn parse_skill_md(bytes: &[u8]) -> Result<(SkillManifest, &str), PackageError> {
    let text = str::from_utf8(bytes).map_err(|_| PackageError::InvalidSkillMdEncoding)?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let text = text
        .strip_prefix("---\n")
        .or_else(|| text.strip_prefix("---\r\n"))
        .ok_or(PackageError::MissingFrontmatter)?;
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        if matches!(line, "---" | "---\n" | "---\r\n") {
            let manifest = parse_frontmatter(&text[..offset])?;
            return Ok((manifest, &text[offset + line.len()..]));
        }
        offset += line.len();
    }
    Err(PackageError::MissingFrontmatter)
}

fn parse_frontmatter(yaml: &str) -> Result<SkillManifest, PackageError> {
    let options = serde_saphyr::options! {
        no_schema: true,
        with_snippet: false,
        merge_keys: MergeKeyPolicy::AsOrdinary,
    };
    let mut field = None;
    let raw: Frontmatter =
        serde_saphyr::with_deserializer_from_str_with_options(yaml, options, |deserializer| {
            serde_path_to_error::deserialize(deserializer).map_err(|error| {
                field = match error.path().iter().next() {
                    Some(Segment::Map { key }) => match key.as_str() {
                        "name" => Some("name"),
                        "description" => Some("description"),
                        "license" => Some("license"),
                        "compatibility" => Some("compatibility"),
                        "metadata" => Some("metadata"),
                        "allowed-tools" => Some("allowed-tools"),
                        _ => None,
                    },
                    _ => None,
                };
                error.into_inner()
            })
        })
        .map_err(|_| {
            field.map_or(PackageError::InvalidFrontmatter, |field| {
                PackageError::InvalidField { field }
            })
        })?;
    let name = SkillName::parse(
        raw.name
            .ok_or(PackageError::MissingField { field: "name" })?,
    )?;
    let description = raw.description.ok_or(PackageError::MissingField {
        field: "description",
    })?;
    if description.trim().is_empty() || description.chars().count() > 1024 {
        return Err(PackageError::InvalidField {
            field: "description",
        });
    }
    if raw
        .compatibility
        .as_ref()
        .is_some_and(|value| value.chars().count() > 500)
    {
        return Err(PackageError::InvalidField {
            field: "compatibility",
        });
    }
    Ok(SkillManifest {
        name,
        description,
        license: raw.license,
        compatibility: raw.compatibility,
        metadata: raw.metadata.unwrap_or_default(),
        allowed_tools: raw.allowed_tools,
    })
}

#[cfg(test)]
mod tests;
