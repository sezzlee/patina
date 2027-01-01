use std::{path::Path, time::Duration};

use crate::jobs::{JobCursor, JobError, JobStatus, JobStream};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const PAGE_BYTES: usize = 32 * 1024;
pub const READ_LINES: usize = 200;
pub const GREP_MATCHES: usize = 100;
pub const GLOB_PATHS: usize = 200;
pub const SCAN_PATHS: usize = 2_000;
pub const SCAN_BYTES: usize = 32 * 1024 * 1024;
pub const TOOL_TIMEOUT: Duration = Duration::from_secs(5);
pub const PATH_BYTES: usize = 4095;
pub const PATTERN_BYTES: usize = 4096;
pub const CURSOR_BYTES: usize = 96;
pub const LINE_PREVIEW_BYTES: usize = 4096;
pub const GREP_PREVIEW_BYTES: usize = 1024;
pub const IGNORE_FILE_BYTES: usize = 64 * 1024;
pub const MIN_PAGE_BYTES: usize = 512;
pub const MUTATION_TEXT_BYTES: usize = 32 * 1024;
pub const REVISION_BYTES: usize = 64;
pub const BASH_COMMAND_BYTES: usize = 16 * 1024;
pub const BASH_PREVIEW_BYTES: usize = 16 * 1024;
pub const BASH_DEFAULT_TIMEOUT_MS: u64 = 30_000;
pub const BASH_MAX_TIMEOUT_MS: u64 = 120_000;

/// Drops a character cut off at the end, so text shown or saved in parts stays readable.
#[must_use]
pub fn whole_characters(bytes: &[u8]) -> &[u8] {
    let tail = bytes.len().saturating_sub(3);
    let cut = bytes[tail..]
        .iter()
        .rposition(|byte| byte & 0xc0 == 0xc0)
        .map(|at| tail + at)
        .filter(|at| {
            std::str::from_utf8(&bytes[*at..]).is_err_and(|error| error.error_len().is_none())
        });
    cut.map_or(bytes, |at| &bytes[..at])
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct WorkspacePath(String);

#[derive(Debug, Error)]
#[error("expected a relative workspace path without parent components")]
pub struct InvalidPath;

impl TryFrom<String> for WorkspacePath {
    type Error = InvalidPath;

    fn try_from(path: String) -> Result<Self, Self::Error> {
        if path.is_empty()
            || path.len() > PATH_BYTES
            || path.starts_with('/')
            || path.as_bytes().contains(&0)
            || path.split('/').any(|part| part == "..")
        {
            return Err(InvalidPath);
        }
        let normalized = path
            .split('/')
            .filter(|part| !part.is_empty() && *part != ".")
            .collect::<Vec<_>>()
            .join("/");
        Ok(Self(if normalized.is_empty() {
            ".".to_owned()
        } else {
            normalized
        }))
    }
}

impl WorkspacePath {
    #[must_use]
    pub fn as_path(&self) -> &Path {
        Path::new(&self.0)
    }
}

impl Default for WorkspacePath {
    fn default() -> Self {
        Self(".".to_owned())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Revision(String);

impl From<String> for Revision {
    fn from(value: String) -> Self {
        Self(value)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Read {
    pub path: WorkspacePath,
    pub start_line: Option<u64>,
    pub max_lines: Option<usize>,
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Write {
    pub path: WorkspacePath,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<Revision>,
}

impl Write {
    /// # Errors
    /// Rejects oversized input or text containing a NUL byte.
    pub fn validate(&self) -> Result<(), ErrorCode> {
        validate_mutation_text(&[&self.text])
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Edit {
    pub path: WorkspacePath,
    pub old_string: String,
    pub new_string: String,
    pub expected_revision: Revision,
    #[serde(default)]
    pub replace_all: bool,
}

impl Edit {
    /// # Errors
    /// Rejects oversized input, text containing a NUL byte, or an empty search.
    pub fn validate(&self) -> Result<(), ErrorCode> {
        validate_mutation_text(&[&self.old_string, &self.new_string])?;
        if self.old_string.is_empty() {
            return Err(ErrorCode::EmptySearch);
        }
        Ok(())
    }
}

fn validate_mutation_text(texts: &[&str]) -> Result<(), ErrorCode> {
    if texts.iter().map(|text| text.len()).sum::<usize>() > MUTATION_TEXT_BYTES {
        return Err(ErrorCode::TooLarge);
    }
    if texts.iter().any(|text| text.as_bytes().contains(&0)) {
        return Err(ErrorCode::NotText);
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grep {
    pub pattern: String,
    #[serde(default)]
    pub path: WorkspacePath,
    pub include: Option<String>,
    #[serde(default)]
    pub literal: bool,
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Glob {
    pub pattern: String,
    #[serde(default)]
    pub path: WorkspacePath,
    pub cursor: Option<String>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bash {
    pub command: String,
    #[serde(default)]
    pub cwd: WorkspacePath,
    pub timeout_ms: Option<u64>,
}

impl std::fmt::Debug for Bash {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Bash").finish_non_exhaustive()
    }
}

impl Bash {
    /// # Errors
    /// Rejects an oversized command, a NUL byte, or a zero timeout.
    pub fn validate(&self) -> Result<(), ErrorCode> {
        if self.command.len() > BASH_COMMAND_BYTES || self.command.as_bytes().contains(&0) {
            return Err(ErrorCode::InvalidCommand);
        }
        if self.timeout_ms == Some(0) {
            return Err(ErrorCode::InvalidTimeout);
        }
        Ok(())
    }

    #[must_use]
    pub fn timeout(&self) -> Duration {
        Duration::from_millis(
            self.timeout_ms
                .unwrap_or(BASH_DEFAULT_TIMEOUT_MS)
                .min(BASH_MAX_TIMEOUT_MS),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BashStatus {
    Exited,
    Signalled,
    TimedOut,
    Cancelled,
    StartFailed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BashStream {
    pub preview: String,
    pub preview_truncated: bool,
    pub capture_complete: bool,
    pub observed_bytes: u64,
    pub stored_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub saved_path: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tool", rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolResult {
    Job {
        status: JobStatus,
    },
    Jobs {
        jobs: Vec<JobStatus>,
    },
    JobOutput {
        status: JobStatus,
        cursor: JobCursor,
        stdout: JobStream,
        stderr: JobStream,
    },
    JobError {
        error: JobError,
    },
    Read {
        revision: String,
        lines: Vec<ReadLine>,
        cursor: Option<String>,
        truncated: bool,
    },
    Write {
        revision: Revision,
        size_bytes: usize,
        created: bool,
    },
    Edit {
        revision: Revision,
        size_bytes: usize,
        replacements: usize,
    },
    Bash {
        status: BashStatus,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        promotion_error: Option<JobError>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        exit_code: Option<i32>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        signal: Option<i32>,
        duration_ms: u64,
        stdout: BashStream,
        stderr: BashStream,
    },
    Grep {
        matches: Vec<GrepMatch>,
        cursor: Option<String>,
        truncated: bool,
        scan_limited: bool,
    },
    Glob {
        paths: Vec<String>,
        cursor: Option<String>,
        truncated: bool,
        scan_limited: bool,
    },
    Error {
        code: ErrorCode,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadLine {
    pub line: u64,
    pub byte_offset: usize,
    pub text: String,
    pub ending: LineEnding,
    pub truncated: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LineEnding {
    #[serde(rename = "\n")]
    Lf,
    #[serde(rename = "\r\n")]
    CrLf,
    #[serde(rename = "")]
    None,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrepMatch {
    pub path: String,
    pub line: u64,
    pub column: usize,
    pub text: String,
    pub truncated: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidPath,
    NotDirectory,
    NotFound,
    UnsupportedFile,
    NotRegularFile,
    NotText,
    InvalidPattern,
    InvalidCursor,
    InvalidRange,
    Exists,
    StaleRevision,
    EmptySearch,
    NoMatch,
    MultipleMatches,
    InvalidCommand,
    InvalidTimeout,
    TooLarge,
    OutputLimit,
    ScanLimit,
    Io,
}
