use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{OutputChunk, box_tools::Bash};

pub const MAX_RUNNING_JOBS: usize = 4;
pub const MAX_LEASE_JOBS: usize = 32;
pub const MAX_POLL_MS: u64 = 5000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JobId(pub Uuid);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum JobRequest {
    /// The Bash timeout is required and capped only by the lease.
    Start {
        id: JobId,
        bash: Bash,
    },
    Poll {
        id: JobId,
        cursor: JobCursor,
        wait_ms: u64,
    },
    List,
    Stop {
        id: JobId,
    },
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobCursor {
    pub stdout: u64,
    pub stderr: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum JobState {
    Running,
    Exited { code: i32 },
    Signalled { signal: i32 },
    TimedOut,
    Stopped,
    StartFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobStatus {
    pub id: JobId,
    pub state: JobState,
    pub elapsed_ms: u64,
    pub remaining_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobStream {
    pub data: Option<OutputChunk>,
    pub skipped_bytes: u64,
    pub observed_bytes: u64,
    pub saved_path: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "code", rename_all = "snake_case", deny_unknown_fields)]
pub enum JobError {
    UnknownJob,
    JobIdConflict,
    RunningLimit { limit: usize },
    LeaseLimit { limit: usize },
    InvalidCursor,
}
