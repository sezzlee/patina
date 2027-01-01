use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use subtle::ConstantTimeEq;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};

use crate::box_tools::{Bash, Edit, Glob, Grep, Read, ToolResult, Write};
use uuid::Uuid;

pub const MAX_FRAME_BYTES: usize = 256 * 1024;
pub const MAX_CHUNK_BYTES: usize = 16 * 1024;
pub const MAX_CAPTURE_BYTES: usize = 1024 * 1024;
const VERSION: u16 = 6;
pub const MAX_RESULT_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_RUN_RESULT_BYTES: usize = 32 * 1024 * 1024;
pub const RESULTS_DIRECTORY: &str = "@results";
pub const RESULTS_PARENT: &str = "/run/patina";

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub handshake: Duration,
    pub heartbeat: Duration,
    pub stall: Duration,
    pub kill_grace: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            handshake: Duration::from_secs(5),
            heartbeat: Duration::from_secs(5),
            stall: Duration::from_secs(15),
            kill_grace: Duration::from_secs(2),
        }
    }
}

impl Limits {
    pub fn validate(self) -> Result<(), crate::WireError> {
        if self.handshake.is_zero()
            || self.heartbeat.is_zero()
            || self.heartbeat >= self.stall
            || Instant::now().checked_add(self.heartbeat).is_none()
        {
            return Err(crate::WireError::State);
        }
        Ok(())
    }

    #[must_use]
    pub fn heartbeat_interval(self) -> Interval {
        let mut heartbeat = interval_at(Instant::now() + self.heartbeat, self.heartbeat);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        heartbeat
    }
}

#[must_use]
pub fn deadline_within(deadline: Instant, limit: Duration) -> Instant {
    Instant::now()
        .checked_add(limit)
        .unwrap_or(deadline)
        .min(deadline)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseIdentity {
    pub launcher_incarnation: Uuid,
    pub lease_id: Uuid,
    pub application_id: Uuid,
    pub run_id: Uuid,
    pub fence: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame<M> {
    version: u16,
    lease: LeaseIdentity,
    message: M,
}

impl<M> Frame<M> {
    #[must_use]
    pub fn new(lease: LeaseIdentity, message: M) -> Self {
        Self {
            version: VERSION,
            lease,
            message,
        }
    }

    pub(crate) fn check_version(&self) -> Result<(), crate::WireError> {
        if self.version != VERSION {
            return Err(crate::WireError::Version);
        }
        Ok(())
    }

    pub(crate) fn into_message(self, lease: LeaseIdentity) -> Result<M, crate::WireError> {
        if self.lease != lease {
            return Err(crate::WireError::Lease);
        }
        Ok(self.message)
    }
}

#[derive(Clone)]
pub struct LeaseToken([u8; 32]);

impl LeaseToken {
    #[must_use]
    pub fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub fn matches(&self, other: &Self) -> bool {
        bool::from(self.0.ct_eq(&other.0))
    }
}

impl Serialize for LeaseToken {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(self.0))
    }
}

impl<'de> Deserialize<'de> for LeaseToken {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        if encoded.len() != 44 {
            return Err(de::Error::custom("invalid lease token length"));
        }
        let decoded = STANDARD.decode(encoded).map_err(de::Error::custom)?;
        let bytes = decoded
            .try_into()
            .map_err(|_| de::Error::custom("invalid lease token length"))?;
        Ok(Self(bytes))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputChunk(Vec<u8>);

impl OutputChunk {
    pub fn new(bytes: Vec<u8>) -> Result<Self, crate::WireError> {
        if bytes.is_empty() || bytes.len() > MAX_CHUNK_BYTES {
            return Err(crate::WireError::ChunkSize);
        }
        Ok(Self(bytes))
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

impl Serialize for OutputChunk {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for OutputChunk {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        if encoded.len() > MAX_CHUNK_BYTES.div_ceil(3) * 4 {
            return Err(de::Error::custom("output chunk exceeds limit"));
        }
        let bytes = STANDARD.decode(encoded).map_err(de::Error::custom)?;
        Self::new(bytes).map_err(de::Error::custom)
    }
}

pub type OperationId = u64;

#[must_use]
pub fn result_filename(lease: LeaseIdentity, operation_id: OperationId) -> String {
    format!("{}-{operation_id}.json", lease.lease_id)
}

/// The high bits reserve an operation range for each fence of a run.
pub const RUN_OPERATION_RANGE: u64 = 1 << 32;

#[must_use]
pub fn run_result_filename(run: Uuid, operation: OperationId, stream: &str) -> String {
    format!("{run}-{operation}.{stream}")
}

/// A canonical, single-component name accepted by result transfers.
#[must_use]
pub fn parse_result_filename(name: &str) -> Option<(Uuid, OperationId, &str)> {
    let (stem, stream) = name.split_once('.')?;
    if !matches!(stream, "stdout" | "stderr" | "json") {
        return None;
    }
    let (run, operation) = stem.rsplit_once('-')?;
    let run = Uuid::parse_str(run).ok()?;
    let operation = operation.parse().ok()?;
    (operation >= RUN_OPERATION_RANGE && run_result_filename(run, operation, stream) == name)
        .then_some((run, operation, stream))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Diagnostic,
    Read(Read),
    Grep(Grep),
    Glob(Glob),
    Write(Write),
    Edit(Edit),
    Bash(Bash),
    /// `Execute.timeout_ms` bounds the whole lifetime, including the foreground wait.
    BashOrJob {
        id: crate::jobs::JobId,
        bash: Bash,
        wait_ms: u64,
    },
    Job(crate::jobs::JobRequest),
    DeliverResult {
        size_bytes: usize,
        sha256: [u8; 32],
    },
    CacheResult {
        name: String,
        size_bytes: usize,
        sha256: [u8; 32],
    },
    FetchResult {
        name: String,
    },
    InstallSkillFile(crate::skill::SkillFile),
}

pub const DIAGNOSTIC_STDOUT: &str = "runner stdout\n";
pub const DIAGNOSTIC_STDERR: &str = "runner stderr\n";

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelReason {
    Cancelled,
    Deadline,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ClientMessage {
    Hello {
        token: LeaseToken,
    },
    Execute {
        operation_id: OperationId,
        operation: Operation,
        timeout_ms: u64,
        max_output_bytes: usize,
    },
    Cancel {
        operation_id: OperationId,
        reason: CancelReason,
    },
    ResultChunk {
        operation_id: OperationId,
        offset: usize,
        data: OutputChunk,
    },
    ResultEnd {
        operation_id: OperationId,
    },
    Heartbeat,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ServerMessage {
    Ready,
    Accepted {
        operation_id: OperationId,
    },
    Stdout {
        operation_id: OperationId,
        sequence: u64,
        data: OutputChunk,
    },
    Stderr {
        operation_id: OperationId,
        sequence: u64,
        data: OutputChunk,
    },
    SavedOutput {
        operation_id: OperationId,
        sequence: u64,
        data: OutputChunk,
        sha256: [u8; 32],
    },
    Result {
        operation_id: OperationId,
        sequence: u64,
        outcome: OperationOutcome,
        truncated: bool,
    },
    Heartbeat,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum OperationOutcome {
    Exited { code: i32 },
    Signalled { signal: i32 },
    Cancelled,
    TimedOut,
    StartFailed,
    OutputLimit,
    ReadOnly { result: ToolResult },
    Mutation { result: ToolResult },
    ResultDelivered,
    ResultFailed,
    ResultFetched { sha256: [u8; 32] },
}
