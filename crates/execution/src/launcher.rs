//! Host-local launcher control wire types.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{LeaseIdentity, LeaseToken};

pub const LEASES_PATH: &str = "/v1/leases";
pub const SESSION_BOX_LEASES_PATH: &str = "/v1/session-box-leases";
pub const SESSION_BOXES_PATH: &str = "/v1/session-boxes";
pub const ATTACHMENT_PROTOCOL: &str = "patina-execution";
pub const LEASE_CLEANUP_MARGIN_MS: u64 = 5_000;
pub const MAX_LEASE_PREPARATION_MS: u64 = 150_000;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CreateLease {
    pub application_id: Uuid,
    pub run_id: Uuid,
    pub fence: i64,
    pub template_digest: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub network_hosts: Vec<String>,
    pub cpu_millis: u32,
    pub memory_mib: u32,
    pub lifetime_ms: u64,
    pub remaining_deadline_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_ms: Option<u64>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CreatedLease {
    pub identity: LeaseIdentity,
    pub attachment: Uuid,
    pub execution_token: LeaseToken,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSessionBoxLease {
    pub lease: CreateLease,
    pub session_box: SessionBoxKey,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionBoxKey {
    pub session_id: Uuid,
    pub generation: Uuid,
    pub previous_policy: Option<String>,
}

impl SessionBoxKey {
    #[must_use]
    pub fn name(&self, prefix: &str, application: Uuid) -> String {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        for id in [application, self.session_id, self.generation] {
            hash.update(id.as_bytes());
        }
        let data = hash.finalize();
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&data[..16]);
        // Reserve a far-future UUIDv7 namespace so older launchers still reap these on rollback.
        bytes[..2].fill(u8::MAX);
        bytes[6] = (bytes[6] & 0x0f) | 0x70;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        format!("{prefix}{}", Uuid::from_bytes(bytes))
    }
}

#[must_use]
pub fn is_session_box_id(id: Uuid) -> bool {
    id.get_version_num() == 7 && id.as_bytes().starts_with(&[u8::MAX; 2])
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionBoxInfo {
    pub name: String,
    pub policy_digest: String,
    pub restarted: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreatedSessionBoxLease {
    pub lease: CreatedLease,
    pub session_box: SessionBoxInfo,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RenewLease {
    pub application_id: Uuid,
    pub run_id: Uuid,
    pub fence: i64,
    pub launcher_incarnation: Uuid,
    pub extend_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining_run_ms: Option<u64>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RenewedLease {
    pub expires_in_ms: u64,
}
