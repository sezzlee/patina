use chrono::{DateTime, NaiveDate, Utc};
use serde_json::Value;
use sqlx::FromRow;
use uuid::Uuid;

pub enum WorkCommandOutcome<T> {
    Accepted(T),
    Replayed(T),
    Rejected(WorkRejection),
}

pub type SubmitWorkOutcome = WorkCommandOutcome<WorkRow>;
pub type ApplyWorkDirectiveOutcome = WorkCommandOutcome<WorkRow>;
pub type RaiseWorkCapOutcome = WorkCommandOutcome<patina_contracts::v1::WorkCapReceipt>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkRejection {
    NotFound,
    IdempotencyConflict,
    Conflict,
    AllowanceExhausted,
    InvalidDeadline,
    UnsupportedCapability,
    PolicyOutsideEnvelope,
}

pub enum ReconcileWorkOutcome {
    Found(Box<WorkRow>),
    NotFound,
    IdempotencyConflict,
}

#[derive(FromRow)]
pub struct WorkRow {
    pub id: Uuid,
    pub application_id: Uuid,
    pub tenant_id: String,
    pub actor_id: String,
    pub accepted_key: String,
    pub digest: Vec<u8>,
    pub controller: String,
    pub version: i32,
    pub status: String,
    pub wait: Value,
    pub pending: Option<Value>,
    pub active_segment: Option<i32>,
    pub deadline_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub due_at: DateTime<Utc>,
    pub deleting_at: Option<DateTime<Utc>>,
}

#[derive(FromRow)]
pub struct WorkSegmentRow {
    pub application_id: Uuid,
    pub work_id: Uuid,
    pub number: i32,
    pub accepted_version: i32,
    pub run_id: Uuid,
    pub session_id: Uuid,
    pub mode: String,
    pub cursor: Option<i32>,
    pub terminal_status: Option<String>,
    pub native_evidence: Option<Value>,
}

#[derive(FromRow)]
pub struct WorkCheckpointRow {
    pub application_id: Uuid,
    pub work_id: Uuid,
    pub version: i32,
    pub run_id: Uuid,
    pub cursor: i32,
    pub manifest: Value,
    pub native_evidence: Option<Value>,
    pub expires_at: DateTime<Utc>,
}

#[derive(FromRow)]
pub struct WorkCommandRow {
    pub application_id: Uuid,
    pub work_id: Uuid,
    pub kind: String,
    pub key: String,
    pub digest: Vec<u8>,
    pub accepted_version: i32,
    pub actor_id: String,
    pub old_cap: Option<i64>,
    pub new_cap: Option<i64>,
    pub created_at: DateTime<Utc>,
}

#[derive(FromRow)]
pub struct WorkCreditReservationRow {
    pub application_id: Uuid,
    pub work_id: Uuid,
    pub tenant_id: String,
    pub period_start: NaiveDate,
    pub allocation_revision: i64,
    pub max_charge: i64,
    pub cap: i64,
    pub liability: i64,
    pub closed: bool,
}

#[derive(FromRow)]
pub struct WorkCreditEntryRow {
    pub id: Uuid,
    pub application_id: Uuid,
    pub work_id: Uuid,
    pub cap_delta: i64,
    pub liability_delta: i64,
    pub closes_parent: bool,
    pub run_id: Option<Uuid>,
    pub child_revision: Option<i64>,
    pub created_at: DateTime<Utc>,
}

#[derive(FromRow)]
pub struct WorkTenantDeletionRow {
    pub application_id: Uuid,
    pub tenant_id: String,
    pub completed_at: Option<DateTime<Utc>>,
}
