use chrono::{NaiveDate, NaiveTime, Timelike};
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use uuid::{Uuid, Variant};

use super::{
    ExecutionPolicy, Instructions, PositiveInt, RunInput, RunLimits,
    requests::{checked_output_schema, present, valid_text, write_value},
};
use crate::{RunId, RunStatus, SessionId, WorkId};

const MAX_CREDITS: f64 = 1_000_000_000_000.0;

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkSegmentRequest {
    #[serde(deserialize_with = "run_input")]
    pub input: RunInput,
    #[serde(
        default,
        deserialize_with = "instructions",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub instructions: Option<Instructions>,
    #[serde(
        default,
        deserialize_with = "output_schema",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub output_schema: Option<Map<String, Value>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub limits: Option<RunLimits>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub gateway: Option<WorkGatewayRequest>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkGatewayRequest {
    #[serde(deserialize_with = "counter")]
    pub product_fence: i32,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubmitWorkRequest {
    #[serde(deserialize_with = "reference")]
    pub controller: String,
    #[serde(deserialize_with = "timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub deadline_at: String,
    #[serde(deserialize_with = "positive_cap")]
    pub cap: u64,
    #[serde(deserialize_with = "route_label")]
    pub route_id: String,
    #[serde(
        default,
        deserialize_with = "policy",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub policy: Option<ExecutionPolicy>,
    pub segment: WorkSegmentRequest,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ReconcileWorkRequest {
    #[serde(deserialize_with = "digest_string")]
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-f0-9]{64}$"))]
    pub digest: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkBoundary {
    // The client hashes the original UUID spelling, including case.
    #[serde(deserialize_with = "uuid_string")]
    #[cfg_attr(feature = "openapi", schema(format = Uuid))]
    pub run_id: String,
    #[serde(deserialize_with = "counter")]
    pub cursor: i32,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkEffectDisposition {
    None,
    Committed,
    Reconciled,
    Unknown,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkCheckpointManifest {
    #[serde(deserialize_with = "reference")]
    pub product_checkpoint: String,
    pub effect_disposition: WorkEffectDisposition,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkDirectiveFields {
    #[serde(deserialize_with = "reference")]
    pub controller: String,
    #[serde(deserialize_with = "counter")]
    pub expected_version: i32,
    pub boundary: WorkBoundary,
    pub checkpoint: WorkCheckpointManifest,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContinueWorkDirective {
    #[serde(deserialize_with = "reference")]
    pub controller: String,
    #[serde(deserialize_with = "counter")]
    pub expected_version: i32,
    pub boundary: WorkBoundary,
    pub checkpoint: WorkCheckpointManifest,
    pub continuation: WorkContinuation,
    pub segment: WorkSegmentRequest,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkDirectiveRequest {
    Completed(WorkDirectiveFields),
    Continue(Box<ContinueWorkDirective>),
    NeedsInput(WorkDirectiveFields),
    Attention(WorkDirectiveFields),
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum WorkContinuation {
    Native {},
    Reconstruction {
        #[serde(deserialize_with = "route_label")]
        #[cfg_attr(feature = "openapi", schema(rename = "routeId"))]
        route_id: String,
    },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RaiseWorkCapRequest {
    #[serde(deserialize_with = "counter")]
    pub expected_version: i32,
    #[serde(deserialize_with = "positive_cap")]
    pub cap: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkContinuationMode {
    Fresh,
    Native,
    Reconstruction,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkStatus {
    Open,
    Completed,
    Cancelled,
    Expired,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum WorkWait {
    Ready,
    BudgetPaused {
        #[serde(deserialize_with = "credits")]
        required: u64,
    },
    Capacity {
        reason: WorkCapacityReason,
        #[serde(deserialize_with = "nullable_timestamp")]
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "retryAt", required = true, format = DateTime)
        )]
        retry_at: Option<String>,
    },
    Approval {
        reason: WorkApprovalReason,
        #[serde(deserialize_with = "nullable_timestamp")]
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "expiresAt", required = true, format = DateTime)
        )]
        expires_at: Option<String>,
    },
    Reconciliation {
        reason: WorkReconciliationReason,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkCapacityReason {
    Application,
    Tenant,
    Quota,
    RouteUnavailable,
    ProviderCapacity,
    ProviderCooldown,
    ProviderAuthRequired,
    RunnerCapacity,
    PreviousStop,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkApprovalReason {
    NeedsInput,
    GatewayAttachment,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkReconciliationReason {
    UnsafeChild,
    ControllerAttention,
    CheckpointUnavailable,
    AllocationRevoked,
    UnsupportedSegment,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorkSnapshot {
    pub id: WorkId,
    #[serde(deserialize_with = "scope_name")]
    pub actor_id: String,
    #[serde(deserialize_with = "digest_string")]
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-f0-9]{64}$"))]
    pub digest: String,
    #[serde(deserialize_with = "reference")]
    pub controller: String,
    #[serde(deserialize_with = "counter")]
    pub version: i32,
    pub status: WorkStatus,
    #[serde(deserialize_with = "timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub deadline_at: String,
    #[serde(deserialize_with = "timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub expires_at: String,
    pub wait: WorkWait,
    #[serde(deserialize_with = "nullable_counter")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub active_segment: Option<i32>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub boundary: Option<WorkBoundary>,
    pub segments: Vec<WorkSegmentSnapshot>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub checkpoint: Option<WorkCheckpointSnapshot>,
    pub accounting: WorkAccounting,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorkSegmentSnapshot {
    #[serde(deserialize_with = "counter")]
    pub number: i32,
    #[serde(deserialize_with = "counter")]
    pub accepted_version: i32,
    pub run_id: RunId,
    pub session_id: SessionId,
    pub continuation_mode: WorkContinuationMode,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub status: Option<RunStatus>,
    #[serde(deserialize_with = "nullable_counter")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub cursor: Option<i32>,
    pub events_expired: bool,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorkCheckpointSnapshot {
    pub boundary: WorkBoundary,
    pub manifest: WorkCheckpointManifest,
    pub native_compatible: bool,
    #[serde(deserialize_with = "timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub expires_at: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorkAccounting {
    pub allocation_revision: PositiveInt,
    #[serde(deserialize_with = "date")]
    #[cfg_attr(feature = "openapi", schema(format = Date))]
    pub period_start: String,
    #[serde(deserialize_with = "credits")]
    pub cap: u64,
    #[serde(deserialize_with = "credits")]
    pub available: u64,
    #[serde(deserialize_with = "credits")]
    pub child_held: u64,
    #[serde(deserialize_with = "credits")]
    pub committed: u64,
    pub usage_coverage: WorkUsageCoverage,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkUsageCoverage {
    Known,
    Unknown,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorkCapReceipt {
    pub id: WorkId,
    #[serde(deserialize_with = "counter")]
    pub version: i32,
    #[serde(deserialize_with = "scope_name")]
    pub actor_id: String,
    #[serde(deserialize_with = "credits")]
    pub old_cap: u64,
    #[serde(deserialize_with = "credits")]
    pub cap: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkDeletionState {
    Blocked,
    Removed,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum WorkDeletionReceipt {
    Work {
        #[cfg_attr(feature = "openapi", schema(rename = "workId"))]
        work_id: WorkId,
        state: WorkDeletionState,
    },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum TenantWorkDeletionReceipt {
    TenantWork {
        #[serde(deserialize_with = "scope_name")]
        #[cfg_attr(feature = "openapi", schema(rename = "tenantId"))]
        tenant_id: String,
        state: WorkDeletionState,
    },
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum WorkDigestRequest<'a> {
    Submit(&'a SubmitWorkRequest),
    Directive(&'a WorkDirectiveRequest),
    RaiseCap(&'a RaiseWorkCapRequest),
}

pub fn serialize_work_digest(request: WorkDigestRequest<'_>) -> Result<String, serde_json::Error> {
    let mut serialized = String::new();
    write_value(&mut serialized, &serde_json::to_value(request)?)?;
    Ok(serialized)
}

pub fn work_digest(request: WorkDigestRequest<'_>) -> Result<[u8; 32], serde_json::Error> {
    Ok(Sha256::digest(serialize_work_digest(request)?.as_bytes()).into())
}

fn run_input<'de, D: Deserializer<'de>>(d: D) -> Result<RunInput, D::Error> {
    let input = RunInput::deserialize(d)?;
    input.validate().map_err(D::Error::custom)?;
    Ok(input)
}

fn instructions<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Instructions>, D::Error> {
    let instructions = Instructions::deserialize(d)?;
    instructions.validate().map_err(D::Error::custom)?;
    Ok(Some(instructions))
}

fn output_schema<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Map<String, Value>>, D::Error> {
    let schema = Map::deserialize(d)?;
    checked_output_schema(&schema)
        .map(Some)
        .ok_or_else(|| D::Error::custom("invalid output schema"))
}

fn policy<'de, D: Deserializer<'de>>(d: D) -> Result<Option<ExecutionPolicy>, D::Error> {
    let value = Value::deserialize(d)?;
    // Serde's internally tagged unit variant ignores extra fields on "all".
    if let Some(gateway) = value.pointer("/tools/gateway").and_then(Value::as_object)
        && gateway.get("mode").and_then(Value::as_str) == Some("all")
        && gateway.len() != 1
    {
        return Err(D::Error::custom(
            "unexpected fields in policy.tools.gateway",
        ));
    }
    let policy: ExecutionPolicy = serde_json::from_value(value).map_err(D::Error::custom)?;
    policy.validate().map_err(D::Error::custom)?;
    Ok(Some(policy))
}

pub(crate) fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(d)
}

fn counter<'de, D: Deserializer<'de>>(d: D) -> Result<i32, D::Error> {
    i32::try_from(PositiveInt::deserialize(d)?.get()).map_err(D::Error::custom)
}

fn nullable_counter<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i32>, D::Error> {
    Option::<PositiveInt>::deserialize(d)?
        .map(|n| i32::try_from(n.get()).map_err(D::Error::custom))
        .transpose()
}

fn positive_cap<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    let cap = credits(d)?;
    if cap == 0 {
        return Err(D::Error::custom("expected a positive credit cap"));
    }
    Ok(cap)
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "checked integral credit range"
)]
fn credits<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    let amount = f64::deserialize(d)?;
    if amount.fract() == 0.0 && (0.0..=MAX_CREDITS).contains(&amount) {
        Ok(amount as u64)
    } else {
        Err(D::Error::custom(format_args!(
            "expected integer credits up to {MAX_CREDITS}"
        )))
    }
}

fn reference<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    checked_string(d, |s| valid_text(s, 512), "invalid Work reference")
}

fn route_label<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    checked_string(
        d,
        |s| {
            let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
            s.len() <= 96
                && s.bytes().next().is_some_and(alnum)
                && s.bytes().all(|b| alnum(b) || b"._-".contains(&b))
        },
        "invalid route ID",
    )
}

fn scope_name<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    checked_string(
        d,
        |s| {
            s.len() <= 128
                && s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
        },
        "invalid scope name",
    )
}

pub(super) fn digest_string<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    checked_string(
        d,
        |s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        },
        "expected a lowercase SHA-256 digest",
    )
}

pub(super) fn uuid_string<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    checked_string(
        d,
        |s| {
            s.len() == 36
                && Uuid::parse_str(s).is_ok_and(|id| {
                    id.is_nil()
                        || s == "ffffffff-ffff-ffff-ffff-ffffffffffff"
                        || (id.get_variant() == Variant::RFC4122
                            && (1..=8).contains(&id.get_version_num()))
                })
        },
        "invalid UUID",
    )
}

pub(crate) fn timestamp<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    checked_string(d, valid_timestamp, "expected an ISO UTC timestamp")
}

pub(crate) fn nullable_timestamp<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<String>, D::Error> {
    let value = Option::<String>::deserialize(d)?;
    if value.as_deref().is_none_or(valid_timestamp) {
        Ok(value)
    } else {
        Err(D::Error::custom("expected an ISO UTC timestamp or null"))
    }
}

fn valid_timestamp(s: &str) -> bool {
    let Some((day, time)) = s.strip_suffix('Z').and_then(|s| s.split_once('T')) else {
        return false;
    };
    let (clock, fraction) = time
        .split_once('.')
        .map_or((time, None), |(clock, fraction)| (clock, Some(fraction)));
    valid_date(day)
        && clock.len() == 8
        && clock.bytes().enumerate().all(|(i, b)| {
            if i == 2 || i == 5 {
                b == b':'
            } else {
                b.is_ascii_digit()
            }
        })
        && NaiveTime::parse_from_str(clock, "%H:%M:%S").is_ok_and(|t| t.nanosecond() == 0)
        && fraction.is_none_or(|fraction| {
            !fraction.is_empty() && fraction.bytes().all(|b| b.is_ascii_digit())
        })
}

fn date<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    checked_string(d, valid_date, "expected an ISO date")
}

fn valid_date(s: &str) -> bool {
    s.len() == 10
        && s.bytes().enumerate().all(|(i, b)| {
            if i == 4 || i == 7 {
                b == b'-'
            } else {
                b.is_ascii_digit()
            }
        })
        && NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok()
}

fn checked_string<'de, D: Deserializer<'de>>(
    d: D,
    valid: impl FnOnce(&str) -> bool,
    error: &'static str,
) -> Result<String, D::Error> {
    let value = String::deserialize(d)?;
    if valid(&value) {
        Ok(value)
    } else {
        Err(D::Error::custom(error))
    }
}
