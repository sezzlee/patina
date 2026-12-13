use serde::{Deserialize, Deserializer, Serialize, de::Error as _};

use crate::{AttemptId, RunId, WorkId};

use super::{RunAccounting, Usage, WorkAccounting};

const MAX_CREDITS: f64 = 1_000_000_000_000.0;
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AllocationPolicy {
    #[serde(deserialize_with = "positive_safe_integer")]
    #[cfg_attr(
        feature = "openapi",
        schema(minimum = 1, maximum = 9_007_199_254_740_991_i64)
    )]
    pub revision: i64,
    #[serde(deserialize_with = "credit_subunits")]
    #[cfg_attr(
        feature = "openapi",
        schema(minimum = 0, maximum = 1_000_000_000_000_i64)
    )]
    pub ceiling: i64,
    #[serde(deserialize_with = "positive_credit_subunits")]
    #[cfg_attr(
        feature = "openapi",
        schema(minimum = 1, maximum = 1_000_000_000_000_i64)
    )]
    pub max_attempt_charge: i64,
    #[serde(deserialize_with = "credit_subunits")]
    #[cfg_attr(
        feature = "openapi",
        schema(minimum = 0, maximum = 1_000_000_000_000_i64)
    )]
    pub input_token_rate: i64,
    #[serde(deserialize_with = "credit_subunits")]
    #[cfg_attr(
        feature = "openapi",
        schema(minimum = 0, maximum = 1_000_000_000_000_i64)
    )]
    pub output_token_rate: i64,
    #[serde(deserialize_with = "credit_subunits")]
    #[cfg_attr(
        feature = "openapi",
        schema(minimum = 0, maximum = 1_000_000_000_000_i64)
    )]
    pub declared_provider_overshoot: i64,
    pub revoked: bool,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceAllocation {
    pub tenant_id: String,
    #[serde(flatten)]
    #[cfg_attr(
        feature = "openapi",
        schema(schema_with = allocation_response_fields)
    )]
    pub policy: AllocationPolicy,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub resets_at: String,
}

#[cfg(feature = "openapi")]
fn allocation_response_fields() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
    use utoipa::{
        PartialSchema,
        openapi::{RefOr, Schema},
    };

    let mut schema = AllocationPolicy::schema();
    if let RefOr::T(Schema::Object(policy)) = &mut schema {
        policy.additional_properties = None;
    }
    schema
}

#[derive(Clone, Copy, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ReconciliationBasis {
    ThreadCumulative,
    RunCumulative,
    RequestDelta,
    Adjustment,
}

impl ReconciliationBasis {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ThreadCumulative => "thread_cumulative",
            Self::RunCumulative => "run_cumulative",
            Self::RequestDelta => "request_delta",
            Self::Adjustment => "adjustment",
        }
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReconcileAttemptUsage {
    #[serde(deserialize_with = "attempt_id")]
    pub attempt_id: AttemptId,
    #[serde(deserialize_with = "positive_safe_integer")]
    pub allocation_revision: i64,
    #[serde(deserialize_with = "nonnegative_safe_integer")]
    pub epoch: i64,
    #[serde(deserialize_with = "nonnegative_safe_integer")]
    pub source_sequence: i64,
    pub basis: ReconciliationBasis,
    #[serde(deserialize_with = "signed_safe_integer")]
    pub input_tokens: i64,
    #[serde(deserialize_with = "signed_safe_integer")]
    pub output_tokens: i64,
    #[serde(default, deserialize_with = "super::present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub complete: Option<bool>,
}

impl ReconcileAttemptUsage {
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        match self.basis {
            ReconciliationBasis::Adjustment => self.complete.is_none(),
            _ => self.complete.is_some() && self.input_tokens >= 0 && self.output_tokens >= 0,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum SettlementRecord {
    RunSettlement {
        #[cfg_attr(feature = "openapi", schema(rename = "tenantId"))]
        tenant_id: String,
        #[cfg_attr(feature = "openapi", schema(rename = "actorId"))]
        actor_id: String,
        #[cfg_attr(feature = "openapi", schema(rename = "usageSequence"))]
        usage_sequence: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: RunId,
        #[cfg_attr(feature = "openapi", schema(rename = "workId", required = true))]
        work_id: Option<WorkId>,
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "accountingRevision", required = true)
        )]
        accounting_revision: Option<i64>,
        #[cfg_attr(feature = "openapi", schema(required = true))]
        accounting: Option<RunAccounting>,
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "terminalStatus", required = true)
        )]
        terminal_status: Option<SettlementTerminalStatus>,
        #[cfg_attr(feature = "openapi", schema(required = true))]
        usage: Option<Box<Usage>>,
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "accountedUsage", required = true)
        )]
        accounted_usage: Option<AccountedUsage>,
    },
    WorkAccounting {
        #[cfg_attr(feature = "openapi", schema(rename = "tenantId"))]
        tenant_id: String,
        #[cfg_attr(feature = "openapi", schema(rename = "actorId"))]
        actor_id: String,
        #[cfg_attr(feature = "openapi", schema(rename = "usageSequence"))]
        usage_sequence: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "workId"))]
        work_id: WorkId,
        #[cfg_attr(feature = "openapi", schema(rename = "accountingRevision"))]
        accounting_revision: i64,
        #[cfg_attr(feature = "openapi", schema(required = true))]
        accounting: Option<WorkAccounting>,
    },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SettlementTerminalStatus {
    Succeeded,
    Failed,
    Cancelled,
    NeedsAttention,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AccountedUsage {
    pub coverage: AccountingCoverage,
    #[cfg_attr(feature = "openapi", schema(pattern = "^-?[0-9]+$"))]
    pub priced_credits: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AccountingCoverage {
    Complete,
    Incomplete,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SettlementPage {
    pub records: Vec<SettlementRecord>,
    pub next_cursor: String,
    pub has_more: bool,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub cursor_expires_at: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SettlementSnapshotPage {
    pub records: Vec<SettlementRecord>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub next_cursor: Option<String>,
    pub feed_cursor: String,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub cursor_expires_at: String,
}

fn attempt_id<'de, D: Deserializer<'de>>(d: D) -> Result<AttemptId, D::Error> {
    super::works::uuid_string(d)?
        .parse()
        .map(AttemptId)
        .map_err(D::Error::custom)
}

fn credit_subunits<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    integer_in(d, 0.0, MAX_CREDITS)
}

fn positive_credit_subunits<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    integer_in(d, 1.0, MAX_CREDITS)
}

fn positive_safe_integer<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    integer_in(d, 1.0, MAX_SAFE_INTEGER)
}

fn nonnegative_safe_integer<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    integer_in(d, 0.0, MAX_SAFE_INTEGER)
}

fn signed_safe_integer<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    integer_in(d, -MAX_SAFE_INTEGER, MAX_SAFE_INTEGER)
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "checked JavaScript safe integers"
)]
fn integer_in<'de, D: Deserializer<'de>>(d: D, min: f64, max: f64) -> Result<i64, D::Error> {
    let value = f64::deserialize(d)?;
    if value.fract() == 0.0 && (min..=max).contains(&value) {
        Ok(value as i64)
    } else {
        Err(D::Error::custom(
            "expected an integer in the permitted range",
        ))
    }
}

#[cfg(all(test, feature = "openapi"))]
#[test]
fn openapi_fixture_allocation_limits_match_validation() -> Result<(), serde_json::Error> {
    let schema = serde_json::to_value(<AllocationPolicy as utoipa::PartialSchema>::schema())?;
    for (field, maximum) in [
        ("revision", MAX_SAFE_INTEGER),
        ("ceiling", MAX_CREDITS),
        ("maxAttemptCharge", MAX_CREDITS),
        ("inputTokenRate", MAX_CREDITS),
        ("outputTokenRate", MAX_CREDITS),
        ("declaredProviderOvershoot", MAX_CREDITS),
    ] {
        assert_eq!(
            schema["properties"][field]["maximum"]
                .as_f64()
                .map(f64::to_bits),
            Some(maximum.to_bits()),
            "maximum for {field}"
        );
    }
    Ok(())
}
