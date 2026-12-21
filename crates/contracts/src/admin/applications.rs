use std::collections::HashSet;

use serde::{Deserialize, Deserializer, Serialize};
use url::Url;
use uuid::Uuid;

use super::UsdAmount;
use crate::{
    ApplicationId, ProfileId,
    v1::{InvalidField, PositiveInt, js_whitespace, present, valid_host},
};

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RootDefaults {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 0, maximum = 2147483647)
    )]
    pub max_children: Option<i32>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 0, maximum = 2147483647)
    )]
    pub max_descendants: Option<i32>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 0, maximum = 2147483647)
    )]
    pub max_workflow_calls: Option<i32>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 0, maximum = 2147483647)
    )]
    pub max_invocations: Option<i32>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 0, maximum = 2147483647)
    )]
    pub max_invocation_attempts: Option<i32>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 0, maximum = 2147483647)
    )]
    pub max_tasks: Option<i32>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 0, maximum = 2147483647)
    )]
    pub max_messages: Option<i32>,

    pub limits: crate::v1::ResourceLimits,
    pub service_limit: Option<i64>,
    pub service_input_token_rate: Option<i64>,
    pub service_output_token_rate: Option<i64>,
}
impl RootDefaults {
    #[must_use]
    pub fn valid(self) -> bool {
        let l = self.limits;
        [
            self.max_children,
            self.max_descendants,
            self.max_workflow_calls,
            self.max_invocations,
            self.max_invocation_attempts,
            self.max_tasks,
            self.max_messages,
        ]
        .into_iter()
        .flatten()
        .all(|n| n >= 0)
            && l.valid()
            && l.execution_ms.is_some()
            && l.wall_ms.is_some()
            && l.max_depth.is_some()
            && l.max_parallel.is_some()
            && l.max_model_attempts.is_some()
            && l.max_model_turns.is_some()
            && (l.credit.is_some() || self.service_limit.is_some())
            && self
                .service_limit
                .is_none_or(|v| (1..=1_000_000_000_000).contains(&v))
            && [
                self.service_input_token_rate,
                self.service_output_token_rate,
            ]
            .into_iter()
            .all(|r| {
                r.is_some() == self.service_limit.is_some()
                    && r.is_none_or(|v| (0..=1_000_000_000_000).contains(&v))
            })
    }
}
#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ExecutionReadiness {
    pub fleet_ready: bool,
    pub applications: Vec<ApplicationReadiness>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ApplicationReadiness {
    pub application_id: ApplicationId,
    pub name: String,
    pub blockers: Vec<String>,
}

/// The policy pinned to newly admitted roots. Existing work keeps its selection.
#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum ExecutionPolicyVersion {
    #[serde(rename = "legacy-v1")]
    LegacyV1,
    #[serde(rename = "harness-v2")]
    HarnessV2,
    #[serde(rename = "harness-v3")]
    HarnessV3,
    #[serde(rename = "root-ledger-v1")]
    RootLedgerV1,
    #[serde(rename = "root-ledger-v2")]
    RootLedgerV2,
}

#[cfg(feature = "openapi")]
fn ledger_policy_schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
    use utoipa::openapi::{ObjectBuilder, schema::Type};
    ObjectBuilder::new()
        .schema_type(Type::String)
        .enum_values(Some([ExecutionPolicyVersion::RootLedgerV2.as_str()]))
        .into()
}

impl ExecutionPolicyVersion {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LegacyV1 => "legacy-v1",
            Self::HarnessV2 => "harness-v2",
            Self::HarnessV3 => "harness-v3",
            Self::RootLedgerV1 => "root-ledger-v1",
            Self::RootLedgerV2 => "root-ledger-v2",
        }
    }
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct Application {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root_defaults: Option<RootDefaults>,
    /// Monthly warning threshold in USD. It never limits execution.
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub monthly_budget_usd: Option<UsdAmount>,
    /// New applications use root-ledger-v2.
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub execution_policy_version: Option<String>,
    pub default_execution_policy_version: String,
    pub id: ApplicationId,
    pub name: String,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
    pub limits: ApplicationLimits,
    #[cfg_attr(
        feature = "openapi",
        schema(schema_with = super::openapi::response::<ApplicationRetention>)
    )]
    pub retention: ApplicationRetention,
    pub attention_timeout_hours: i32,
    #[cfg_attr(
        feature = "openapi",
        schema(required = true, schema_with = super::openapi::nullable_response::<ToolGateway>)
    )]
    pub tool_gateway: Option<ToolGateway>,
    #[cfg_attr(
        feature = "openapi",
        schema(schema_with = super::openapi::response::<ApplicationEnvelope>)
    )]
    pub envelope: ApplicationEnvelope,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ApplicationLimits {
    pub max_active_runs: i32,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub max_active_runs_per_tenant: Option<i32>,
    pub max_queued_runs: i32,
    pub max_input_wait_ms: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 32767))]
    pub max_run_mcp_servers: i32,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub max_queued_runs_per_tenant: Option<i32>,
    pub max_active_workflow_runs: i32,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub workflow_credit_limit: Option<i64>,
    #[cfg_attr(
        feature = "openapi",
        schema(required = true, schema_with = super::openapi::nullable_response::<RunQuota>)
    )]
    pub run_quota: Option<RunQuota>,
    pub weight: i32,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunQuota {
    #[serde(deserialize_with = "count")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub runs: i32,
    #[serde(deserialize_with = "count")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub window_seconds: i32,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApplicationRetention {
    #[serde(deserialize_with = "count")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub event_retention_days: i32,
    #[serde(deserialize_with = "count")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub run_retention_days: i32,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ToolGateway {
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-z][a-z0-9_]{0,31}$"))]
    pub name: String,
    #[cfg_attr(feature = "openapi", schema(format = "uri"))]
    pub url: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "These are independent operator policy switches."
)]
pub struct ApplicationEnvelope {
    pub max_native_tools: NativeTools,
    pub max_web_search: WebSearch,
    #[serde(deserialize_with = "count")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 3600))]
    pub max_gateway_tool_timeout_seconds: i32,
    pub allow_subscription: bool,
    pub allow_approval_forwarding: bool,
    /// The registered gateway can authorize writes by default. Explicit forward and decline policies still apply.
    #[serde(default = "gateway_writes_default")]
    #[cfg_attr(feature = "openapi", schema(default = true))]
    pub gateway_owns_writes: bool,
    pub catalog_management: bool,
    #[cfg_attr(feature = "openapi", schema(max_items = 200))]
    pub box_network_hosts: Vec<String>,
    pub box_network_package_sources: bool,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum NativeTools {
    None,
    Full,
}

fn gateway_writes_default() -> bool {
    true
}

impl NativeTools {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Full => "full",
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum WebSearch {
    Off,
    Cached,
    Live,
}

impl WebSearch {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Cached => "cached",
            Self::Live => "live",
        }
    }
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ApiKey {
    pub id: Uuid,
    pub label: String,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub revoked_at: Option<String>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ApplicationDetail {
    /// Opaque token for conditional settings updates.
    pub settings_version: String,
    #[serde(flatten)]
    pub application: Application,
    pub api_keys: Vec<ApiKey>,
    pub profile_ids: Vec<ProfileId>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ListApplicationsResponse {
    pub applications: Vec<Application>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct IssuedApiKey {
    pub api_key: ApiKey,
    /// Shown once, in the issuance response.
    #[cfg_attr(feature = "openapi", schema(read_only = true))]
    pub secret: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CreateApplicationResponse {
    #[serde(flatten)]
    pub key: IssuedApiKey,
    pub application: Application,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateApplicationRequest {
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-z0-9][a-z0-9-]{0,62}$"))]
    pub name: String,
}

impl CreateApplicationRequest {
    pub fn validate(&self) -> Result<(), InvalidField> {
        valid_name(&self.name)
            .then_some(())
            .ok_or(InvalidField("name"))
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateApiKeyRequest {
    #[cfg_attr(feature = "openapi", schema(min_length = 1))]
    pub label: String,
}

impl CreateApiKeyRequest {
    pub fn into_label(self) -> Result<String, InvalidField> {
        let label = self.label.trim_matches(js_whitespace);
        if label.is_empty() || label.encode_utf16().count() > 80 || label.contains('\0') {
            return Err(InvalidField("label"));
        }
        Ok(label.to_owned())
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateApplicationRequest {
    #[serde(default, deserialize_with = "crate::v1::present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub root_defaults: Option<RootDefaults>,
    /// Set a positive warning threshold, omit to keep it, or pass null to remove it.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<UsdAmount>, nullable = true))]
    pub monthly_budget_usd: Option<Option<UsdAmount>>,
    /// Only root-ledger-v2 is accepted. Omit to keep the current policy.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(schema_with = ledger_policy_schema, required = false))]
    pub execution_policy_version: Option<Option<ExecutionPolicyVersion>>,
    /// Reject the change if settings have changed since reading the detail.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub expected_settings_version: Option<String>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub limits: Option<UpdateApplicationLimits>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub retention: Option<ApplicationRetention>,
    #[serde(default, deserialize_with = "optional_count")]
    #[cfg_attr(feature = "openapi", schema(nullable = false, minimum = 1))]
    pub attention_timeout_hours: Option<i32>,
    /// Omit to keep the gateway, or pass null to remove it.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = Option<ToolGateway>, nullable = true)
    )]
    pub tool_gateway: Option<Option<ToolGateway>>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub envelope: Option<ApplicationEnvelope>,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateApplicationLimits {
    #[serde(deserialize_with = "count")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub max_active_runs: i32,
    #[serde(deserialize_with = "nullable_count")]
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 1))]
    pub max_active_runs_per_tenant: Option<i32>,
    #[serde(default, deserialize_with = "optional_count")]
    #[cfg_attr(feature = "openapi", schema(nullable = false, minimum = 1))]
    pub max_queued_runs: Option<i32>,
    #[serde(default, deserialize_with = "optional_count")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 1, maximum = 604800000)
    )]
    pub max_input_wait_ms: Option<i32>,
    #[serde(default, deserialize_with = "optional_count")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 1, maximum = 32767)
    )]
    pub max_run_mcp_servers: Option<i32>,
    /// Omit to keep the tenant queue cap, or pass null to remove it.
    #[serde(default, deserialize_with = "patch_nullable_count")]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<i32>, minimum = 1, nullable = true))]
    pub max_queued_runs_per_tenant: Option<Option<i32>>,
    #[serde(default, deserialize_with = "optional_count")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 1, maximum = 1024)
    )]
    pub max_active_workflow_runs: Option<i32>,
    /// Tenant credits reserved per new workflow. Omit to keep, null to disable.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<i64>, minimum = 1, maximum = 1_000_000_000_000_i64, nullable = true))]
    pub workflow_credit_limit: Option<Option<i64>>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub run_quota: Option<RunQuota>,
    #[serde(default, deserialize_with = "optional_count")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 1, maximum = 100)
    )]
    pub weight: Option<i32>,
}

impl UpdateApplicationRequest {
    pub fn validate(&mut self) -> Result<(), InvalidField> {
        if let Some(Some(amount)) = &self.monthly_budget_usd
            && !amount.as_str().bytes().any(|b| matches!(b, b'1'..=b'9'))
        {
            return Err(InvalidField("monthlyBudgetUsd"));
        }
        if matches!(
            self.execution_policy_version,
            Some(Some(ExecutionPolicyVersion::RootLedgerV2))
        ) && let Some(d) = &mut self.root_defaults
        {
            d.limits.max_depth.get_or_insert(3);
        }
        if self.root_defaults.is_some_and(|d| !d.valid()) {
            return Err(InvalidField("rootDefaults"));
        }
        if self.root_defaults.is_none()
            && self.monthly_budget_usd.is_none()
            && self.execution_policy_version.is_none()
            && self.limits.is_none()
            && self.retention.is_none()
            && self.attention_timeout_hours.is_none()
            && self.tool_gateway.is_none()
            && self.envelope.is_none()
        {
            return Err(InvalidField("request"));
        }
        if let Some(limits) = &self.limits {
            if limits
                .max_input_wait_ms
                .is_some_and(|wait| wait > 604_800_000)
            {
                return Err(InvalidField("limits.maxInputWaitMs"));
            }
            if limits
                .max_run_mcp_servers
                .is_some_and(|n| n > i32::from(i16::MAX))
            {
                return Err(InvalidField("limits.maxRunMcpServers"));
            }
            if let Some(Some(limit)) = limits.workflow_credit_limit
                && !(1..=1_000_000_000_000).contains(&limit)
            {
                return Err(InvalidField("limits.workflowCreditLimit"));
            }
            if limits.max_active_workflow_runs.is_some_and(|n| n > 1024) {
                return Err(InvalidField("limits.maxActiveWorkflowRuns"));
            }
            if limits.weight.is_some_and(|n| n > 100) {
                return Err(InvalidField("limits.weight"));
            }
        }
        if let Some(Some(gateway)) = &mut self.tool_gateway {
            if !valid_gateway_name(&gateway.name) {
                return Err(InvalidField("toolGateway.name"));
            }
            gateway.url = gateway.url.trim_matches(js_whitespace).to_owned();
            gateway.url.retain(|c| !matches!(c, '\t' | '\n' | '\r'));
            if gateway.url.encode_utf16().count() > 2048
                || gateway.url.contains('\0')
                || !Url::parse(&gateway.url)
                    .is_ok_and(|url| matches!(url.scheme(), "http" | "https"))
            {
                return Err(InvalidField("toolGateway.url"));
            }
        }
        if let Some(envelope) = &self.envelope {
            if envelope.max_gateway_tool_timeout_seconds > 3600 {
                return Err(InvalidField("envelope.maxGatewayToolTimeoutSeconds"));
            }
            let hosts = &envelope.box_network_hosts;
            if hosts.len() > 200
                || hosts.iter().collect::<HashSet<_>>().len() != hosts.len()
                || !hosts
                    .iter()
                    .all(|host| valid_host(host) && !crate::is_model_provider_host(host))
            {
                return Err(InvalidField("envelope.boxNetworkHosts"));
            }
        }
        Ok(())
    }
}

#[must_use]
pub fn valid_name(name: &str) -> bool {
    name.len() <= 63
        && name.as_bytes().first().is_some_and(|&b| is_lower_alnum(b))
        && name.bytes().all(|b| is_lower_alnum(b) || b == b'-')
}

fn is_lower_alnum(b: u8) -> bool {
    b.is_ascii_lowercase() || b.is_ascii_digit()
}

fn valid_gateway_name(name: &str) -> bool {
    name.len() <= 32
        && name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && name.bytes().all(|b| is_lower_alnum(b) || b == b'_')
}

pub(super) fn count<'de, D: Deserializer<'de>>(d: D) -> Result<i32, D::Error> {
    to_count(PositiveInt::deserialize(d)?)
}

pub(super) fn optional_count<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i32>, D::Error> {
    count(d).map(Some)
}

#[expect(
    clippy::option_option,
    reason = "PATCH distinguishes omission, explicit null and a positive count."
)]
fn patch_nullable_count<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Option<i32>>, D::Error> {
    nullable_count(d).map(Some)
}

pub(super) fn nullable_count<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i32>, D::Error> {
    Option::<PositiveInt>::deserialize(d)?
        .map(to_count)
        .transpose()
}

fn to_count<E: serde::de::Error>(value: PositiveInt) -> Result<i32, E> {
    i32::try_from(value.get()).map_err(|_| E::custom("count exceeds PostgreSQL integer range"))
}

#[cfg(test)]
#[test]
fn run_mcp_limit_accepts_only_positive_smallint_counts() {
    for (limit, valid) in [(0, false), (1, true), (32767, true), (32768, false)] {
        let request = serde_json::from_value::<UpdateApplicationRequest>(serde_json::json!({
            "limits": {"maxActiveRuns":4, "maxActiveRunsPerTenant":null, "runQuota":null, "maxRunMcpServers":limit}
        }));
        assert_eq!(
            request.is_ok_and(|mut r| r.validate().is_ok()),
            valid,
            "{limit}"
        );
    }
}

#[cfg(test)]
#[test]
fn application_box_host_approval_refuses_model_provider_hosts() {
    for (host, allowed) in [
        ("api.openai.com", false),
        ("edge.api.openai.com", false),
        ("example.com", true),
    ] {
        let mut request: UpdateApplicationRequest = serde_json::from_value(serde_json::json!({
            "envelope": {
                "maxNativeTools": "full",
                "maxWebSearch": "off",
                "maxGatewayToolTimeoutSeconds": 60,
                "allowSubscription": false,
                "allowApprovalForwarding": false, "catalogManagement":true,
                "boxNetworkHosts": [host],
                "boxNetworkPackageSources": false
            }
        }))
        .unwrap();
        assert_eq!(request.validate().is_ok(), allowed, "{host}");
    }
}
