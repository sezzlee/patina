use std::collections::{BTreeMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{
    ApplicationId, ProfileId,
    v1::{
        AdapterKind, Capabilities, PositiveInt, ReasoningEffort, js_whitespace, present, valid_host,
    },
};

use super::{
    NativeTools, SubscriptionProvider,
    applications::{count, nullable_count, optional_count},
    valid_name,
};

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ListAdminProfilesResponse {
    pub profiles: Vec<AdminProfile>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminProfile {
    pub id: ProfileId,
    pub display_name: String,
    pub revision: i32,
    pub adapter_kind: AdapterKind,
    /// Worker adapter identifier. Patina workers use `patina`.
    pub adapter: String,
    pub capabilities: Capabilities,
    #[cfg_attr(feature = "openapi", schema(schema_with = profile_settings_schema))]
    pub settings: Map<String, Value>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub credential_ref: Option<String>,
    pub allowed_models: Vec<String>,
    #[cfg_attr(
        feature = "openapi",
        schema(schema_with = super::openapi::response::<ProfileLimits>)
    )]
    pub limits: ProfileLimits,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
    /// Applications granted this profile, ordered by name.
    pub applications: Vec<ProfileApplication>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ProfileApplication {
    pub id: ApplicationId,
    pub name: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ListProfileRevisionsResponse {
    /// Newest first, at most 100.
    pub revisions: Vec<ProfileRevisionSummary>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ProfileRevisionSummary {
    pub revision: i32,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
    /// Default model from the revision settings.
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub model: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub credential_ref: Option<String>,
    pub allowed_models: Vec<String>,
    pub limits: ProfileLimits,
}

#[cfg(feature = "openapi")]
fn profile_settings_schema() -> utoipa::openapi::schema::Object {
    use utoipa::{
        PartialSchema,
        openapi::{
            Ref,
            schema::{ArrayBuilder, Object},
        },
    };

    Object::builder()
        .property(
            "reasoningEffortsByModel",
            Object::builder().additional_properties(Some(
                ArrayBuilder::new().items(Ref::from_schema_name("ReasoningEffort")),
            )),
        )
        .additional_properties(Some(Value::schema()))
        .build()
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProfileLimits {
    /// Omit to run without a time limit.
    #[serde(
        default,
        deserialize_with = "optional_count",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, minimum = 1))]
    pub deadline_ms: Option<i32>,
    /// Defaults to 1000. Send null to clear the limit.
    #[serde(default = "default_model_calls", deserialize_with = "nullable_count")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1, default = 1000))]
    pub max_model_calls: Option<i32>,
    #[serde(deserialize_with = "count")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub max_output_tokens: i32,
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "Serde uses Some for omission and None for an explicit null"
)]
fn default_model_calls() -> Option<i32> {
    Some(1000)
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PublishProfileRevisionRequest {
    #[cfg_attr(feature = "openapi", schema(min_length = 1))]
    pub display_name: String,
    pub adapter_kind: AdapterKind,
    /// Use `patina` to run this profile on Patina workers.
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-z0-9][a-z0-9-]{0,62}$"))]
    pub adapter: String,
    pub capabilities: PublishCapabilities,
    #[serde(default)]
    pub settings: PublishSettings,
    pub credential_ref: Option<String>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(max_items = 50))]
    pub allowed_models: Vec<String>,
    pub limits: ProfileLimits,
    /// The revision the editor started from. Omit to publish without checking.
    /// `0` publishes only if the profile does not exist yet; a positive value
    /// only if that is the latest revision. A mismatch answers `409` and writes nothing.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false, minimum = 0))]
    pub expected_revision: Option<i32>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "The publish contract has independent capability flags"
)]
pub struct PublishCapabilities {
    text_streaming: bool,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(default = false))]
    image_input: bool,
    tools: bool,
    approvals: bool,
    structured_output: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SandboxMode {
    Off,
    #[default]
    OnDemand,
    Always,
}

impl SandboxMode {
    #[must_use]
    pub fn from_settings(settings: &serde_json::Value) -> Self {
        match settings["sandboxMode"].as_str() {
            Some("always") => Self::Always,
            None if settings["rustBoxRequired"] == true => Self::Always,
            None | Some("on_demand") => Self::OnDemand,
            _ => Self::Off,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum FileGuidance {
    Instruction,
    Neutral,
    None,
}

impl FileGuidance {
    #[must_use]
    pub fn from_settings(settings: &serde_json::Value) -> Option<Self> {
        match settings.get("fileGuidance").and_then(Value::as_str)? {
            "instruction" => Some(Self::Instruction),
            "neutral" => Some(Self::Neutral),
            "none" => Some(Self::None),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum HarnessVersion {
    #[default]
    V1,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum TruncationRecovery {
    #[default]
    Once,
    Off,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct AnomalyPolicies {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub unchanged_round: Option<crate::v1::AnomalyAction>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub repeated_request: Option<crate::v1::AnomalyAction>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub retry_storm: Option<crate::v1::AnomalyAction>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub duration_outlier: Option<crate::v1::AnomalyAction>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub cost_outlier: Option<crate::v1::AnomalyAction>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub budget_burn_rate: Option<crate::v1::AnomalyAction>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HarnessSettings {
    pub version: HarnessVersion,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub anomalies: Option<AnomalyPolicies>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub truncation_recovery: Option<TruncationRecovery>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, max_items = 64))]
    pub mandatory_skills: Option<Vec<String>>,
}

#[derive(Default, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PublishSettings {
    /// Operator ranks for the root profile. An omitted model has no tier.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_tiers: BTreeMap<String, i32>,
    /// Destinations authorized to receive data from descendant calls on this credential.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub call_models: Vec<String>,
    /// Canonical agent definition digests callable from this revision.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub call_targets: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub resource_limits: Option<crate::v1::ResourceLimits>,
    /// Default model for runs using this profile.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(value_type = String, nullable = false))]
    model: Option<Value>,
    /// Default reasoning effort for the selected model.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(value_type = ReasoningEffort, nullable = false))]
    effort: Option<Value>,
    /// Optional overrides for runs pinned to harness-v2 or harness-v3.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub harness: Option<HarnessSettings>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub allowed_reasoning_efforts: Option<Vec<ReasoningEffort>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub reasoning_efforts_by_model: Option<BTreeMap<String, Vec<ReasoningEffort>>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    identity: Option<String>,
    /// Box tools a run on this profile may use, capped by the application's
    /// `maxNativeTools`. Absent means none.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    tools: Option<NativeTools>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    tool_policy: Option<ProfileToolPolicy>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    rust_box_required: Option<bool>,
    /// Defaults to `on_demand`. An explicit mode takes precedence over the legacy flag.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    sandbox_mode: Option<SandboxMode>,
    /// Overrides the session-files manifest guidance. Absent uses neutral
    /// text under harness policies and the spreadsheet instruction otherwise.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    file_guidance: Option<FileGuidance>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    background: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, default = false))]
    delegate: Option<bool>,
    /// Allow queued child agents named by the agent definition.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, default = false))]
    split: Option<bool>,
    /// Allow opted-in agents with queued children to manage their own plans.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, default = false))]
    planning: Option<bool>,
    /// Append effective delegation limits to resource observations on root-ledger-v2.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, default = false))]
    delegation_resources: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    ask_user: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, value_type = u64, minimum = 1000, maximum = 86_400_000)
    )]
    queue_timeout_ms: Option<PositiveInt>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    session_box: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, value_type = u64, minimum = 60_000, maximum = 604_800_000)
    )]
    session_box_idle_ms: Option<PositiveInt>,
    #[serde(flatten)]
    adapter_settings: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProfileToolPolicy {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    web_search: Option<ProfileWebSearch>,
    #[cfg_attr(feature = "openapi", schema(schema_with = profile_gateway_schema))]
    gateway: Value,
}

const GATEWAY_ALL: &str = "all";
const GATEWAY_ALLOWLIST: &str = "allowlist";

#[cfg(feature = "openapi")]
fn profile_gateway_schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
    use utoipa::openapi::{
        ArrayBuilder, ObjectBuilder, OneOfBuilder,
        schema::{AdditionalProperties, Type},
    };

    let branch = |mode| {
        ObjectBuilder::new()
            .property(
                "mode",
                ObjectBuilder::new()
                    .schema_type(Type::String)
                    .enum_values(Some([mode])),
            )
            .required("mode")
            .additional_properties(Some(AdditionalProperties::FreeForm(false)))
    };
    OneOfBuilder::new()
        .item(branch(GATEWAY_ALL))
        .item(
            branch(GATEWAY_ALLOWLIST)
                .property(
                    "tools",
                    ArrayBuilder::new().items(
                        ObjectBuilder::new()
                            .schema_type(Type::String)
                            .min_length(Some(1)),
                    ),
                )
                .required("tools"),
        )
        .into()
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
struct ProfileWebSearch {
    mode: ProfileSearchMode,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, min_items = 1, max_items = 100)
    )]
    domains: Option<Vec<String>>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
enum ProfileSearchMode {
    Off,
    Cached,
    Live,
}

impl PublishProfileRevisionRequest {
    pub fn validate(&mut self) -> Result<(), String> {
        let display_name = self.display_name.trim_matches(js_whitespace);
        if display_name.is_empty()
            || display_name.encode_utf16().count() > 120
            || display_name.contains('\0')
        {
            return Err("displayName".into());
        }
        self.display_name = display_name.to_owned();
        if self.expected_revision.is_some_and(|revision| revision < 0) {
            return Err("expectedRevision".into());
        }
        if !valid_name(&self.adapter) {
            return Err("adapter".into());
        }
        self.settings.validate()?;
        if self.settings.resource_limits.is_some_and(|l| !l.valid()) {
            return Err("settings.resourceLimits".into());
        }
        if let Some(reference) = &mut self.credential_ref {
            let trimmed = reference.trim_matches(js_whitespace);
            let valid_ref = trimmed.strip_prefix("apikey:").is_some_and(valid_name)
                || SubscriptionProvider::parse_credential_ref(trimmed).is_some();
            if !valid_ref {
                return Err("credentialRef".into());
            }
            *reference = trimmed.to_owned();
        }
        for (index, model) in self.allowed_models.iter().enumerate() {
            if !valid_model_id(model) {
                return Err(format!("allowedModels.{index}"));
            }
        }
        if self.allowed_models.len() > 50 || !unique(&self.allowed_models) {
            return Err("allowedModels".into());
        }
        for model in self
            .settings
            .model_tiers
            .keys()
            .chain(&self.settings.call_models)
        {
            if self.settings.model() != Some(model.as_str()) && !self.allowed_models.contains(model)
            {
                return Err("settings.callModels".into());
            }
        }
        if !unique(&self.settings.call_models)
            || self.settings.call_targets.len() > 100
            || !unique(&self.settings.call_targets)
            || self
                .settings
                .call_targets
                .iter()
                .any(|s| s.is_empty() || s.len() > 128)
        {
            return Err("settings.callTargets".into());
        }
        for (model, _) in self.settings.reasoning_efforts_by_model.iter().flatten() {
            if !valid_model_id(model)
                || (self.settings.model() != Some(model.as_str())
                    && !self.allowed_models.contains(model))
            {
                return Err(format!("settings.reasoningEffortsByModel.{model}"));
            }
        }
        Ok(())
    }
}

impl PublishSettings {
    // Adapters historically accept arbitrary JSON, including at model and effort.
    // Only the documented defaults and structured settings cross the MCP boundary.
    #[must_use]
    pub fn restrict_for_mcp(&mut self) -> bool {
        let mut complete = self.adapter_settings.is_empty() && self.identity.is_none();
        complete &= self.model_tiers.is_empty()
            && self.call_models.is_empty()
            && self.call_targets.is_empty();
        self.model_tiers.clear();
        self.call_models.clear();
        self.call_targets.clear();
        self.adapter_settings.clear();
        self.identity = None;
        if self.model.is_some() && !self.model().is_some_and(valid_model_id) {
            self.model = None;
            complete = false;
        }
        if self
            .effort
            .as_ref()
            .is_some_and(|v| ReasoningEffort::deserialize(v).is_err())
        {
            self.effort = None;
            complete = false;
        }
        complete
    }

    pub fn keep_panel_settings(&mut self, previous: Self) {
        self.model_tiers = previous.model_tiers;
        self.call_models = previous.call_models;
        self.call_targets = previous.call_targets;
        self.identity = previous.identity;
        self.adapter_settings = previous.adapter_settings;
    }

    #[must_use]
    pub fn model(&self) -> Option<&str> {
        self.model.as_ref()?.as_str()
    }

    fn validate(&self) -> Result<(), String> {
        if let Some(names) = self
            .harness
            .as_ref()
            .and_then(|h| h.mandatory_skills.as_ref())
            && (names.len() > crate::v1::MAX_RUN_SKILLS
                || !unique(names)
                || !names.iter().all(|name| crate::v1::valid_skill_name(name)))
        {
            return Err("settings.harness.mandatorySkills".into());
        }
        if self.identity.as_deref().is_some_and(|identity| {
            identity.trim_matches(js_whitespace).is_empty()
                || identity.encode_utf16().count() > 16_000
                || identity.contains('\0')
        }) {
            return Err("settings.identity".into());
        }
        if let Some(policy) = &self.tool_policy {
            policy.validate()?;
        }
        if self
            .queue_timeout_ms
            .is_some_and(|timeout| !(1_000..=86_400_000).contains(&timeout.get()))
        {
            return Err("settings.queueTimeoutMs".into());
        }
        if self.session_box.is_some() && self.sandbox_mode == Some(SandboxMode::Off) {
            return Err("settings.sessionBox".into());
        }
        if self.session_box_idle_ms.is_some_and(|idle| {
            self.sandbox_mode == Some(SandboxMode::Off)
                || !(60_000..=604_800_000).contains(&idle.get())
        }) {
            return Err("settings.sessionBoxIdleMs".into());
        }
        Ok(())
    }
}

impl ProfileToolPolicy {
    fn validate(&self) -> Result<(), String> {
        const GATEWAY: &str = "settings.toolPolicy.gateway";

        if let Some(search) = &self.web_search
            && let Some(domains) = search.domains.as_deref()
        {
            if search.mode == ProfileSearchMode::Off {
                return Err("settings.toolPolicy.webSearch.domains".into());
            }
            for (index, domain) in domains.iter().enumerate() {
                if !valid_host(domain) {
                    return Err(format!("settings.toolPolicy.webSearch.domains.{index}"));
                }
            }
            if !(1..=100).contains(&domains.len()) || !unique(domains) {
                return Err("settings.toolPolicy.webSearch.domains".into());
            }
        }

        let gateway = self.gateway.as_object().ok_or(GATEWAY)?;
        match gateway.get("mode").and_then(Value::as_str) {
            Some(GATEWAY_ALL) if gateway.len() == 1 => Ok(()),
            Some(GATEWAY_ALL) => Err(GATEWAY.into()),
            Some(GATEWAY_ALLOWLIST) => {
                let tools = gateway
                    .get("tools")
                    .and_then(Value::as_array)
                    .ok_or("settings.toolPolicy.gateway.tools")?;
                for (index, tool) in tools.iter().enumerate() {
                    if tool.as_str().is_none_or(str::is_empty) {
                        return Err(format!("settings.toolPolicy.gateway.tools.{index}"));
                    }
                }
                if gateway.len() != 2 {
                    return Err(GATEWAY.into());
                }
                Ok(())
            }
            _ => Err("settings.toolPolicy.gateway.mode".into()),
        }
    }
}

fn valid_model_id(model: &str) -> bool {
    model.len() <= 200
        && model
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && model
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:/-".contains(&b))
}

fn unique(items: &[String]) -> bool {
    items.iter().collect::<HashSet<_>>().len() == items.len()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{FileGuidance, ProfileLimits, PublishSettings};

    #[test]
    fn harness_rejects_unknown_policies_and_invalid_skills() {
        for block in [
            json!(null),
            json!({}),
            json!({"version":"v2"}),
            json!({"version":"v1","anomalies":{"unknown":"report"}}),
            json!({"version":"v1","anomalies":{"cost_outlier":"pause"}}),
            json!({"version":"v1","truncationRecovery":2}),
            json!({"version":"v1","mandatorySkills":["a","a"]}),
            json!({"version":"v1","mandatorySkills":["a/b"]}),
        ] {
            assert!(
                !serde_json::from_value::<PublishSettings>(json!({"harness":block}))
                    .is_ok_and(|s| s.validate().is_ok()),
                "{block}"
            );
        }
        let settings = json!({"harness":{"version":"v1","anomalies":{"duration_outlier":"stop","budget_burn_rate":"warn","cost_outlier":"report","retry_storm":"stop","repeated_request":"warn","unchanged_round":"report"},"mandatorySkills":["review"],"truncationRecovery":"off"}});
        let parsed: PublishSettings = serde_json::from_value(settings.clone()).unwrap();
        parsed.validate().unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), settings);
    }

    #[test]
    fn profile_limits_require_positive_deadlines_and_distinguish_default_and_cleared_calls() {
        for (fields, expected) in [
            (json!({}), Some((None, Some(1000)))),
            (
                json!({"deadlineMs":1,"maxModelCalls":2000}),
                Some((Some(1), Some(2000))),
            ),
            (json!({"maxModelCalls":null}), Some((None, None))),
            (json!({"deadlineMs":null}), None),
            (json!({"deadlineMs":0}), None),
            (json!({"deadlineMs":-1}), None),
            (json!({"maxModelCalls":0}), None),
            (json!({"maxModelCalls":-1}), None),
        ] {
            let mut wire = fields.clone();
            wire["maxOutputTokens"] = json!(128);
            let limits = serde_json::from_value::<ProfileLimits>(wire);
            assert_eq!(
                limits.ok().map(|l| (l.deadline_ms, l.max_model_calls)),
                expected,
                "{fields}"
            );
        }
    }

    #[test]
    fn rust_box_required_is_an_optional_boolean_profile_setting() {
        for settings in [
            json!({"model": "fixture"}),
            json!({"model": "fixture", "rustBoxRequired": false}),
            json!({"model": "fixture", "rustBoxRequired": true}),
        ] {
            let parsed: PublishSettings = serde_json::from_value(settings.clone()).unwrap();
            assert_eq!(serde_json::to_value(parsed).unwrap(), settings);
        }
        for invalid in [json!("true"), json!(null)] {
            assert!(
                serde_json::from_value::<PublishSettings>(json!({"rustBoxRequired": invalid}))
                    .is_err()
            );
        }
    }

    #[test]
    fn coordination_settings_are_optional_and_boolean() {
        for key in ["split", "planning", "delegationResources"] {
            for settings in [json!({}), json!({key:false}), json!({key:true})] {
                let parsed: PublishSettings = serde_json::from_value(settings.clone()).unwrap();
                assert_eq!(serde_json::to_value(parsed).unwrap(), settings);
            }
            for invalid in [json!(null), json!("true"), json!(1)] {
                assert!(serde_json::from_value::<PublishSettings>(json!({key:invalid})).is_err());
            }
        }
    }

    #[test]
    fn queue_settings_round_trip_and_bound_the_queue_timeout() {
        let settings = json!({"background": true, "queueTimeoutMs": 3_600_000});
        let parsed: PublishSettings = serde_json::from_value(settings.clone()).unwrap();
        assert!(parsed.validate().is_ok());
        assert_eq!(serde_json::to_value(parsed).unwrap(), settings);

        for timeout in [999, 86_400_001] {
            let parsed: PublishSettings =
                serde_json::from_value(json!({"queueTimeoutMs": timeout})).unwrap();
            assert_eq!(parsed.validate().unwrap_err(), "settings.queueTimeoutMs");
        }
        assert!(serde_json::from_value::<PublishSettings>(json!({"background": null})).is_err());
    }

    #[test]
    fn box_tools_are_the_tools_setting_and_tool_policy_has_no_native_field() {
        let settings = json!({"tools": "full"});
        let parsed: PublishSettings = serde_json::from_value(settings.clone()).unwrap();
        assert!(parsed.validate().is_ok());
        assert_eq!(serde_json::to_value(parsed).unwrap(), settings);

        assert!(serde_json::from_value::<PublishSettings>(json!({"tools": "bash"})).is_err());
        assert!(
            serde_json::from_value::<PublishSettings>(json!({
                "toolPolicy": {"native": "full", "gateway": {"mode": "all"}}
            }))
            .is_err()
        );
    }

    #[test]
    fn profile_web_search_accepts_off_without_domains() {
        let settings = |web_search: serde_json::Value| {
            serde_json::from_value::<PublishSettings>(json!({
                "toolPolicy": {
                    "gateway": {"mode": "all"},
                    "webSearch": web_search,
                }
            }))
            .unwrap()
        };

        let off = settings(json!({"mode": "off"}));
        assert!(off.validate().is_ok());
        assert_eq!(
            serde_json::to_value(&off).unwrap()["toolPolicy"]["webSearch"],
            json!({"mode": "off"})
        );

        for invalid in [
            json!({"mode": "off", "domains": ["example.com"]}),
            json!({"mode": "off", "domains": []}),
        ] {
            assert_eq!(
                settings(invalid).validate().unwrap_err(),
                "settings.toolPolicy.webSearch.domains"
            );
        }

        assert!(
            settings(json!({"mode": "live", "domains": ["example.com"]}))
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn session_box_settings_require_a_box_profile_and_bound_idle_lifetime() {
        for (settings, field) in [
            (
                json!({"sandboxMode":"off","sessionBox":true}),
                "settings.sessionBox",
            ),
            (
                json!({"sandboxMode":"off","sessionBoxIdleMs":60_000}),
                "settings.sessionBoxIdleMs",
            ),
            (
                json!({"rustBoxRequired":true,"sessionBoxIdleMs":59_999}),
                "settings.sessionBoxIdleMs",
            ),
            (
                json!({"rustBoxRequired":true,"sessionBoxIdleMs":604_800_001_u64}),
                "settings.sessionBoxIdleMs",
            ),
        ] {
            let settings: PublishSettings = serde_json::from_value(settings).unwrap();
            assert_eq!(settings.validate().unwrap_err(), field);
        }
        for value in [
            json!({"rustBoxRequired":true,"sessionBox":true}),
            json!({"rustBoxRequired":true,"sessionBoxIdleMs":60_000}),
            json!({"rustBoxRequired":true,"sessionBox":true,"sessionBoxIdleMs":604_800_000_u64}),
        ] {
            let settings: PublishSettings = serde_json::from_value(value.clone()).unwrap();
            settings.validate().unwrap();
            assert_eq!(serde_json::to_value(settings).unwrap(), value);
        }
    }

    #[test]
    fn file_guidance_round_trips_and_rejects_invalid_values() {
        for (raw, expected) in [
            (json!({}), None),
            (
                json!({"fileGuidance": "instruction"}),
                Some(FileGuidance::Instruction),
            ),
            (
                json!({"fileGuidance": "neutral"}),
                Some(FileGuidance::Neutral),
            ),
            (json!({"fileGuidance": "none"}), Some(FileGuidance::None)),
        ] {
            let parsed: PublishSettings = serde_json::from_value(raw.clone()).unwrap();
            parsed.validate().unwrap();
            let serialized = serde_json::to_value(parsed).unwrap();
            assert_eq!(serialized, raw);
            assert_eq!(FileGuidance::from_settings(&serialized), expected);
        }
        for invalid in [json!(null), json!("other"), json!("INSTRUCTION"), json!(1)] {
            assert!(
                serde_json::from_value::<PublishSettings>(json!({"fileGuidance": invalid}))
                    .is_err(),
                "{invalid}"
            );
        }
    }
}
