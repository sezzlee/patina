use std::collections::{BTreeMap, HashSet};

use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::ProfileId;

mod digest;
mod gateway;
mod input;
mod mcp;
mod policy;

use digest::write_object;
pub(super) use digest::write_value;
pub use digest::{DigestVersion, SubmissionDigest};
pub use gateway::{
    FencedGrant, GatewayGrantAuthority, GatewayGrantVersion, RotateGatewayGrant,
    RotateWorkflowGatewayGrant, WorkflowGatewayGrantVersion,
};
pub use input::{Image, ImageDetail, InlineImage, RunInput, UrlImage};
pub use mcp::{
    CallerBearer, MAX_MCP_RESOURCE_ATTACHMENTS, McpAuthMode, McpPromptSelection,
    McpResourceAttachment, McpServerSelection, McpToolSelection,
};
pub(crate) use policy::valid_host;
pub use policy::{Approvals, ExecutionPolicy, PACKAGE_SOURCE_HOSTS};

pub const MAX_RUN_MESSAGE_BYTES: usize = 8192;
pub const MAX_RUN_CONTEXT_BYTES: usize = 16384;

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SendRunMessageRequest {
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 8192))]
    pub text: String,
}

impl SendRunMessageRequest {
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.text.len() <= MAX_RUN_MESSAGE_BYTES
            && !self.text.contains('\0')
            && !self.text.trim_matches(js_whitespace).is_empty()
    }
}

#[derive(Debug, Error)]
#[error("invalid field: {0}")]
pub struct InvalidField(pub &'static str);

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateSessionRequest {
    pub agent: super::AgentSelector,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub policy: Option<ExecutionPolicy>,
}

impl CreateSessionRequest {
    pub fn validate(&self) -> Result<(), InvalidField> {
        self.agent.validate()?;
        if let Some(policy) = &self.policy {
            policy.validate()?;
        }
        Ok(())
    }
}

impl ProfileId {
    pub(super) fn validate(&self) -> Result<(), InvalidField> {
        let id = &self.0;
        if id.len() > 63
            || !starts_with_alnum(id)
            || !id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(InvalidField("profileId"));
        }
        Ok(())
    }
}

#[must_use]
pub fn js_whitespace(c: char) -> bool {
    matches!(c, '\u{0009}'..='\u{000d}' | ' ' | '\u{00a0}' | '\u{1680}' |
        '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubmitRunRequest {
    /// Refuse admission if a named gateway tool is unavailable. Defaults to false.
    /// When true, requires a per-user grant with toolGateway.catalogDigest.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub require_gateway_tools: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub resource_limits: Option<super::ResourceLimits>,
    /// Attribution only. Never selects execution behaviour.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, pattern = "^[a-z0-9._-]{1,64}$")
    )]
    pub experiment_variant_id: Option<String>,
    pub input: RunInput,
    /// Application facts for this run, such as the date or which data sources are on.
    /// Placed after the session history and before the model's reply, in the strongest
    /// non-user role the provider accepts, and replayed unchanged on later runs.
    /// At most 16384 UTF-8 bytes.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, min_length = 1, max_length = 16384)
    )]
    pub context: Option<String>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, pattern = "^[a-z0-9._-]{1,64}$")
    )]
    pub feature: Option<String>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub tags: Option<BTreeMap<String, String>>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub tools: Option<RunToolOverrides>,
    /// JSON Schema for the final answer. Runs stream JSON as text deltas before
    /// validation. Use the run result as the authoritative output. A schema mismatch
    /// fails the run with `provider_error` and reason `output_schema_mismatch`.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub output_schema: Option<Map<String, Value>>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub tool_gateway: Option<FencedGrant>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false, min_items = 1))]
    pub mcp_servers: Option<Vec<McpServerSelection>>,
    /// Narrows the skills the model may load to these names; `[]` turns skills off.
    /// Omitted, the run sees every skill the application can use.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false, max_items = 64))]
    pub skills: Option<Vec<String>>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub limits: Option<RunLimits>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, value_type = Option<u64>, minimum = 1, maximum = 4)
    )]
    pub weight: Option<PositiveInt>,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
    None,
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
}

impl ReasoningEffort {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Minimal => "minimal",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Xhigh => "xhigh",
        }
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunToolOverrides {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub native: Option<RunNativeTools>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub web_search: Option<RunWebSearch>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum RunNativeTools {
    None,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "mode", rename_all = "lowercase", deny_unknown_fields)]
pub enum RunWebSearch {
    Off,
}

#[must_use]
pub fn valid_run_feature(feature: &str) -> bool {
    (1..=64).contains(&feature.len())
        && feature
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b))
}

pub(super) fn validate_attribution(
    feature: Option<&str>,
    tags: Option<&BTreeMap<String, String>>,
) -> Result<(), InvalidField> {
    if feature.is_some_and(|feature| !valid_run_feature(feature)) {
        return Err(InvalidField("feature"));
    }
    if tags.is_some_and(|tags| {
        tags.len() > 16
            || tags.iter().any(|(key, value)| {
                !(1..=64).contains(&key.len())
                    || !key
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                    || !(1..=128).contains(&value.chars().count())
                    || value.contains('\0')
            })
    }) {
        return Err(InvalidField("tags"));
    }
    Ok(())
}

pub const MAX_RUN_SKILLS: usize = 64;

/// An Agent Skills name, optionally qualified by its plugin namespace.
#[must_use]
pub fn valid_skill_name(name: &str) -> bool {
    name.split_once(':').map_or_else(
        || valid_skill_segment(name),
        |(plugin, skill)| valid_skill_segment(plugin) && valid_skill_segment(skill),
    )
}

#[must_use]
pub fn valid_skill_segment(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
        && !name.contains("--")
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Instructions {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, min_length = 1))]
    system: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, min_length = 1))]
    developer: Option<String>,
}

impl Instructions {
    pub(super) fn invalid_fields(&self) -> impl Iterator<Item = &'static str> {
        [
            ("instructions.system", &self.system),
            ("instructions.developer", &self.developer),
        ]
        .into_iter()
        .filter_map(|(field, value)| {
            value
                .as_deref()
                .is_some_and(|s| !valid_text(s, 100_000))
                .then_some(field)
        })
    }
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunLimits {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub deadline_ms: Option<PositiveInt>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub input_wait_ms: Option<PositiveInt>,
    /// Stop opening agent questions after this much cumulative human wait.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub max_total_input_wait_ms: Option<PositiveInt>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub max_output_tokens: Option<PositiveInt>,
}

#[derive(Clone, Copy, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "openapi",
    schema(minimum = 1, maximum = 9_007_199_254_740_991_i64)
)]
#[serde(transparent)]
pub struct PositiveInt(u64);

impl PositiveInt {
    #[must_use]
    pub fn get(self) -> u64 {
        self.0
    }
}

impl<'de> Deserialize<'de> for PositiveInt {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "Checked JavaScript safe positive integer"
    )]
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let number = f64::deserialize(deserializer)?;
        if number.fract() == 0.0 && (1.0..=9_007_199_254_740_991.0).contains(&number) {
            Ok(Self(number as u64))
        } else {
            Err(D::Error::custom("expected a positive safe integer"))
        }
    }
}

pub(crate) fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

pub(super) fn valid_text(s: &str, limit: usize) -> bool {
    !s.is_empty() && !s.contains('\0') && s.encode_utf16().count() <= limit
}

#[must_use]
pub fn visible_ascii(s: &str, min: usize, max: usize) -> bool {
    (min..=max).contains(&s.len()) && s.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

#[must_use]
pub fn valid_model_id(model: &str) -> bool {
    model.len() <= 200
        && starts_with_alnum(model)
        && model
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:/@-".contains(&b))
}

fn starts_with_alnum(s: &str) -> bool {
    s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
}

impl SubmitRunRequest {
    pub fn validate(&mut self) -> Result<(), InvalidField> {
        self.input.validate()?;
        if self.resource_limits.is_some_and(|l| !l.valid()) {
            return Err(InvalidField("resourceLimits"));
        }
        if self.context.as_deref().is_some_and(|context| {
            context.is_empty() || context.len() > MAX_RUN_CONTEXT_BYTES || context.contains('\0')
        }) {
            return Err(InvalidField("context"));
        }
        if self
            .experiment_variant_id
            .as_deref()
            .is_some_and(|id| !valid_run_feature(id))
        {
            return Err(InvalidField("experimentVariantId"));
        }
        validate_attribution(self.feature.as_deref(), self.tags.as_ref())?;
        if let Some(schema) = &mut self.output_schema {
            *schema = checked_output_schema(schema).ok_or(InvalidField("outputSchema"))?;
        }
        if let Some(grant) = &self.tool_gateway
            && ([grant.product_fence, grant.grant_generation]
                .iter()
                .any(|value| value.get() > 2_147_483_647)
                || !visible_ascii(&grant.token, 16, 512))
        {
            return Err(InvalidField("toolGateway"));
        }
        if self.require_gateway_tools == Some(true)
            && self
                .tool_gateway
                .as_ref()
                .and_then(FencedGrant::catalog_digest)
                .is_none()
        {
            return Err(InvalidField("requireGatewayTools"));
        }
        if let Some(servers) = &self.mcp_servers {
            let mut seen = HashSet::new();
            if servers.is_empty() || !servers.iter().all(|server| seen.insert(server.server_id)) {
                return Err(InvalidField("mcpServers"));
            }
            for server in servers {
                server.validate()?;
            }
        }
        if let Some(skills) = &self.skills {
            let mut seen = HashSet::new();
            if skills.len() > MAX_RUN_SKILLS
                || !skills
                    .iter()
                    .all(|name| valid_skill_name(name) && seen.insert(name))
            {
                return Err(InvalidField("skills"));
            }
        }
        if self.weight.is_some_and(|n| n.get() > 4) {
            return Err(InvalidField("weight"));
        }
        Ok(())
    }
}

fn storable_object(schema: &Map<String, Value>) -> bool {
    schema
        .iter()
        .all(|(key, value)| !key.contains('\0') && storable_value(value))
}

pub(super) fn checked_output_schema(schema: &Map<String, Value>) -> Option<Map<String, Value>> {
    if !storable_object(schema) {
        return None;
    }
    let mut serialized = String::new();
    write_object(&mut serialized, schema).ok()?;
    if serialized.len() > 64 * 1024 {
        return None;
    }
    serde_json::from_str(&serialized).ok()
}

pub fn storable_value(value: &Value) -> bool {
    match value {
        Value::String(s) => !s.contains('\0'),
        Value::Array(items) => items.iter().all(storable_value),
        Value::Object(entries) => storable_object(entries),
        _ => true,
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ReconcileSubmissionRequest {
    pub digest: SubmissionDigest,
}

#[cfg(test)]
mod tests;
