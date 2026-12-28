// file-length-exemption: Request types, validation and submission digests change together when a wire field changes.
use std::collections::{BTreeMap, HashSet};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use zeroize::Zeroizing;

use crate::ProfileId;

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

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionPolicy {
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = u64, minimum = 1, maximum = 1)
    )]
    version: PositiveInt,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    tools: Option<Tools>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, value_type = Option<u64>, minimum = 1, maximum = 3600)
    )]
    gateway_tool_timeout_seconds: Option<PositiveInt>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    /// Defaults to gateway authorization when the registered gateway may authorize writes.
    pub approvals: Option<Approvals>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    gateway_approval_kind: Option<GatewayApprovalKind>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    network: Option<Network>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Tools {
    /// Omit to inherit the application ceiling.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    native: Option<Native>,
    /// Omit to allow every enabled tool within the profile and agent policies.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    gateway: Option<Gateway>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    web_search: Option<WebSearch>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
enum Native {
    None,
    Full,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Approvals {
    Decline,
    Forward,
    /// The registered application gateway enforces authorization and approvals for its writes.
    Gateway,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
enum GatewayApprovalKind {
    GatewayTool,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
enum Gateway {
    All,
    Allowlist { tools: Vec<String> },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
struct WebSearch {
    mode: SearchMode,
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
#[serde(rename_all = "snake_case")]
enum SearchMode {
    Off,
    Cached,
    Live,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Network {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, min_items = 1, max_items = 50)
    )]
    allow: Option<Vec<String>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    package_sources: Option<bool>,
}

/// Fixed HTTPS destinations expanded by an approved package-source request.
pub const PACKAGE_SOURCE_HOSTS: [&str; 10] = [
    "pypi.org",
    "files.pythonhosted.org",
    "registry.npmjs.org",
    "github.com",
    "api.github.com",
    "codeload.github.com",
    "raw.githubusercontent.com",
    "objects.githubusercontent.com",
    "release-assets.githubusercontent.com",
    "gist.githubusercontent.com",
];

impl ExecutionPolicy {
    pub(super) fn validate(&self) -> Result<(), InvalidField> {
        if self.version.get() != 1 {
            return Err(InvalidField("policy.version"));
        }
        let tools = self.tools.as_ref();
        if let Some(Gateway::Allowlist { tools }) = tools.and_then(|t| t.gateway.as_ref())
            && tools.iter().any(String::is_empty)
        {
            return Err(InvalidField("policy.tools.gateway.tools"));
        }
        if let Some(search) = tools.and_then(|t| t.web_search.as_ref())
            && let Some(domains) = search.domains.as_deref()
            && (search.mode == SearchMode::Off || !valid_hosts(domains, 100))
        {
            return Err(InvalidField("policy.tools.webSearch.domains"));
        }
        if self
            .gateway_tool_timeout_seconds
            .is_some_and(|seconds| seconds.get() > 3600)
        {
            return Err(InvalidField("policy.gatewayToolTimeoutSeconds"));
        }
        if let Some(network) = &self.network {
            network.validate()?;
            if tools.and_then(|t| t.native.as_ref()) != Some(&Native::Full) {
                return Err(InvalidField("policy.network"));
            }
        }
        Ok(())
    }
}

impl Network {
    fn validate(&self) -> Result<(), InvalidField> {
        if self.package_sources == Some(false) {
            return Err(InvalidField("policy.network.packageSources"));
        }
        if self
            .allow
            .as_deref()
            .is_some_and(|hosts| !valid_hosts(hosts, 50))
        {
            return Err(InvalidField("policy.network.allow"));
        }
        let mut hosts: HashSet<&str> = self.allow.iter().flatten().map(String::as_str).collect();
        if self.package_sources == Some(true) {
            hosts.extend(PACKAGE_SOURCE_HOSTS);
        }
        if !(1..=50).contains(&hosts.len()) {
            return Err(InvalidField("policy.network"));
        }
        Ok(())
    }
}

fn valid_hosts(hosts: &[String], max: usize) -> bool {
    (1..=max).contains(&hosts.len())
        && hosts.iter().collect::<HashSet<_>>().len() == hosts.len()
        && hosts.iter().all(|host| valid_host(host))
}

pub(crate) fn valid_host(host: &str) -> bool {
    let Some((prefix, tld)) = host.rsplit_once('.') else {
        return false;
    };
    host.len() <= 253
        && (2..=63).contains(&tld.len())
        && tld.bytes().all(|b| b.is_ascii_lowercase())
        && prefix.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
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

/// An external MCP server the run may use, chosen by the id the operator registered.
#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpServerSelection {
    pub server_id: uuid::Uuid,
    pub auth_mode: McpAuthMode,
    /// Required only for `caller_bearer`. Omit for all other modes.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub bearer: Option<CallerBearer>,
    /// The end user's connection. Required only for `oauth_connection`. Omit for all other modes.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub connection_id: Option<uuid::Uuid>,
    pub tools: McpToolSelection,
    /// Resources Router reads before the first model turn and gives the model as input,
    /// like an `@` mention. The model may also list and read the server's resources itself.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(feature = "openapi", schema(max_items = 8))]
    pub resources: Vec<McpResourceAttachment>,
    /// A prompt of the server Router fetches before the first model turn and adds to the
    /// input, like a slash command the end user chose.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub prompt: Option<McpPromptSelection>,
}

pub const MAX_MCP_RESOURCE_ATTACHMENTS: usize = 8;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpResourceAttachment {
    /// A URI the server listed, or one built from its templates.
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 2048))]
    pub uri: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpPromptSelection {
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 256))]
    pub name: String,
    /// String values only, as MCP prompt arguments are.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub arguments: std::collections::BTreeMap<String, String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpAuthMode {
    CallerBearer,
    OauthConnection,
    None,
    ApplicationSecret,
}

impl McpAuthMode {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CallerBearer => "caller_bearer",
            Self::OauthConnection => "oauth_connection",
            Self::None => "none",
            Self::ApplicationSecret => "application_secret",
        }
    }
}

/// The end user's token for the server. Router keeps it sealed for this run only.
#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CallerBearer {
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = String, pattern = "^[!-~]{1,8192}$")
    )]
    pub token: Zeroizing<String>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, value_type = Option<String>, format = DateTime)
    )]
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Clone, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum McpToolSelection {
    All,
    Allowlist {
        #[cfg_attr(feature = "openapi", schema(schema_with = mcp_tool_names))]
        tools: Vec<String>,
    },
}

#[cfg(feature = "openapi")]
fn mcp_tool_names() -> utoipa::openapi::Array {
    use utoipa::openapi::{ArrayBuilder, ObjectBuilder, Type};

    let name = ObjectBuilder::new()
        .schema_type(Type::String)
        .min_length(Some(1))
        .max_length(Some(128))
        .pattern(Some("^[^\\x00]+$"));
    ArrayBuilder::new()
        .items(name)
        .min_items(Some(1))
        .max_items(Some(64))
        .unique_items(true)
        .build()
}

fn valid_tool_name(name: &str) -> bool {
    (1..=128).contains(&name.chars().count()) && !name.contains('\0')
}

impl McpServerSelection {
    fn validate(&self) -> Result<(), InvalidField> {
        let invalid = || InvalidField("mcpServers");
        let credential_matches_mode = match (self.auth_mode, &self.bearer, self.connection_id) {
            (McpAuthMode::CallerBearer, Some(bearer), None) => {
                visible_ascii(&bearer.token, 1, 8192)
            }
            (McpAuthMode::OauthConnection, None, Some(_))
            | (McpAuthMode::None | McpAuthMode::ApplicationSecret, None, None) => true,
            _ => false,
        };
        if !credential_matches_mode {
            return Err(invalid());
        }
        if self.resources.len() > MAX_MCP_RESOURCE_ATTACHMENTS
            || !self.resources.iter().all(|resource| {
                (1..=2048).contains(&resource.uri.len()) && !resource.uri.contains(char::is_control)
            })
        {
            return Err(invalid());
        }
        if let Some(prompt) = &self.prompt {
            let argument_bytes: usize = prompt
                .arguments
                .iter()
                .map(|(name, value)| name.len() + value.len())
                .sum();
            if !(1..=256).contains(&prompt.name.len())
                || prompt.name.contains(char::is_control)
                || prompt.arguments.len() > 32
                || argument_bytes > 16 * 1024
                || prompt
                    .arguments
                    .keys()
                    .any(|name| !(1..=128).contains(&name.len()) || name.contains(char::is_control))
            {
                return Err(invalid());
            }
        }
        if let McpToolSelection::Allowlist { tools } = &self.tools {
            let mut seen = HashSet::new();
            if !(1..=64).contains(&tools.len())
                || !tools
                    .iter()
                    .all(|tool| valid_tool_name(tool) && seen.insert(tool.as_str()))
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    /// What identifies the selection in the idempotency digest; the bearer never does.
    fn digest_value(&self) -> Result<Value, serde_json::Error> {
        let mut value = serde_json::json!({
            "serverId": self.server_id,
            "authMode": self.auth_mode,
            "tools": serde_json::to_value(&self.tools)?,
        });
        if let Some(connection) = self.connection_id {
            value["connectionId"] = serde_json::to_value(connection)?;
        }
        if !self.resources.is_empty() {
            value["resources"] = serde_json::to_value(&self.resources)?;
        }
        if let Some(prompt) = &self.prompt {
            value["prompt"] = serde_json::to_value(prompt)?;
        }
        Ok(value)
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunInput {
    Text {
        #[cfg_attr(feature = "openapi", schema(min_length = 1))]
        text: String,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(
            feature = "openapi",
            schema(nullable = false, min_items = 1, max_items = 16)
        )]
        images: Option<Vec<Image>>,
    },
}

impl RunInput {
    pub(super) fn validate(&self) -> Result<(), InvalidField> {
        let Self::Text { text, images } = self;
        if !valid_text(text, 200_000) {
            return Err(InvalidField("input.text"));
        }
        if let Some(images) = images {
            if !(1..=16).contains(&images.len()) {
                return Err(InvalidField("input.images"));
            }
            let bytes = images
                .iter()
                .map(Image::decoded_size)
                .sum::<Option<usize>>();
            if bytes.is_none_or(|size| size > 10 * 1024 * 1024) {
                return Err(InvalidField("input.images"));
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn has_images(&self) -> bool {
        let Self::Text { images, .. } = self;
        images.is_some()
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged)]
pub enum Image {
    Inline(InlineImage),
    Url(UrlImage),
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum ImageDetail {
    Low,
    High,
    Auto,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InlineImage {
    media_type: ImageMediaType,
    #[cfg_attr(
        feature = "openapi",
        schema(min_length = 1, content_encoding = "base64")
    )]
    data: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    detail: Option<ImageDetail>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct UrlImage {
    #[cfg_attr(feature = "openapi", schema(format = "uri", pattern = "^https://"))]
    url: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    detail: Option<ImageDetail>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
enum ImageMediaType {
    #[serde(rename = "image/png")]
    Png,
    #[serde(rename = "image/jpeg")]
    Jpeg,
    #[serde(rename = "image/webp")]
    Webp,
    #[serde(rename = "image/gif")]
    Gif,
}

impl Image {
    fn decoded_size(&self) -> Option<usize> {
        match self {
            Self::Inline(image) => image.decoded_size(),
            Self::Url(image) => valid_image_url(&image.url).then_some(0),
        }
    }
}

fn valid_image_url(value: &str) -> bool {
    let Some(authority) = value
        .strip_prefix("https://")
        .and_then(|rest| rest.split(['/', '?', '#']).next())
    else {
        return false;
    };
    if authority.is_empty()
        || authority.contains('@')
        || value
            .bytes()
            .any(|byte| byte.is_ascii_control() || matches!(byte, b' ' | b'\\'))
    {
        return false;
    }
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    let Some(url::Host::Domain(host)) = url.host() else {
        return false;
    };
    let host = host.trim_end_matches('.');
    valid_host(host)
        && ![
            "localhost",
            "local",
            "localdomain",
            "internal",
            "intranet",
            "lan",
            "home",
            "corp",
            "test",
            "invalid",
            "example",
            "onion",
            "alt",
            "arpa",
        ]
        .iter()
        .any(|suffix| host.rsplit('.').next() == Some(*suffix))
}

impl InlineImage {
    fn decoded_size(&self) -> Option<usize> {
        const MAX: usize = 5 * 1024 * 1024;
        if self.data.len() > MAX.div_ceil(3) * 4 {
            return None;
        }
        let bytes = STANDARD.decode(&self.data).ok()?;
        let signature = match self.media_type {
            ImageMediaType::Png => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
            ImageMediaType::Jpeg => bytes.starts_with(b"\xff\xd8\xff"),
            ImageMediaType::Webp => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
            ImageMediaType::Gif => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
        };
        (signature && bytes.len() <= MAX).then_some(bytes.len())
    }
}

#[cfg(test)]
mod single_step_tests {
    use super::*;
    use serde_json::json;

    fn submission(fields: Value) -> Value {
        let Value::Object(mut fields) = fields else {
            panic!("expected object");
        };
        fields
            .entry("input")
            .or_insert_with(|| json!({"kind": "text", "text": "classify"}));
        Value::Object(fields)
    }

    fn valid(body: Value) -> bool {
        serde_json::from_value::<SubmitRunRequest>(body)
            .is_ok_and(|mut request| request.validate().is_ok())
    }

    #[test]
    fn single_step_image_shapes_and_limits() {
        let inline = json!({"mediaType": "image/png", "data": "iVBORw0KGgo="});
        let mut images = vec![inline; 4];
        assert!(valid(submission(
            json!({"input": {"kind": "text", "text": "classify", "images": images}})
        )));
        images.extend(
            (0..12).map(|_| json!({"url": "https://cdn.example.com/a.png?key=a", "detail": "low"})),
        );
        assert!(valid(submission(
            json!({"input": {"kind": "text", "text": "classify", "images": images}})
        )));
        images.push(json!({"url": "https://cdn.example.com/a.png"}));
        assert!(!valid(submission(
            json!({"input": {"kind": "text", "text": "classify", "images": images}})
        )));
        for image in [
            json!({"url": "http://cdn.example.com/a"}),
            json!({"url": "https://@cdn.example.com/a"}),
            json!({"url": "https://user@cdn.example.com/a"}),
            json!({"url": "https://127.1/a"}),
            json!({"url": "https://[::1]/a"}),
            json!({"url": "https://metadata.google.internal/a"}),
            json!({"url": "https://localhost/a"}),
            json!({"url": "https://cdn.example.com/a", "detail": "full"}),
            json!({"url": "https://cdn.example.com/a", "mediaType": "image/png", "data": "iVBORw0KGgo="}),
        ] {
            assert!(!valid(submission(
                json!({"input": {"kind": "text", "text": "classify", "images": [image]}})
            )));
        }
        for detail in ["low", "high", "auto"] {
            assert!(valid(submission(
                json!({"input": {"kind": "text", "text": "classify", "images": [
                    {"url": "https://cdn.example.com/a", "detail": detail},
                    {"mediaType": "image/png", "data": "iVBORw0KGgo=", "detail": detail}
                ]}})
            )));
        }
    }

    #[test]
    fn single_step_attribution_and_overrides_validate() {
        assert!(valid(submission(
            json!({"feature": "product.search", "tags": {"Engine-v1": "Ａ".repeat(128)},
            "tools": {"native": "none", "webSearch": {"mode": "off"}}})
        )));
        assert!(valid(submission(
            json!({"feature": "a".repeat(64), "tags": {"Z".repeat(64): "v"}})
        )));
        assert!(valid(submission(json!({"context": "ç".repeat(8192)}))));
        for fields in [
            json!({"context": ""}),
            json!({"context": null}),
            json!({"context": "ç".repeat(8192) + "x"}),
            json!({"context": "a\u{0}b"}),
            json!({"feature": ""}),
            json!({"feature": "Search"}),
            json!({"feature": "a".repeat(65)}),
            json!({"retention": "none"}),
            json!({"retention": null}),
            json!({"tags": {"a/b": "x"}}),
            json!({"tags": {"": "x"}}),
            json!({"tags": {"a".repeat(65): "x"}}),
            json!({"tags": {"a": ""}}),
            json!({"tags": {"a": "b".repeat(129)}}),
            json!({"tags": (0..17).map(|i| (i.to_string(), "x")).collect::<BTreeMap<_, _>>()}),
        ] {
            assert!(!valid(submission(fields)));
        }
    }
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

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FencedGrant {
    mode: FencedMode,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[!-~]{16,512}$"))]
    token: String,
    #[cfg_attr(feature = "openapi", schema(value_type = i32, minimum = 1))]
    product_fence: PositiveInt,
    #[cfg_attr(feature = "openapi", schema(value_type = i32, minimum = 1))]
    grant_generation: PositiveInt,
    /// Lowercase SHA-256 of the gateway-catalog-v1 projection. Required for per-user
    /// registrations, omitted for static gateways.
    #[serde(default, deserialize_with = "catalog_digest")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, pattern = "^[a-f0-9]{64}$")
    )]
    catalog_digest: Option<String>,
}

fn catalog_digest<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let digest = String::deserialize(d)?;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(D::Error::custom("invalid catalog digest"));
    }
    Ok(Some(digest))
}

impl FencedGrant {
    #[must_use]
    pub fn catalog_digest(&self) -> Option<&str> {
        self.catalog_digest.as_deref()
    }

    #[must_use]
    pub fn token(&self) -> &str {
        &self.token
    }

    #[must_use]
    pub fn product_fence(&self) -> u64 {
        self.product_fence.get()
    }

    #[must_use]
    pub fn grant_generation(&self) -> u64 {
        self.grant_generation.get()
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GatewayGrantVersion {
    pub attempt_id: uuid::Uuid,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub router_fence: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub product_fence: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub grant_generation: i32,
}

fn gateway_counter<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i32, D::Error> {
    i32::try_from(PositiveInt::deserialize(deserializer)?.get()).map_err(D::Error::custom)
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RotateGatewayGrant {
    pub expected: GatewayGrantVersion,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub product_fence: i32,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[!-~]{16,512}$"))]
    pub token: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowGatewayGrantVersion {
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub registration: i64,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub product_fence: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub grant_generation: i32,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RotateWorkflowGatewayGrant {
    pub expected: WorkflowGatewayGrantVersion,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub product_fence: i32,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[!-~]{16,512}$"))]
    pub token: String,
}

impl RotateWorkflowGatewayGrant {
    pub fn validate(&self) -> Result<(), InvalidField> {
        if self.expected.registration < 1
            || self.expected.product_fence < 1
            || self.expected.grant_generation < 1
        {
            return Err(InvalidField("gatewayGrant"));
        }
        validate_rotation(self.product_fence, &self.token)
    }
}

impl RotateGatewayGrant {
    pub fn validate(&self) -> Result<(), InvalidField> {
        if self.expected.router_fence < 1
            || self.expected.product_fence < 1
            || self.expected.grant_generation < 1
        {
            return Err(InvalidField("gatewayGrant"));
        }
        validate_rotation(self.product_fence, &self.token)
    }
}

fn validate_rotation(product_fence: i32, token: &str) -> Result<(), InvalidField> {
    if product_fence < 1
        || !(16..=512).contains(&token.len())
        || !token.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(InvalidField("gatewayGrant"));
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct GatewayGrantAuthority {
    pub run_id: uuid::Uuid,
    pub attempt_id: uuid::Uuid,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub router_fence: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub product_fence: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub grant_generation: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<uuid::Uuid>,
}

impl GatewayGrantAuthority {
    #[must_use]
    pub fn version(&self) -> GatewayGrantVersion {
        GatewayGrantVersion {
            attempt_id: self.attempt_id,
            router_fence: self.router_fence,
            product_fence: self.product_fence,
            grant_generation: self.grant_generation,
        }
    }
}

#[cfg(test)]
mod gateway_wire_tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn workflow_grant_rotation_requires_a_registration_and_no_attempt() {
        let mut request = json!({"expected":{"registration":1,"productFence":2,"grantGeneration":3},
            "productFence":2,"token":"0123456789abcdef"});
        let rotation =
            |value: &Value| serde_json::from_value::<RotateWorkflowGatewayGrant>(value.clone());
        assert!(rotation(&request).unwrap().validate().is_ok());
        for field in ["registration", "productFence", "grantGeneration"] {
            let mut invalid = request.clone();
            invalid["expected"][field] = json!(0);
            assert!(!rotation(&invalid).is_ok_and(|v| v.validate().is_ok()));
        }
        request["expected"]["attemptId"] = json!(uuid::Uuid::now_v7());
        assert!(rotation(&request).is_err());
    }

    #[test]
    fn fenced_grants_and_rotation_require_authority() {
        let run = uuid::Uuid::new_v4();
        let attempt = uuid::Uuid::new_v4();
        let expected =
            json!({"attemptId":attempt,"routerFence":1,"productFence":2,"grantGeneration":3});
        let rotation: RotateGatewayGrant = serde_json::from_value(json!({
            "expected":expected,"productFence":4,"token":"0123456789abcdef",
        }))
        .unwrap();
        assert!(rotation.validate().is_ok());
        let authority = GatewayGrantAuthority {
            run_id: run,
            attempt_id: rotation.expected.attempt_id,
            router_fence: rotation.expected.router_fence,
            product_fence: rotation.expected.product_fence,
            grant_generation: rotation.expected.grant_generation,
            workflow_id: None,
        };
        assert_eq!(
            serde_json::to_value(authority).unwrap(),
            json!({
                "runId":run,"attemptId":attempt,"routerFence":1,"productFence":2,"grantGeneration":3,
            })
        );
        assert!(
            serde_json::from_value::<RotateGatewayGrant>(json!({
                "expected": {
                    "attemptId":attempt,"routerFence":1,"productFence":2,
                    "grantGeneration":3,"workflowId":run,
                },
                "productFence":4,"token":"0123456789abcdef",
            }))
            .is_err()
        );
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
enum FencedMode {
    FencedV1,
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

    pub fn digest(
        &self,
        profile: &ProfileId,
        revision: i32,
    ) -> Result<[u8; 32], serde_json::Error> {
        let mut object = Map::from_iter([
            ("profileId".into(), serde_json::to_value(profile)?),
            ("profileRevision".into(), Value::from(revision)),
            (
                "toolGateway".into(),
                match self.tool_gateway.as_ref().map(|grant| &grant.mode) {
                    None => Value::Bool(false),
                    Some(FencedMode::FencedV1) => Value::String("fenced-v1".into()),
                },
            ),
        ]);
        if let Some(digest) = self
            .tool_gateway
            .as_ref()
            .and_then(|g| g.catalog_digest.as_ref())
        {
            object.insert("catalogDigest".into(), Value::String(digest.clone()));
        }
        if let Some(required) = self.require_gateway_tools {
            object.insert("requireGatewayTools".into(), Value::Bool(required));
        }
        // Preserve limit-aware-v1 receipts for submissions without an instruction override.
        object.insert("instructions".into(), Value::Null);
        object.insert("input".into(), serde_json::to_value(&self.input)?);
        for (key, value) in [
            (
                "resourceLimits",
                serde_json::to_value(self.resource_limits)?,
            ),
            ("context", serde_json::to_value(&self.context)?),
            (
                "experimentVariantId",
                serde_json::to_value(&self.experiment_variant_id)?,
            ),
            ("feature", serde_json::to_value(&self.feature)?),
            ("tags", serde_json::to_value(&self.tags)?),
            ("tools", serde_json::to_value(&self.tools)?),
        ] {
            if !value.is_null() {
                object.insert(key.into(), value);
            }
        }
        if let Some(schema) = &self.output_schema {
            object.insert("outputSchema".into(), Value::Object(schema.clone()));
        }
        if let Some(weight) = self.weight {
            object.insert("weight".into(), Value::from(weight.get()));
        }
        if let Some(limits) = self.limits {
            object.insert("limits".into(), serde_json::to_value(limits)?);
        }
        if let Some(servers) = &self.mcp_servers {
            let servers = servers
                .iter()
                .map(McpServerSelection::digest_value)
                .collect::<Result<Vec<_>, _>>()?;
            object.insert("mcpServers".into(), Value::Array(servers));
        }
        if let Some(skills) = &self.skills {
            let mut skills = skills.clone();
            skills.sort_unstable();
            object.insert("skills".into(), serde_json::to_value(skills)?);
        }
        hash_object(&object)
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

fn hash_object(value: &Map<String, Value>) -> Result<[u8; 32], serde_json::Error> {
    let mut serialized = String::new();
    write_object(&mut serialized, value)?;
    Ok(Sha256::digest(serialized.as_bytes()).into())
}

fn object_index(key: &str) -> Option<u32> {
    if key.len() > 1 && key.starts_with('0') || !key.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    key.parse::<u32>().ok().filter(|i| *i < u32::MAX)
}

fn write_object(out: &mut String, object: &Map<String, Value>) -> Result<(), serde_json::Error> {
    let mut entries: Vec<_> = object.iter().collect();
    // JSON.stringify enumerates array indices first, then keys sorted by UTF-16.
    entries.sort_unstable_by(|(a, _), (b, _)| match (object_index(a), object_index(b)) {
        (Some(a), Some(b)) => a.cmp(&b),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => a.encode_utf16().cmp(b.encode_utf16()),
    });
    out.push('{');
    for (i, (key, value)) in entries.into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&serde_json::to_string(key)?);
        out.push(':');
        write_value(out, value)?;
    }
    out.push('}');
    Ok(())
}

pub(super) fn write_value(out: &mut String, value: &Value) -> Result<(), serde_json::Error> {
    match value {
        Value::Object(object) => write_object(out, object)?,
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_value(out, item)?;
            }
            out.push(']');
        }
        Value::Number(n) => {
            if let Some(n) = n.as_f64() {
                out.push_str(ryu_js::Buffer::new().format(n));
            }
        }
        _ => out.push_str(&serde_json::to_string(value)?),
    }
    Ok(())
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ReconcileSubmissionRequest {
    pub digest: SubmissionDigest,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SubmissionDigest {
    pub version: DigestVersion,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-f0-9]{64}$"))]
    pub value: String,
}

impl SubmissionDigest {
    pub fn bytes(&self) -> Result<[u8; 32], InvalidField> {
        let mut decoded = [0; 32];
        let invalid = InvalidField("digest.value");
        if !self
            .value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || self.value.len() != 64
        {
            return Err(invalid);
        }
        for (byte, pair) in decoded
            .iter_mut()
            .zip(self.value.as_bytes().as_chunks::<2>().0)
        {
            let text = str::from_utf8(pair).map_err(|_| InvalidField("digest.value"))?;
            *byte = u8::from_str_radix(text, 16).map_err(|_| InvalidField("digest.value"))?;
        }
        Ok(decoded)
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum DigestVersion {
    LimitAwareV1,
}

impl DigestVersion {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LimitAwareV1 => "limit-aware-v1",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submission_digest_vectors() -> Result<(), Box<dyn std::error::Error>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Vector {
            request: SubmitRunRequest,
            profile_id: ProfileId,
            profile_revision: i32,
            value: String,
        }
        let vectors: Vec<Vector> =
            serde_json::from_str(include_str!("../../tests/fixtures/submission-digest.json"))?;
        assert!(!vectors.is_empty());
        for mut vector in vectors {
            vector.request.validate()?;
            let actual = vector
                .request
                .digest(&vector.profile_id, vector.profile_revision)?;
            assert_eq!(
                actual,
                SubmissionDigest {
                    version: DigestVersion::LimitAwareV1,
                    value: vector.value
                }
                .bytes()?
            );
        }
        Ok(())
    }

    #[test]
    fn mcp_servers_require_nonempty_unique_selections_without_a_fixed_cap() {
        for (count, duplicate, valid) in [(0, false, false), (2, true, false), (65, false, true)] {
            let servers: Vec<_> = (1..=count).map(|n| serde_json::json!({
                "serverId": uuid::Uuid::from_u128(if duplicate { 1 } else { n }),
                "authMode": "caller_bearer", "bearer": {"token": "caller-bearer"}, "tools": {"mode": "all"}
            })).collect();
            let mut request: SubmitRunRequest = serde_json::from_value(serde_json::json!({
                "input": {"kind":"text","text":"hello"}, "mcpServers": servers
            }))
            .unwrap();
            assert_eq!(request.validate().is_ok(), valid, "{count}");
        }
    }

    #[test]
    fn mcp_server_digests_are_stable_and_leave_out_the_bearer()
    -> Result<(), Box<dyn std::error::Error>> {
        let request = |first: &str, second: &str| {
            serde_json::from_value::<SubmitRunRequest>(serde_json::json!({
                "input": {"kind": "text", "text": "hello"},
                "mcpServers": [
                    {"serverId": "01a2b3c4-0000-7000-8000-000000000001", "authMode": "caller_bearer",
                     "bearer": {"token": first, "expiresAt": "2026-12-09T00:00:00Z"},
                     "tools": {"mode": "allowlist", "tools": ["search", "fetch"]}},
                    {"serverId": "01a2b3c4-0000-7000-8000-000000000002", "authMode": "caller_bearer",
                     "bearer": {"token": second}, "tools": {"mode": "all"}}
                ]
            }))
        };
        let digest = |value: &str| {
            SubmissionDigest {
                version: DigestVersion::LimitAwareV1,
                value: value.into(),
            }
            .bytes()
        };
        let profile = ProfileId("sample".into());
        let mut original = request("first-bearer", "second-bearer")?;
        original.validate()?;
        let digests = original.digest(&profile, 1)?;
        assert_eq!(
            digests,
            digest("9560e8fa1d1ffde163745b966078851a358bad3f8d70d4a118b908611292ec81")?
        );
        let rotated = request("rotated", "rotated")?.digest(&profile, 1)?;
        assert_eq!(rotated, digests);
        Ok(())
    }

    #[test]
    fn mcp_connection_digests_are_stable() -> Result<(), Box<dyn std::error::Error>> {
        let mut request: SubmitRunRequest = serde_json::from_value(serde_json::json!({
            "input": {"kind": "text", "text": "hello"},
            "mcpServers": [
                {"serverId": "01a2b3c4-0000-7000-8000-000000000001", "authMode": "oauth_connection",
                 "connectionId": "01a2b3c4-0000-7000-8000-0000000000c1", "tools": {"mode": "all"}},
                {"serverId": "01a2b3c4-0000-7000-8000-000000000002", "authMode": "caller_bearer",
                 "bearer": {"token": "bearer"}, "tools": {"mode": "all"}}
            ]
        }))?;
        request.validate()?;
        let digests = request.digest(&ProfileId("sample".into()), 1)?;
        assert_eq!(
            digests,
            SubmissionDigest {
                version: DigestVersion::LimitAwareV1,
                value: "377772b954b882f600bece32cc2a1f384f12b153f740cf513b8704f90d32271c".into(),
            }
            .bytes()?
        );
        Ok(())
    }

    #[test]
    fn mcp_attachment_digests_are_stable() -> Result<(), Box<dyn std::error::Error>> {
        let mut request: SubmitRunRequest = serde_json::from_value(serde_json::json!({
            "input": {"kind": "text", "text": "hello"},
            "mcpServers": [{"serverId": "01a2b3c4-0000-7000-8000-000000000001",
                "authMode": "caller_bearer", "bearer": {"token": "bearer"}, "tools": {"mode": "all"},
                "resources": [{"uri": "docs://guide"}],
                "prompt": {"name": "triage", "arguments": {"issue": "#42"}}}]
        }))?;
        request.validate()?;
        let digests = request.digest(&ProfileId("sample".into()), 1)?;
        assert_eq!(
            digests,
            SubmissionDigest {
                version: DigestVersion::LimitAwareV1,
                value: "acb642d7e484549833bfe524e8392b045465fe3488e71ec7339d6a45cb3c43ae".into(),
            }
            .bytes()?
        );
        Ok(())
    }

    #[test]
    fn an_mcp_selection_carries_exactly_the_credential_its_mode_names() {
        let bearer = serde_json::json!({"token": "bearer"});
        let connection = "01a2b3c4-0000-7000-8000-0000000000c1";
        for (mode, bearer, connection, valid) in [
            ("caller_bearer", Some(&bearer), None, true),
            ("caller_bearer", None, Some(connection), false),
            ("caller_bearer", Some(&bearer), Some(connection), false),
            ("oauth_connection", None, Some(connection), true),
            ("oauth_connection", Some(&bearer), None, false),
            ("oauth_connection", Some(&bearer), Some(connection), false),
            ("oauth_connection", None, None, false),
        ] {
            let mut selection = serde_json::json!({"serverId": "01a2b3c4-0000-7000-8000-000000000001",
                "authMode": mode, "tools": {"mode": "all"}});
            if let Some(bearer) = bearer {
                selection["bearer"] = bearer.clone();
            }
            if let Some(connection) = connection {
                selection["connectionId"] = connection.into();
            }
            let request = serde_json::from_value::<SubmitRunRequest>(serde_json::json!({
                "input": {"kind": "text", "text": "hello"}, "mcpServers": [selection]}));
            let accepted = request.is_ok_and(|mut request| request.validate().is_ok());
            assert_eq!(accepted, valid, "{mode} {bearer:?} {connection:?}");
        }
    }

    #[test]
    fn mcp_attachments_are_bounded_and_bound_to_the_digest()
    -> Result<(), Box<dyn std::error::Error>> {
        let submit = |extra: serde_json::Value| -> Result<SubmitRunRequest, serde_json::Error> {
            let mut selection = serde_json::json!({"serverId": "01a2b3c4-0000-7000-8000-000000000001",
                "authMode": "caller_bearer", "bearer": {"token": "bearer"}, "tools": {"mode": "all"}});
            if let (Some(selection), Some(extra)) = (selection.as_object_mut(), extra.as_object()) {
                selection.extend(extra.clone());
            }
            serde_json::from_value(serde_json::json!({
                "input": {"kind": "text", "text": "hello"}, "mcpServers": [selection]}))
        };
        let profile = ProfileId("sample".into());
        let plain = submit(serde_json::json!({}))?.digest(&profile, 1)?;
        let attached = serde_json::json!({"resources": [{"uri": "docs://guide"}],
            "prompt": {"name": "triage", "arguments": {"issue": "#42"}}});
        let mut request = submit(attached.clone())?;
        request.validate()?;
        let with = request.digest(&profile, 1)?;
        assert_ne!(with, plain);
        let other = serde_json::json!({"resources": [{"uri": "docs://guide"}],
            "prompt": {"name": "triage", "arguments": {"issue": "#43"}}});
        assert_ne!(submit(other)?.digest(&profile, 1)?, with);
        let nine: Vec<_> = (0..9)
            .map(|i| serde_json::json!({"uri": format!("docs://{i}")}))
            .collect();
        for invalid in [
            serde_json::json!({"resources": nine}),
            serde_json::json!({"resources": [{"uri": ""}]}),
            serde_json::json!({"resources": [{"uri": "docs://\n"}]}),
            serde_json::json!({"prompt": {"name": ""}}),
            serde_json::json!({"prompt": {"name": "p", "arguments": {"a": "x".repeat(17 * 1024)}}}),
        ] {
            assert!(submit(invalid.clone())?.validate().is_err(), "{invalid}");
        }
        assert!(
            submit(serde_json::json!({"prompt": {"name": "p", "arguments": {"a": 1}}})).is_err()
        );
        Ok(())
    }

    #[test]
    fn mcp_tool_names_refuse_nul_and_duplicates() -> Result<(), Box<dyn std::error::Error>> {
        for tools in [
            serde_json::json!(["\0"]),
            serde_json::json!(["search", "search"]),
            serde_json::json!([""]),
        ] {
            let mut request: SubmitRunRequest = serde_json::from_value(serde_json::json!({
                "input": {"kind": "text", "text": "hello"},
                "mcpServers": [{"serverId": "01a2b3c4-0000-7000-8000-000000000001",
                    "authMode": "caller_bearer", "bearer": {"token": "bearer"},
                    "tools": {"mode": "allowlist", "tools": tools}}]
            }))?;
            assert!(request.validate().is_err(), "{tools}");
        }
        Ok(())
    }

    #[test]
    fn strict_gateway_tools_require_a_catalog_digest() -> Result<(), Box<dyn std::error::Error>> {
        let mut body = serde_json::json!({"input":{"kind":"text","text":"read"}});
        for grant in [
            None,
            Some(serde_json::json!({
                "mode":"fenced-v1","token":"0123456789abcdef","productFence":1,"grantGeneration":1
            })),
        ] {
            if let Some(grant) = grant {
                body["toolGateway"] = grant;
            }
            let mut request: SubmitRunRequest = serde_json::from_value(body.clone())?;
            request.validate()?;
            request.require_gateway_tools = Some(false);
            request.validate()?;
            request.require_gateway_tools = Some(true);
            assert_eq!(request.validate().unwrap_err().0, "requireGatewayTools");
        }
        Ok(())
    }

    #[test]
    fn run_requests_enforce_strict_fields_and_types() -> Result<(), Box<dyn std::error::Error>> {
        for invalid in [
            r#"{"input":{"kind":"text","text":"hello"},"requireGatewayTools":null}"#,
            r#"{"input":{"kind":"text","text":"hello"},"requireGatewayTools":"true"}"#,
            r#"{"input":{"kind":"text","text":"hello"},"limits":null}"#,
            r#"{"input":{"kind":"text","text":"hello"},"limits":{"deadlineMs":0}}"#,
            r#"{"input":{"kind":"text","text":"hello"},"limits":{"deadlineMs":9007199254740992}}"#,
            r#"{"input":{"kind":"text","text":"hello"},"limits":{"deadlineMs":1.5}}"#,
            r#"{"input":{"kind":"text","text":"hello"},"limits":{"extra":1}}"#,
            r#"{"input":{"kind":"text","text":"hello"},"instructions":{"system":null}}"#,
        ] {
            assert!(serde_json::from_str::<SubmitRunRequest>(invalid).is_err());
        }
        for invalid in [
            r#"{"input":{"kind":"text","text":"hello"},"outputSchema":{"text":"\u0000"}}"#,
            r#"{"input":{"kind":"text","text":"hello"},"weight":5}"#,
            r#"{"input":{"kind":"text","text":"hello","images":[]}}"#,
            r#"{"input":{"kind":"text","text":"hello","images":[{"mediaType":"image/gif","data":"iVBORw0KGgo="}]}}"#,
        ] {
            assert!(
                serde_json::from_str::<SubmitRunRequest>(invalid)?
                    .validate()
                    .is_err()
            );
        }
        let mut valid: SubmitRunRequest = serde_json::from_str(
            r#"{
          "input":{"kind":"text","text":"hello","images":[{"mediaType":"image/png","data":"iVBORw0KGgo="}]},
          "limits":{"deadlineMs":1e3},"weight":4
        }"#,
        )?;
        valid.validate()?;
        Ok(())
    }

    #[test]
    fn web_search_off_is_valid_without_domains_only() {
        let policy = |web_search: serde_json::Value| {
            serde_json::from_value::<ExecutionPolicy>(serde_json::json!({
                "version": 1,
                "tools": {
                    "native": "none",
                    "gateway": {"mode": "all"},
                    "webSearch": web_search,
                },
            }))
            .unwrap()
        };

        let off = policy(serde_json::json!({"mode": "off"}));
        assert!(off.validate().is_ok());
        assert_eq!(
            serde_json::to_value(&off).unwrap()["tools"]["webSearch"],
            serde_json::json!({"mode": "off"})
        );

        for invalid in [
            serde_json::json!({"mode": "off", "domains": ["example.com"]}),
            serde_json::json!({"mode": "off", "domains": []}),
        ] {
            let err = policy(invalid).validate().unwrap_err();
            assert_eq!(err.0, "policy.tools.webSearch.domains");
        }

        for valid in [
            serde_json::json!({"mode": "cached"}),
            serde_json::json!({"mode": "cached", "domains": ["example.com"]}),
            serde_json::json!({"mode": "live"}),
            serde_json::json!({"mode": "live", "domains": ["docs.example.com"]}),
        ] {
            assert!(policy(valid).validate().is_ok());
        }
    }

    #[test]
    fn mcp_auth_mode_validation_matches_credential_shape() {
        let server_id = uuid::Uuid::now_v7();
        let connection_id = uuid::Uuid::now_v7();
        let selection = |value: serde_json::Value| -> Result<(), InvalidField> {
            let mut request: SubmitRunRequest = serde_json::from_value(serde_json::json!({
                "input": {"kind": "text", "text": "hello"},
                "mcpServers": [value],
            }))
            .unwrap();
            request.validate()
        };

        for mode in ["none", "application_secret"] {
            assert!(
                selection(serde_json::json!({
                    "serverId": server_id,
                    "authMode": mode,
                    "tools": {"mode": "all"},
                }))
                .is_ok()
            );
            assert_eq!(
                selection(serde_json::json!({
                    "serverId": server_id,
                    "authMode": mode,
                    "bearer": {"token": "secret"},
                    "tools": {"mode": "all"},
                }))
                .unwrap_err()
                .0,
                "mcpServers"
            );
            assert_eq!(
                selection(serde_json::json!({
                    "serverId": server_id,
                    "authMode": mode,
                    "connectionId": connection_id,
                    "tools": {"mode": "all"},
                }))
                .unwrap_err()
                .0,
                "mcpServers"
            );
        }
        assert!(
            selection(serde_json::json!({
                "serverId": server_id,
                "authMode": "caller_bearer",
                "bearer": {"token": "tok"},
                "tools": {"mode": "all"},
            }))
            .is_ok()
        );
        assert!(
            selection(serde_json::json!({
                "serverId": server_id,
                "authMode": "oauth_connection",
                "connectionId": connection_id,
                "tools": {"mode": "all"},
            }))
            .is_ok()
        );
    }
}
