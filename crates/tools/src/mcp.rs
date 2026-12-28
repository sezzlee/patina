mod content;
pub mod discovery;
mod elicitation;
mod headers;
mod http;
pub mod oauth;
pub mod probe;
mod signing;
mod tasks;
pub mod user_catalog;
pub use signing::CallSigner;

use std::collections::{HashMap, HashSet};

use rmcp::model::{CallToolResult, InitializeResult, ListToolsResult, ProtocolVersion, Tool};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::{CatalogError, Definition, ResultBudget};

pub use content::{PromptArgument, PromptEntry, ResourceCatalog, ResourceEntry, ResourceTemplate};
pub use elicitation::{
    CallRound, Continuation, Elicitation, ElicitationAnswer, InputRequired, MAX_CONTENT_BYTES,
    safe_url, valid_form_content,
};
pub use headers::{
    HeaderValidationError, MAX_SECRET_HEADER_NAME_BYTES, MAX_SECRET_HEADER_VALUE_BYTES,
    MAX_SECRET_HEADERS, SecretHeader, is_refused_header_name, validate_secret_header_names,
    validate_secret_headers,
};
pub use http::{Endpoint, Progress, Session, SessionAuth, http_domain_host, parse_platform_url};
pub use probe::{
    PROBE_TIMEOUT, ProbeAuth, ProbeError, ProbeOAuth, ProbeReport, ProbeTool, probe_server,
};
pub use tasks::{Task, TaskSnapshot, TaskState, TaskStatus};

pub const DISCOVERY_BYTES: usize = 512 * 1024;
pub const RESULT_BYTES: usize = 256 * 1024;
pub const MODEL_BYTES: usize = 16 * 1024;
/// One external tool's definition as the model sees it, and all of one server's together.
const EXTERNAL_TOOL_BYTES: usize = 16 * 1024;
const EXTERNAL_CATALOG_BYTES: usize = 128 * 1024;

#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("The gateway catalog changed.")]
    CatalogChanged,
    #[error("The gateway address is not allowed.")]
    Address,
    #[error("The gateway transport failed.")]
    Transport,
    #[error("The gateway rejected its credentials.")]
    Identity,
    #[error("The gateway withheld an unsafe response.")]
    ResponseWithheld,
    #[error("The gateway returned a JSON-RPC error.")]
    Rpc,
    #[error("The gateway returned a task JSON-RPC error ({0}).")]
    TaskRpc(i32),
    #[error("The gateway task is unknown or expired.")]
    TaskNotFound,
    #[error("The gateway tool reported an error.")]
    Tool,
    #[error("The gateway returned an invalid MCP response.")]
    Protocol,
    #[error("The gateway response exceeded its size budget.")]
    Limit,
    #[error("The gateway result does not match its output schema.")]
    Schema,
    #[error("The gateway rate limit was reached.")]
    RateLimited(Option<std::time::Duration>),
    #[error("The gateway write signing configuration is unavailable.")]
    Signing,
    #[error("The gateway tool is disabled or prohibited by policy.")]
    Policy,
}

/// The MCP features a server advertised when the session was agreed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag mirrors one independent capability the server advertised"
)]
pub struct Features {
    pub tools: bool,
    pub resources: bool,
    pub prompts: bool,
    pub tasks: bool,
}

impl Features {
    fn advertised(capabilities: &Value) -> Self {
        Self {
            tools: capabilities["tools"].is_object(),
            resources: capabilities["resources"].is_object(),
            prompts: capabilities["prompts"].is_object(),
            tasks: capabilities["extensions"][tasks::EXTENSION].is_object(),
        }
    }

    fn any(self) -> bool {
        self.tools || self.resources || self.prompts
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredTool {
    pub description: String,
    pub input_schema: serde_json::Map<String, Value>,
    pub output_schema: Option<Value>,
    pub read_only: bool,
}

impl DiscoveredTool {
    /// Identifies this definition, so a choice made for it lapses when the server changes it.
    #[must_use]
    pub fn sha256(&self) -> [u8; 32] {
        serde_json::to_vec(self).map_or([0; 32], |bytes| Sha256::digest(bytes).into())
    }

    fn from_mcp(tool: Tool) -> Self {
        Self {
            description: tool
                .description
                .as_deref()
                .filter(|text| !text.trim().is_empty())
                .unwrap_or("Application gateway tool")
                .to_owned(),
            input_schema: (*tool.input_schema).clone(),
            output_schema: tool
                .output_schema
                .as_deref()
                .map(|schema| Value::Object(schema.clone())),
            read_only: tool
                .annotations
                .and_then(|value| value.read_only_hint)
                .unwrap_or(false),
        }
    }

    /// # Errors
    /// Returns an error for an invalid model name or input schema.
    pub fn definition(&self, name: String) -> Result<Definition, CatalogError> {
        self.definition_with_effect(name, !self.read_only)
    }

    pub fn definition_with_effect(
        &self,
        name: String,
        mutates: bool,
    ) -> Result<Definition, CatalogError> {
        Definition::new(
            name,
            self.description.clone(),
            self.input_schema.clone(),
            mutates,
            ResultBudget::new(MODEL_BYTES, 128)?,
        )
    }
}

#[derive(Deserialize)]
struct ToolPage {
    #[serde(flatten)]
    page: ListToolsResult,
    #[serde(rename = "ttlMs")]
    ttl_ms: Option<u64>,
}

#[derive(Default)]
pub struct ToolList {
    pub tools: Vec<(String, Value)>,
    pub ttl: Option<std::time::Duration>,
}

impl Session {
    pub async fn call_write(
        &mut self,
        name: &str,
        input: &Value,
        metadata: Value,
        signer: &CallSigner,
        claims: Value,
        response_limit: usize,
    ) -> Result<CallToolResult, GatewayError> {
        self.set_response_limit(response_limit);
        let params = self.call_params(name, input, &metadata);
        self.rpc_signed(params, signer, claims).await
    }

    /// Router metadata goes to the application's gateway only, never to a third party.
    fn call_params(&self, name: &str, input: &Value, metadata: &Value) -> Value {
        match self.endpoint() {
            Endpoint::ApplicationGateway => json!({
                "name": name,
                "arguments": input,
                "_meta": {"patina/gateway": metadata},
            }),
            Endpoint::External => json!({
                "name": name,
                "arguments": input,
                "_meta": {"progressToken": self.progress_token()},
            }),
            Endpoint::Platform => json!({
                "name": name,
                "arguments": input,
            }),
        }
    }
    /// # Errors
    /// Returns the transport or protocol error if the handshake fails.
    pub async fn initialize(&mut self) -> Result<(), GatewayError> {
        if self.endpoint() == Endpoint::External && self.agree_modern().await? {
            return Ok(());
        }
        let response: InitializeResult = self
            .rpc(
                "initialize",
                json!({
                    "protocolVersion": ProtocolVersion::V_2025_11_25,
                    "capabilities": {},
                    "clientInfo": http::client_info(),
                }),
            )
            .await?;
        let features = Features::advertised(
            &serde_json::to_value(&response.capabilities).map_err(|_| GatewayError::Protocol)?,
        );
        // Router's own application gateway only ever offers tools; a third-party server
        // may offer resources or prompts alone.
        let usable = match self.endpoint() {
            Endpoint::ApplicationGateway | Endpoint::Platform => features.tools,
            Endpoint::External => features.any(),
        };
        let accepted = match self.endpoint() {
            Endpoint::External => [
                ProtocolVersion::V_2025_11_25,
                ProtocolVersion::V_2025_06_18,
                ProtocolVersion::V_2025_03_26,
            ]
            .contains(&response.protocol_version),
            Endpoint::ApplicationGateway | Endpoint::Platform => {
                [ProtocolVersion::V_2025_11_25, ProtocolVersion::V_2025_06_18]
                    .contains(&response.protocol_version)
            }
        };
        if !accepted || !usable {
            return Err(GatewayError::Protocol);
        }
        self.set_features(features);
        self.set_protocol(&response.protocol_version)?;
        self.notify_initialized().await
    }

    pub async fn discover(
        &mut self,
        server_name: &str,
    ) -> Result<Vec<(String, Value)>, GatewayError> {
        Ok(self.tool_list(server_name).await?.tools)
    }

    pub async fn tool_list(&mut self, server_name: &str) -> Result<ToolList, GatewayError> {
        let mut list = ToolList::default();
        let tools = &mut list.tools;
        if !self.features().tools {
            return Ok(list);
        }
        let mut seen_names = HashSet::new();
        let mut seen_cursors = HashSet::new();
        let mut catalog_bytes = 0;
        let mut cursor = None;
        for _ in 0..8 {
            let params = cursor
                .as_ref()
                .map_or_else(|| json!({}), |cursor| json!({"cursor": cursor}));
            let ToolPage { page, ttl_ms } = self.rpc("tools/list", params).await?;
            if let Some(ttl) = ttl_ms {
                let ttl = std::time::Duration::from_millis(ttl);
                list.ttl = Some(list.ttl.map_or(ttl, |prior| prior.min(ttl)));
            }
            if tools.len() + page.tools.len() > 128 {
                return Err(GatewayError::Limit);
            }
            for tool in page.tools {
                let name = tool.name.to_string();
                if name.is_empty()
                    || name.len() > 512
                    || name.contains('\0')
                    || !seen_names.insert(name.clone())
                {
                    return Err(GatewayError::Protocol);
                }
                // Router does not yet mirror arguments into `Mcp-Param-*` headers, and a
                // 2026-07-28 server refuses a call to such a tool without them.
                if self.is_modern()
                    && declares_param_headers(&Value::Object((*tool.input_schema).clone()))
                {
                    continue;
                }
                let definition = DiscoveredTool::from_mcp(tool);
                definition
                    .definition("mcp_schema_check".into())
                    .map_err(|_| GatewayError::Schema)?;
                if let Some(schema) = &definition.output_schema {
                    jsonschema::validator_for(schema).map_err(|_| GatewayError::Schema)?;
                }
                let definition =
                    serde_json::to_value(definition).map_err(|_| GatewayError::Schema)?;
                if self.endpoint() == Endpoint::External {
                    let bytes = definition.to_string().len();
                    catalog_bytes += bytes;
                    if bytes > EXTERNAL_TOOL_BYTES || catalog_bytes > EXTERNAL_CATALOG_BYTES {
                        return Err(GatewayError::Limit);
                    }
                }
                tools.push((name, definition));
            }
            let Some(next) = page.next_cursor else {
                model_names(server_name, tools.iter().map(|(name, _)| name.as_str()))?;
                return Ok(list);
            };
            if !seen_cursors.insert(next.clone()) {
                return Err(GatewayError::Protocol);
            }
            cursor = Some(next);
        }
        Err(GatewayError::Limit)
    }

    /// # Errors
    /// Returns an error for a failed tool, protocol, invalid output, or oversized result.
    pub async fn call(
        &mut self,
        name: &str,
        input: &Value,
        metadata: Value,
        output_schema: Option<&Value>,
        model_limit: usize,
    ) -> Result<String, GatewayError> {
        let rendered = self
            .call_result(name, input, metadata, output_schema, RESULT_BYTES)
            .await?;
        if rendered.len() > MODEL_BYTES.min(model_limit) {
            return Err(GatewayError::Limit);
        }
        Ok(rendered)
    }

    /// Fetches and validates the complete successful result under a transport byte limit.
    ///
    /// # Errors
    /// Returns an error for a failed tool, protocol, invalid output, or oversized response.
    pub async fn call_result(
        &mut self,
        name: &str,
        input: &Value,
        metadata: Value,
        output_schema: Option<&Value>,
        response_limit: usize,
    ) -> Result<String, GatewayError> {
        let result = self
            .call_tool(name, input, metadata, response_limit)
            .await?;
        render_result(result, output_schema)
    }

    /// Calls a tool and returns its result unrendered, so a caller can tell a result the
    /// server reported as an error from one it could not read.
    ///
    /// # Errors
    /// Returns an error for a failed request or a response over `response_limit`.
    pub async fn call_tool(
        &mut self,
        name: &str,
        input: &Value,
        metadata: Value,
        response_limit: usize,
    ) -> Result<CallToolResult, GatewayError> {
        self.set_response_limit(response_limit);
        let params = self.call_params(name, input, &metadata);
        self.rpc("tools/call", params).await
    }
}

pub fn render_result(
    result: CallToolResult,
    output_schema: Option<&Value>,
) -> Result<String, GatewayError> {
    if result.is_error == Some(true) {
        return Err(GatewayError::Tool);
    }
    validate_output(&result, output_schema)?;
    if let Some(content) = result.structured_content {
        serde_json::to_string(&content)
    } else {
        serde_json::to_string(&result.content)
    }
    .map_err(|_| GatewayError::Protocol)
}

fn decode_tool_result(result: Value) -> Result<CallToolResult, GatewayError> {
    if result
        .get("resultType")
        .is_some_and(|kind| kind != "complete")
    {
        return Err(GatewayError::Protocol);
    }
    serde_json::from_value(result).map_err(|_| GatewayError::Protocol)
}

fn validate_output(
    result: &CallToolResult,
    output_schema: Option<&Value>,
) -> Result<(), GatewayError> {
    if let Some(schema) = output_schema {
        let validator = jsonschema::validator_for(schema).map_err(|_| GatewayError::Schema)?;
        if !result
            .structured_content
            .as_ref()
            .is_some_and(|content| validator.is_valid(content))
        {
            return Err(GatewayError::Schema);
        }
    }
    Ok(())
}

fn name_fragment(name: &str) -> String {
    name.to_lowercase()
        .chars()
        .map(|c| {
            if c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// # Errors
/// Returns an error if a collision remains after disambiguation.
pub fn model_names<'a>(
    server: &str,
    original_names: impl IntoIterator<Item = &'a str>,
) -> Result<HashMap<String, String>, GatewayError> {
    let server_fragment = name_fragment(server);
    let candidates: Vec<_> = original_names
        .into_iter()
        .map(|name| {
            (
                name,
                format!("mcp_{server_fragment}_{}", name_fragment(name)),
            )
        })
        .collect();
    let mut counts = HashMap::new();
    for (_, candidate) in &candidates {
        *counts.entry(candidate.as_str()).or_insert(0) += 1;
    }
    let mut reserved = HashSet::new();
    let mut names = HashMap::new();
    for (original, candidate) in &candidates {
        let name = if candidate.len() > 64 || counts[candidate.as_str()] > 1 {
            let mut hash = Sha256::new();
            for part in [server, original] {
                let length = u32::try_from(part.len()).map_err(|_| GatewayError::Limit)?;
                hash.update(length.to_be_bytes());
                hash.update(part.as_bytes());
            }
            let digest = hex::encode(&hash.finalize()[..4]);
            format!("{}_{digest}", &candidate[..candidate.len().min(55)])
        } else {
            candidate.clone()
        };
        if !reserved.insert(name.clone()) || names.insert((*original).into(), name).is_some() {
            return Err(GatewayError::Protocol);
        }
    }
    Ok(names)
}

fn declares_param_headers(schema: &Value) -> bool {
    match schema {
        Value::Object(object) => {
            object.contains_key("x-mcp-header") || object.values().any(declares_param_headers)
        }
        Value::Array(items) => items.iter().any(declares_param_headers),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tool_that_mirrors_arguments_into_headers_is_recognized_at_any_depth() {
        let nested = serde_json::json!({"type":"object","properties":{"filter":{"type":"object",
            "properties":{"region":{"type":"string","x-mcp-header":"Region"}}}}});
        assert!(declares_param_headers(&nested));
        let plain = serde_json::json!({"type":"object","properties":{"region":{"type":"string"}}});
        assert!(!declares_param_headers(&plain));
    }

    #[test]
    fn gateway_delivery_renders_the_complete_validated_result() {
        let value = serde_json::json!({"orders": ["first", "x".repeat(RESULT_BYTES), "last"]});
        let result = || CallToolResult::structured(value.clone());
        let schema = serde_json::json!({"type":"object","required":["orders"]});
        let rendered = render_result(result(), Some(&schema)).unwrap();
        assert!(rendered.len() > RESULT_BYTES);
        assert_eq!(serde_json::from_str::<Value>(&rendered).unwrap(), value);
        let invalid = serde_json::json!({"type":"object","required":["missing"]});
        assert!(matches!(
            render_result(result(), Some(&invalid)),
            Err(GatewayError::Schema)
        ));
    }
}
