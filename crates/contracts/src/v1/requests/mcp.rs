use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use super::{InvalidField, present, visible_ascii};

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
    pub(super) fn validate(&self) -> Result<(), InvalidField> {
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
}
