use serde::{Deserialize, Serialize};

use super::{InvalidField, present, visible_ascii};

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConnectMcpServerRequest {
    /// An address registered for the application. The end user's browser returns here
    /// when consent ends, with `connection`, `status` and the `state` it was given. On
    /// `status=authorized` it also carries `confirmation`: confirm it from the application's
    /// own session for the same end user, or the connection never activates.
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 2048))]
    pub return_uri: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 512))]
    pub client_state: Option<String>,
}

impl ConnectMcpServerRequest {
    /// # Errors
    /// Returns the first field that is out of range.
    pub fn validate(&self) -> Result<(), InvalidField> {
        if !visible_ascii(&self.return_uri, 1, 2048) {
            return Err(InvalidField("returnUri"));
        }
        if self
            .client_state
            .as_deref()
            .is_some_and(|state| !visible_ascii(state, 1, 512))
        {
            return Err(InvalidField("clientState"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConfirmMcpConnectionRequest {
    /// The `confirmation` the end user's browser brought back to the return address.
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 128))]
    pub confirmation: String,
}

impl ConfirmMcpConnectionRequest {
    /// # Errors
    /// Returns the field when it is out of range.
    pub fn validate(&self) -> Result<(), InvalidField> {
        if visible_ascii(&self.confirmation, 1, 128) {
            Ok(())
        } else {
            Err(InvalidField("confirmation"))
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct McpConnectionStarted {
    pub connection_id: uuid::Uuid,
    /// Single-use and secret: open it once in the end user's browser, never log it.
    pub authorize_url: String,
    #[serde(deserialize_with = "super::timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub expires_at: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpConnectionStatus {
    Pending,
    Active,
    ReauthorizationRequired,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct McpConnection {
    pub id: uuid::Uuid,
    pub server_id: uuid::Uuid,
    pub status: McpConnectionStatus,
    pub granted_scopes: Vec<String>,
    #[serde(deserialize_with = "super::timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
    #[serde(deserialize_with = "super::timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub updated_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpConnectionList {
    #[cfg_attr(feature = "openapi", schema(max_items = 100))]
    pub connections: Vec<McpConnection>,
}

/// A prompt an external MCP server offers, for an application to show its end user.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct McpPrompt {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub arguments: Vec<McpPromptArgument>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct McpPromptArgument {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub required: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct McpPromptList {
    pub prompts: Vec<McpPrompt>,
}

/// An end user's standing choice for one tool of an external MCP server.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum McpToolPermission {
    /// Runs without asking. For a tool that is not read-only it holds only for the tool's
    /// current definition.
    AlwaysAllow,
    /// Asks the end user before each call. Not available for read-only tools.
    Ask,
    /// Never offered to the model.
    Never,
}

/// A tool the end user's connection can reach and their standing choice for it.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct McpConnectionTool {
    pub name: String,
    pub description: String,
    pub read_only: bool,
    pub permission: McpToolPermission,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct McpConnectionToolList {
    pub tools: Vec<McpConnectionTool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SetMcpToolPermissionRequest {
    pub permission: McpToolPermission,
}
