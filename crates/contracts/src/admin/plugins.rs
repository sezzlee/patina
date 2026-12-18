use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PluginSourceKind {
    Marketplace,
    Github,
    Unsupported,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PluginCompatibility {
    Full,
    Partial,
    None,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PluginAuth {
    None,
    Oauth,
    HeadersRequired,
    Unknown,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PluginSetup {
    Enabled,
    Disabled,
    NeedsOauthClient,
    NeedsSecretHeaders,
    Unreachable,
    UrlChanged,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PluginReason {
    Commands,
    Agents,
    Hooks,
    Lsp,
    Bin,
    Stdio,
    Template,
    InvalidUrl,
    Transport,
    InvalidConfig,
    ServerLimit,
    InvalidServerKey,
    InvalidHeaders,
    InvalidPath,
    RejectedSkill,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginSource {
    pub kind: PluginSourceKind,
    pub repository: Option<String>,
    pub path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginCatalogEntry {
    pub name: String,
    pub display_name: Option<String>,
    pub description: Option<String>,
    pub category: Option<String>,
    pub author: Option<String>,
    pub homepage: Option<String>,
    pub version: Option<String>,
    pub source: PluginSource,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginCatalog {
    pub marketplace: String,
    pub commit: String,
    pub fetched_at: String,
    pub skipped_entries: usize,
    pub plugins: Vec<PluginCatalogEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PreviewPluginRequest {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InstallPluginRequest {
    pub name: String,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[0-9a-f]{40}$"))]
    pub commit: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdatePluginRequest {
    #[cfg_attr(feature = "openapi", schema(pattern = "^[0-9a-f]{40}$"))]
    pub commit: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginIssue {
    pub name: String,
    pub reason: PluginReason,
    pub count: usize,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginPreviewSkill {
    pub name: String,
    pub path: String,
    pub rejection: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginProbe {
    pub reachable: bool,
    pub http_status: Option<u16>,
    pub protocol_version: Option<String>,
    pub auth: PluginAuth,
    pub tool_count: usize,
    pub issuer: Option<String>,
    pub cimd: bool,
    pub dcr: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginPreviewServer {
    pub key: String,
    pub name: String,
    pub url: String,
    pub header_names: Vec<String>,
    pub probe: PluginProbe,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginPreview {
    pub name: String,
    pub repository: String,
    pub path: String,
    pub commit: String,
    pub version: Option<String>,
    pub description: Option<String>,
    pub compatibility: PluginCompatibility,
    pub skills: Vec<PluginPreviewSkill>,
    pub servers: Vec<PluginPreviewServer>,
    pub unsupported: Vec<PluginIssue>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginSkill {
    pub id: Uuid,
    pub name: String,
    pub sha256: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginServer {
    pub id: Uuid,
    pub key: String,
    pub name: String,
    pub url: String,
    pub status: PluginSetup,
    pub header_names: Vec<String>,
    pub redirect_uri: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct InstalledPlugin {
    pub id: Uuid,
    pub name: String,
    pub marketplace: String,
    pub repository: String,
    pub path: String,
    pub commit: String,
    pub version: Option<String>,
    pub description: Option<String>,
    pub compatibility: PluginCompatibility,
    pub installed_at: String,
    pub updated_at: String,
    pub skills: Vec<PluginSkill>,
    pub servers: Vec<PluginServer>,
    pub unsupported: Vec<PluginIssue>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginList {
    pub plugins: Vec<InstalledPlugin>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginUrlChange {
    pub name: String,
    pub old_url: String,
    pub new_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PluginUpdate {
    pub up_to_date: bool,
    pub commit: String,
    pub version: Option<String>,
    pub skills_added: Vec<String>,
    pub skills_removed: Vec<String>,
    pub skills_changed: Vec<String>,
    pub skills_unchanged: Vec<String>,
    pub servers_added: Vec<String>,
    pub servers_removed: Vec<String>,
    pub urls_changed: Vec<PluginUrlChange>,
    pub unsupported_added: Vec<PluginIssue>,
    pub unsupported_removed: Vec<PluginIssue>,
}

impl PluginCompatibility {
    #[must_use]
    pub fn for_components(installable: usize, unsupported: usize) -> Self {
        match (installable, unsupported) {
            (0, _) => Self::None,
            (_, 0) => Self::Full,
            _ => Self::Partial,
        }
    }
}
