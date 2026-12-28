// file-length-exemption: External server registration and run selection share credential bindings and tool ceilings.
//! External MCP servers an operator registers and a run selects.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, RunId,
    v1::{
        McpAuthMode, McpPromptSelection, McpResourceAttachment, McpServerSelection,
        McpToolSelection,
    },
};
use patina_tools::mcp::{HeaderValidationError, SecretHeader, validate_secret_headers};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{AssertSqlSafe, FromRow, PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{GrantKey, catalog::Ceiling, oauth::KeyRing};
use crate::{StoreError, execution::RunFence};

const NAME_MAX: usize = 32;
const URL_MAX: usize = 2048;

#[derive(Debug, FromRow, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag represents an independent operator setting or configuration state on the admin contract"
)]
pub struct ExternalServer {
    pub plugin_id: Option<Uuid>,
    pub id: Uuid,
    pub name: String,
    pub url: String,
    pub enabled: bool,
    #[cfg_attr(feature = "utoipa", schema(value_type = Vec<McpAuthMode>, min_items = 1, max_items = 4))]
    pub auth_modes: Vec<String>,
    #[sqlx(json)]
    pub tool_ceiling: Ceiling,
    pub max_concurrent_calls: i16,
    /// Whether runs may call the server's tools that are not marked read-only, each with
    /// the end user's approval and only through their own connection.
    pub allow_writes: bool,
    pub oauth_configured: bool,
    pub secret_headers_configured: bool,
    pub secret_header_names: Vec<String>,
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub created_at: DateTime<Utc>,
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SecretHeadersStatus {
    pub configured: bool,
    pub header_names: Vec<String>,
}

#[derive(Debug)]
pub enum SecretHeadersWrite {
    Saved(SecretHeadersStatus),
    NotFound,
    NoKey,
    Invalid(HeaderValidationError),
}

#[derive(Debug, PartialEq, Eq)]
pub enum SecretHeadersRemoval {
    Removed,
    NotFound,
    OnlyMode,
}

#[derive(Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct ExternalServers {
    pub servers: Vec<ExternalServer>,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NewExternalServer {
    #[cfg_attr(feature = "utoipa", schema(pattern = "^[a-z][a-z0-9_]{0,31}$"))]
    pub name: String,
    #[cfg_attr(feature = "utoipa", schema(max_length = 2048))]
    pub url: String,
    pub enabled: Option<bool>,
    #[cfg_attr(feature = "utoipa", schema(min_items = 1, max_items = 4))]
    pub auth_modes: Option<Vec<McpAuthMode>>,
    pub tool_ceiling: Option<Ceiling>,
    #[cfg_attr(feature = "utoipa", schema(minimum = 1, maximum = 32))]
    pub max_concurrent_calls: Option<i16>,
    pub allow_writes: Option<bool>,
}

#[derive(Default, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PatchExternalServer {
    #[cfg_attr(feature = "utoipa", schema(pattern = "^[a-z][a-z0-9_]{0,31}$"))]
    pub name: Option<String>,
    #[cfg_attr(feature = "utoipa", schema(max_length = 2048))]
    pub url: Option<String>,
    pub enabled: Option<bool>,
    #[cfg_attr(feature = "utoipa", schema(min_items = 1, max_items = 4))]
    pub auth_modes: Option<Vec<McpAuthMode>>,
    pub tool_ceiling: Option<Ceiling>,
    #[cfg_attr(feature = "utoipa", schema(minimum = 1, maximum = 32))]
    pub max_concurrent_calls: Option<i16>,
    pub allow_writes: Option<bool>,
}

#[derive(Debug)]
pub enum ServerWrite {
    Saved(ExternalServer),
    OwnedByPlugin,
    NotFound,
    NameTaken,
    Invalid(&'static str),
    AuthModeRequiresOAuth,
    AuthModeRequiresSecretHeaders,
}

/// Why a run's server selection was refused at acceptance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectionRefusal {
    TooMany(i32),
    /// No server with this id is registered for this application.
    NotFound,
    /// The server is registered but disabled.
    Disabled,
    /// The server does not accept the requested authentication mode.
    AuthMode,
    /// The bearer expires before the run could start.
    Expired,
    /// No connection with this id belongs to this end user and server.
    ConnectionNotFound,
    /// The connection exists but needs the end user to authorize it again.
    ConnectionInactive,
    /// The router has no key to seal the bearer with.
    NoSealingKey,
    /// The run's sandbox may reach named hosts, which could carry the server's data out.
    BoxNetwork,
}

/// A selected server with its bearer opened, for one attempt of a live run.
pub struct LiveExternalServer {
    pub server_id: Uuid,
    pub name: String,
    pub url: String,
    pub credential: LiveCredential,
    pub tool_ceiling: Ceiling,
    pub tool_policy: McpToolSelection,
    pub max_concurrent_calls: i16,
    pub content: RunContent,
    /// The run may ask its end user to approve writes on this server.
    pub writes: bool,
    /// Tools the end user never allows on their connection.
    pub blocked: Vec<String>,
    /// The run forwards approvals, so the server's requests can be put to its end user.
    pub asks: bool,
    /// Whether the selected mode is still enabled and its credential is available.
    pub connected: bool,
    /// The connection's grant generation, which changes when the end user authorizes again,
    /// possibly as another upstream account.
    pub grant_generation: Option<i32>,
}

/// Resources and a prompt the application chose to give the model before its first turn.
#[derive(Default, Deserialize, Serialize)]
pub struct RunContent {
    #[serde(default)]
    pub resources: Vec<McpResourceAttachment>,
    #[serde(default)]
    pub prompt: Option<McpPromptSelection>,
}

/// How the run authenticates to the server.
pub enum LiveCredential {
    None,
    Bearer {
        token: Zeroizing<String>,
        expires_at: Option<DateTime<Utc>>,
    },
    Connection(Uuid),
    SecretHeaders {
        generation: i32,
        headers: Vec<SecretHeader>,
    },
}

fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=NAME_MAX).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_')
}

/// Discovery binds the published resource to the exact server URL or its origin.
pub(crate) fn same_resource(resource: &str, server_url: &str) -> bool {
    let (Some(resource), Some(server_url)) = (canonical_url(resource), canonical_url(server_url))
    else {
        return false;
    };
    let (Ok(resource), Ok(server_url)) = (url::Url::parse(&resource), url::Url::parse(&server_url))
    else {
        return false;
    };
    patina_tools::mcp::oauth::resource_covers_url(&resource, &server_url)
}

#[must_use]
pub fn canonical_url(value: &str) -> Option<String> {
    let url = url::Url::parse(value).ok()?;
    let valid = url.scheme() == "https"
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none();
    let url = String::from(url);
    (valid && url.len() <= URL_MAX).then_some(url)
}

fn valid_url(value: &str) -> bool {
    canonical_url(value).is_some()
}

fn ceiling_value(ceiling: &Ceiling) -> Result<Value, StoreError> {
    Ok(serde_json::to_value(ceiling)?)
}

fn invalid_fields(
    name: Option<&str>,
    url: Option<&str>,
    ceiling: Option<&Ceiling>,
    max_concurrent_calls: Option<i16>,
) -> Option<&'static str> {
    if name.is_some_and(|name| !valid_name(name)) {
        return Some("name");
    }
    if url.is_some_and(|url| !valid_url(url)) {
        return Some("url");
    }
    if ceiling.is_some_and(|ceiling| !ceiling.is_valid()) {
        return Some("toolCeiling.tools");
    }
    if max_concurrent_calls.is_some_and(|calls| !(1..=32).contains(&calls)) {
        return Some("maxConcurrentCalls");
    }
    None
}

fn validate_auth_modes(modes: &[McpAuthMode]) -> Option<Vec<&'static str>> {
    if modes.is_empty() {
        return None;
    }
    let mut seen = HashSet::with_capacity(modes.len());
    let mut out = Vec::with_capacity(modes.len());
    for &mode in modes {
        if !seen.insert(mode) {
            return None;
        }
        out.push(mode.as_str());
    }
    Some(out)
}

const SERVER_COLUMNS: &str =
    "id, plugin_id, name, url, enabled, auth_modes, tool_ceiling, max_concurrent_calls,
    allow_writes, oauth_issuer IS NOT NULL AS oauth_configured,
    EXISTS(SELECT FROM mcp_server_secret_header h
            WHERE (h.application_id, h.server_id) = (mcp_server.application_id, mcp_server.id))
        AS secret_headers_configured,
    ARRAY(SELECT h.name FROM mcp_server_secret_header h
           WHERE (h.application_id, h.server_id) = (mcp_server.application_id, mcp_server.id)
           ORDER BY h.name_lower) AS secret_header_names,
    created_at, updated_at";

pub async fn application_exists(pool: &PgPool, app: ApplicationId) -> Result<bool, StoreError> {
    Ok(query("SELECT FROM application WHERE id = $1")
        .bind(app.0)
        .fetch_optional(pool)
        .await?
        .is_some())
}

pub async fn list_servers(
    pool: &PgPool,
    app: ApplicationId,
) -> Result<Option<Vec<ExternalServer>>, StoreError> {
    let mut tx = pool.begin().await?;
    if query("SELECT FROM application WHERE id = $1")
        .bind(app.0)
        .fetch_optional(&mut *tx)
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let servers = query_as(AssertSqlSafe(format!(
        "SELECT {SERVER_COLUMNS} FROM mcp_server WHERE application_id = $1 ORDER BY name"
    )))
    .bind(app.0)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(servers))
}

pub async fn get_server(
    pool: &PgPool,
    app: ApplicationId,
    id: Uuid,
) -> Result<Option<ExternalServer>, StoreError> {
    Ok(query_as(AssertSqlSafe(format!(
        "SELECT {SERVER_COLUMNS} FROM mcp_server WHERE application_id = $1 AND id = $2"
    )))
    .bind(app.0)
    .bind(id)
    .fetch_optional(pool)
    .await?)
}

pub async fn create_server(
    pool: &PgPool,
    app: ApplicationId,
    server: NewExternalServer,
) -> Result<ServerWrite, StoreError> {
    if let Some(field) = invalid_fields(
        Some(&server.name),
        Some(&server.url),
        server.tool_ceiling.as_ref(),
        server.max_concurrent_calls,
    ) {
        return Ok(ServerWrite::Invalid(field));
    }
    let auth_modes = match server.auth_modes.as_deref() {
        Some(modes) => {
            let Some(validated) = validate_auth_modes(modes) else {
                return Ok(ServerWrite::Invalid("authModes"));
            };
            if modes.contains(&McpAuthMode::OauthConnection) {
                return Ok(ServerWrite::AuthModeRequiresOAuth);
            }
            if modes.contains(&McpAuthMode::ApplicationSecret) {
                return Ok(ServerWrite::AuthModeRequiresSecretHeaders);
            }
            Some(validated)
        }
        None => None,
    };
    let ceiling = server
        .tool_ceiling
        .as_ref()
        .map(ceiling_value)
        .transpose()?;
    let saved = query_as(AssertSqlSafe(format!(
        "INSERT INTO mcp_server (application_id, name, url, enabled, auth_modes, tool_ceiling,
                                 max_concurrent_calls, allow_writes)
         SELECT a.id, $2, $3, COALESCE($4, true),
                COALESCE($5, ARRAY['caller_bearer']::text[]),
                COALESCE($6, '{{\"mode\":\"all\"}}'::jsonb), COALESCE($7, 4),
                COALESCE($8, false)
         FROM application a WHERE a.id = $1
         ON CONFLICT (application_id, name) DO NOTHING
         RETURNING {SERVER_COLUMNS}"
    )))
    .bind(app.0)
    .bind(&server.name)
    .bind(canonical_url(&server.url))
    .bind(server.enabled)
    .bind(auth_modes)
    .bind(ceiling)
    .bind(server.max_concurrent_calls)
    .bind(server.allow_writes)
    .fetch_optional(pool)
    .await?;
    if let Some(saved) = saved {
        return Ok(ServerWrite::Saved(saved));
    }
    Ok(
        if query("SELECT FROM application WHERE id = $1")
            .bind(app.0)
            .fetch_optional(pool)
            .await?
            .is_some()
        {
            ServerWrite::NameTaken
        } else {
            ServerWrite::NotFound
        },
    )
}

pub async fn patch_server(
    pool: &PgPool,
    app: ApplicationId,
    id: Uuid,
    patch: PatchExternalServer,
) -> Result<ServerWrite, StoreError> {
    if let Some(field) = invalid_fields(
        patch.name.as_deref(),
        patch.url.as_deref(),
        patch.tool_ceiling.as_ref(),
        patch.max_concurrent_calls,
    ) {
        return Ok(ServerWrite::Invalid(field));
    }
    let validated_modes = patch.auth_modes.as_deref().and_then(validate_auth_modes);
    if patch.auth_modes.is_some() && validated_modes.is_none() {
        return Ok(ServerWrite::Invalid("authModes"));
    }
    let ceiling = patch.tool_ceiling.as_ref().map(ceiling_value).transpose()?;
    let mut tx = pool.begin().await?;
    let current: Option<(bool, bool)> = query_as(
        "SELECT oauth_issuer IS NOT NULL,
                plugin_id IS NOT NULL AND (name <> COALESCE($3, name) OR url <> COALESCE($4, url))
           FROM mcp_server
          WHERE application_id = $1 AND id = $2
          FOR NO KEY UPDATE",
    )
    .bind(app.0)
    .bind(id)
    .bind(&patch.name)
    .bind(patch.url.as_deref().and_then(canonical_url))
    .fetch_optional(&mut *tx)
    .await?;
    let Some((oauth_configured, owned_change)) = current else {
        return Ok(ServerWrite::NotFound);
    };
    if owned_change {
        return Ok(ServerWrite::OwnedByPlugin);
    }
    let mut drop_secret_headers = false;
    if let Some(modes) = patch.auth_modes.as_deref() {
        if modes.contains(&McpAuthMode::OauthConnection) && !oauth_configured {
            return Ok(ServerWrite::AuthModeRequiresOAuth);
        }
        // A concurrent PUT or DELETE can commit while the row lock is pending.
        // Read the header set with a fresh snapshot after acquiring that lock.
        let has_secret_headers: bool = query_scalar(
            "SELECT EXISTS(SELECT FROM mcp_server_secret_header
              WHERE application_id = $1 AND server_id = $2)",
        )
        .bind(app.0)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        if modes.contains(&McpAuthMode::ApplicationSecret) {
            if !has_secret_headers {
                return Ok(ServerWrite::AuthModeRequiresSecretHeaders);
            }
        } else if has_secret_headers {
            drop_secret_headers = true;
        }
    }
    if drop_secret_headers {
        query("DELETE FROM mcp_server_secret_header WHERE application_id = $1 AND server_id = $2")
            .bind(app.0)
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    let saved = query_as(AssertSqlSafe(format!(
        "UPDATE mcp_server SET name = COALESCE($3, name), url = COALESCE($4, url),
                enabled = COALESCE($5, enabled), auth_modes = COALESCE($6, auth_modes),
                tool_ceiling = COALESCE($7, tool_ceiling),
                max_concurrent_calls = COALESCE($8, max_concurrent_calls),
                allow_writes = COALESCE($9, allow_writes),
                secret_headers_generation = CASE WHEN $10 THEN secret_headers_generation + 1
                                                 ELSE secret_headers_generation END,
                updated_at = clock_timestamp()
         WHERE application_id = $1 AND id = $2
           AND NOT EXISTS (SELECT FROM mcp_server o WHERE o.application_id = $1 AND o.name = $3 AND o.id <> $2)
         RETURNING {SERVER_COLUMNS}"
    )))
    .bind(app.0)
    .bind(id)
    .bind(patch.name.as_deref())
    .bind(patch.url.as_deref().and_then(canonical_url))
    .bind(patch.enabled)
    .bind(validated_modes)
    .bind(ceiling)
    .bind(patch.max_concurrent_calls)
    .bind(patch.allow_writes)
    .bind(drop_secret_headers)
    .fetch_optional(&mut *tx)
    .await;
    match saved {
        Ok(Some(saved)) => {
            tx.commit().await?;
            Ok(ServerWrite::Saved(saved))
        }
        Ok(None) => Ok(ServerWrite::NameTaken),
        Err(sqlx::Error::Database(error)) if error.is_unique_violation() => {
            Ok(ServerWrite::NameTaken)
        }
        Err(error) => Err(error.into()),
    }
}

fn secret_header_aad(
    app: ApplicationId,
    server: Uuid,
    generation: i32,
    name_lower: &str,
) -> String {
    format!(
        "patina/mcp/secret-header/v1\n{}\n{server}\n{generation}\n{name_lower}",
        app.0
    )
}

/// Replaces the write-only secret headers stored for an external MCP server and enables
/// `application_secret` in its auth modes.
///
/// # Errors
/// Returns an error if sealing or the database fails.
pub async fn put_secret_headers(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
    headers: &[SecretHeader],
) -> Result<SecretHeadersWrite, StoreError> {
    if let Err(error) = validate_secret_headers(headers, true) {
        return Ok(SecretHeadersWrite::Invalid(error));
    }
    let Some(keys) = KeyRing::configured()? else {
        return Ok(SecretHeadersWrite::NoKey);
    };
    let mut tx = pool.begin().await?;
    let generation: Option<i32> = query_scalar(
        "UPDATE mcp_server
            SET secret_headers_generation = secret_headers_generation + 1,
                auth_modes = CASE WHEN 'application_secret' = ANY (auth_modes) THEN auth_modes
                                  ELSE auth_modes || 'application_secret'::text END,
                updated_at = clock_timestamp()
          WHERE application_id = $1 AND id = $2
      RETURNING secret_headers_generation",
    )
    .bind(app.0)
    .bind(server)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(generation) = generation else {
        return Ok(SecretHeadersWrite::NotFound);
    };
    query("DELETE FROM mcp_server_secret_header WHERE application_id = $1 AND server_id = $2")
        .bind(app.0)
        .bind(server)
        .execute(&mut *tx)
        .await?;
    let mut names = Vec::with_capacity(headers.len());
    for header in headers {
        let lower = header.name.to_ascii_lowercase();
        let sealed = keys.seal(
            header.value.as_str(),
            &secret_header_aad(app, server, generation, &lower),
        )?;
        query(
            "INSERT INTO mcp_server_secret_header
                 (application_id, server_id, name, sealed_value, key_id, generation)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(app.0)
        .bind(server)
        .bind(&header.name)
        .bind(&sealed)
        .bind(keys.key_id())
        .bind(generation)
        .execute(&mut *tx)
        .await?;
        names.push((lower, header.name.clone()));
    }
    tx.commit().await?;
    names.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(SecretHeadersWrite::Saved(SecretHeadersStatus {
        configured: true,
        header_names: names.into_iter().map(|(_, name)| name).collect(),
    }))
}

/// Removes all secret headers for an external MCP server and disables `application_secret`,
/// unless it is the server's only enabled auth mode.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn delete_secret_headers(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
) -> Result<SecretHeadersRemoval, StoreError> {
    let mut tx = pool.begin().await?;
    let modes: Option<Vec<String>> = query_scalar(
        "SELECT auth_modes FROM mcp_server WHERE application_id = $1 AND id = $2 FOR NO KEY UPDATE",
    )
    .bind(app.0)
    .bind(server)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(modes) = modes else {
        return Ok(SecretHeadersRemoval::NotFound);
    };
    if !modes.iter().any(|mode| mode != "application_secret") {
        return Ok(SecretHeadersRemoval::OnlyMode);
    }
    query("DELETE FROM mcp_server_secret_header WHERE application_id = $1 AND server_id = $2")
        .bind(app.0)
        .bind(server)
        .execute(&mut *tx)
        .await?;
    query(
        "UPDATE mcp_server
            SET auth_modes = array_remove(auth_modes, 'application_secret'),
                secret_headers_generation = secret_headers_generation + 1,
                updated_at = clock_timestamp()
          WHERE application_id = $1 AND id = $2",
    )
    .bind(app.0)
    .bind(server)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(SecretHeadersRemoval::Removed)
}

#[derive(FromRow)]
struct SealedHeaderRow {
    name: String,
    name_lower: String,
    sealed_value: String,
    key_id: String,
    generation: i32,
}

pub(crate) async fn open_secret_headers(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
    url: &str,
) -> Result<Option<(i32, Vec<SecretHeader>)>, StoreError> {
    let rows: Vec<SealedHeaderRow> = query_as(
        "SELECT h.name, h.name_lower, h.sealed_value, h.key_id, h.generation
           FROM mcp_server_secret_header h
           JOIN mcp_server s ON (s.application_id, s.id) = (h.application_id, h.server_id)
          WHERE h.application_id = $1 AND h.server_id = $2
            AND s.enabled AND s.url = $3 AND 'application_secret' = ANY(s.auth_modes)
            AND h.generation = s.secret_headers_generation
          ORDER BY h.name_lower",
    )
    .bind(app.0)
    .bind(server)
    .bind(url)
    .fetch_all(pool)
    .await?;
    let Some(generation) = rows.first().map(|row| row.generation) else {
        return Ok(None);
    };
    let keys = KeyRing::required()?;
    let mut headers = Vec::with_capacity(rows.len());
    for row in rows {
        let value = keys.open(
            &row.key_id,
            &row.sealed_value,
            &secret_header_aad(app, server, row.generation, &row.name_lower),
        )?;
        headers.push(SecretHeader {
            name: row.name,
            value,
        });
    }
    Ok(Some((generation, headers)))
}

#[derive(Debug, PartialEq, Eq)]
pub enum ServerDeletion {
    Deleted,
    NotFound,
    OwnedByPlugin,
}

/// Deleting a server ends runs parked on or woken from its tasks.
pub async fn delete_server(
    pool: &PgPool,
    app: ApplicationId,
    id: Uuid,
) -> Result<ServerDeletion, StoreError> {
    let mut tx = pool.begin().await?;
    let result = delete_locked(&mut tx, app, id, None).await?;
    tx.commit().await?;
    Ok(result)
}

pub(crate) async fn delete_locked(
    tx: &mut PgConnection,
    app: ApplicationId,
    id: Uuid,
    plugin: Option<Uuid>,
) -> Result<ServerDeletion, StoreError> {
    let locked: Option<Option<Uuid>> = query_scalar(
        "SELECT plugin_id FROM mcp_server WHERE application_id=$1 AND id=$2 FOR NO KEY UPDATE",
    )
    .bind(app.0)
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(actual) = locked else {
        return Ok(ServerDeletion::NotFound);
    };
    if actual != plugin {
        return Ok(ServerDeletion::OwnedByPlugin);
    }
    crate::mcp_tasks::end_for_server(tx, app, id).await?;
    query("DELETE FROM mcp_server WHERE application_id=$1 AND id=$2")
        .bind(app.0)
        .bind(id)
        .execute(tx)
        .await?;
    Ok(ServerDeletion::Deleted)
}

fn content_associated_data(app: ApplicationId, run: RunId, server: Uuid) -> String {
    format!("patina/mcp/run-content/v1\n{}\n{}\n{server}", app.0, run.0)
}

pub(crate) fn open_bearer(
    key: &GrantKey,
    app: ApplicationId,
    run: RunId,
    server: Uuid,
    sealed: &str,
) -> Result<Zeroizing<String>, StoreError> {
    key.open(sealed, bearer_associated_data(app, run, server).as_bytes())
}

fn bearer_associated_data(app: ApplicationId, run: RunId, server: Uuid) -> String {
    format!(
        "patina/mcp/caller-bearer/v1\n{}\n{}\n{server}",
        app.0, run.0
    )
}

#[derive(FromRow)]
struct SelectableServer {
    id: Uuid,
    enabled: bool,
    auth_modes: Vec<String>,
    has_secret_headers: bool,
}

/// Checks a run's selection before the run is inserted; the rows stay share-locked until commit.
pub(crate) async fn check_selection(
    tx: &mut PgConnection,
    app: ApplicationId,
    owner: (&str, &str),
    selections: &[McpServerSelection],
) -> Result<Option<SelectionRefusal>, StoreError> {
    let ids: Vec<Uuid> = selections
        .iter()
        .map(|selection| selection.server_id)
        .collect();
    let servers: Vec<SelectableServer> = query_as(
        "SELECT id, enabled, auth_modes,
                EXISTS(SELECT 1 FROM mcp_server_secret_header h
                        WHERE (h.application_id, h.server_id) = (mcp_server.application_id, mcp_server.id)
                          AND h.generation = mcp_server.secret_headers_generation)
                    AS has_secret_headers
           FROM mcp_server
          WHERE application_id = $1 AND id = ANY($2) FOR SHARE",
    )
    .bind(app.0)
    .bind(&ids)
    .fetch_all(&mut *tx)
    .await?;
    let servers: HashMap<_, _> = servers.into_iter().map(|s| (s.id, s)).collect();
    let connections: Vec<_> = selections.iter().filter_map(|s| s.connection_id).collect();
    let connections = if connections.is_empty() {
        HashMap::new()
    } else {
        let rows: Vec<(Uuid, Uuid, String)> = query_as(
            "SELECT c.id, c.server_id, c.status FROM mcp_oauth_connection c
             JOIN mcp_server s ON (s.application_id, s.id) = (c.application_id, c.server_id)
             WHERE c.application_id = $1 AND c.id = ANY($2)
               AND c.tenant_id = $3 AND c.actor_id = $4
               AND c.issuer = s.oauth_issuer AND c.resource = s.oauth_resource
             FOR SHARE OF c",
        )
        .bind(app.0)
        .bind(&connections)
        .bind(owner.0)
        .bind(owner.1)
        .fetch_all(&mut *tx)
        .await?;
        rows.into_iter()
            .map(|(id, server, status)| ((id, server), status))
            .collect()
    };
    let now = Utc::now();
    let mut needs_grant_key = false;
    let mut needs_oauth_key = false;
    for selection in selections {
        let Some(server) = servers.get(&selection.server_id) else {
            return Ok(Some(SelectionRefusal::NotFound));
        };
        if !server.enabled {
            return Ok(Some(SelectionRefusal::Disabled));
        }
        if !server
            .auth_modes
            .iter()
            .any(|mode| mode == selection.auth_mode.as_str())
        {
            return Ok(Some(SelectionRefusal::AuthMode));
        }
        if selection.auth_mode == McpAuthMode::ApplicationSecret {
            if !server.has_secret_headers {
                return Ok(Some(SelectionRefusal::AuthMode));
            }
            needs_oauth_key = true;
        }
        if selection.bearer.is_some()
            || !selection.resources.is_empty()
            || selection.prompt.is_some()
        {
            needs_grant_key = true;
        }
        if selection
            .bearer
            .as_ref()
            .and_then(|bearer| bearer.expires_at)
            .is_some_and(|expires| expires <= now)
        {
            return Ok(Some(SelectionRefusal::Expired));
        }
        if let Some(connection) = selection.connection_id {
            match connections
                .get(&(connection, selection.server_id))
                .map(String::as_str)
            {
                Some("active") => {}
                Some(_) => return Ok(Some(SelectionRefusal::ConnectionInactive)),
                None => return Ok(Some(SelectionRefusal::ConnectionNotFound)),
            }
        }
    }
    if needs_grant_key && GrantKey::configured()?.is_none() {
        return Ok(Some(SelectionRefusal::NoSealingKey));
    }
    if needs_oauth_key && KeyRing::configured()?.is_none() {
        return Ok(Some(SelectionRefusal::NoSealingKey));
    }
    Ok(None)
}

/// Stores a checked selection with each bearer sealed to this application, run and server.
pub(crate) async fn attach_to_run(
    tx: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
    selections: &[McpServerSelection],
) -> Result<(), StoreError> {
    let needs_key = selections
        .iter()
        .any(|s| s.bearer.is_some() || !s.resources.is_empty() || s.prompt.is_some());
    let key = if needs_key {
        Some(GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?)
    } else {
        None
    };
    let mut bearers = Vec::with_capacity(selections.len());
    let mut contents = Vec::with_capacity(selections.len());
    let mut policies = Vec::with_capacity(selections.len());
    for selection in selections {
        let sealed = selection
            .bearer
            .as_ref()
            .map(|bearer| {
                let key = key.as_ref().ok_or(StoreError::GatewaySecret)?;
                key.seal(
                    &bearer.token,
                    bearer_associated_data(app, run, selection.server_id).as_bytes(),
                )
            })
            .transpose()?;
        let policy = serde_json::to_value(&selection.tools)?;
        let content = if selection.resources.is_empty() && selection.prompt.is_none() {
            None
        } else {
            let key = key.as_ref().ok_or(StoreError::GatewaySecret)?;
            let content = Zeroizing::new(serde_json::to_string(&RunContent {
                resources: selection.resources.clone(),
                prompt: selection.prompt.clone(),
            })?);
            Some(key.seal(
                &content,
                content_associated_data(app, run, selection.server_id).as_bytes(),
            )?)
        };
        bearers.push(sealed);
        contents.push(content);
        policies.push(policy);
    }
    query(
        "INSERT INTO run_mcp_server
             (application_id, run_id, server_id, position, auth_mode, tool_policy, sealed_bearer,
              bearer_expires_at, connection_id, sealed_content)
         SELECT $1, $2, id, (ordinality - 1)::smallint, mode, policy, bearer, expires, connection, content
           FROM unnest($3::uuid[], $4::text[], $5::jsonb[], $6::text[], $7::timestamptz[], $8::uuid[], $9::text[])
                WITH ORDINALITY AS m(id, mode, policy, bearer, expires, connection, content, ordinality)",
    )
    .bind(app.0)
    .bind(run.0)
    .bind(selections.iter().map(|s| s.server_id).collect::<Vec<_>>())
    .bind(selections.iter().map(|s| s.auth_mode.as_str()).collect::<Vec<_>>())
    .bind(policies)
    .bind(bearers)
    .bind(selections.iter().map(|s| s.bearer.as_ref().and_then(|b| b.expires_at)).collect::<Vec<_>>())
    .bind(selections.iter().map(|s| s.connection_id).collect::<Vec<_>>())
    .bind(contents)
    .execute(tx)
    .await?;
    Ok(())
}

#[derive(FromRow)]
pub struct SelectedServer {
    pub server_id: Uuid,
    pub name: String,
    pub max_concurrent_calls: i16,
    pub required: bool,
    pub tenant_id: String,
    pub actor_id: String,
}

pub async fn selected_servers(
    pool: &PgPool,
    run: RunFence,
) -> Result<Vec<SelectedServer>, StoreError> {
    Ok(query_as(
        "SELECT m.server_id, s.name, s.max_concurrent_calls, m.sealed_content IS NOT NULL AS required,
                se.tenant_id, se.actor_id
           FROM run_mcp_server m
           JOIN run r ON (r.application_id, r.id) = (m.application_id, m.run_id)
           JOIN session se ON (se.application_id, se.id) = (r.application_id, r.session_id)
           JOIN mcp_server s ON (s.application_id, s.id) = (m.application_id, m.server_id)
          WHERE m.application_id = $1 AND m.run_id = $2 AND r.fence = $3
            AND r.status = 'running' AND r.cancel_requested_at IS NULL
            AND r.lease_expires_at > clock_timestamp()
          ORDER BY m.position",
    ).bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).fetch_all(pool).await?)
}

#[derive(FromRow)]
struct LiveRow {
    server_id: Uuid,
    name: String,
    url: String,
    auth_mode: String,
    sealed_bearer: Option<String>,
    bearer_expires_at: Option<DateTime<Utc>>,
    connection_id: Option<Uuid>,
    sealed_content: Option<String>,
    #[sqlx(json)]
    tool_ceiling: Ceiling,
    #[sqlx(json)]
    tool_policy: McpToolSelection,
    max_concurrent_calls: i16,
    writes: bool,
    blocked: Vec<String>,
    asks: bool,
    connected: bool,
    grant_generation: Option<i32>,
}

/// The run's enabled servers whose credentials are usable, while the caller still holds the run's lease.
pub async fn live_servers(
    pool: &PgPool,
    run: RunFence,
    only: Option<Uuid>,
) -> Result<Vec<LiveExternalServer>, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(Vec::new());
    };
    if !guard.permits(&mut tx, run).await? {
        return Ok(Vec::new());
    }
    let rows: Vec<LiveRow> = query_as(
        "SELECT s.id AS server_id, s.name, s.url, m.auth_mode, m.sealed_bearer,
                m.bearer_expires_at, m.connection_id, m.sealed_content, s.tool_ceiling,
                m.tool_policy, s.max_concurrent_calls,
                execution_external_allowed(r,s,m,true) AND s.allow_writes AND m.connection_id IS NOT NULL AND a.allow_approval_forwarding
                  AND COALESCE(se.execution_policy ->> 'approvals' = 'forward'
                      AND se.execution_policy ->> 'gatewayApprovalKind' = 'gateway_tool', false)
                  AS writes,
                ARRAY(SELECT p.tool_name FROM mcp_tool_permission p
                       WHERE (p.application_id, p.connection_id) = (m.application_id, m.connection_id)
                         AND p.permission = 'never' ORDER BY p.tool_name) AS blocked,
                a.allow_approval_forwarding
                  AND COALESCE(se.execution_policy ->> 'approvals' = 'forward'
                      AND se.execution_policy ->> 'gatewayApprovalKind' = 'gateway_tool', false)
                  AS asks,
                m.auth_mode = ANY(s.auth_modes) AND CASE m.auth_mode
                    WHEN 'oauth_connection' THEN EXISTS (
                        SELECT 1 FROM mcp_oauth_connection c
                         WHERE (c.application_id, c.id) = (m.application_id, m.connection_id)
                           AND c.status = 'active'
                           AND (c.issuer, c.resource) = (s.oauth_issuer, s.oauth_resource))
                    ELSE true
                END AS connected,
                (SELECT c.grant_generation FROM mcp_oauth_connection c
                  WHERE (c.application_id, c.id) = (m.application_id, m.connection_id)) AS grant_generation
         FROM run_mcp_server m
         JOIN run r ON (r.application_id, r.id) = (m.application_id, m.run_id)
         JOIN application a ON a.id = r.application_id
         JOIN session se ON (se.application_id, se.id) = (r.application_id, r.session_id)
         JOIN mcp_server s ON (s.application_id, s.id) = (m.application_id, m.server_id)
         WHERE m.application_id = $1 AND m.run_id = $2 AND r.fence = $3
           AND r.status = 'running' AND r.cancel_requested_at IS NULL
           AND r.lease_expires_at > clock_timestamp() AND s.enabled
           AND (m.bearer_expires_at IS NULL OR m.bearer_expires_at > clock_timestamp())
           AND execution_external_allowed(r,s,m,false) AND ($4::uuid IS NULL OR m.server_id = $4)
         ORDER BY m.position",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(only)
    .fetch_all(&mut *tx)
    .await?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let key = GrantKey::configured()?;
    let mut servers = Vec::with_capacity(rows.len());
    for row in rows {
        servers.push(live_row_to_server(pool, run, key.as_ref(), row).await?);
    }
    Ok(servers)
}

async fn live_row_to_server(
    pool: &PgPool,
    run: RunFence,
    key: Option<&GrantKey>,
    row: LiveRow,
) -> Result<LiveExternalServer, StoreError> {
    let mut connected = row.connected;
    let credential = match (row.auth_mode.as_str(), row.connection_id, row.sealed_bearer) {
        ("oauth_connection", Some(connection), None) => LiveCredential::Connection(connection),
        ("caller_bearer", None, Some(sealed)) => {
            let key = key.ok_or(StoreError::GatewaySecret)?;
            let aad = bearer_associated_data(run.application_id, run.run_id, row.server_id);
            LiveCredential::Bearer {
                token: key.open(&sealed, aad.as_bytes())?,
                expires_at: row.bearer_expires_at,
            }
        }
        ("none", None, None) => LiveCredential::None,
        ("application_secret", None, None) => {
            if let Some((generation, headers)) =
                open_secret_headers(pool, run.application_id, row.server_id, &row.url).await?
            {
                LiveCredential::SecretHeaders {
                    generation,
                    headers,
                }
            } else {
                connected = false;
                LiveCredential::None
            }
        }
        _ => return Err(StoreError::GatewaySecret),
    };
    let content = match row.sealed_content {
        None => RunContent::default(),
        Some(sealed) => {
            let key = key.ok_or(StoreError::GatewaySecret)?;
            let aad = content_associated_data(run.application_id, run.run_id, row.server_id);
            serde_json::from_str(&key.open(&sealed, aad.as_bytes())?)?
        }
    };
    Ok(LiveExternalServer {
        server_id: row.server_id,
        name: row.name,
        url: row.url,
        credential,
        tool_ceiling: row.tool_ceiling,
        tool_policy: row.tool_policy,
        max_concurrent_calls: row.max_concurrent_calls,
        content,
        writes: row.writes,
        blocked: row.blocked,
        asks: row.asks,
        connected,
        grant_generation: row.grant_generation,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_names_and_urls_are_strict() {
        for name in [
            "github",
            "a",
            "linear_2",
            "abcdefghijabcdefghijabcdefghijab",
        ] {
            assert!(valid_name(name), "{name}");
        }
        for name in [
            "",
            "GitHub",
            "2fa",
            "a-b",
            "abcdefghijabcdefghijabcdefghijabc",
        ] {
            assert!(!valid_name(name), "{name}");
        }
        assert!(valid_url("https://mcp.example.com/mcp"));
        for url in [
            "http://mcp.example.com/mcp",
            "https://user:pass@mcp.example.com/mcp",
            "https://mcp.example.com/mcp?token=x",
            "https://mcp.example.com/mcp#x",
            "not a url",
        ] {
            assert!(!valid_url(url), "{url}");
        }
    }

    #[test]
    fn bearer_context_binds_application_run_and_server() {
        let app = ApplicationId(Uuid::from_u128(1));
        let run = RunId(Uuid::from_u128(2));
        let server = Uuid::from_u128(3);
        let base = bearer_associated_data(app, run, server);
        assert_ne!(
            base,
            bearer_associated_data(ApplicationId(Uuid::from_u128(9)), run, server)
        );
        assert_ne!(
            base,
            bearer_associated_data(app, RunId(Uuid::from_u128(9)), server)
        );
        assert_ne!(base, bearer_associated_data(app, run, Uuid::from_u128(9)));
    }
}
