//! External MCP servers an operator registers and a run selects.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, RunId, v1::McpAuthMode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{AssertSqlSafe, FromRow, PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::catalog::Ceiling;
use crate::StoreError;

mod headers;
mod live;
mod selection;

pub(crate) use headers::open_secret_headers;
pub use headers::{
    SecretHeadersRemoval, SecretHeadersStatus, SecretHeadersWrite, delete_secret_headers,
    put_secret_headers,
};
pub use live::{LiveCredential, LiveExternalServer, live_servers};
pub use selection::{RunContent, SelectedServer, SelectionRefusal, selected_servers};
pub(crate) use selection::{attach_to_run, check_selection, open_bearer};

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
    crate::waits::termination::end_for_server(tx, app, id).await?;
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

fn bearer_associated_data(app: ApplicationId, run: RunId, server: Uuid) -> String {
    format!(
        "patina/mcp/caller-bearer/v1\n{}\n{}\n{server}",
        app.0, run.0
    )
}

#[cfg(test)]
mod tests;
