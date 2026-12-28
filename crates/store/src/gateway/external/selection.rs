use std::collections::HashMap;

use chrono::Utc;
use patina_contracts::{
    ApplicationId, RunId,
    v1::{McpAuthMode, McpPromptSelection, McpResourceAttachment, McpServerSelection},
};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgConnection, PgPool, query, query_as};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{bearer_associated_data, content_associated_data};
use crate::{
    StoreError,
    gateway::{GrantKey, oauth::KeyRing},
    run::fence::RunFence,
};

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

/// Resources and a prompt the application chose to give the model before its first turn.
#[derive(Default, Deserialize, Serialize)]
pub struct RunContent {
    #[serde(default)]
    pub resources: Vec<McpResourceAttachment>,
    #[serde(default)]
    pub prompt: Option<McpPromptSelection>,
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
