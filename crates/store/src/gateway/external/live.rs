use chrono::{DateTime, Utc};
use patina_contracts::v1::McpToolSelection;
use patina_tools::mcp::SecretHeader;
use sqlx::{FromRow, PgPool, query_as};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{RunContent, bearer_associated_data, content_associated_data, open_secret_headers};
use crate::{
    StoreError,
    gateway::{GrantKey, catalog::Ceiling},
    run::fence::RunFence,
};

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
