//! An end user's standing choices for the tools of an external MCP server, kept on their own
//! connection. No row means the default: read-only tools run and the others ask.

use sqlx::{FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::{catalog::Ceiling, oauth::ConnectionOwner};
use crate::StoreError;

/// The server behind an end user's active connection, with what its operator allows.
#[derive(FromRow)]
pub struct ConnectedServer {
    pub server_id: Uuid,
    pub name: String,
    pub url: String,
    #[sqlx(json)]
    pub tool_ceiling: Ceiling,
    pub allow_writes: bool,
}

#[derive(FromRow)]
pub struct StoredPermission {
    pub tool_name: String,
    pub permission: String,
    pub definition_sha256: Option<Vec<u8>>,
}

pub enum Standing<'a> {
    /// Always allowed for this definition.
    AlwaysAllow(&'a [u8; 32]),
    Default,
    Never,
}

/// The server of `connection` when it is the owner's own and active.
///
/// # Errors
/// Returns an error when the database fails.
pub async fn connected_server(
    pool: &PgPool,
    owner: ConnectionOwner<'_>,
    connection: Uuid,
) -> Result<Option<ConnectedServer>, StoreError> {
    Ok(query_as(
        "SELECT s.id AS server_id, s.name, s.url, s.tool_ceiling, s.allow_writes
           FROM mcp_oauth_connection c
           JOIN mcp_server s ON (s.application_id, s.id) = (c.application_id, c.server_id)
          WHERE c.application_id = $1 AND c.id = $2 AND c.tenant_id = $3 AND c.actor_id = $4
            AND c.status = 'active' AND s.enabled AND 'oauth_connection' = ANY (s.auth_modes)
            AND (c.issuer, c.resource) = (s.oauth_issuer, s.oauth_resource)",
    )
    .bind(owner.app.0)
    .bind(connection)
    .bind(owner.tenant)
    .bind(owner.actor)
    .fetch_optional(pool)
    .await?)
}

/// The standing choices recorded on the owner's connection.
///
/// # Errors
/// Returns an error when the database fails.
pub async fn list(
    pool: &PgPool,
    owner: ConnectionOwner<'_>,
    connection: Uuid,
) -> Result<Vec<StoredPermission>, StoreError> {
    Ok(query_as(
        "SELECT p.tool_name, p.permission, p.definition_sha256
           FROM mcp_tool_permission p
           JOIN mcp_oauth_connection c ON (c.application_id, c.id) = (p.application_id, p.connection_id)
          WHERE p.application_id = $1 AND p.connection_id = $2
            AND c.tenant_id = $3 AND c.actor_id = $4
          ORDER BY p.tool_name",
    )
    .bind(owner.app.0)
    .bind(connection)
    .bind(owner.tenant)
    .bind(owner.actor)
    .fetch_all(pool)
    .await?)
}

/// Sets the owner's standing choice for one tool; `false` when the connection is not their
/// own active one.
///
/// # Errors
/// Returns an error when the database fails.
pub async fn set(
    pool: &PgPool,
    owner: ConnectionOwner<'_>,
    connection: Uuid,
    tool: &str,
    standing: Standing<'_>,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    let active: Option<Uuid> = query_scalar(
        "SELECT id FROM mcp_oauth_connection
          WHERE application_id = $1 AND id = $2 AND tenant_id = $3 AND actor_id = $4
            AND status = 'active'
          FOR SHARE",
    )
    .bind(owner.app.0)
    .bind(connection)
    .bind(owner.tenant)
    .bind(owner.actor)
    .fetch_optional(&mut *tx)
    .await?;
    if active.is_none() {
        return Ok(false);
    }
    let (permission, definition) = match standing {
        Standing::Default => {
            query(
                "DELETE FROM mcp_tool_permission
                  WHERE (application_id, connection_id, tool_name) = ($1, $2, $3)",
            )
            .bind(owner.app.0)
            .bind(connection)
            .bind(tool)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(true);
        }
        Standing::AlwaysAllow(definition) => ("always_allow", Some(definition.as_slice())),
        Standing::Never => ("never", None),
    };
    query(
        "INSERT INTO mcp_tool_permission (application_id, connection_id, tool_name, permission,
                                          definition_sha256)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (application_id, connection_id, tool_name) DO UPDATE
           SET permission = EXCLUDED.permission, definition_sha256 = EXCLUDED.definition_sha256,
               updated_at = clock_timestamp()",
    )
    .bind(owner.app.0)
    .bind(connection)
    .bind(tool)
    .bind(permission)
    .bind(definition)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}
