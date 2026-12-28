use chrono::{DateTime, Utc};
use patina_contracts::ApplicationId;
use serde::Serialize;
use sqlx::{AssertSqlSafe, FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{ATTEMPT_LIFETIME, KeyRing, secret_digest, verifier_aad};
use crate::StoreError;

#[derive(Debug, FromRow, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct Connection {
    pub id: Uuid,
    pub server_id: Uuid,
    pub status: String,
    pub granted_scopes: Vec<String>,
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub created_at: DateTime<Utc>,
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub updated_at: DateTime<Utc>,
}

const CONNECTION_COLUMNS: &str = "id, server_id, status, granted_scopes, created_at, updated_at";

/// The end user's connections, newest first, without disconnected ones.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn list_connections(
    pool: &PgPool,
    app: ApplicationId,
    tenant: &str,
    actor: &str,
) -> Result<Vec<Connection>, StoreError> {
    Ok(query_as(AssertSqlSafe(format!(
        "SELECT {CONNECTION_COLUMNS} FROM mcp_oauth_connection
          WHERE application_id = $1 AND tenant_id = $2 AND actor_id = $3 AND status <> 'disconnected'
          ORDER BY created_at DESC, id DESC LIMIT 100"
    )))
    .bind(app.0)
    .bind(tenant)
    .bind(actor)
    .fetch_all(pool)
    .await?)
}

/// What a connect request asks for; the API has already generated the secrets.
pub struct ConnectRequest<'a> {
    pub app: ApplicationId,
    pub server: Uuid,
    pub tenant: &'a str,
    pub actor: &'a str,
    pub return_uri: &'a str,
    pub client_state: Option<&'a str>,
    pub ticket: &'a str,
    pub pkce_verifier: &'a str,
}

#[derive(Debug)]
pub enum ConnectOutcome {
    Started {
        connection_id: Uuid,
        expires_at: DateTime<Utc>,
    },
    ServerNotFound,
    /// The server is disabled or does not use Router-managed OAuth.
    NotAvailable,
    ReturnUriNotAllowed,
    NoKey,
}

/// Starts a consent attempt for the end user's connection to a server, creating the
/// connection if they have none. An earlier unfinished attempt is replaced.
///
/// # Errors
/// Returns an error if the database or sealing fails.
pub async fn start_connect(
    pool: &PgPool,
    request: &ConnectRequest<'_>,
) -> Result<ConnectOutcome, StoreError> {
    let Some(keys) = KeyRing::configured()? else {
        return Ok(ConnectOutcome::NoKey);
    };
    let app = request.app;
    let mut tx = pool.begin().await?;
    let server: Option<ConnectableServer> = query_as(
        "SELECT s.enabled AND 'oauth_connection' = ANY (s.auth_modes) AS usable, s.oauth_issuer,
                s.oauth_resource, s.url, c.generation AS client_generation
           FROM mcp_server s
           LEFT JOIN mcp_oauth_client c ON (c.application_id, c.server_id) = (s.application_id, s.id)
          WHERE s.application_id = $1 AND s.id = $2
          FOR SHARE OF s",
    )
    .bind(app.0)
    .bind(request.server)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(server) = server else {
        return Ok(ConnectOutcome::ServerNotFound);
    };
    let (true, Some(issuer), Some(resource), Some(client_generation)) = (
        server.usable,
        server.oauth_issuer,
        server.oauth_resource,
        server.client_generation,
    ) else {
        return Ok(ConnectOutcome::NotAvailable);
    };
    // A URL changed after OAuth was configured keeps the old target until the operator
    // configures it again; authorizing for it would send the old resource's token here.
    if !super::external::same_resource(&resource, &server.url) {
        return Ok(ConnectOutcome::NotAvailable);
    }
    let return_uri: Option<Uuid> =
        query_scalar("SELECT id FROM mcp_oauth_return_uri WHERE application_id = $1 AND uri = $2")
            .bind(app.0)
            .bind(request.return_uri)
            .fetch_optional(&mut *tx)
            .await?;
    let Some(return_uri) = return_uri else {
        return Ok(ConnectOutcome::ReturnUriNotAllowed);
    };
    let (connection_id, grant_generation) =
        live_connection(&mut tx, request, &issuer, &resource, client_generation).await?;
    query("DELETE FROM mcp_oauth_state WHERE application_id = $1 AND connection_id = $2")
        .bind(app.0)
        .bind(connection_id)
        .execute(&mut *tx)
        .await?;
    let attempt = Uuid::now_v7();
    let expires_at = Utc::now() + ATTEMPT_LIFETIME;
    let sealed = keys.seal(
        request.pkce_verifier,
        &verifier_aad(app, attempt, connection_id),
    )?;
    // The state is only chosen when the ticket is redeemed; until then the column holds a
    // digest nobody knows the preimage of.
    let placeholder = secret_digest(&Uuid::new_v4().to_string());
    query(
        "INSERT INTO mcp_oauth_state
                (application_id, id, connection_id, grant_generation, return_uri_id, client_state,
                 scopes, ticket_digest, state_digest, sealed_pkce_verifier, key_id, expires_at)
         SELECT $1, $2, $3, $4, $5, $6, s.oauth_scopes, $7, $8, $9, $10, $11
           FROM mcp_server s WHERE s.application_id = $1 AND s.id = $12",
    )
    .bind(app.0)
    .bind(attempt)
    .bind(connection_id)
    .bind(grant_generation)
    .bind(return_uri)
    .bind(request.client_state)
    .bind(&secret_digest(request.ticket)[..])
    .bind(&placeholder[..])
    .bind(sealed)
    .bind(keys.key_id())
    .bind(expires_at)
    .bind(request.server)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(ConnectOutcome::Started {
        connection_id,
        expires_at,
    })
}

/// The end user's one live connection to the server, created pending when there is none.
async fn live_connection(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    request: &ConnectRequest<'_>,
    issuer: &str,
    resource: &str,
    client_generation: i32,
) -> Result<(Uuid, i32), StoreError> {
    // Two first connects of the same end user would both find nothing and both insert.
    query("SELECT pg_advisory_xact_lock(hashtextextended($1::text || '/' || $2::text || '/' || $3 || '/' || $4, 0))")
        .bind(request.app.0)
        .bind(request.server)
        .bind(request.tenant)
        .bind(request.actor)
        .execute(&mut **tx)
        .await?;
    let connection: (Uuid, i32) = query_as(
        "WITH found AS (
             -- A connection that is not active takes the server's current target, so a
             -- retired grant can be authorized again after the operator changed it.
             UPDATE mcp_oauth_connection
                SET issuer = CASE WHEN status = 'active' THEN issuer ELSE $5 END,
                    resource = CASE WHEN status = 'active' THEN resource ELSE $6 END,
                    client_generation = $7
              WHERE application_id = $1 AND server_id = $2 AND tenant_id = $3 AND actor_id = $4
                AND status IN ('pending', 'active', 'reauthorization_required')
             RETURNING id, grant_generation
         ), created AS (
             INSERT INTO mcp_oauth_connection
                    (application_id, server_id, tenant_id, actor_id, issuer, resource, client_generation)
             SELECT $1, $2, $3, $4, $5, $6, $7
              WHERE NOT EXISTS (SELECT 1 FROM found)
             RETURNING id, grant_generation
         )
         SELECT id, grant_generation FROM found UNION ALL SELECT id, grant_generation FROM created",
    )
    .bind(request.app.0)
    .bind(request.server)
    .bind(request.tenant)
    .bind(request.actor)
    .bind(issuer)
    .bind(resource)
    .bind(client_generation)
    .fetch_one(&mut **tx)
    .await?;
    Ok(connection)
}

/// What the browser needs to be sent to the authorization server.
pub struct RedeemedTicket {
    pub server_id: Uuid,
    pub issuer: String,
    pub issuer_in_callback: bool,
    pub resource: String,
    pub scopes: Vec<String>,
    pub client_kind: String,
    pub client_id: String,
    pub pkce_verifier: Zeroizing<String>,
}

/// Uses a connect ticket once and records the state the authorization request carries.
/// `None` for an unknown, used or expired ticket, or a grant that moved on.
///
/// # Errors
/// Returns an error if the database or sealing fails.
pub async fn redeem_ticket(
    pool: &PgPool,
    ticket: &str,
    state: &str,
) -> Result<Option<RedeemedTicket>, StoreError> {
    let keys = KeyRing::required()?;
    let row: Option<RedeemRow> = query_as(
        "UPDATE mcp_oauth_state a
            SET ticket_used_at = clock_timestamp(), state_digest = $2
           FROM mcp_oauth_connection c, mcp_server s, mcp_oauth_client k
          WHERE a.ticket_digest = $1 AND a.ticket_used_at IS NULL AND a.expires_at > clock_timestamp()
            AND (c.application_id, c.id) = (a.application_id, a.connection_id)
            AND (s.application_id, s.id) = (c.application_id, c.server_id)
            AND (k.application_id, k.server_id) = (c.application_id, c.server_id)
            AND c.grant_generation = a.grant_generation
            AND c.status IN ('pending', 'active', 'reauthorization_required')
      RETURNING a.application_id, a.id AS attempt_id, c.id AS connection_id, c.server_id, c.issuer,
                s.oauth_issuer_in_callback AS issuer_in_callback,
                c.resource, a.scopes, k.kind AS client_kind, k.client_id, a.sealed_pkce_verifier,
                a.key_id",
    )
    .bind(&secret_digest(ticket)[..])
    .bind(&secret_digest(state)[..])
    .fetch_optional(pool)
    .await?;
    let Some(RedeemRow {
        application_id: app,
        attempt_id: attempt,
        connection_id: connection,
        server_id,
        issuer,
        issuer_in_callback,
        resource,
        scopes,
        client_kind,
        client_id,
        sealed_pkce_verifier: sealed,
        key_id,
    }) = row
    else {
        return Ok(None);
    };
    let pkce_verifier = keys.open(
        &key_id,
        &sealed,
        &verifier_aad(ApplicationId(app), attempt, connection),
    )?;
    Ok(Some(RedeemedTicket {
        server_id,
        issuer,
        issuer_in_callback,
        resource,
        scopes,
        client_kind,
        client_id,
        pkce_verifier,
    }))
}

/// Deletes consent attempts that expired a day ago or more, with the sealed PKCE verifier
/// and any held authorization code. Returns how many were deleted.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn delete_expired_attempts(
    pool: &PgPool,
    application: Option<ApplicationId>,
    limit: u32,
) -> Result<u64, StoreError> {
    let deleted = query(
        "DELETE FROM mcp_oauth_state a
          USING (SELECT application_id, id FROM mcp_oauth_state
                  WHERE ($1::uuid IS NULL OR application_id = $1)
                    AND expires_at < clock_timestamp() - interval '1 day'
                  ORDER BY expires_at LIMIT $2 FOR UPDATE SKIP LOCKED) due
          WHERE (a.application_id, a.id) = (due.application_id, due.id)",
    )
    .bind(application.map(|app| app.0))
    .bind(i64::from(limit))
    .execute(pool)
    .await?;
    Ok(deleted.rows_affected())
}

/// The URL of `server` when `connection` is the end user's active connection to it.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn connected_server_url(
    pool: &PgPool,
    owner: ConnectionOwner<'_>,
    server: Uuid,
    connection: Uuid,
) -> Result<Option<String>, StoreError> {
    Ok(query_scalar(
        "SELECT s.url FROM mcp_oauth_connection c
           JOIN mcp_server s ON (s.application_id, s.id) = (c.application_id, c.server_id)
          WHERE c.application_id = $1 AND c.server_id = $2 AND c.id = $3
            AND c.tenant_id = $4 AND c.actor_id = $5 AND c.status = 'active'
            AND s.enabled AND 'oauth_connection' = ANY (s.auth_modes)
            AND (c.issuer, c.resource) = (s.oauth_issuer, s.oauth_resource)",
    )
    .bind(owner.app.0)
    .bind(server)
    .bind(connection)
    .bind(owner.tenant)
    .bind(owner.actor)
    .fetch_optional(pool)
    .await?)
}

/// The end user a request acts for.
#[derive(Clone, Copy)]
pub struct ConnectionOwner<'a> {
    pub app: ApplicationId,
    pub tenant: &'a str,
    pub actor: &'a str,
}

#[derive(FromRow)]
struct ConnectableServer {
    usable: bool,
    oauth_issuer: Option<String>,
    oauth_resource: Option<String>,
    url: String,
    client_generation: Option<i32>,
}

#[derive(FromRow)]
struct RedeemRow {
    application_id: Uuid,
    attempt_id: Uuid,
    connection_id: Uuid,
    server_id: Uuid,
    issuer: String,
    issuer_in_callback: bool,
    resource: String,
    scopes: Vec<String>,
    client_kind: String,
    client_id: String,
    sealed_pkce_verifier: String,
    key_id: String,
}

/// Disconnects the end user's connection. Local access ends in the same statement and an
/// active grant is queued for revocation at its authorization server. `false` if the
/// connection is not theirs or already gone.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn disconnect(
    pool: &PgPool,
    app: ApplicationId,
    tenant: &str,
    actor: &str,
    connection: Uuid,
) -> Result<bool, StoreError> {
    let disconnected = query(
        "UPDATE mcp_oauth_connection SET status = 'disconnected', updated_at = clock_timestamp()
          WHERE application_id = $1 AND id = $2 AND tenant_id = $3 AND actor_id = $4
            AND status <> 'disconnected'",
    )
    .bind(app.0)
    .bind(connection)
    .bind(tenant)
    .bind(actor)
    .execute(pool)
    .await?;
    Ok(disconnected.rows_affected() == 1)
}
