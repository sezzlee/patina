use chrono::{DateTime, Utc};
use patina_contracts::ApplicationId;
use sqlx::{AssertSqlSafe, FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    ClientRecord, GrantIdentity, KeyRing, NewTokens, REFRESH_LEASE, client_secret_aad,
    keys_open_any,
    revocations::{Orphan, queue_orphan},
    stored_auth_method, token_aad,
};
use crate::StoreError;

#[derive(FromRow)]
struct GrantRow {
    server_id: Uuid,
    tenant_id: String,
    actor_id: String,
    issuer: String,
    resource: String,
    token_generation: i32,
    key_id: Option<String>,
    sealed_access_token: Option<String>,
    sealed_refresh_token: Option<String>,
    client_kind: Option<String>,
    client_id: Option<String>,
    sealed_client_secret: Option<String>,
    token_endpoint_auth_method: Option<String>,
    client_generation: Option<i32>,
    access_expires_at: Option<DateTime<Utc>>,
}

/// A connection's current access token for a run, or what refreshing it needs.
pub enum ConnectionToken {
    Usable {
        generation: i32,
        token: Zeroizing<String>,
        expires_at: Option<DateTime<Utc>>,
    },
    /// The access token has expired or is about to; the caller refreshes it.
    NeedsRefresh(Box<RefreshTicket>),
    /// Another caller holds the refresh lease and the token has expired; ask again shortly.
    Refreshing,
    /// The connection cannot be used without the end user authorizing it again.
    Unusable,
}

/// What one refresh needs, held under the connection's refresh lease.
pub struct RefreshTicket {
    pub app: ApplicationId,
    pub connection_id: Uuid,
    pub issuer: String,
    pub resource: String,
    pub scopes: Vec<String>,
    pub client: ClientRecord,
    pub refresh_token: Option<Zeroizing<String>>,
    lease: Uuid,
    pub(in crate::gateway) generation: i32,
    grant: OwnedGrant,
}

struct OwnedGrant {
    server: Uuid,
    tenant: String,
    actor: String,
}

/// How close to expiry an access token is refreshed rather than used.
const EARLY_REFRESH: chrono::TimeDelta = chrono::TimeDelta::seconds(60);

/// Reads the access token of a run's connection, under the run's own scope. When it is
/// about to expire, takes the refresh lease so only one worker refreshes at a time.
///
/// # Errors
/// Returns an error if the database or sealing fails.
pub async fn connection_token(
    pool: &PgPool,
    app: ApplicationId,
    connection: Uuid,
) -> Result<ConnectionToken, StoreError> {
    let keys = KeyRing::required()?;
    let row: Option<GrantRow> = query_as(
        "SELECT c.server_id, c.tenant_id, c.actor_id, c.issuer, c.resource, c.token_generation, c.key_id,
                c.sealed_access_token, c.sealed_refresh_token, k.kind AS client_kind, k.client_id,
                k.sealed_client_secret, k.token_endpoint_auth_method,
                k.generation AS client_generation, c.access_expires_at
           FROM mcp_oauth_connection c
           JOIN mcp_server s ON (s.application_id, s.id) = (c.application_id, c.server_id)
           LEFT JOIN mcp_oauth_client k ON (k.application_id, k.server_id) = (c.application_id, c.server_id)
          WHERE c.application_id = $1 AND c.id = $2 AND c.status = 'active'
            AND (c.issuer, c.resource) = (s.oauth_issuer, s.oauth_resource)",
    )
    .bind(app.0)
    .bind(connection)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(ConnectionToken::Unusable);
    };
    let expires_at = row.access_expires_at;
    let grant = GrantIdentity {
        app,
        connection,
        server: row.server_id,
        tenant: &row.tenant_id,
        actor: &row.actor_id,
        issuer: &row.issuer,
        resource: &row.resource,
    };
    let key_id = row.key_id.as_deref().ok_or(StoreError::GatewaySecret)?;
    let fresh = expires_at.is_none_or(|expires| expires - EARLY_REFRESH > Utc::now());
    let usable = || -> Result<ConnectionToken, StoreError> {
        let sealed = row
            .sealed_access_token
            .as_deref()
            .ok_or(StoreError::GatewaySecret)?;
        let aad = token_aad(&grant, row.token_generation, "access");
        Ok(ConnectionToken::Usable {
            generation: row.token_generation,
            token: keys.open(key_id, sealed, &aad)?,
            expires_at,
        })
    };
    if fresh {
        return usable();
    }
    let lease = Uuid::now_v7();
    let taken: Option<Vec<String>> = query_scalar(
        "UPDATE mcp_oauth_connection
            SET refresh_lease_id = $3, refresh_until = clock_timestamp() + $5, refresh_sent_at = NULL
          WHERE application_id = $1 AND id = $2 AND status = 'active' AND token_generation = $4
            AND (refresh_lease_id IS NULL OR refresh_until < clock_timestamp())
      RETURNING granted_scopes",
    )
    .bind(app.0)
    .bind(connection)
    .bind(lease)
    .bind(row.token_generation)
    .bind(REFRESH_LEASE)
    .fetch_optional(pool)
    .await?;
    let Some(scopes) = taken else {
        // Another worker is refreshing; the current token still serves until it expires.
        if expires_at.is_some_and(|expires| expires > Utc::now()) {
            return usable();
        }
        return Ok(ConnectionToken::Refreshing);
    };
    let refresh_token = row
        .sealed_refresh_token
        .as_deref()
        .map(|sealed| {
            keys.open(
                key_id,
                sealed,
                &token_aad(&grant, row.token_generation, "refresh"),
            )
        })
        .transpose()?;
    let client = refresh_client(&keys, app, &row)?;
    Ok(ConnectionToken::NeedsRefresh(Box::new(RefreshTicket {
        app,
        connection_id: connection,
        issuer: row.issuer.clone(),
        resource: row.resource.clone(),
        scopes,
        client,
        refresh_token,
        lease,
        generation: row.token_generation,
        grant: OwnedGrant {
            server: row.server_id,
            tenant: row.tenant_id,
            actor: row.actor_id,
        },
    })))
}

fn refresh_client(
    keys: &KeyRing,
    app: ApplicationId,
    row: &GrantRow,
) -> Result<ClientRecord, StoreError> {
    let client_secret = match (&row.sealed_client_secret, row.client_generation) {
        (Some(sealed), Some(generation)) => Some(keys_open_any(
            keys,
            sealed,
            &client_secret_aad(app, row.server_id, generation),
        )?),
        _ => None,
    };
    let token_endpoint_auth_method = stored_auth_method(
        row.token_endpoint_auth_method.as_deref(),
        client_secret.is_some(),
    )?;
    Ok(ClientRecord {
        kind: row.client_kind.clone().unwrap_or_default(),
        client_id: row.client_id.clone().unwrap_or_default(),
        client_secret,
        token_endpoint_auth_method,
        generation: row.client_generation.unwrap_or_default(),
    })
}

/// Marks that the refresh request is about to be sent and renews the lease from now, so
/// the request, which the HTTP client bounds well inside the lease, ends before another
/// caller may take it. A transient failure after this keeps the lease until it expires, so
/// a refresh token the lost response may have rotated is not sent again at once; a later
/// retry that the provider refuses ends in `Revoked`.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn mark_refresh_sent(pool: &PgPool, ticket: &RefreshTicket) -> Result<bool, StoreError> {
    let marked = query(
        "UPDATE mcp_oauth_connection c
            SET refresh_sent_at = t.at, refresh_until = t.at + $4
           FROM (SELECT clock_timestamp() AS at) t
          WHERE c.application_id = $1 AND c.id = $2 AND c.refresh_lease_id = $3 AND c.refresh_until > t.at",
    )
    .bind(ticket.app.0)
    .bind(ticket.connection_id)
    .bind(ticket.lease)
    .bind(REFRESH_LEASE)
    .execute(pool)
    .await?;
    Ok(marked.rows_affected() == 1)
}

/// How a refresh ended.
pub enum RefreshResult<'a> {
    Refreshed(NewTokens<'a>),
    /// The provider refused the grant; the end user must authorize again.
    Revoked,
    /// The refresh failed in a way that may be temporary; the lease is released.
    Failed,
}

/// Records a refresh under its lease. Returns the new access token when stored.
///
/// # Errors
/// Returns an error if the database or sealing fails.
pub async fn finish_refresh(
    pool: &PgPool,
    ticket: &RefreshTicket,
    result: &RefreshResult<'_>,
) -> Result<Option<Zeroizing<String>>, StoreError> {
    let lease_owned =
        "application_id = $1 AND id = $2 AND refresh_lease_id = $3 AND token_generation = $4";
    match result {
        RefreshResult::Failed => {
            query(AssertSqlSafe(format!(
                "UPDATE mcp_oauth_connection SET refresh_lease_id = NULL, refresh_until = NULL,
                        refresh_sent_at = NULL WHERE {lease_owned} AND refresh_sent_at IS NULL"
            )))
            .bind(ticket.app.0)
            .bind(ticket.connection_id)
            .bind(ticket.lease)
            .bind(ticket.generation)
            .execute(pool)
            .await?;
            Ok(None)
        }
        RefreshResult::Revoked => {
            query(AssertSqlSafe(format!(
                "UPDATE mcp_oauth_connection SET status = 'reauthorization_required',
                        updated_at = clock_timestamp() WHERE {lease_owned}"
            )))
            .bind(ticket.app.0)
            .bind(ticket.connection_id)
            .bind(ticket.lease)
            .bind(ticket.generation)
            .execute(pool)
            .await?;
            Ok(None)
        }
        RefreshResult::Refreshed(tokens) => {
            let keys = KeyRing::required()?;
            let generation = ticket.generation + 1;
            let grant = GrantIdentity {
                app: ticket.app,
                connection: ticket.connection_id,
                server: ticket.grant.server,
                tenant: &ticket.grant.tenant,
                actor: &ticket.grant.actor,
                issuer: &ticket.issuer,
                resource: &ticket.resource,
            };
            let access = keys.seal(
                tokens.access_token,
                &token_aad(&grant, generation, "access"),
            )?;
            // A server that does not rotate the refresh token keeps the old one valid.
            let refresh = tokens
                .refresh_token
                .or(ticket.refresh_token.as_deref().map(String::as_str))
                .map(|token| keys.seal(token, &token_aad(&grant, generation, "refresh")))
                .transpose()?;
            let stored = query(AssertSqlSafe(format!(
                "UPDATE mcp_oauth_connection
                    SET token_generation = $5, key_id = $6, sealed_access_token = $7,
                        sealed_refresh_token = $8, access_expires_at = $9,
                        granted_scopes = CASE WHEN cardinality($10::text[]) > 0 THEN $10 ELSE granted_scopes END,
                        refresh_lease_id = NULL, refresh_until = NULL, refresh_sent_at = NULL,
                        updated_at = clock_timestamp()
                  WHERE {lease_owned} AND status = 'active'"
            )))
            .bind(ticket.app.0)
            .bind(ticket.connection_id)
            .bind(ticket.lease)
            .bind(ticket.generation)
            .bind(generation)
            .bind(keys.key_id())
            .bind(&access)
            .bind(&refresh)
            .bind(tokens.access_expires_at)
            .bind(tokens.granted_scopes)
            .execute(pool)
            .await?;
            if stored.rows_affected() == 1 {
                return Ok(Some(Zeroizing::new(tokens.access_token.to_owned())));
            }
            // The grant was retired or taken over while the request was out. A rotated refresh
            // token exists nowhere else, so it is revoked here; an unrotated one is still the
            // grant's own and is left to whatever retired it.
            let rotated = tokens.refresh_token.is_some_and(|new| {
                ticket.refresh_token.as_deref().map(String::as_str) != Some(new)
            });
            if rotated {
                let orphan = Orphan {
                    token_generation: generation,
                    access: Some(access),
                    refresh,
                };
                queue_orphan(pool, &keys, &grant, &ticket.client, &orphan).await?;
            }
            Ok(None)
        }
    }
}
