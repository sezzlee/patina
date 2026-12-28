use chrono::{DateTime, Utc};
use patina_contracts::ApplicationId;
use sqlx::{AssertSqlSafe, FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    CONFIRMATION_LIFETIME, ClientRecord, ConnectionOwner, GrantIdentity, KeyRing,
    client_secret_aad, code_aad, keys_open_any, secret_digest, stored_auth_method, token_aad,
    verifier_aad,
};
use crate::StoreError;

/// A consent attempt whose callback arrived, taken so it cannot be used again.
pub struct CallbackAttempt {
    pub app: ApplicationId,
    pub attempt: Uuid,
    pub connection_id: Uuid,
    pub server_id: Uuid,
    pub tenant: String,
    pub actor: String,
    pub issuer: String,
    pub issuer_in_callback: bool,
    pub resource: String,
    pub grant_generation: i32,
    pub scopes: Vec<String>,
    pub client: ClientRecord,
    pub pkce_verifier: Zeroizing<String>,
    pub return_uri: String,
    pub client_state: Option<String>,
}

#[derive(FromRow)]
struct AttemptRow {
    application_id: Uuid,
    attempt: Uuid,
    connection_id: Uuid,
    server_id: Uuid,
    tenant_id: String,
    actor_id: String,
    issuer: String,
    issuer_in_callback: bool,
    resource: String,
    grant_generation: i32,
    scopes: Vec<String>,
    sealed_pkce_verifier: String,
    key_id: String,
    return_uri: String,
    client_state: Option<String>,
    client_kind: String,
    client_id: String,
    sealed_client_secret: Option<String>,
    token_endpoint_auth_method: Option<String>,
    client_generation: i32,
    sealed_code: Option<String>,
}

/// The attempt `taken` returns, with its connection still on the same grant and its
/// server still on the same target.
const ATTEMPT: &str = "
         SELECT t.application_id, t.id AS attempt, c.id AS connection_id, c.server_id, c.tenant_id,
                c.actor_id, s.oauth_issuer AS issuer, s.oauth_issuer_in_callback AS issuer_in_callback,
                s.oauth_resource AS resource, c.grant_generation,
                t.scopes, t.sealed_pkce_verifier, t.key_id, r.uri AS return_uri, t.client_state,
                k.kind AS client_kind, k.client_id, k.sealed_client_secret,
                k.token_endpoint_auth_method, k.generation AS client_generation,
                t.sealed_code
           FROM taken t
           JOIN mcp_oauth_connection c ON (c.application_id, c.id) = (t.application_id, t.connection_id)
           JOIN mcp_server s ON (s.application_id, s.id) = (c.application_id, c.server_id)
           JOIN mcp_oauth_client k ON (k.application_id, k.server_id) = (c.application_id, c.server_id)
           JOIN mcp_oauth_return_uri r ON (r.application_id, r.id) = (t.application_id, t.return_uri_id)
          WHERE c.grant_generation = t.grant_generation
            AND c.status IN ('pending', 'active', 'reauthorization_required')
            AND s.enabled AND s.oauth_issuer IS NOT NULL";

/// Takes the attempt a callback `state` belongs to, once. `None` if the state is unknown,
/// already used, expired, or its grant was retired since.
///
/// # Errors
/// Returns an error if the database or sealing fails.
pub async fn take_callback(
    pool: &PgPool,
    state: &str,
) -> Result<Option<CallbackAttempt>, StoreError> {
    let keys = KeyRing::required()?;
    let row: Option<AttemptRow> = query_as(AssertSqlSafe(format!(
        "WITH taken AS (
             UPDATE mcp_oauth_state SET callback_used_at = clock_timestamp()
              WHERE state_digest = $1 AND ticket_used_at IS NOT NULL AND callback_used_at IS NULL
                AND expires_at > clock_timestamp()
          RETURNING application_id, id, connection_id, grant_generation, return_uri_id, client_state,
                    scopes, sealed_pkce_verifier, key_id, NULL::text AS sealed_code
         ) {ATTEMPT}"
    )))
    .bind(&secret_digest(state)[..])
    .fetch_optional(pool)
    .await?;
    row.map(|row| opened(&keys, row).map(|(attempt, _)| attempt))
        .transpose()
}

fn opened(
    keys: &KeyRing,
    row: AttemptRow,
) -> Result<(CallbackAttempt, Option<Zeroizing<String>>), StoreError> {
    let app = ApplicationId(row.application_id);
    let pkce_verifier = keys.open(
        &row.key_id,
        &row.sealed_pkce_verifier,
        &verifier_aad(app, row.attempt, row.connection_id),
    )?;
    let code = row
        .sealed_code
        .map(|sealed| {
            keys.open(
                &row.key_id,
                &sealed,
                &code_aad(app, row.attempt, row.connection_id),
            )
        })
        .transpose()?;
    let client_secret = row
        .sealed_client_secret
        .map(|sealed| {
            keys_open_any(
                keys,
                &sealed,
                &client_secret_aad(app, row.server_id, row.client_generation),
            )
        })
        .transpose()?;
    let token_endpoint_auth_method = stored_auth_method(
        row.token_endpoint_auth_method.as_deref(),
        client_secret.is_some(),
    )?;
    let attempt = CallbackAttempt {
        app,
        attempt: row.attempt,
        connection_id: row.connection_id,
        server_id: row.server_id,
        tenant: row.tenant_id,
        actor: row.actor_id,
        issuer: row.issuer,
        issuer_in_callback: row.issuer_in_callback,
        resource: row.resource,
        grant_generation: row.grant_generation,
        scopes: row.scopes,
        client: ClientRecord {
            kind: row.client_kind,
            client_id: row.client_id,
            client_secret,
            token_endpoint_auth_method,
            generation: row.client_generation,
        },
        pkce_verifier,
        return_uri: row.return_uri,
        client_state: row.client_state,
    };
    Ok((attempt, code))
}

/// Keeps the authorization code of a verified callback until the application confirms it
/// with `confirmation`, for at most `CONFIRMATION_LIFETIME`. `false` if the attempt has
/// expired since.
///
/// # Errors
/// Returns an error if the database or sealing fails.
pub async fn hold_code(
    pool: &PgPool,
    attempt: &CallbackAttempt,
    code: &str,
    confirmation: &str,
) -> Result<bool, StoreError> {
    let keys = KeyRing::required()?;
    let sealed = keys.seal(
        code,
        &code_aad(attempt.app, attempt.attempt, attempt.connection_id),
    )?;
    let held = query(
        "UPDATE mcp_oauth_state
            SET confirmation_digest = $3, sealed_code = $4, key_id = $5,
                sealed_pkce_verifier = $6,
                expires_at = LEAST(expires_at, clock_timestamp() + $7)
          WHERE application_id = $1 AND id = $2 AND callback_used_at IS NOT NULL
            AND confirmation_digest IS NULL AND expires_at > clock_timestamp()",
    )
    .bind(attempt.app.0)
    .bind(attempt.attempt)
    .bind(&secret_digest(confirmation)[..])
    .bind(sealed)
    .bind(keys.key_id())
    .bind(keys.seal(
        &attempt.pkce_verifier,
        &verifier_aad(attempt.app, attempt.attempt, attempt.connection_id),
    )?)
    .bind(CONFIRMATION_LIFETIME)
    .execute(pool)
    .await?;
    Ok(held.rows_affected() == 1)
}

/// Takes a held authorization code once, for the end user the connection belongs to.
/// `None` if the confirmation is unknown, used, expired, another user's, or its grant was
/// retired since.
///
/// # Errors
/// Returns an error if the database or sealing fails.
pub async fn take_confirmation(
    pool: &PgPool,
    owner: ConnectionOwner<'_>,
    connection: Uuid,
    confirmation: &str,
) -> Result<Option<(CallbackAttempt, Zeroizing<String>)>, StoreError> {
    let keys = KeyRing::required()?;
    let row: Option<AttemptRow> = query_as(AssertSqlSafe(format!(
        "WITH held AS (
             SELECT a.application_id, a.id, a.sealed_code
               FROM mcp_oauth_state a
               JOIN mcp_oauth_connection c ON (c.application_id, c.id) = (a.application_id, a.connection_id)
              WHERE a.confirmation_digest = $1 AND a.application_id = $2 AND a.connection_id = $3
                AND c.tenant_id = $4 AND c.actor_id = $5
                AND a.confirmed_at IS NULL AND a.expires_at > clock_timestamp()
                FOR UPDATE OF a
         ), taken AS (
             UPDATE mcp_oauth_state a SET confirmed_at = clock_timestamp(), sealed_code = NULL
               FROM held h
              WHERE (a.application_id, a.id) = (h.application_id, h.id)
          RETURNING a.application_id, a.id, a.connection_id, a.grant_generation, a.return_uri_id,
                    a.client_state, a.scopes, a.sealed_pkce_verifier, a.key_id, h.sealed_code
         ) {ATTEMPT}"
    )))
    .bind(&secret_digest(confirmation)[..])
    .bind(owner.app.0)
    .bind(connection)
    .bind(owner.tenant)
    .bind(owner.actor)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let (attempt, code) = opened(&keys, row)?;
    Ok(code.map(|code| (attempt, code)))
}

/// Tokens from an authorization server, ready to be sealed.
pub struct NewTokens<'a> {
    pub access_token: &'a str,
    pub refresh_token: Option<&'a str>,
    pub access_expires_at: Option<DateTime<Utc>>,
    pub granted_scopes: &'a [String],
}

/// Activates the connection a callback completed. `false` if the grant moved on while
/// the code was exchanged, in which case nothing is stored.
///
/// # Errors
/// Returns an error if the database or sealing fails.
pub async fn complete_connect(
    pool: &PgPool,
    attempt: &CallbackAttempt,
    tokens: &NewTokens<'_>,
) -> Result<bool, StoreError> {
    let keys = KeyRing::required()?;
    let mut tx = pool.begin().await?;
    let generation: Option<i32> = query_scalar(
        "SELECT c.token_generation + 1 FROM mcp_oauth_connection c
           JOIN mcp_server s ON (s.application_id, s.id) = (c.application_id, c.server_id)
          WHERE c.application_id = $1 AND c.id = $2 AND c.grant_generation = $3
            AND c.status IN ('pending', 'active', 'reauthorization_required')
            AND s.enabled AND (s.oauth_issuer, s.oauth_resource) = ($4, $5)
          FOR UPDATE OF c FOR SHARE OF s",
    )
    .bind(attempt.app.0)
    .bind(attempt.connection_id)
    .bind(attempt.grant_generation)
    .bind(&attempt.issuer)
    .bind(&attempt.resource)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(generation) = generation else {
        return Ok(false);
    };
    // Starting another attempt deletes this one's state under the same connection lock, so
    // an attempt the end user has since replaced cannot install its grant. Read in its own
    // statement, after the lock, so the check sees what a replacing attempt committed.
    let current: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM mcp_oauth_state WHERE application_id = $1 AND id = $2)",
    )
    .bind(attempt.app.0)
    .bind(attempt.attempt)
    .fetch_one(&mut *tx)
    .await?;
    if !current {
        return Ok(false);
    }
    let grant = GrantIdentity {
        app: attempt.app,
        connection: attempt.connection_id,
        server: attempt.server_id,
        tenant: &attempt.tenant,
        actor: &attempt.actor,
        issuer: &attempt.issuer,
        resource: &attempt.resource,
    };
    let access = keys.seal(
        tokens.access_token,
        &token_aad(&grant, generation, "access"),
    )?;
    let refresh = tokens
        .refresh_token
        .map(|token| keys.seal(token, &token_aad(&grant, generation, "refresh")))
        .transpose()?;
    query(
        "UPDATE mcp_oauth_connection
            SET status = 'active', issuer = $3, resource = $4, token_generation = $5, key_id = $6,
                grant_generation = grant_generation + 1,
                sealed_access_token = $7, sealed_refresh_token = $8, access_expires_at = $9,
                granted_scopes = $10, refresh_lease_id = NULL, refresh_until = NULL,
                refresh_sent_at = NULL, updated_at = clock_timestamp()
          WHERE application_id = $1 AND id = $2",
    )
    .bind(attempt.app.0)
    .bind(attempt.connection_id)
    .bind(&attempt.issuer)
    .bind(&attempt.resource)
    .bind(generation)
    .bind(keys.key_id())
    .bind(access)
    .bind(refresh)
    .bind(tokens.access_expires_at)
    .bind(tokens.granted_scopes)
    .execute(&mut *tx)
    .await?;
    // The new grant may belong to another upstream account, so standing tool choices made
    // under the previous one do not carry over. Its new generation also stops another attempt
    // already underway for this connection from replacing it.
    query("DELETE FROM mcp_tool_permission WHERE application_id = $1 AND connection_id = $2")
        .bind(attempt.app.0)
        .bind(attempt.connection_id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}
