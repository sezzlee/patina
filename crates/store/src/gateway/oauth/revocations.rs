use patina_contracts::ApplicationId;
use sqlx::{FromRow, PgPool, query, query_as};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    CallbackAttempt, ClientRecord, GrantIdentity, KeyRing, client_secret_aad, keys_open_any,
    stored_auth_method, token_aad,
};
use crate::StoreError;

/// Retries before a revocation is given up; the waits between them grow from a minute to
/// six hours, so the last one is about eleven hours after the grant was retired.
const REVOCATION_ATTEMPTS: i32 = 6;

/// Queues tokens a consent obtained but could not store, so they are revoked like any other
/// retired grant. They are sealed under token generation 0, which no stored grant uses, and
/// queued with the client the consent used, which may since have been removed or replaced.
///
/// # Errors
/// Returns an error if the database or sealing fails.
pub async fn abandon_tokens(
    pool: &PgPool,
    attempt: &CallbackAttempt,
    access_token: &str,
    refresh_token: Option<&str>,
) -> Result<(), StoreError> {
    let keys = KeyRing::required()?;
    let grant = GrantIdentity {
        app: attempt.app,
        connection: attempt.connection_id,
        server: attempt.server_id,
        tenant: &attempt.tenant,
        actor: &attempt.actor,
        issuer: &attempt.issuer,
        resource: &attempt.resource,
    };
    let orphan = Orphan {
        token_generation: 0,
        access: Some(keys.seal(access_token, &token_aad(&grant, 0, "access"))?),
        refresh: refresh_token
            .map(|token| keys.seal(token, &token_aad(&grant, 0, "refresh")))
            .transpose()?,
    };
    queue_orphan(pool, &keys, &grant, &attempt.client, &orphan).await
}

/// Tokens Router obtained and sealed but could not store.
pub(super) struct Orphan {
    pub(super) token_generation: i32,
    pub(super) access: Option<String>,
    pub(super) refresh: Option<String>,
}

/// Queues an orphan for revocation with a snapshot of the client that obtained it, so it
/// does not depend on the server's current configuration.
pub(super) async fn queue_orphan(
    pool: &PgPool,
    keys: &KeyRing,
    grant: &GrantIdentity<'_>,
    client: &ClientRecord,
    orphan: &Orphan,
) -> Result<(), StoreError> {
    let client_secret = client
        .client_secret
        .as_deref()
        .map(|secret| {
            keys.seal(
                secret,
                &client_secret_aad(grant.app, grant.server, client.generation),
            )
        })
        .transpose()?;
    query(
        "INSERT INTO mcp_oauth_revocation
                (application_id, connection_id, server_id, tenant_id, actor_id, issuer, resource,
                 token_generation, key_id, sealed_access_token, sealed_refresh_token, client_kind,
                 client_id, sealed_client_secret, client_generation, token_endpoint_auth_method)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)",
    )
    .bind(grant.app.0)
    .bind(grant.connection)
    .bind(grant.server)
    .bind(grant.tenant)
    .bind(grant.actor)
    .bind(grant.issuer)
    .bind(grant.resource)
    .bind(orphan.token_generation)
    .bind(keys.key_id())
    .bind(orphan.access.as_deref())
    .bind(orphan.refresh.as_deref())
    .bind(&client.kind)
    .bind(&client.client_id)
    .bind(client_secret)
    .bind(client.generation)
    .bind(client.token_endpoint_auth_method.as_str())
    .execute(pool)
    .await?;
    Ok(())
}

/// A retired grant claimed for one revocation attempt, its token and client opened.
pub struct DueRevocation {
    pub app: ApplicationId,
    pub id: Uuid,
    pub connection_id: Uuid,
    pub issuer: String,
    pub client: ClientRecord,
    pub token: Zeroizing<String>,
    pub is_refresh_token: bool,
    attempts: i32,
}

#[derive(FromRow)]
struct RevocationRow {
    application_id: Uuid,
    id: Uuid,
    connection_id: Uuid,
    server_id: Uuid,
    tenant_id: String,
    actor_id: String,
    issuer: String,
    resource: String,
    token_generation: i32,
    key_id: String,
    sealed_access_token: Option<String>,
    sealed_refresh_token: Option<String>,
    client_kind: String,
    client_id: String,
    sealed_client_secret: Option<String>,
    token_endpoint_auth_method: Option<String>,
    client_generation: i32,
    attempts: i32,
}

/// Claims retired grants that are due and pushes their next attempt back, so another
/// worker does not try them at the same time. A grant that no configured key opens any
/// more can never be revoked and is dropped here.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn due_revocations(
    pool: &PgPool,
    application: Option<ApplicationId>,
    limit: u32,
) -> Result<Vec<DueRevocation>, StoreError> {
    let Some(keys) = KeyRing::configured().ok().flatten() else {
        return Ok(Vec::new());
    };
    let rows: Vec<RevocationRow> = query_as(
        "UPDATE mcp_oauth_revocation r
            SET attempts = r.attempts + 1,
                next_attempt_at = clock_timestamp()
                    + least(interval '1 minute' * power(4, r.attempts), interval '6 hours')
           FROM (SELECT application_id, id FROM mcp_oauth_revocation
                  WHERE ($1::uuid IS NULL OR application_id = $1)
                    AND next_attempt_at <= clock_timestamp()
                  ORDER BY next_attempt_at LIMIT $2 FOR UPDATE SKIP LOCKED) due
          WHERE (r.application_id, r.id) = (due.application_id, due.id)
      RETURNING r.application_id, r.id, r.connection_id, r.server_id, r.tenant_id, r.actor_id,
                r.issuer, r.resource, r.token_generation, r.key_id, r.sealed_access_token,
                r.sealed_refresh_token, r.client_kind, r.client_id, r.sealed_client_secret,
                r.token_endpoint_auth_method, r.client_generation, r.attempts",
    )
    .bind(application.map(|app| app.0))
    .bind(i64::from(limit))
    .fetch_all(pool)
    .await?;
    let mut due = Vec::with_capacity(rows.len());
    for row in rows {
        let app = ApplicationId(row.application_id);
        let Some((token, is_refresh_token, client_secret)) = open_revocation(&keys, &row) else {
            tracing::warn!(connection_id = %row.connection_id, "a retired MCP grant no longer opens and cannot be revoked");
            delete_revocation(pool, app, row.id).await?;
            continue;
        };
        let Ok(token_endpoint_auth_method) = stored_auth_method(
            row.token_endpoint_auth_method.as_deref(),
            client_secret.is_some(),
        ) else {
            tracing::warn!(connection_id = %row.connection_id, "a retired MCP grant has an unknown client auth method");
            delete_revocation(pool, app, row.id).await?;
            continue;
        };
        due.push(DueRevocation {
            app,
            id: row.id,
            connection_id: row.connection_id,
            issuer: row.issuer,
            client: ClientRecord {
                kind: row.client_kind,
                client_id: row.client_id,
                client_secret,
                token_endpoint_auth_method,
                generation: row.client_generation,
            },
            token,
            is_refresh_token,
            attempts: row.attempts,
        });
    }
    Ok(due)
}

/// The refresh token if there is one, since revoking it ends the access tokens issued
/// from it as well; otherwise the access token.
fn open_revocation(
    keys: &KeyRing,
    row: &RevocationRow,
) -> Option<(Zeroizing<String>, bool, Option<Zeroizing<String>>)> {
    let app = ApplicationId(row.application_id);
    let grant = GrantIdentity {
        app,
        connection: row.connection_id,
        server: row.server_id,
        tenant: &row.tenant_id,
        actor: &row.actor_id,
        issuer: &row.issuer,
        resource: &row.resource,
    };
    let (sealed, kind) = match (&row.sealed_refresh_token, &row.sealed_access_token) {
        (Some(sealed), _) => (sealed, "refresh"),
        (None, Some(sealed)) => (sealed, "access"),
        (None, None) => return None,
    };
    let token = keys
        .open(
            &row.key_id,
            sealed,
            &token_aad(&grant, row.token_generation, kind),
        )
        .ok()?;
    let client_secret = if let Some(sealed) = &row.sealed_client_secret {
        let aad = client_secret_aad(app, row.server_id, row.client_generation);
        Some(keys_open_any(keys, sealed, &aad).ok()?)
    } else {
        None
    };
    Some((token, kind == "refresh", client_secret))
}

/// Records one attempt's result: a revoked grant is forgotten, and so is one whose
/// attempts have run out. Returns whether the grant was given up unrevoked.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn settle_revocation(
    pool: &PgPool,
    due: &DueRevocation,
    revoked: bool,
) -> Result<bool, StoreError> {
    if revoked {
        delete_revocation(pool, due.app, due.id).await?;
        return Ok(false);
    }
    if due.attempts >= REVOCATION_ATTEMPTS {
        delete_revocation(pool, due.app, due.id).await?;
        return Ok(true);
    }
    Ok(false)
}

async fn delete_revocation(pool: &PgPool, app: ApplicationId, id: Uuid) -> Result<(), StoreError> {
    query("DELETE FROM mcp_oauth_revocation WHERE application_id = $1 AND id = $2")
        .bind(app.0)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}
