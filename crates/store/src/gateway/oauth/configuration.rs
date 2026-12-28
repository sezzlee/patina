use chrono::{DateTime, Utc};
use patina_contracts::ApplicationId;
use patina_tools::mcp::oauth::TokenEndpointAuthMethod;
use serde::Serialize;
use sqlx::{FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::{KeyRing, client_secret_aad};
use crate::StoreError;

/// The verified authorization target of a server, found by discovery in the API.
pub struct OAuthTarget<'a> {
    pub issuer: &'a str,
    pub resource: &'a str,
    pub scopes: &'a [String],
    pub issuer_in_callback: bool,
}

/// How Router identifies itself to the server's authorization server.
pub enum OAuthClient<'a> {
    Preregistered {
        client_id: &'a str,
        client_secret: Option<&'a str>,
        token_endpoint_auth_method: TokenEndpointAuthMethod,
    },
    MetadataDocument {
        client_id: &'a str,
    },
    /// A client Router just registered at the issuer.
    Dynamic {
        client_id: &'a str,
        client_secret: Option<&'a str>,
        token_endpoint_auth_method: TokenEndpointAuthMethod,
        secret_expires_at: Option<DateTime<Utc>>,
    },
    /// The client Router registered earlier at the same issuer, kept as it is.
    KeepDynamic {
        client_id: &'a str,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum OAuthWrite {
    Saved,
    NotFound,
    /// The server's URL no longer matches the protected resource that was discovered for it.
    ServerChanged,
    /// The registered client to keep was replaced, or its issuer changed, in the meantime.
    ClientChanged,
    /// Router has no OAuth key, so it could not keep a client secret or tokens.
    NoKey,
}

/// Turns on Router-managed OAuth for a registered server with its verified target and
/// client. A changed issuer or resource retires the grants made against the old one.
///
/// # Errors
/// Returns an error if the database or sealing fails.
pub async fn configure_server(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
    target: &OAuthTarget<'_>,
    client: &OAuthClient<'_>,
) -> Result<OAuthWrite, StoreError> {
    let mut tx = pool.begin().await?;
    let outcome = configure_locked(&mut tx, app, server, target, client).await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn configure_locked(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    app: ApplicationId,
    server: Uuid,
    target: &OAuthTarget<'_>,
    client: &OAuthClient<'_>,
) -> Result<OAuthWrite, StoreError> {
    let Some(keys) = KeyRing::configured()? else {
        return Ok(OAuthWrite::NoKey);
    };
    let found: Option<(String, Option<String>, bool)> = query_as(
        "SELECT url, oauth_issuer, oauth_issuer_in_callback FROM mcp_server
          WHERE application_id = $1 AND id = $2 FOR NO KEY UPDATE",
    )
    .bind(app.0)
    .bind(server)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((url, issuer, old_issuer_in_callback)) = found else {
        return Ok(OAuthWrite::NotFound);
    };
    // Discovery ran against the URL read before it; a URL changed since would bind tokens
    // for one resource to another server.
    if !super::external::same_resource(target.resource, &url) {
        return Ok(OAuthWrite::ServerChanged);
    }
    let previous: Option<(i32, String, String)> = query_as(
        "SELECT generation, kind, client_id FROM mcp_oauth_client
          WHERE application_id = $1 AND server_id = $2 FOR UPDATE",
    )
    .bind(app.0)
    .bind(server)
    .fetch_optional(&mut **tx)
    .await?;
    let (kind, client_id, secret, auth_method, secret_expires_at) = client_fields(client);
    let same_client = previous
        .as_ref()
        .is_some_and(|(_, old_kind, old_id)| old_kind == kind && old_id == client_id);
    // A registration belongs to the issuer and redirect URI mode it was made under.
    let keep = matches!(client, OAuthClient::KeepDynamic { .. });
    if keep
        && !(same_client
            && issuer.as_deref() == Some(target.issuer)
            && old_issuer_in_callback == target.issuer_in_callback)
    {
        return Ok(OAuthWrite::ClientChanged);
    }
    let found: Option<Uuid> = query_scalar(
        "UPDATE mcp_server
            SET oauth_issuer = $3, oauth_resource = $4, oauth_scopes = $5,
                oauth_issuer_in_callback = $6,
                auth_modes = CASE WHEN 'oauth_connection' = ANY (auth_modes) THEN auth_modes
                                  ELSE auth_modes || 'oauth_connection'::text END,
                updated_at = clock_timestamp()
          WHERE application_id = $1 AND id = $2
      RETURNING id",
    )
    .bind(app.0)
    .bind(server)
    .bind(target.issuer)
    .bind(target.resource)
    .bind(target.scopes)
    .bind(target.issuer_in_callback)
    .fetch_optional(&mut **tx)
    .await?;
    if found.is_none() {
        return Ok(OAuthWrite::NotFound);
    }
    // Tokens and refresh tokens belong to the client that obtained them, so a different
    // client retires every grant and consent in flight; a new secret for the same client
    // retires only pending ones. Retired grants are queued for revocation with the client
    // still stored, which is the one that obtained them.
    query(
        "UPDATE mcp_oauth_connection
            SET status = 'reauthorization_required', grant_generation = grant_generation + 1
          WHERE application_id = $1 AND server_id = $2
            AND (status = 'pending' OR (NOT $3 AND status IN ('active', 'reauthorization_required')))",
    )
    .bind(app.0)
    .bind(server)
    .bind(same_client)
    .execute(&mut **tx)
    .await?;
    if !keep {
        let generation = previous
            .as_ref()
            .map_or(1, |(generation, ..)| generation + 1);
        let sealed = secret
            .map(|secret| keys.seal(secret, &client_secret_aad(app, server, generation)))
            .transpose()?;
        let row = ClientRow {
            kind,
            client_id,
            sealed_secret: sealed.as_deref(),
            token_endpoint_auth_method: auth_method.as_str(),
            secret_expires_at,
            generation,
        };
        save_client(tx, app, server, &row).await?;
    }

    Ok(OAuthWrite::Saved)
}

struct ClientRow<'a> {
    kind: &'a str,
    client_id: &'a str,
    sealed_secret: Option<&'a str>,
    token_endpoint_auth_method: &'a str,
    secret_expires_at: Option<DateTime<Utc>>,
    generation: i32,
}

fn client_fields<'a>(
    client: &'a OAuthClient<'a>,
) -> (
    &'static str,
    &'a str,
    Option<&'a str>,
    TokenEndpointAuthMethod,
    Option<DateTime<Utc>>,
) {
    match client {
        OAuthClient::Preregistered {
            client_id,
            client_secret,
            token_endpoint_auth_method,
        } => (
            "preregistered",
            *client_id,
            *client_secret,
            *token_endpoint_auth_method,
            None,
        ),
        OAuthClient::MetadataDocument { client_id } => (
            "metadata_document",
            *client_id,
            None,
            TokenEndpointAuthMethod::None,
            None,
        ),
        OAuthClient::Dynamic {
            client_id,
            client_secret,
            token_endpoint_auth_method,
            secret_expires_at,
        } => (
            "dynamic",
            *client_id,
            *client_secret,
            *token_endpoint_auth_method,
            *secret_expires_at,
        ),
        OAuthClient::KeepDynamic { client_id } => (
            "dynamic",
            *client_id,
            None,
            TokenEndpointAuthMethod::None,
            None,
        ),
    }
}

async fn save_client(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    app: ApplicationId,
    server: Uuid,
    row: &ClientRow<'_>,
) -> Result<(), StoreError> {
    query(
        "INSERT INTO mcp_oauth_client (application_id, server_id, kind, client_id,
                sealed_client_secret, token_endpoint_auth_method, client_secret_expires_at,
                generation)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         ON CONFLICT (application_id, server_id) DO UPDATE
            SET kind = EXCLUDED.kind, client_id = EXCLUDED.client_id,
                sealed_client_secret = EXCLUDED.sealed_client_secret,
                token_endpoint_auth_method = EXCLUDED.token_endpoint_auth_method,
                client_secret_expires_at = EXCLUDED.client_secret_expires_at,
                generation = EXCLUDED.generation, updated_at = clock_timestamp()",
    )
    .bind(app.0)
    .bind(server)
    .bind(row.kind)
    .bind(row.client_id)
    .bind(row.sealed_secret)
    .bind(row.token_endpoint_auth_method)
    .bind(row.secret_expires_at)
    .bind(row.generation)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The client Router registered for a server at `issuer` under the same callback mode, unless
/// its secret expires within a day: configuring the server again keeps it, so end users' grants
/// survive.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn reusable_registration(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
    issuer: &str,
    issuer_in_callback: bool,
) -> Result<Option<String>, StoreError> {
    Ok(query_scalar(
        "SELECT c.client_id FROM mcp_oauth_client c
           JOIN mcp_server s ON (s.application_id, s.id) = (c.application_id, c.server_id)
          WHERE c.application_id = $1 AND c.server_id = $2 AND c.kind = 'dynamic'
            AND s.oauth_issuer = $3 AND s.oauth_issuer_in_callback = $4
            AND (c.client_secret_expires_at IS NULL
                 OR c.client_secret_expires_at > clock_timestamp() + interval '1 day')",
    )
    .bind(app.0)
    .bind(server)
    .bind(issuer)
    .bind(issuer_in_callback)
    .fetch_optional(pool)
    .await?)
}

/// The OAuth settings of a server, without the client secret.
#[derive(Debug, FromRow, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ServerOAuth {
    pub issuer: String,
    pub resource: String,
    pub scopes: Vec<String>,
    /// `preregistered`, `metadata_document`, or `dynamic` for a client Router registered itself.
    pub client_kind: String,
    pub client_id: String,
    pub has_client_secret: bool,
    /// When a registered client's secret stops working; configure the server again before then.
    #[cfg_attr(feature = "utoipa", schema(value_type = Option<String>, format = DateTime))]
    pub client_secret_expires_at: Option<DateTime<Utc>>,
    /// The redirect URI to register at the authorization server for this server's client.
    #[sqlx(skip)]
    pub redirect_uri: Option<String>,
    /// Whether the authorization server advertises RFC 9207 `iss` callback parameter support.
    pub issuer_in_callback: bool,
}

/// # Errors
/// Returns an error if the database fails.
pub async fn server_oauth(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
) -> Result<Option<ServerOAuth>, StoreError> {
    Ok(query_as(
        "SELECT s.oauth_issuer AS issuer, s.oauth_resource AS resource, s.oauth_scopes AS scopes,
                s.oauth_issuer_in_callback AS issuer_in_callback,
                c.kind AS client_kind, c.client_id, c.sealed_client_secret IS NOT NULL AS has_client_secret,
                c.client_secret_expires_at
           FROM mcp_server s
           JOIN mcp_oauth_client c ON (c.application_id, c.server_id) = (s.application_id, s.id)
          WHERE s.application_id = $1 AND s.id = $2 AND s.oauth_issuer IS NOT NULL",
    )
    .bind(app.0)
    .bind(server)
    .fetch_optional(pool)
    .await?)
}

#[derive(Debug, PartialEq, Eq)]
pub enum OAuthRemoval {
    Removed,
    NotFound,
    /// OAuth is the server's only mode; the operator deletes or disables it instead.
    OnlyMode,
}

/// Turns Router-managed OAuth off for a server and retires every grant on it.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn remove_server_oauth(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
) -> Result<OAuthRemoval, StoreError> {
    let mut tx = pool.begin().await?;
    let modes: Option<Vec<String>> = query_scalar(
        "SELECT auth_modes FROM mcp_server
          WHERE application_id = $1 AND id = $2 AND oauth_issuer IS NOT NULL FOR UPDATE",
    )
    .bind(app.0)
    .bind(server)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(modes) = modes else {
        return Ok(OAuthRemoval::NotFound);
    };
    if !modes.iter().any(|mode| mode != "oauth_connection") {
        return Ok(OAuthRemoval::OnlyMode);
    }
    query(
        "UPDATE mcp_server
            SET auth_modes = array_remove(auth_modes, 'oauth_connection'),
                oauth_issuer = NULL, oauth_resource = NULL, oauth_scopes = '{}',
                oauth_issuer_in_callback = true,
                updated_at = clock_timestamp()
          WHERE application_id = $1 AND id = $2",
    )
    .bind(app.0)
    .bind(server)
    .execute(&mut *tx)
    .await?;
    retire_server_client(&mut tx, app, server).await?;
    tx.commit().await?;
    Ok(OAuthRemoval::Removed)
}

pub(crate) async fn retire_server_client(
    tx: &mut sqlx::PgConnection,
    app: ApplicationId,
    server: Uuid,
) -> Result<(), StoreError> {
    // The disconnect trigger queues revocation with the client that obtained the grant.
    query(
        "UPDATE mcp_oauth_connection SET status = 'disconnected'
          WHERE application_id = $1 AND server_id = $2 AND status <> 'disconnected'",
    )
    .bind(app.0)
    .bind(server)
    .execute(&mut *tx)
    .await?;
    query("DELETE FROM mcp_oauth_client WHERE application_id = $1 AND server_id = $2")
        .bind(app.0)
        .bind(server)
        .execute(&mut *tx)
        .await?;
    Ok(())
}
