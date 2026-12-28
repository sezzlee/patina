// file-length-exemption: OAuth consent, refresh and revocation share the sealed grant identity and key ring.
//! Router-managed OAuth grants that let an end user connect their own account on an
//! external MCP server once. This module only stores and seals; the API
//! and the worker do the network work with `patina_tools::mcp::oauth`.

use chrono::{DateTime, Utc};
use patina_contracts::ApplicationId;
use patina_tools::mcp::oauth::TokenEndpointAuthMethod;
use serde::Serialize;
use sha2::{Digest as _, Sha256};
use sqlx::{AssertSqlSafe, FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::GrantKey;
use crate::StoreError;

const KEY: &str = "MCP_OAUTH_KEY_HEX";
const KEY_ID: &str = "MCP_OAUTH_KEY_ID";
const PREVIOUS_KEY: &str = "MCP_OAUTH_PREVIOUS_KEY_HEX";
const PREVIOUS_KEY_ID: &str = "MCP_OAUTH_PREVIOUS_KEY_ID";

/// How long a consent attempt stays usable, from connect to callback.
pub const ATTEMPT_LIFETIME: chrono::TimeDelta = chrono::TimeDelta::minutes(10);
/// How long one worker may hold a connection's refresh before another may take it.
/// How long the application has to confirm an authorization its end user approved.
pub const CONFIRMATION_LIFETIME: chrono::TimeDelta = chrono::TimeDelta::minutes(2);
pub const REFRESH_LEASE: chrono::TimeDelta = chrono::TimeDelta::seconds(30);

/// The OAuth key ring: the key new secrets are sealed with, and the one before it so
/// rows sealed before a rotation still open.
pub(super) struct KeyRing {
    current: (String, GrantKey),
    previous: Option<(String, GrantKey)>,
}

impl KeyRing {
    pub(super) fn configured() -> Result<Option<Self>, StoreError> {
        let Some(current) = keyed(KEY, KEY_ID)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            current,
            previous: keyed(PREVIOUS_KEY, PREVIOUS_KEY_ID)?,
        }))
    }

    pub(super) fn required() -> Result<Self, StoreError> {
        Self::configured()?.ok_or(StoreError::GatewaySecret)
    }

    pub(super) fn seal(&self, secret: &str, aad: &str) -> Result<String, StoreError> {
        self.current.1.seal(secret, aad.as_bytes())
    }

    pub(super) fn key_id(&self) -> &str {
        &self.current.0
    }

    pub(super) fn open(
        &self,
        key_id: &str,
        sealed: &str,
        aad: &str,
    ) -> Result<Zeroizing<String>, StoreError> {
        let key = [Some(&self.current), self.previous.as_ref()]
            .into_iter()
            .flatten()
            .find(|(id, _)| id == key_id)
            .ok_or(StoreError::GatewaySecret)?;
        key.1.open(sealed, aad.as_bytes())
    }
}

fn keyed(key: &str, id: &str) -> Result<Option<(String, GrantKey)>, StoreError> {
    let Some(secret) = GrantKey::from_env(key)? else {
        return Ok(None);
    };
    let id = std::env::var(id).map_err(|_| StoreError::GatewaySecret)?;
    if id.is_empty() || id.len() > 64 || !id.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(StoreError::GatewaySecret);
    }
    Ok(Some((id, secret)))
}

/// Whether Router can seal OAuth secrets; without a key the OAuth mode stays off.
///
/// # Errors
/// Returns an error if a key is set but malformed.
pub fn configured() -> Result<bool, StoreError> {
    Ok(KeyRing::configured()?.is_some())
}

/// A digest that finds a ticket or state without storing it.
#[must_use]
pub fn secret_digest(secret: &str) -> [u8; 32] {
    Sha256::digest(secret.as_bytes()).into()
}

fn client_secret_aad(app: ApplicationId, server: Uuid, generation: i32) -> String {
    format!(
        "patina/mcp/oauth-client/v1\n{}\n{server}\n{generation}",
        app.0
    )
}

fn code_aad(app: ApplicationId, attempt: Uuid, connection: Uuid) -> String {
    format!(
        "patina/mcp/oauth-code/v1\n{}\n{attempt}\n{connection}",
        app.0
    )
}

fn verifier_aad(app: ApplicationId, attempt: Uuid, connection: Uuid) -> String {
    format!(
        "patina/mcp/oauth-pkce/v1\n{}\n{attempt}\n{connection}",
        app.0
    )
}

/// Binds a token to every identifier of the grant, so a sealed value copied to another
/// row, user, server, target or generation does not open.
fn token_aad(grant: &GrantIdentity<'_>, generation: i32, kind: &str) -> String {
    format!(
        "patina/mcp/oauth-token/v1\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{generation}\n{kind}",
        grant.app.0,
        grant.connection,
        grant.server,
        grant.tenant,
        grant.actor,
        grant.issuer,
        grant.resource
    )
}

struct GrantIdentity<'a> {
    app: ApplicationId,
    connection: Uuid,
    server: Uuid,
    tenant: &'a str,
    actor: &'a str,
    issuer: &'a str,
    resource: &'a str,
}

// ----- operator configuration -----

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

// ----- return addresses -----

#[derive(Debug, FromRow, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ReturnUri {
    pub id: Uuid,
    pub uri: String,
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub created_at: DateTime<Utc>,
}

/// An exact address without a fragment: `https://…`, or an app scheme such as `myapp:/done`.
#[must_use]
pub fn valid_return_uri(uri: &str) -> bool {
    let Ok(url) = url::Url::parse(uri) else {
        return false;
    };
    let scheme_ok = match url.scheme() {
        "https" => url.host().is_some(),
        "http" | "javascript" | "data" | "file" | "blob" | "about" => false,
        _ => true,
    };
    scheme_ok
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && uri.len() <= 2048
        && url.as_str() == uri
}

/// # Errors
/// Returns an error if the database fails.
pub async fn list_return_uris(
    pool: &PgPool,
    app: ApplicationId,
) -> Result<Vec<ReturnUri>, StoreError> {
    Ok(query_as(
        "SELECT id, uri, created_at FROM mcp_oauth_return_uri
          WHERE application_id = $1 ORDER BY created_at, id",
    )
    .bind(app.0)
    .fetch_all(pool)
    .await?)
}

/// Adds an address; adding one that is already listed returns the existing entry.
/// `None` if the application does not exist.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn add_return_uri(
    pool: &PgPool,
    app: ApplicationId,
    uri: &str,
) -> Result<Option<ReturnUri>, StoreError> {
    Ok(query_as(
        "INSERT INTO mcp_oauth_return_uri (application_id, uri)
         SELECT id, $2 FROM application WHERE id = $1
         ON CONFLICT (application_id, uri) DO UPDATE SET uri = EXCLUDED.uri
         RETURNING id, uri, created_at",
    )
    .bind(app.0)
    .bind(uri)
    .fetch_optional(pool)
    .await?)
}

/// # Errors
/// Returns an error if the database fails.
pub async fn delete_return_uri(
    pool: &PgPool,
    app: ApplicationId,
    id: Uuid,
) -> Result<bool, StoreError> {
    let deleted = query("DELETE FROM mcp_oauth_return_uri WHERE application_id = $1 AND id = $2")
        .bind(app.0)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(deleted.rows_affected() == 1)
}

// ----- the end user's connections -----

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

/// The client a grant was made with, its secret opened.
pub struct ClientRecord {
    pub kind: String,
    pub client_id: String,
    pub client_secret: Option<Zeroizing<String>>,
    pub token_endpoint_auth_method: TokenEndpointAuthMethod,
    /// The configuration generation the secret was sealed under.
    generation: i32,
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

fn stored_auth_method(
    stored: Option<&str>,
    has_secret: bool,
) -> Result<TokenEndpointAuthMethod, StoreError> {
    match stored {
        Some(value) => TokenEndpointAuthMethod::parse(value).map_err(|_| StoreError::GatewaySecret),
        None if has_secret => Ok(TokenEndpointAuthMethod::ClientSecretBasic),
        None => Ok(TokenEndpointAuthMethod::None),
    }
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

/// Client secrets carry no key id; they open with whichever ring key sealed them.
fn keys_open_any(keys: &KeyRing, sealed: &str, aad: &str) -> Result<Zeroizing<String>, StoreError> {
    [Some(&keys.current), keys.previous.as_ref()]
        .into_iter()
        .flatten()
        .find_map(|(_, key)| key.open(sealed, aad.as_bytes()).ok())
        .ok_or(StoreError::GatewaySecret)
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
struct Orphan {
    token_generation: i32,
    access: Option<String>,
    refresh: Option<String>,
}

/// Queues an orphan for revocation with a snapshot of the client that obtained it, so it
/// does not depend on the server's current configuration.
async fn queue_orphan(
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

// ----- the worker's view -----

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
    pub(super) generation: i32,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn key(byte: u8) -> GrantKey {
        GrantKey(Zeroizing::new([byte; 32]))
    }

    #[test]
    fn a_rotated_ring_opens_what_the_previous_key_sealed_until_that_key_leaves() {
        let before = KeyRing {
            current: ("k1".into(), key(1)),
            previous: None,
        };
        let token = before.seal("token", "grant").unwrap();
        let secret = before.seal("secret", "client").unwrap();
        let rotated = KeyRing {
            current: ("k2".into(), key(2)),
            previous: Some(("k1".into(), key(1))),
        };
        assert_eq!(
            rotated.open("k1", &token, "grant").unwrap().as_str(),
            "token"
        );
        assert!(rotated.open("k2", &token, "grant").is_err());
        assert!(rotated.open("k1", &token, "another grant").is_err());
        assert_eq!(
            keys_open_any(&rotated, &secret, "client").unwrap().as_str(),
            "secret"
        );
        let after = KeyRing {
            current: ("k3".into(), key(3)),
            previous: Some(("k2".into(), key(2))),
        };
        assert!(after.open("k1", &token, "grant").is_err());
        assert!(keys_open_any(&after, &secret, "client").is_err());
    }
}
