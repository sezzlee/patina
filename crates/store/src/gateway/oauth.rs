//! Router-managed OAuth grants that let an end user connect their own account on an
//! external MCP server once. This module only stores and seals; the API
//! and the worker do the network work with `patina_tools::mcp::oauth`.

use patina_contracts::ApplicationId;
use patina_tools::mcp::oauth::TokenEndpointAuthMethod;
use sha2::{Digest as _, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{GrantKey, external};
use crate::StoreError;

mod callback;
mod configuration;
mod consent;
mod refresh;
mod return_uris;
mod revocations;

pub use callback::{
    CallbackAttempt, NewTokens, complete_connect, hold_code, take_callback, take_confirmation,
};
pub use configuration::{
    OAuthClient, OAuthRemoval, OAuthTarget, OAuthWrite, ServerOAuth, configure_server,
    remove_server_oauth, reusable_registration, server_oauth,
};
pub(crate) use configuration::{configure_locked, retire_server_client};
pub use consent::{
    ConnectOutcome, ConnectRequest, Connection, ConnectionOwner, RedeemedTicket,
    connected_server_url, delete_expired_attempts, disconnect, list_connections, redeem_ticket,
    start_connect,
};
pub use refresh::{
    ConnectionToken, RefreshResult, RefreshTicket, connection_token, finish_refresh,
    mark_refresh_sent,
};
pub use return_uris::{
    ReturnUri, add_return_uri, delete_return_uri, list_return_uris, valid_return_uri,
};
pub use revocations::{DueRevocation, abandon_tokens, due_revocations, settle_revocation};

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

/// The client a grant was made with, its secret opened.
pub struct ClientRecord {
    pub kind: String,
    pub client_id: String,
    pub client_secret: Option<Zeroizing<String>>,
    pub token_endpoint_auth_method: TokenEndpointAuthMethod,
    /// The configuration generation the secret was sealed under.
    generation: i32,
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

/// Client secrets carry no key id; they open with whichever ring key sealed them.
fn keys_open_any(keys: &KeyRing, sealed: &str, aad: &str) -> Result<Zeroizing<String>, StoreError> {
    [Some(&keys.current), keys.previous.as_ref()]
        .into_iter()
        .flatten()
        .find_map(|(_, key)| key.open(sealed, aad.as_bytes()).ok())
        .ok_or(StoreError::GatewaySecret)
}

#[cfg(test)]
mod tests;
