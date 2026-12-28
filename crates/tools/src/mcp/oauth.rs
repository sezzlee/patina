//! Stateless OAuth discovery and grants for external MCP servers.

mod authorization;
mod client;
mod discovery;
mod tokens;
mod transport;

use reqwest::StatusCode;
use serde::{Deserialize, Deserializer};
use thiserror::Error;
use url::Url;
use zeroize::Zeroizing;

use super::http;
pub use authorization::{
    CallbackVerification, Pkce, authorization_url, issuer_callback_key, verify_callback,
    verify_callback_with,
};
pub use client::{
    BoundClientIdentity, ClientId, ClientIdentity, Registration, choose_identity,
    client_metadata_document, register_client, stored_identity,
};
pub use discovery::{
    Challenge, ProtectedResource, discover_authorization_server, discover_resource,
    parse_bearer_challenge, probe_challenge, resource_covers_url,
};
pub use tokens::{RevokeOutcome, TokenHint, TokenSet, TokenType, exchange_code, refresh, revoke};
pub use transport::OAuthHttp;
use transport::endpoint_url;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum OAuthError {
    #[error("OAuth metadata is missing or invalid")]
    Discovery,
    #[error("OAuth metadata identifies a different protected resource")]
    ResourceMismatch,
    #[error("OAuth metadata identifies a different issuer")]
    IssuerMismatch,
    #[error("The authorization server does not advertise PKCE S256")]
    MissingS256,
    #[error("No OAuth client identity is available for this issuer")]
    NoClientIdentity,
    #[error("The OAuth client identity belongs to a different issuer")]
    ClientIssuerMismatch,
    #[error("The OAuth client identity is invalid")]
    InvalidClientIdentity,
    #[error("PKCE randomness is unavailable")]
    PkceRandomness,
    #[error("The OAuth redirect URI is invalid")]
    InvalidRedirectUri,
    #[error("The OAuth callback is malformed")]
    InvalidCallback,
    #[error("The OAuth callback issuer is missing or does not match")]
    CallbackIssuerMismatch,
    #[error("The OAuth callback state is missing or does not match")]
    CallbackStateMismatch,
    #[error("The authorization server returned {0:?}")]
    Provider(ProviderErrorCode),
    #[error("The authorization server returned HTTP {0}")]
    HttpStatus(StatusCode),
    #[error("The OAuth token response is invalid")]
    InvalidTokenResponse,
    #[error("The OAuth client registration is unusable")]
    InvalidRegistration,
    #[error("The authorization server does not advertise the callback issuer parameter")]
    MissingIssuerSupport,
    #[error("OAuth HTTP transport failed")]
    Transport,
    #[error("The OAuth address is not allowed")]
    AddressRefused,
    #[error("The OAuth response exceeded its size limit")]
    ResponseTooLarge,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderErrorCode {
    InvalidRequest,
    InvalidClient,
    InvalidGrant,
    UnauthorizedClient,
    UnsupportedGrantType,
    UnsupportedResponseType,
    InvalidScope,
    AccessDenied,
    ServerError,
    TemporarilyUnavailable,
    Other,
}

fn provider_error(value: &str) -> OAuthError {
    OAuthError::Provider(match value {
        "invalid_request" => ProviderErrorCode::InvalidRequest,
        "invalid_client" => ProviderErrorCode::InvalidClient,
        "invalid_grant" => ProviderErrorCode::InvalidGrant,
        "unauthorized_client" => ProviderErrorCode::UnauthorizedClient,
        "unsupported_grant_type" => ProviderErrorCode::UnsupportedGrantType,
        "unsupported_response_type" => ProviderErrorCode::UnsupportedResponseType,
        "invalid_scope" => ProviderErrorCode::InvalidScope,
        "access_denied" => ProviderErrorCode::AccessDenied,
        "server_error" => ProviderErrorCode::ServerError,
        "temporarily_unavailable" => ProviderErrorCode::TemporarilyUnavailable,
        _ => ProviderErrorCode::Other,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenEndpointAuthMethod {
    None,
    ClientSecretBasic,
    ClientSecretPost,
}

impl TokenEndpointAuthMethod {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ClientSecretBasic => "client_secret_basic",
            Self::ClientSecretPost => "client_secret_post",
        }
    }

    /// # Errors
    /// Rejects unknown token endpoint authentication methods.
    pub fn parse(value: &str) -> Result<Self, OAuthError> {
        match value {
            "none" => Ok(Self::None),
            "client_secret_basic" => Ok(Self::ClientSecretBasic),
            "client_secret_post" => Ok(Self::ClientSecretPost),
            _ => Err(OAuthError::InvalidClientIdentity),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Issuer(String);

impl Issuer {
    /// # Errors
    /// Rejects invalid issuer URLs and issuers with a query or fragment.
    pub fn parse(issuer: &str) -> Result<Self, OAuthError> {
        let url = endpoint_url(issuer)?;
        if url.query().is_some() {
            return Err(OAuthError::AddressRefused);
        }
        // RFC 9207 compares the original issuer string, including a trailing slash.
        Ok(Self(issuer.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The protected resource's URI. The string is kept as written, because RFC 8707 audiences
/// are compared as strings and a parsed root URL would gain a trailing slash.
#[derive(Clone, PartialEq, Eq)]
pub struct ResourceUri {
    url: Url,
    value: String,
}

impl ResourceUri {
    /// # Errors
    /// Rejects invalid or prohibited MCP resource URLs.
    pub fn parse(resource: &str) -> Result<Self, OAuthError> {
        Ok(Self {
            url: endpoint_url(resource)?,
            value: resource.to_owned(),
        })
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.value
    }
}

pub struct AuthorizationServer {
    issuer: Issuer,
    authorization_endpoint: Url,
    token_endpoint: Url,
    revocation_endpoint: Option<Url>,
    registration_endpoint: Option<Url>,
    authorization_response_iss_parameter_supported: bool,
    client_id_metadata_document_supported: bool,
    token_endpoint_auth_methods_supported: Vec<String>,
    scopes_supported: Vec<String>,
}

impl AuthorizationServer {
    #[must_use]
    pub fn issuer(&self) -> &Issuer {
        &self.issuer
    }

    #[must_use]
    pub fn authorization_endpoint(&self) -> &Url {
        &self.authorization_endpoint
    }

    #[must_use]
    pub fn token_endpoint(&self) -> &Url {
        &self.token_endpoint
    }

    #[must_use]
    pub fn authorization_response_iss_parameter_supported(&self) -> bool {
        self.authorization_response_iss_parameter_supported
    }

    #[must_use]
    pub fn client_id_metadata_document_supported(&self) -> bool {
        self.client_id_metadata_document_supported
    }

    #[must_use]
    pub fn token_endpoint_auth_methods_supported(&self) -> &[String] {
        &self.token_endpoint_auth_methods_supported
    }

    /// Chooses how a confidential client authenticates at the token endpoint.
    /// Prefers `client_secret_basic` per RFC 8414 when both or neither are advertised;
    /// uses `client_secret_post` when the server advertises it without `client_secret_basic`.
    #[must_use]
    pub fn preferred_secret_auth_method(&self) -> TokenEndpointAuthMethod {
        if self.token_endpoint_auth_methods_supported.is_empty()
            || self
                .token_endpoint_auth_methods_supported
                .iter()
                .any(|method| method == "client_secret_basic")
        {
            TokenEndpointAuthMethod::ClientSecretBasic
        } else if self
            .token_endpoint_auth_methods_supported
            .iter()
            .any(|method| method == "client_secret_post")
        {
            TokenEndpointAuthMethod::ClientSecretPost
        } else {
            TokenEndpointAuthMethod::ClientSecretBasic
        }
    }

    #[must_use]
    pub fn revocation_endpoint(&self) -> Option<&Url> {
        self.revocation_endpoint.as_ref()
    }

    #[must_use]
    pub fn registration_endpoint(&self) -> Option<&Url> {
        self.registration_endpoint.as_ref()
    }

    #[must_use]
    pub fn scopes_supported(&self) -> &[String] {
        &self.scopes_supported
    }
}

#[derive(Deserialize)]
#[serde(transparent)]
struct TokenSecret(#[serde(deserialize_with = "deserialize_secret")] Zeroizing<String>);

fn deserialize_secret<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Zeroizing<String>, D::Error> {
    String::deserialize(deserializer).map(Zeroizing::new)
}

#[cfg(test)]
mod tests;
