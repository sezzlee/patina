use std::time::Duration;

use reqwest::StatusCode;
use serde::Deserialize;
use url::Url;
use zeroize::Zeroizing;

use super::{
    AuthorizationServer, BoundClientIdentity, OAuthError, OAuthHttp, ResourceUri, TokenSecret,
    authorization::validate_redirect,
    transport::{bounded_body, response_error},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenType {
    Bearer,
}

pub struct TokenSet {
    pub access_token: Zeroizing<String>,
    pub refresh_token: Option<Zeroizing<String>>,
    pub expires_in: Option<Duration>,
    pub scope: Option<String>,
    pub token_type: TokenType,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: TokenSecret,
    refresh_token: Option<TokenSecret>,
    expires_in: Option<u64>,
    scope: Option<String>,
    token_type: String,
}

/// # Errors
/// Rejects invalid redirects, identities for other issuers and failed token requests.
pub async fn exchange_code(
    http: &OAuthHttp,
    server: &AuthorizationServer,
    identity: &BoundClientIdentity,
    code: &str,
    verifier: &str,
    redirect_uri: &Url,
    resource: &ResourceUri,
) -> Result<TokenSet, OAuthError> {
    validate_redirect(redirect_uri)?;
    token_request(
        http,
        server,
        identity,
        &[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("code_verifier", verifier),
            ("redirect_uri", redirect_uri.as_str()),
            ("resource", resource.as_str()),
        ],
    )
    .await
}

/// # Errors
/// Rejects identities for other issuers and failed token requests.
pub async fn refresh(
    http: &OAuthHttp,
    server: &AuthorizationServer,
    identity: &BoundClientIdentity,
    refresh_token: &str,
    resource: &ResourceUri,
    scope: Option<&str>,
) -> Result<TokenSet, OAuthError> {
    let mut fields = vec![
        ("grant_type", "refresh_token"),
        ("refresh_token", refresh_token),
        ("resource", resource.as_str()),
    ];
    if let Some(scope) = scope {
        fields.push(("scope", scope));
    }
    token_request(http, server, identity, &fields).await
}

async fn token_request(
    http: &OAuthHttp,
    server: &AuthorizationServer,
    identity: &BoundClientIdentity,
    fields: &[(&str, &str)],
) -> Result<TokenSet, OAuthError> {
    identity.check_issuer(server)?;
    let response = http.post(&server.token_endpoint, identity, fields).await?;
    if response.status() != StatusCode::OK {
        return Err(response_error(response).await);
    }
    let body = bounded_body(response).await?;
    let token: TokenResponse =
        serde_json::from_slice(&body).map_err(|_| OAuthError::InvalidTokenResponse)?;
    if !token.token_type.eq_ignore_ascii_case("Bearer")
        || token.access_token.0.is_empty()
        || token
            .refresh_token
            .as_ref()
            .is_some_and(|token| token.0.is_empty())
    {
        return Err(OAuthError::InvalidTokenResponse);
    }
    Ok(TokenSet {
        access_token: token.access_token.0,
        refresh_token: token.refresh_token.map(|token| token.0),
        expires_in: token.expires_in.map(Duration::from_secs),
        scope: token.scope,
        token_type: TokenType::Bearer,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenHint {
    AccessToken,
    RefreshToken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RevokeOutcome {
    Revoked,
    StillAlive,
    NoEndpoint,
}

/// # Errors
/// Rejects identities for other issuers and failed revocation requests.
pub async fn revoke(
    http: &OAuthHttp,
    server: &AuthorizationServer,
    identity: &BoundClientIdentity,
    token: &str,
    hint: Option<TokenHint>,
) -> Result<RevokeOutcome, OAuthError> {
    identity.check_issuer(server)?;
    let Some(endpoint) = &server.revocation_endpoint else {
        return Ok(RevokeOutcome::NoEndpoint);
    };
    let mut fields = vec![("token", token)];
    if let Some(hint) = hint {
        fields.push((
            "token_type_hint",
            match hint {
                TokenHint::AccessToken => "access_token",
                TokenHint::RefreshToken => "refresh_token",
            },
        ));
    }
    let response = http.post(endpoint, identity, &fields).await?;
    match response.status() {
        StatusCode::OK => Ok(RevokeOutcome::Revoked),
        StatusCode::SERVICE_UNAVAILABLE => Ok(RevokeOutcome::StillAlive),
        _ => Err(response_error(response).await),
    }
}
