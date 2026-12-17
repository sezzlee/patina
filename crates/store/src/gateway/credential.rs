//! The token a request to an external MCP server carries, for the worker and for the
//! API's own reads, with an end user's connection refreshed once under its lease.

use std::time::Duration;

use super::{
    external::LiveCredential,
    oauth::{self, ConnectionToken, NewTokens, RefreshResult, RefreshTicket},
};
use chrono::{DateTime, TimeDelta, Utc};
use patina_contracts::ApplicationId;
use patina_tools::mcp::{
    SecretHeader, SessionAuth,
    oauth::{
        self as client, Issuer, OAuthError, OAuthHttp, ProviderErrorCode, ResourceUri, TokenSet,
    },
};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio::time::sleep;
use zeroize::Zeroizing;

const REFRESH_WAIT: Duration = Duration::from_millis(500);
const REFRESH_WAITS: u32 = 8;

pub enum CredentialAuth {
    None,
    Bearer(Zeroizing<String>),
    Headers(Vec<SecretHeader>),
}

pub struct Credential {
    pub token_generation: Option<i32>,
    pub auth: CredentialAuth,
    pub expires_at: Option<DateTime<Utc>>,
}

impl Credential {
    #[must_use]
    pub fn as_session_auth(&self) -> SessionAuth<'_> {
        match &self.auth {
            CredentialAuth::None => SessionAuth::None,
            CredentialAuth::Bearer(token) => SessionAuth::Bearer(token.as_str()),
            CredentialAuth::Headers(headers) => SessionAuth::Headers(headers.as_slice()),
        }
    }

    #[must_use]
    pub fn contains_secret(&self, text: &str) -> bool {
        match &self.auth {
            CredentialAuth::None => false,
            CredentialAuth::Bearer(token) => !token.is_empty() && text.contains(token.as_str()),
            CredentialAuth::Headers(headers) => headers.iter().any(|header| {
                if header.value.is_empty() {
                    return false;
                }
                if text.contains(header.value.as_str()) {
                    return true;
                }
                header.name.eq_ignore_ascii_case("authorization")
                    && header.value.split_once(' ').is_some_and(|(scheme, rest)| {
                        let bare = rest.trim();
                        scheme.eq_ignore_ascii_case("bearer")
                            && !bare.is_empty()
                            && text.contains(bare)
                    })
            }),
        }
    }

    #[must_use]
    pub fn fingerprint(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        match &self.auth {
            CredentialAuth::None => hasher.update(b"none"),
            CredentialAuth::Bearer(token) => {
                hasher.update(b"bearer\0");
                hasher.update(token.as_bytes());
            }
            CredentialAuth::Headers(headers) => {
                hasher.update(b"headers\0");
                for header in headers {
                    hasher.update(header.name.to_ascii_lowercase().as_bytes());
                    hasher.update(b"\0");
                    hasher.update(header.value.as_bytes());
                    hasher.update(b"\0");
                }
            }
        }
        hasher.finalize().into()
    }
}

pub enum CredentialError {
    /// The end user has to authorize the connection again.
    Reauthorize,
    Unavailable,
}

/// The credentials a request to the server carries: none, the caller's bearer, stored
/// application secret headers, or the current access token of the end user's connection,
/// refreshed here once when it is about to expire.
pub async fn resolve(
    pool: &PgPool,
    app: ApplicationId,
    credential: &LiveCredential,
) -> Result<Credential, CredentialError> {
    let connection = match credential {
        LiveCredential::None => {
            return Ok(Credential {
                token_generation: None,
                auth: CredentialAuth::None,
                expires_at: None,
            });
        }
        LiveCredential::Bearer { token, expires_at } => {
            return Ok(Credential {
                token_generation: None,
                auth: CredentialAuth::Bearer(token.clone()),
                expires_at: *expires_at,
            });
        }
        LiveCredential::SecretHeaders {
            generation,
            headers,
        } => {
            return Ok(Credential {
                token_generation: Some(*generation),
                auth: CredentialAuth::Headers(headers.clone()),
                expires_at: None,
            });
        }
        LiveCredential::Connection(connection) => *connection,
    };
    for _ in 0..REFRESH_WAITS {
        let current = oauth::connection_token(pool, app, connection)
            .await
            .map_err(|_| CredentialError::Unavailable)?;
        match current {
            ConnectionToken::Usable {
                token,
                expires_at,
                generation,
            } => {
                return Ok(Credential {
                    auth: CredentialAuth::Bearer(token),
                    expires_at,
                    token_generation: Some(generation),
                });
            }
            ConnectionToken::NeedsRefresh(ticket) => {
                // Once sent, the request may rotate the refresh token: it runs on its own
                // task so the new token is stored even if the caller stops waiting.
                let pool = pool.clone();
                return tokio::spawn(async move { refresh(&pool, &ticket).await })
                    .await
                    .unwrap_or(Err(CredentialError::Unavailable));
            }
            ConnectionToken::Refreshing => sleep(REFRESH_WAIT).await,
            ConnectionToken::Unusable => return Err(CredentialError::Reauthorize),
        }
    }
    Err(CredentialError::Unavailable)
}

async fn refresh(pool: &PgPool, ticket: &RefreshTicket) -> Result<Credential, CredentialError> {
    let Some(refresh_token) = ticket.refresh_token.as_deref() else {
        return finish(pool, ticket, &RefreshResult::Revoked, None).await;
    };
    let http = OAuthHttp::default();
    let prepared = async {
        let issuer = Issuer::parse(&ticket.issuer)?;
        let server = client::discover_authorization_server(&http, &issuer).await?;
        let identity = client::stored_identity(
            &ticket.client.kind,
            &ticket.client.client_id,
            ticket.client.client_secret.clone(),
            ticket.client.token_endpoint_auth_method,
            &server,
        )?;
        Ok::<_, OAuthError>((server, identity, ResourceUri::parse(&ticket.resource)?))
    }
    .await;
    let Ok((server, identity, resource)) = prepared else {
        return finish(pool, ticket, &RefreshResult::Failed, None).await;
    };
    if !oauth::mark_refresh_sent(pool, ticket)
        .await
        .map_err(|_| CredentialError::Unavailable)?
    {
        return Err(CredentialError::Unavailable);
    }
    match client::refresh(&http, &server, &identity, refresh_token, &resource, None).await {
        Ok(tokens) => {
            let expires_at = expiry(&tokens);
            let granted: Vec<String> = tokens
                .scope
                .as_deref()
                .map(|scope| scope.split_ascii_whitespace().map(str::to_owned).collect())
                .unwrap_or_default();
            let refreshed = RefreshResult::Refreshed(NewTokens {
                access_token: &tokens.access_token,
                refresh_token: tokens.refresh_token.as_deref().map(String::as_str),
                access_expires_at: expires_at,
                granted_scopes: &granted,
            });
            finish(pool, ticket, &refreshed, expires_at).await
        }
        Err(OAuthError::Provider(ProviderErrorCode::InvalidGrant)) => {
            tracing::warn!(connection_id = %ticket.connection_id, "an MCP refresh token was refused");
            finish(pool, ticket, &RefreshResult::Revoked, None).await
        }
        Err(error) => {
            tracing::warn!(connection_id = %ticket.connection_id, %error, "refreshing an MCP grant failed");
            finish(pool, ticket, &RefreshResult::Failed, None).await
        }
    }
}

async fn finish(
    pool: &PgPool,
    ticket: &RefreshTicket,
    result: &RefreshResult<'_>,
    expires_at: Option<DateTime<Utc>>,
) -> Result<Credential, CredentialError> {
    let stored = oauth::finish_refresh(pool, ticket, result)
        .await
        .map_err(|_| CredentialError::Unavailable)?;
    match (result, stored) {
        (RefreshResult::Refreshed(_), Some(token)) => Ok(Credential {
            auth: CredentialAuth::Bearer(token),
            expires_at,
            token_generation: Some(ticket.generation + 1),
        }),
        (RefreshResult::Revoked, _) => Err(CredentialError::Reauthorize),
        _ => Err(CredentialError::Unavailable),
    }
}

fn expiry(tokens: &TokenSet) -> Option<DateTime<Utc>> {
    tokens
        .expires_in
        .and_then(|lifetime| TimeDelta::from_std(lifetime).ok())
        .and_then(|lifetime| Utc::now().checked_add_signed(lifetime))
}
