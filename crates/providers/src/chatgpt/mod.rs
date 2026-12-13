mod auth;
mod backend;
mod provider;

#[cfg(test)]
mod tests;

use std::time::Duration;

pub use auth::{
    ChatGptAccess, ChatGptAuth, ChatGptDeviceApproval, ChatGptDeviceLogin, ChatGptTokens,
    DEFAULT_AUTH_ISSUER,
};
pub use backend::{
    ChatGptBackend, ChatGptUsage, DEFAULT_BACKEND_URL, ProviderModel, SubscriptionRateLimitWindow,
    SubscriptionRateLimits,
};
use oi_kit_provider_types::errors::ProviderError;
pub use provider::ChatGptProvider;
use reqwest::{Client, ClientBuilder, StatusCode, Url, redirect::Policy};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ChatGptError {
    #[error("ChatGPT is rate limiting requests")]
    BackendRateLimited(Option<std::time::Duration>),
    #[error("ChatGPT rejected the request context length")]
    BackendContextLengthExceeded,
    #[error("invalid ChatGPT base URL")]
    InvalidBaseUrl,
    #[error("could not initialize the ChatGPT HTTP client")]
    ClientSetup,
    #[error("could not reach the ChatGPT authorization endpoint")]
    AuthRequest,
    #[error("ChatGPT device login is unavailable at the authorization endpoint")]
    DeviceLoginUnavailable,
    #[error("ChatGPT device login expired")]
    DeviceLoginExpired,
    #[error("ChatGPT device login belongs to a different authorization issuer")]
    DeviceLoginIssuerMismatch,
    #[error("ChatGPT authorization returned HTTP {0}")]
    OAuthStatus(StatusCode),
    #[error("ChatGPT refused the refresh token")]
    RefreshRefused,
    #[error("invalid ChatGPT authorization response")]
    InvalidAuthResponse,
    #[error("ChatGPT account ID missing from the issued tokens")]
    MissingAccountId,
    #[error("ChatGPT access token expiry missing or out of range")]
    InvalidTokenExpiry,
    #[error("invalid ChatGPT credential")]
    InvalidCredential,
    #[error("ChatGPT access token expired")]
    AccessTokenExpired,
    #[error("invalid ChatGPT model request")]
    InvalidModelRequest,
    #[error("could not reach the ChatGPT backend")]
    BackendRequest,
    #[error("ChatGPT backend returned HTTP {0}")]
    BackendStatus(StatusCode),
    #[error(transparent)]
    BackendRejection(ProviderError),
    #[error("invalid ChatGPT metadata response")]
    InvalidMetadata,
}

impl ChatGptError {
    #[must_use]
    pub fn is_backend_auth_rejection(&self) -> bool {
        match self {
            Self::BackendStatus(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) => true,
            Self::BackendRejection(ProviderError::Http { source, .. }) => {
                matches!(source.as_ref(), ProviderError::Authentication(_))
            }
            _ => false,
        }
    }
}

fn base_url(value: &str) -> Result<String, ChatGptError> {
    let url = Url::parse(value).map_err(|_| ChatGptError::InvalidBaseUrl)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(ChatGptError::InvalidBaseUrl);
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

fn http_client() -> ClientBuilder {
    Client::builder()
        .no_proxy()
        .redirect(Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(Duration::from_secs(10))
}
