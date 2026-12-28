mod auth;
mod project;
mod provider;
#[cfg(test)]
mod provider_tests;
#[cfg(test)]
mod tests;
mod variants;

pub use crate::oauth::{PendingLogin, Tokens};
pub use auth::AntigravityAuth;
pub use project::Project;
pub use provider::{
    AntigravityAccess, AntigravityBackend, AntigravityCallError, AntigravityModel,
    AntigravityProvider, AntigravityQuota,
};
use thiserror::Error;
pub use variants::{UnsupportedEffort, level_of, resolve_variant};

#[derive(Debug, Error)]
pub enum AntigravityError {
    #[error("invalid Antigravity endpoint base URL")]
    InvalidBaseUrl,
    #[error("Antigravity sign-in requires ANTIGRAVITY_CLIENT_ID and ANTIGRAVITY_CLIENT_SECRET")]
    MissingClientConfiguration,
    #[error("could not generate Antigravity OAuth credentials")]
    Randomness,
    #[error("Antigravity login expired")]
    LoginExpired,
    #[error("paste the Antigravity callback URL or query string")]
    InvalidCallback,
    #[error("Antigravity callback did not include an authorization code")]
    MissingCode,
    #[error("Antigravity callback state did not match")]
    StateMismatch,
    #[error("Google returned an error in the Antigravity callback")]
    CallbackRefused,
    #[error("Google refused the Antigravity authorization code")]
    CodeRefused,
    #[error("Google refused the Antigravity refresh grant")]
    RefreshRefused,
    #[error("Antigravity OAuth request failed")]
    AuthRequest,
    #[error("Antigravity OAuth response was incomplete")]
    InvalidTokens,
}

impl AntigravityError {
    #[must_use]
    pub const fn can_replace_callback(&self) -> bool {
        matches!(
            self,
            Self::InvalidCallback
                | Self::MissingCode
                | Self::StateMismatch
                | Self::CallbackRefused
                | Self::CodeRefused
        )
    }
}
