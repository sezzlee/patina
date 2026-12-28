mod auth;
mod provider;
mod request;
#[cfg(test)]
mod tests;

pub use crate::oauth::{PendingLogin, Tokens};
pub use auth::{ClaudeAuth, ClaudeSignIn};
pub use provider::{ClaudeAccess, ClaudeBackend, ClaudeCallError, ClaudeModel, ClaudeProvider};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum ClaudeError {
    #[error("invalid Claude endpoint base URL")]
    InvalidBaseUrl,
    #[error("could not generate Claude OAuth credentials")]
    Randomness,
    #[error("Claude login expired")]
    LoginExpired,
    #[error("paste the code Claude showed after sign-in")]
    InvalidCallback,
    #[error("the pasted Claude code belongs to another sign-in")]
    StateMismatch,
    #[error("Anthropic refused the Claude authorization code")]
    CodeRefused,
    #[error("Anthropic refused the Claude refresh grant")]
    RefreshRefused,
    #[error("Claude OAuth request failed")]
    AuthRequest,
    #[error("Claude OAuth response was incomplete")]
    InvalidTokens,
}

impl ClaudeError {
    #[must_use]
    pub const fn can_replace_callback(&self) -> bool {
        matches!(
            self,
            Self::InvalidCallback | Self::StateMismatch | Self::CodeRefused
        )
    }
}
