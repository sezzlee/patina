// Adapted from opencode-anthropic-auth src/auth.ts and src/constants.ts
// at 93cdd23b95f84a1d495744c2e6cc4058b5a86381 (MIT).

use std::time::Duration;

use chrono::Utc;
use reqwest::{Client, Url, redirect::Policy};
use serde::Deserialize;
use serde_json::json;

use super::ClaudeError as Error;
use crate::oauth::{self, PendingLogin, Tokens};

const CLIENT_ID: &str = "9d1c250a-e61b-44d9-88ed-5944d1962f5e";
const AUTHORIZE_BASE: &str = "https://claude.ai";
const TOKEN_BASE: &str = "https://platform.claude.com";
const REDIRECT_URI: &str = "https://platform.claude.com/oauth/code/callback";
const SCOPES: &str = concat!(
    "org:create_api_key user:profile user:inference user:sessions:claude_code ",
    "user:mcp_servers user:file_upload",
);
// The token endpoint answers the Claude Code client as it answers that client's HTTP library.
const TOKEN_USER_AGENT: &str = "axios/1.13.6";

pub struct ClaudeSignIn {
    pub tokens: Tokens,
    pub account_id: Option<String>,
    pub email: Option<String>,
}

#[derive(Clone)]
pub struct ClaudeAuth {
    client: Client,
    authorize_url: Url,
    token_url: String,
}

impl ClaudeAuth {
    /// # Errors
    /// Returns an error if the HTTP client cannot be built.
    pub fn new() -> Result<Self, Error> {
        Self::build(AUTHORIZE_BASE, TOKEN_BASE, false)
    }

    /// # Errors
    /// Rejects an endpoint base that is not https or a loopback test server.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_test_endpoints(base: &str) -> Result<Self, Error> {
        Self::build(base, base, true)
    }

    fn build(authorize_base: &str, token_base: &str, allow_test_http: bool) -> Result<Self, Error> {
        let base = |value| oauth::base_url(value, allow_test_http).ok_or(Error::InvalidBaseUrl);
        let authorize_url = Url::parse(&format!("{}/oauth/authorize", base(authorize_base)?))
            .map_err(|_| Error::InvalidBaseUrl)?;
        Ok(Self {
            client: Client::builder()
                .no_proxy()
                .redirect(Policy::none())
                .retry(reqwest::retry::never())
                .timeout(Duration::from_secs(10))
                .build()
                .map_err(|_| Error::AuthRequest)?,
            authorize_url,
            token_url: format!("{}/v1/oauth/token", base(token_base)?),
        })
    }

    /// # Errors
    /// Returns an error if OS randomness is unavailable.
    pub fn start_login(&self) -> Result<PendingLogin, Error> {
        oauth::start_pkce(
            self.authorize_url.clone(),
            [
                ("code", "true"),
                ("client_id", CLIENT_ID),
                ("response_type", "code"),
                ("redirect_uri", REDIRECT_URI),
                ("scope", SCOPES),
            ],
        )
        .map_err(|_| Error::Randomness)
    }

    /// # Errors
    /// Rejects expired logins, codes from another sign-in and unsuccessful code exchanges.
    pub async fn complete_login(
        &self,
        pending: &PendingLogin,
        pasted: &str,
    ) -> Result<ClaudeSignIn, Error> {
        if pending.expires_at <= Utc::now() {
            return Err(Error::LoginExpired);
        }
        let (code, state) = parse_pasted_code(pasted).ok_or(Error::InvalidCallback)?;
        if state != pending.state {
            return Err(Error::StateMismatch);
        }
        let body = json!({
            "code": code,
            "state": state,
            "grant_type": "authorization_code",
            "client_id": CLIENT_ID,
            "redirect_uri": REDIRECT_URI,
            "code_verifier": pending.verifier,
        });
        self.exchange(&body, None).await
    }

    /// # Errors
    /// Returns an error if Anthropic refuses the grant or the token response is unusable.
    pub async fn refresh(&self, refresh_token: &str) -> Result<Tokens, Error> {
        let body = json!({
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": CLIENT_ID,
        });
        Ok(self.exchange(&body, Some(refresh_token)).await?.tokens)
    }

    async fn exchange(
        &self,
        body: &serde_json::Value,
        current_refresh: Option<&str>,
    ) -> Result<ClaudeSignIn, Error> {
        let response = self
            .client
            .post(&self.token_url)
            .header(reqwest::header::ACCEPT, "application/json, text/plain, */*")
            .header(reqwest::header::USER_AGENT, TOKEN_USER_AGENT)
            .json(body)
            .send()
            .await
            .map_err(|_| Error::AuthRequest)?;
        if !response.status().is_success() {
            if response.status().is_client_error()
                && response
                    .json::<OAuthFailure>()
                    .await
                    .is_ok_and(|failure| failure.error == "invalid_grant")
            {
                return Err(if current_refresh.is_some() {
                    Error::RefreshRefused
                } else {
                    Error::CodeRefused
                });
            }
            return Err(Error::AuthRequest);
        }
        let tokens: TokenResponse = response.json().await.map_err(|_| Error::InvalidTokens)?;
        if tokens.access_token.is_empty() {
            return Err(Error::InvalidTokens);
        }
        let refresh_token = tokens
            .refresh_token
            .filter(|token| !token.is_empty())
            .or_else(|| current_refresh.map(str::to_owned))
            .ok_or(Error::InvalidTokens)?;
        let expires_at = oauth::expiry(tokens.expires_in).ok_or(Error::InvalidTokens)?;
        let account = tokens.account.unwrap_or_default();
        Ok(ClaudeSignIn {
            tokens: Tokens {
                access_token: tokens.access_token,
                refresh_token,
                expires_at,
            },
            account_id: account.uuid.filter(|id| !id.is_empty()),
            email: account.email_address.filter(|email| !email.is_empty()),
        })
    }
}

/// Claude shows `code#state` after sign-in; the full callback URL or its query also work.
pub(super) fn parse_pasted_code(pasted: &str) -> Option<(String, String)> {
    let pasted = pasted.trim();
    let url = if let Ok(url) = Url::parse(pasted) {
        url
    } else {
        if let Some((code, state)) = pasted.split_once('#')
            && !code.is_empty()
            && !state.is_empty()
            && !state.contains('#')
        {
            return Some((code.to_owned(), state.to_owned()));
        }
        let mut url = Url::parse(REDIRECT_URI).ok()?;
        url.set_query(Some(pasted.strip_prefix('?').unwrap_or(pasted)));
        url
    };
    let mut code = None;
    let mut state = None;
    for (key, value) in url.query_pairs() {
        match key.as_ref() {
            "code" if code.is_none() => code = Some(value.into_owned()),
            "state" if state.is_none() => state = Some(value.into_owned()),
            "code" | "state" => return None,
            _ => {}
        }
    }
    Some((code?, state?)).filter(|(code, state)| !code.is_empty() && !state.is_empty())
}

#[derive(Deserialize)]
struct OAuthFailure {
    error: String,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: i64,
    refresh_token: Option<String>,
    account: Option<TokenAccount>,
}

#[derive(Default, Deserialize)]
struct TokenAccount {
    uuid: Option<String>,
    email_address: Option<String>,
}
