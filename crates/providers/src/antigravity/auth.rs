// Adapted from pi-antigravity src/auth/oauth.ts at 09c16ae49b6bcc9c93171e4b9ffdae2bd2fefedf (MIT).

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use reqwest::{Client, Url, redirect::Policy};
use serde::Deserialize;
use zeroize::Zeroizing;

use super::AntigravityError as Error;
use crate::oauth::{self, PendingLogin, Tokens};

const AUTHORIZE_BASE: &str = "https://accounts.google.com";
const TOKEN_BASE: &str = "https://oauth2.googleapis.com";
pub(super) const USERINFO_BASE: &str = "https://www.googleapis.com";
pub(super) const PROJECT_BASES: [&str; 2] = [
    "https://daily-cloudcode-pa.googleapis.com",
    "https://cloudcode-pa.googleapis.com",
];
const REDIRECT_URI: &str = "http://localhost:51121/oauth-callback";
const SCOPES: &str = concat!(
    "https://www.googleapis.com/auth/aicode ",
    "https://www.googleapis.com/auth/cloud-platform ",
    "https://www.googleapis.com/auth/userinfo.email ",
    "https://www.googleapis.com/auth/userinfo.profile ",
    "https://www.googleapis.com/auth/cclog ",
    "https://www.googleapis.com/auth/experimentsandconfigs",
);

#[derive(Clone)]
pub struct AntigravityAuth {
    pub(super) client: Client,
    client_id: String,
    client_secret: Arc<Zeroizing<String>>,
    authorize_url: Url,
    token_url: String,
    pub(super) userinfo_url: String,
    pub(super) project_bases: Vec<String>,
    pub(super) fallback_project: Option<String>,
}

impl AntigravityAuth {
    /// # Errors
    /// Returns an error if client credentials are missing or the HTTP client cannot be built.
    pub fn new(client_id: String, client_secret: String) -> Result<Self, Error> {
        Self::with_endpoints(
            client_id,
            client_secret,
            AUTHORIZE_BASE,
            TOKEN_BASE,
            USERINFO_BASE,
            &PROJECT_BASES,
        )
    }

    /// # Errors
    /// Rejects invalid endpoint bases and an unusable OAuth client configuration.
    pub fn with_endpoints(
        client_id: String,
        client_secret: String,
        authorize_base: &str,
        token_base: &str,
        userinfo_base: &str,
        project_bases: &[&str],
    ) -> Result<Self, Error> {
        Self::build(
            client_id,
            client_secret,
            authorize_base,
            token_base,
            userinfo_base,
            project_bases,
            false,
        )
    }

    /// # Errors
    /// Rejects invalid endpoint bases and an unusable OAuth client configuration.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_test_endpoints(
        client_id: String,
        client_secret: String,
        base: &str,
        project_bases: &[&str],
    ) -> Result<Self, Error> {
        Self::build(
            client_id,
            client_secret,
            AUTHORIZE_BASE,
            base,
            base,
            project_bases,
            true,
        )
    }

    fn build(
        client_id: String,
        client_secret: String,
        authorize_base: &str,
        token_base: &str,
        userinfo_base: &str,
        project_bases: &[&str],
        allow_test_http: bool,
    ) -> Result<Self, Error> {
        let client_secret = Arc::new(Zeroizing::new(client_secret));
        if client_id.trim().is_empty() || client_secret.trim().is_empty() {
            return Err(Error::MissingClientConfiguration);
        }
        let authorize_url = Url::parse(&format!(
            "{}/o/oauth2/v2/auth",
            base_url(authorize_base, false)?
        ))
        .map_err(|_| Error::InvalidBaseUrl)?;
        Ok(Self {
            client: Client::builder()
                .no_proxy()
                .redirect(Policy::none())
                .retry(reqwest::retry::never())
                .timeout(Duration::from_secs(10))
                .build()
                .map_err(|_| Error::AuthRequest)?,
            client_id,
            client_secret,
            authorize_url,
            token_url: format!("{}/token", base_url(token_base, allow_test_http)?),
            userinfo_url: format!(
                "{}/oauth2/v1/userinfo?alt=json",
                base_url(userinfo_base, allow_test_http)?
            ),
            project_bases: project_bases
                .iter()
                .map(|base| base_url(base, allow_test_http))
                .collect::<Result<_, _>>()?,
            fallback_project: None,
        })
    }

    #[must_use]
    pub fn with_fallback_project(mut self, project: Option<String>) -> Self {
        self.fallback_project = project
            .map(|project| project.trim().to_owned())
            .filter(|project| !project.is_empty());
        self
    }

    /// # Errors
    /// Returns an error if OS randomness is unavailable.
    pub fn start_login(&self) -> Result<PendingLogin, Error> {
        oauth::start_pkce(
            self.authorize_url.clone(),
            [
                ("client_id", self.client_id.as_str()),
                ("response_type", "code"),
                ("redirect_uri", REDIRECT_URI),
                ("scope", SCOPES),
                ("access_type", "offline"),
                ("prompt", "consent"),
            ],
        )
        .map_err(|_| Error::Randomness)
    }

    /// # Errors
    /// Rejects expired or invalid callbacks and unsuccessful code exchanges.
    pub async fn complete_login(
        &self,
        pending: &PendingLogin,
        pasted: &str,
    ) -> Result<Tokens, Error> {
        if pending.expires_at <= Utc::now() {
            return Err(Error::LoginExpired);
        }
        let code = parse_callback(pasted, &pending.state)?;
        self.exchange(
            [
                ("grant_type", "authorization_code"),
                ("code", &code),
                ("code_verifier", &pending.verifier),
                ("redirect_uri", REDIRECT_URI),
            ],
            None,
        )
        .await
    }

    /// # Errors
    /// Returns an error if Google refuses the grant or the token response is unusable.
    pub async fn refresh(&self, refresh_token: &str) -> Result<Tokens, Error> {
        self.exchange(
            [
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token),
            ],
            Some(refresh_token),
        )
        .await
    }

    async fn exchange<const N: usize>(
        &self,
        grant: [(&str, &str); N],
        current_refresh: Option<&str>,
    ) -> Result<Tokens, Error> {
        let form: Vec<_> = grant
            .into_iter()
            .chain([
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
            ])
            .collect();
        let response = self
            .client
            .post(&self.token_url)
            .form(&form)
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
        let refresh_token = tokens
            .refresh_token
            .filter(|token| !token.is_empty())
            .or_else(|| current_refresh.map(str::to_owned))
            .ok_or(Error::InvalidTokens)?;
        let expires_at = oauth::expiry(tokens.expires_in).ok_or(Error::InvalidTokens)?;
        if tokens.access_token.is_empty() {
            return Err(Error::InvalidTokens);
        }
        Ok(Tokens {
            access_token: tokens.access_token,
            refresh_token,
            expires_at,
        })
    }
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
}

pub(super) fn parse_callback(pasted: &str, expected_state: &str) -> Result<String, Error> {
    let pasted = pasted.trim();
    let url = if let Ok(url) = Url::parse(pasted) {
        if url.scheme() != "http"
            || url.host_str() != Some("localhost")
            || url.port() != Some(51121)
            || url.path() != "/oauth-callback"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(Error::InvalidCallback);
        }
        url
    } else {
        let mut url = Url::parse(REDIRECT_URI).map_err(|_| Error::InvalidCallback)?;
        url.set_query(Some(pasted.strip_prefix('?').unwrap_or(pasted)));
        url
    };
    let mut code = None;
    let mut state = None;
    for (key, value) in url.query_pairs() {
        match key.as_ref() {
            "error" => return Err(Error::CallbackRefused),
            "code" if code.is_none() => code = Some(value),
            "state" if state.is_none() => state = Some(value),
            "code" | "state" => return Err(Error::InvalidCallback),
            _ => {}
        }
    }
    let code = code
        .filter(|code| !code.is_empty())
        .ok_or(Error::MissingCode)?;
    if state.as_deref() != Some(expected_state) {
        return Err(Error::StateMismatch);
    }
    Ok(code.into_owned())
}

pub(super) fn base_url(value: &str, allow_test_http: bool) -> Result<String, Error> {
    oauth::base_url(value, allow_test_http).ok_or(Error::InvalidBaseUrl)
}
