// Copyright 2024 Block, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Adapted from Goose crates/goose/src/providers/chatgpt_codex.rs at
// fa09753f35bfbfc42686c79b2f7e59268ceb9e56.

use std::{
    fmt,
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep, timeout_at};

use super::{ChatGptError, base_url, http_client};

pub const DEFAULT_AUTH_ISSUER: &str = "https://auth.openai.com";
const CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
const DEVICE_LOGIN_WINDOW: Duration = Duration::from_mins(15);

#[derive(Clone, Serialize, Deserialize)]
pub struct ChatGptTokens {
    pub access_token: String,
    pub refresh_token: String,
    pub id_token: Option<String>,
    pub account_id: String,
    pub expires_at: SystemTime,
}

impl fmt::Debug for ChatGptTokens {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ChatGptTokens")
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

impl ChatGptTokens {
    #[must_use]
    pub fn access(&self) -> ChatGptAccess {
        ChatGptAccess {
            access_token: self.access_token.clone(),
            account_id: self.account_id.clone(),
            expires_at: self.expires_at,
        }
    }

    /// Plan hint from the issuer's ID token, used when usage does not report a plan.
    #[must_use]
    pub fn plan_type(&self) -> Option<String> {
        self.id_token
            .as_deref()
            .and_then(jwt_claims)?
            .auth_claims?
            .chatgpt_plan_type
            .as_ref()?
            .as_str()
            .filter(|plan| !plan.trim().is_empty())
            .map(str::to_owned)
    }
}

pub struct ChatGptAccess {
    pub access_token: String,
    pub account_id: String,
    pub expires_at: SystemTime,
}

impl ChatGptAccess {
    pub fn from_stored(
        access_token: String,
        account_id: Option<String>,
        stored_expiry: Option<SystemTime>,
    ) -> Result<Self, ChatGptError> {
        if access_token.is_empty() {
            return Err(ChatGptError::InvalidCredential);
        }
        let claims = jwt_claims(&access_token);
        let account_id = account_id
            .or_else(|| {
                claims
                    .as_ref()
                    .and_then(JwtClaims::account_id)
                    .map(str::to_owned)
            })
            .filter(|id| !id.is_empty())
            .ok_or(ChatGptError::MissingAccountId)?;
        let expires_at = stored_expiry
            .into_iter()
            .chain(claims.and_then(|claims| claims.expiry()))
            .min()
            .ok_or(ChatGptError::InvalidTokenExpiry)?;
        Ok(Self {
            access_token,
            account_id,
            expires_at,
        })
    }
}

impl From<ChatGptTokens> for ChatGptAccess {
    fn from(tokens: ChatGptTokens) -> Self {
        Self {
            access_token: tokens.access_token,
            account_id: tokens.account_id,
            expires_at: tokens.expires_at,
        }
    }
}

pub struct ChatGptDeviceLogin {
    issuer: String,
    user_code: String,
    verification_url: String,
    device_auth_id: String,
    poll_interval: Duration,
    deadline: Instant,
}

pub struct ChatGptDeviceApproval {
    issuer: String,
    code: DeviceCodeApproval,
}

impl fmt::Debug for ChatGptDeviceLogin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ChatGptDeviceLogin")
            .field("poll_interval", &self.poll_interval)
            .finish_non_exhaustive()
    }
}

impl ChatGptDeviceLogin {
    #[must_use]
    pub fn user_code(&self) -> &str {
        &self.user_code
    }

    #[must_use]
    pub fn verification_url(&self) -> &str {
        &self.verification_url
    }

    #[must_use]
    pub fn expires_at(&self) -> SystemTime {
        SystemTime::now() + self.deadline.saturating_duration_since(Instant::now())
    }
}

#[derive(Clone)]
pub struct ChatGptAuth {
    issuer: String,
    client: Client,
}

impl ChatGptAuth {
    pub fn new() -> Result<Self, ChatGptError> {
        Self::with_issuer(DEFAULT_AUTH_ISSUER)
    }

    pub fn with_issuer(issuer: &str) -> Result<Self, ChatGptError> {
        Ok(Self {
            issuer: base_url(issuer)?,
            client: http_client()
                .timeout(Duration::from_secs(30))
                .build()
                .map_err(|_| ChatGptError::ClientSetup)?,
        })
    }

    pub async fn start_device_login(&self) -> Result<ChatGptDeviceLogin, ChatGptError> {
        let started_at = Instant::now();
        let response = send_auth(
            self.client
                .post(format!("{}/api/accounts/deviceauth/usercode", self.issuer))
                .json(&json!({ "client_id": CLIENT_ID })),
        )
        .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(ChatGptError::DeviceLoginUnavailable);
        }

        let response: DeviceCodeResponse = oauth_json(response).await?;
        if response.device_auth_id.is_empty() || response.user_code.is_empty() {
            return Err(ChatGptError::InvalidAuthResponse);
        }
        let poll_interval = match response.interval {
            Some(Seconds::Number(seconds)) => seconds,
            Some(Seconds::String(seconds)) => seconds
                .trim()
                .parse()
                .map_err(|_| ChatGptError::InvalidAuthResponse)?,
            None => 5,
        };
        let lifetime = response
            .expires_in
            .map_or(DEVICE_LOGIN_WINDOW, Duration::from_secs)
            .min(DEVICE_LOGIN_WINDOW);
        Ok(ChatGptDeviceLogin {
            issuer: self.issuer.clone(),
            verification_url: format!("{}/codex/device", self.issuer),
            user_code: response.user_code,
            device_auth_id: response.device_auth_id,
            poll_interval: Duration::from_secs(poll_interval.max(1)),
            deadline: started_at + lifetime,
        })
    }

    pub async fn complete_device_login(
        &self,
        login: ChatGptDeviceLogin,
    ) -> Result<ChatGptTokens, ChatGptError> {
        let approval = self.wait_for_device_approval(login).await?;
        self.exchange_device_approval(approval).await
    }

    /// Wait for approval so a caller can retire the user code before token exchange.
    pub async fn wait_for_device_approval(
        &self,
        login: ChatGptDeviceLogin,
    ) -> Result<ChatGptDeviceApproval, ChatGptError> {
        if login.issuer != self.issuer {
            return Err(ChatGptError::DeviceLoginIssuerMismatch);
        }
        if Instant::now() >= login.deadline {
            return Err(ChatGptError::DeviceLoginExpired);
        }
        let code = timeout_at(login.deadline, self.poll_for_code(&login))
            .await
            .map_err(|_| ChatGptError::DeviceLoginExpired)??;
        Ok(ChatGptDeviceApproval {
            issuer: login.issuer,
            code,
        })
    }

    pub async fn exchange_device_approval(
        &self,
        approval: ChatGptDeviceApproval,
    ) -> Result<ChatGptTokens, ChatGptError> {
        if approval.issuer != self.issuer {
            return Err(ChatGptError::DeviceLoginIssuerMismatch);
        }
        let code = approval.code;
        if code.authorization_code.is_empty() || code.code_verifier.is_empty() {
            return Err(ChatGptError::InvalidAuthResponse);
        }
        let redirect_uri = format!("{}/deviceauth/callback", self.issuer);
        self.exchange(
            &[
                ("grant_type", "authorization_code"),
                ("client_id", CLIENT_ID),
                ("code", &code.authorization_code),
                ("code_verifier", &code.code_verifier),
                ("redirect_uri", &redirect_uri),
            ],
            None,
        )
        .await
    }

    /// Serialize refreshes per stored credential because the issuer may rotate its refresh token.
    pub async fn refresh(&self, current: &ChatGptTokens) -> Result<ChatGptTokens, ChatGptError> {
        if current.refresh_token.is_empty() {
            return Err(ChatGptError::InvalidCredential);
        }
        self.exchange(
            &[
                ("grant_type", "refresh_token"),
                ("client_id", CLIENT_ID),
                ("refresh_token", &current.refresh_token),
            ],
            Some(current),
        )
        .await
    }

    async fn poll_for_code(
        &self,
        login: &ChatGptDeviceLogin,
    ) -> Result<DeviceCodeApproval, ChatGptError> {
        let url = format!("{}/api/accounts/deviceauth/token", self.issuer);
        let body = json!({
            "device_auth_id": login.device_auth_id,
            "user_code": login.user_code,
        });
        loop {
            if Instant::now() >= login.deadline {
                return Err(ChatGptError::DeviceLoginExpired);
            }
            let response = send_auth(self.client.post(&url).json(&body)).await?;
            // The Codex issuer uses these statuses while waiting for browser approval.
            if !matches!(
                response.status(),
                StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
            ) {
                return oauth_json(response).await;
            }
            sleep(
                login
                    .poll_interval
                    .min(login.deadline.saturating_duration_since(Instant::now())),
            )
            .await;
        }
    }

    async fn exchange(
        &self,
        params: &[(&str, &str)],
        current: Option<&ChatGptTokens>,
    ) -> Result<ChatGptTokens, ChatGptError> {
        let requested_at = SystemTime::now();
        let response = send_auth(
            self.client
                .post(format!("{}/oauth/token", self.issuer))
                .form(params),
        )
        .await?;
        if current.is_some() {
            match response.status() {
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                    return Err(ChatGptError::RefreshRefused);
                }
                StatusCode::BAD_REQUEST => {
                    let error = response.json::<serde_json::Value>().await.ok();
                    let error = error.as_ref().and_then(|body| body.get("error"));
                    return Err(
                        if error.and_then(serde_json::Value::as_str) == Some("invalid_grant") {
                            ChatGptError::RefreshRefused
                        } else {
                            ChatGptError::OAuthStatus(StatusCode::BAD_REQUEST)
                        },
                    );
                }
                _ => {}
            }
        }
        let response: TokenResponse = oauth_json(response).await?;
        response.into_tokens(requested_at, current)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Seconds {
    Number(u64),
    String(String),
}

#[derive(Deserialize)]
struct DeviceCodeResponse {
    device_auth_id: String,
    #[serde(alias = "usercode")]
    user_code: String,
    interval: Option<Seconds>,
    expires_in: Option<u64>,
}

#[derive(Deserialize)]
struct DeviceCodeApproval {
    authorization_code: String,
    code_verifier: String,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    refresh_token: Option<String>,
    id_token: Option<String>,
    expires_in: Option<u64>,
}

impl TokenResponse {
    fn into_tokens(
        self,
        requested_at: SystemTime,
        current: Option<&ChatGptTokens>,
    ) -> Result<ChatGptTokens, ChatGptError> {
        let refresh_token = self
            .refresh_token
            .or_else(|| current.map(|tokens| tokens.refresh_token.clone()))
            .filter(|token| !token.is_empty())
            .ok_or(ChatGptError::InvalidAuthResponse)?;
        if self.access_token.is_empty() {
            return Err(ChatGptError::InvalidAuthResponse);
        }

        let id_claims = self.id_token.as_deref().and_then(jwt_claims);
        let access_claims = jwt_claims(&self.access_token);
        let account_id = id_claims
            .as_ref()
            .and_then(JwtClaims::account_id)
            .or_else(|| access_claims.as_ref().and_then(JwtClaims::account_id))
            .or_else(|| current.map(|tokens| tokens.account_id.as_str()))
            .filter(|id| !id.is_empty())
            .ok_or(ChatGptError::MissingAccountId)?
            .to_owned();

        let relative_expiry = self
            .expires_in
            .and_then(|seconds| requested_at.checked_add(Duration::from_secs(seconds)));
        let jwt_expiry = access_claims.and_then(|claims| claims.expiry());
        let expires_at = relative_expiry
            .into_iter()
            .chain(jwt_expiry)
            .min()
            .ok_or(ChatGptError::InvalidTokenExpiry)?;

        Ok(ChatGptTokens {
            access_token: self.access_token,
            refresh_token,
            id_token: self
                .id_token
                .or_else(|| current.and_then(|tokens| tokens.id_token.clone())),
            account_id,
            expires_at,
        })
    }
}

#[derive(Deserialize)]
struct JwtClaims {
    exp: Option<u64>,
    chatgpt_account_id: Option<String>,
    #[serde(rename = "https://api.openai.com/auth")]
    auth_claims: Option<AuthClaims>,
}

#[derive(Deserialize)]
struct AuthClaims {
    chatgpt_account_id: Option<String>,
    chatgpt_plan_type: Option<Value>,
}

impl JwtClaims {
    fn expiry(&self) -> Option<SystemTime> {
        self.exp
            .filter(|seconds| *seconds > 0)
            .and_then(|seconds| SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(seconds)))
    }

    fn account_id(&self) -> Option<&str> {
        self.chatgpt_account_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .or_else(|| self.auth_claims.as_ref()?.chatgpt_account_id.as_deref())
            .filter(|id| !id.is_empty())
    }
}

fn jwt_claims(token: &str) -> Option<JwtClaims> {
    // These claims are routing and expiry hints from the issuer's HTTPS token response.
    let mut parts = token.split('.');
    let (_, payload, _) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let payload = URL_SAFE_NO_PAD.decode(payload).ok()?;
    serde_json::from_slice(&payload).ok()
}

async fn send_auth(request: RequestBuilder) -> Result<Response, ChatGptError> {
    request.send().await.map_err(|_| ChatGptError::AuthRequest)
}

async fn oauth_json<T: DeserializeOwned>(response: Response) -> Result<T, ChatGptError> {
    if !response.status().is_success() {
        return Err(ChatGptError::OAuthStatus(response.status()));
    }
    response
        .json()
        .await
        .map_err(|_| ChatGptError::InvalidAuthResponse)
}
