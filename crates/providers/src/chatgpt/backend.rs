use std::time::{Duration, SystemTime};

use chrono::{DateTime, SecondsFormat, Utc};
use reqwest::{
    Client, Method, RequestBuilder, Response,
    header::{ACCEPT, AUTHORIZATION, HeaderValue, USER_AGENT},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{ChatGptAccess, ChatGptError, base_url, http_client};

pub const DEFAULT_BACKEND_URL: &str = "https://chatgpt.com/backend-api/codex";
const CODEX_VERSION: &str = "0.169.0";
const ORIGINATOR: &str = "codex_cli_rs";
const MAX_MODELS: usize = 100;
const METADATA_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct ChatGptBackend {
    client: Client,
    codex_url: String,
    usage_url: String,
}

impl ChatGptBackend {
    pub fn with_backend(backend: &str) -> Result<Self, ChatGptError> {
        let codex_url = base_url(backend)?;
        let usage_base = codex_url.strip_suffix("/codex").unwrap_or(&codex_url);
        let usage_url = format!("{usage_base}/wham/usage");
        let client = http_client()
            .read_timeout(Duration::from_mins(2))
            .build()
            .map_err(|_| ChatGptError::ClientSetup)?;
        Ok(Self {
            client,
            codex_url,
            usage_url,
        })
    }

    pub async fn list_models(
        &self,
        access: &ChatGptAccess,
    ) -> Result<Vec<ProviderModel>, ChatGptError> {
        let url = format!("{}/models?client_version={CODEX_VERSION}", self.codex_url);
        let request = self
            .request(Method::GET, &url, access)?
            .header("version", CODEX_VERSION);
        let ModelsResponse { mut models } = metadata_json(request).await?;
        models.sort_by_key(|model| model.priority.unwrap_or(i32::MAX));
        Ok(models
            .into_iter()
            .filter(|model| model.visibility.as_deref() == Some("list"))
            .filter_map(|model| {
                let id = model.slug.filter(|id| !id.trim().is_empty())?;
                Some(ProviderModel {
                    id,
                    display_name: model.display_name,
                    efforts: model
                        .supported_reasoning_levels
                        .unwrap_or_default()
                        .into_iter()
                        .filter_map(|level| level.effort)
                        .collect(),
                })
            })
            .take(MAX_MODELS)
            .collect())
    }

    pub async fn read_usage(&self, access: &ChatGptAccess) -> Result<ChatGptUsage, ChatGptError> {
        let request = self.request(Method::GET, &self.usage_url, access)?;
        let usage: UsageResponse = metadata_json(request).await?;
        Ok(ChatGptUsage {
            plan_type: usage.plan_type.filter(|plan| !plan.trim().is_empty()),
            rate_limits: usage.rate_limit.and_then(|limit| {
                let ordinary_usage_allowed = limit.ordinary_usage_allowed();
                let primary = limit.primary_window.and_then(UsageWindow::into_window);
                let secondary = limit.secondary_window.and_then(UsageWindow::into_window);
                if primary.is_none() && secondary.is_none() && ordinary_usage_allowed.is_none() {
                    return None;
                }
                Some(SubscriptionRateLimits {
                    primary,
                    secondary,
                    ordinary_usage_allowed,
                    checked_at: iso_timestamp(Utc::now()),
                })
            }),
        })
    }

    // The backend routes a request to its prompt cache by the session-id header, not by
    // prompt_cache_key in the body; without it most calls in a conversation miss the cache.
    pub(super) fn responses(
        &self,
        access: &ChatGptAccess,
        session_id: Option<&str>,
    ) -> Result<RequestBuilder, ChatGptError> {
        let request = self.request(
            Method::POST,
            &format!("{}/responses", self.codex_url),
            access,
        )?;
        let request = request
            .header("version", CODEX_VERSION)
            .header(ACCEPT, "text/event-stream");
        Ok(
            match session_id.and_then(|id| HeaderValue::from_str(id).ok()) {
                Some(id) => request.header("session-id", id),
                None => request,
            },
        )
    }

    fn request(
        &self,
        method: Method,
        url: &str,
        access: &ChatGptAccess,
    ) -> Result<RequestBuilder, ChatGptError> {
        if access.expires_at <= SystemTime::now() {
            return Err(ChatGptError::AccessTokenExpired);
        }
        if access.access_token.is_empty() || access.account_id.is_empty() {
            return Err(ChatGptError::InvalidCredential);
        }
        let mut authorization = HeaderValue::from_str(&format!("Bearer {}", access.access_token))
            .map_err(|_| ChatGptError::InvalidCredential)?;
        authorization.set_sensitive(true);
        let mut account_id = HeaderValue::from_str(&access.account_id)
            .map_err(|_| ChatGptError::InvalidCredential)?;
        account_id.set_sensitive(true);
        Ok(self
            .client
            .request(method, url)
            .header(AUTHORIZATION, authorization)
            .header("chatgpt-account-id", account_id)
            .header("originator", ORIGINATOR)
            .header(USER_AGENT, format!("{ORIGINATOR}/{CODEX_VERSION}")))
    }
}

async fn metadata_json<T: DeserializeOwned>(request: RequestBuilder) -> Result<T, ChatGptError> {
    let response: Response = request
        .header(ACCEPT, "application/json")
        .timeout(METADATA_TIMEOUT)
        .send()
        .await
        .map_err(|_| ChatGptError::BackendRequest)?;
    if !response.status().is_success() {
        return Err(ChatGptError::BackendStatus(response.status()));
    }
    response
        .json()
        .await
        .map_err(|_| ChatGptError::InvalidMetadata)
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderModel {
    pub id: String,
    pub display_name: Option<String>,
    pub efforts: Vec<String>,
}

#[derive(Debug)]
pub struct ChatGptUsage {
    pub plan_type: Option<String>,
    pub rate_limits: Option<SubscriptionRateLimits>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionRateLimits {
    pub primary: Option<SubscriptionRateLimitWindow>,
    pub secondary: Option<SubscriptionRateLimitWindow>,
    pub ordinary_usage_allowed: Option<bool>,
    pub checked_at: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionRateLimitWindow {
    pub used_percent: f64,
    pub window_minutes: Option<i64>,
    pub resets_at: Option<String>,
}

#[derive(Deserialize)]
struct ModelsResponse {
    models: Vec<ModelInfo>,
}

#[derive(Deserialize)]
struct ModelInfo {
    slug: Option<String>,
    display_name: Option<String>,
    visibility: Option<String>,
    supported_reasoning_levels: Option<Vec<ReasoningLevel>>,
    priority: Option<i32>,
}

#[derive(Deserialize)]
struct ReasoningLevel {
    effort: Option<String>,
}

#[derive(Deserialize)]
struct UsageResponse {
    plan_type: Option<String>,
    rate_limit: Option<UsageRateLimit>,
}

#[derive(Deserialize)]
struct UsageRateLimit {
    allowed: Option<bool>,
    limit_reached: Option<bool>,
    primary_window: Option<UsageWindow>,
    secondary_window: Option<UsageWindow>,
}

impl UsageRateLimit {
    fn ordinary_usage_allowed(&self) -> Option<bool> {
        if self.limit_reached == Some(true) {
            Some(false)
        } else {
            self.allowed
        }
    }
}

#[derive(Deserialize)]
struct UsageWindow {
    used_percent: Option<f64>,
    limit_window_seconds: Option<i32>,
    reset_at: Option<i64>,
}

impl UsageWindow {
    fn into_window(self) -> Option<SubscriptionRateLimitWindow> {
        Some(SubscriptionRateLimitWindow {
            used_percent: self.used_percent?,
            window_minutes: self
                .limit_window_seconds
                .filter(|seconds| *seconds > 0)
                .map(|seconds| (i64::from(seconds) + 59) / 60),
            resets_at: self
                .reset_at
                .and_then(|seconds| DateTime::from_timestamp(seconds, 0))
                .map(iso_timestamp),
        })
    }
}

fn iso_timestamp(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Millis, true)
}
