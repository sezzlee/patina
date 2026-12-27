// Adapted from opencode-anthropic-auth src/index.ts and src/transform.ts
// at 93cdd23b95f84a1d495744c2e6cc4058b5a86381 (MIT).

use std::{fmt, io, sync::Arc, time::Duration};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::{StreamExt as _, TryStreamExt as _};
use oi_kit_provider_types::{
    base::{MessageStream, Provider},
    conversation::message::Message,
    errors::ProviderError,
    formats::anthropic::{
        ANTHROPIC_PROVIDER_NAME, AnthropicFormatOptions, create_request,
        response_to_streaming_message,
    },
    model::ModelConfig,
};
use oi_kit_providers::{anthropic::ANTHROPIC_API_VERSION, http_status::extract_retry_after};
use reqwest::{Response, StatusCode, header};
use rmcp::model::Tool;
use serde_json::Value;
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    io::StreamReader,
};
use zeroize::Zeroizing;

use super::request::{self, BETAS, USER_AGENT};
use crate::limits::{self, Source};
use crate::{
    anthropic_capabilities::anthropic,
    key_check::{MAX_PAGES, Models, is_text_model, read_metadata},
    oauth,
    rate_limits::{SubscriptionRateLimitWindow, SubscriptionRateLimits, iso_timestamp},
    rejection::Rejection,
};

const API_BASE: &str = "https://api.anthropic.com";
const MODELS_TIMEOUT: Duration = Duration::from_secs(15);
const USAGE_BETA: &str = "oauth-2025-04-20";
const FIVE_HOUR_WINDOW_MINUTES: i64 = 5 * 60;
const SEVEN_DAY_WINDOW_MINUTES: i64 = 7 * 24 * 60;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const READ_TIMEOUT: Duration = Duration::from_mins(2);

#[derive(Debug, thiserror::Error)]
pub enum ClaudeCallError {
    #[error("invalid Claude endpoint base URL")]
    InvalidBaseUrl,
    #[error("could not build the Claude model request")]
    InvalidModelRequest,
    #[error("Claude request failed")]
    Request,
    #[error("Claude rejected the subscription credential")]
    Unauthorized,
    #[error("Claude rate limit exceeded")]
    RateLimited(Option<Duration>),
    #[error("Claude context length exceeded")]
    ContextLengthExceeded,
    #[error("Claude request failed with status {0}")]
    Status(StatusCode),
    #[error(transparent)]
    Rejected(ProviderError),
}

#[derive(Clone)]
pub struct ClaudeAccess {
    pub access_token: Arc<Zeroizing<String>>,
}

#[derive(Clone)]
pub struct ClaudeBackend {
    client: reqwest::Client,
    messages_url: String,
    models_url: String,
    usage_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeModel {
    pub id: String,
    pub display_name: Option<String>,
    pub efforts: Vec<String>,
    pub capabilities: Option<patina_contracts::admin::ModelCapabilities>,
}

#[derive(serde::Deserialize)]
struct UsageResponse {
    five_hour: Option<UsageWindow>,
    seven_day: Option<UsageWindow>,
}

#[derive(serde::Deserialize)]
struct UsageWindow {
    utilization: Option<f64>,
    resets_at: Option<String>,
}

impl UsageWindow {
    fn into_window(self, window_minutes: i64) -> Option<SubscriptionRateLimitWindow> {
        let used_percent = self.utilization.filter(|percent| percent.is_finite())?;
        Some(SubscriptionRateLimitWindow {
            used_percent,
            window_minutes: Some(window_minutes),
            resets_at: self
                .resets_at
                .and_then(|time| DateTime::parse_from_rfc3339(&time).ok())
                .map(|time| iso_timestamp(time.with_timezone(&Utc))),
        })
    }
}

impl fmt::Debug for ClaudeBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClaudeBackend")
            .finish_non_exhaustive()
    }
}

impl ClaudeBackend {
    /// # Errors
    /// Returns an error if the HTTP client cannot be built.
    pub fn new() -> Result<Self, ClaudeCallError> {
        Self::build(API_BASE, false)
    }

    /// # Errors
    /// Rejects a base that is not https or a loopback test server.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_test_base(base: &str) -> Result<Self, ClaudeCallError> {
        Self::build(base, true)
    }

    fn build(base: &str, allow_test_http: bool) -> Result<Self, ClaudeCallError> {
        let base = oauth::base_url(base, allow_test_http).ok_or(ClaudeCallError::InvalidBaseUrl)?;
        let client = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_TIMEOUT)
            .build()
            .map_err(|_| ClaudeCallError::Request)?;
        Ok(Self {
            client,
            messages_url: format!("{base}/v1/messages?beta=true"),
            models_url: format!("{base}/v1/models?limit=1000"),
            usage_url: format!("{base}/api/oauth/usage"),
        })
    }

    /// The text models the subscription may call.
    ///
    /// # Errors
    /// Returns an error if Anthropic cannot be reached, refuses the token or answers with a
    /// list that cannot be read.
    pub async fn list_models(
        &self,
        access: &ClaudeAccess,
    ) -> Result<Vec<ClaudeModel>, ClaudeCallError> {
        let mut models = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut url =
                url::Url::parse(&self.models_url).map_err(|_| ClaudeCallError::InvalidBaseUrl)?;
            if let Some(ref cursor) = cursor {
                url.query_pairs_mut().append_pair("after_id", cursor);
            }
            let request = self
                .client
                .get(url)
                .timeout(MODELS_TIMEOUT)
                .bearer_auth(access.access_token.as_str())
                .header("anthropic-version", ANTHROPIC_API_VERSION)
                .header("anthropic-beta", BETAS)
                .header(header::USER_AGENT, USER_AGENT);
            let response = request.send().await.map_err(|_| ClaudeCallError::Request)?;
            match response.status() {
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                    return Err(ClaudeCallError::Unauthorized);
                }
                StatusCode::OK => {}
                status => return Err(ClaudeCallError::Status(status)),
            }
            let (page, next) = read_metadata::<Models>(response)
                .await
                .and_then(Models::page)
                .ok_or(ClaudeCallError::Request)?;
            for model in page.into_iter().filter(|model| is_text_model(&model.id)) {
                let capabilities = anthropic(&model.fields);
                models.push(ClaudeModel {
                    id: model.id,
                    display_name: model.fields["display_name"]
                        .as_str()
                        .filter(|name| !name.is_empty())
                        .map(str::to_owned),
                    efforts: capabilities.effort_names(),
                    capabilities: capabilities.into_option(),
                });
            }
            if next.is_none() {
                return Ok(models);
            }
            cursor = next;
        }
        Err(ClaudeCallError::Request)
    }
}

impl ClaudeBackend {
    /// The account's five-hour and seven-day usage windows, or `None` when it reports neither.
    ///
    /// # Errors
    /// Returns an error if Anthropic cannot be reached, refuses the token or answers with a
    /// body that cannot be read.
    pub async fn read_usage(
        &self,
        access: &ClaudeAccess,
    ) -> Result<Option<SubscriptionRateLimits>, ClaudeCallError> {
        let response = self
            .client
            .get(&self.usage_url)
            .timeout(MODELS_TIMEOUT)
            .bearer_auth(access.access_token.as_str())
            .header("anthropic-beta", USAGE_BETA)
            .header(header::USER_AGENT, USER_AGENT)
            .send()
            .await
            .map_err(|_| ClaudeCallError::Request)?;
        match response.status() {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                return Err(ClaudeCallError::Unauthorized);
            }
            status if !status.is_success() => return Err(ClaudeCallError::Status(status)),
            _ => {}
        }
        let usage: UsageResponse = response
            .json()
            .await
            .map_err(|_| ClaudeCallError::Request)?;
        let primary = usage
            .five_hour
            .and_then(|window| window.into_window(FIVE_HOUR_WINDOW_MINUTES));
        let secondary = usage
            .seven_day
            .and_then(|window| window.into_window(SEVEN_DAY_WINDOW_MINUTES));
        if primary.is_none() && secondary.is_none() {
            return Ok(None);
        }
        Ok(Some(SubscriptionRateLimits {
            primary,
            secondary,
            ordinary_usage_allowed: None,
            checked_at: iso_timestamp(Utc::now()),
        }))
    }
}

pub struct ClaudeProvider {
    backend: ClaudeBackend,
    access: ClaudeAccess,
}

impl fmt::Debug for ClaudeProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClaudeProvider")
            .finish_non_exhaustive()
    }
}

impl ClaudeProvider {
    #[must_use]
    pub const fn new(access: ClaudeAccess, backend: ClaudeBackend) -> Self {
        Self { backend, access }
    }

    /// # Errors
    /// Returns an error if the request cannot be built or Anthropic refuses it.
    pub async fn stream(
        &self,
        model_config: &ModelConfig,
        system: &str,
        messages: &[Message],
        tools: &[Tool],
    ) -> Result<MessageStream, ClaudeCallError> {
        let mut payload = create_request(
            ANTHROPIC_PROVIDER_NAME,
            model_config,
            system,
            messages,
            tools,
            AnthropicFormatOptions::default(),
        )
        .map_err(|_| ClaudeCallError::InvalidModelRequest)?;
        payload["stream"] = Value::Bool(true);
        let names = request::disguise(&mut payload).ok_or(ClaudeCallError::InvalidModelRequest)?;
        crate::prefix::record(&payload);
        let response = self
            .backend
            .client
            .post(&self.backend.messages_url)
            .bearer_auth(self.access.access_token.as_str())
            .header("anthropic-version", ANTHROPIC_API_VERSION)
            .header("anthropic-beta", BETAS)
            .header(header::USER_AGENT, USER_AGENT)
            .json(&payload)
            .send()
            .await
            .map_err(|_| ClaudeCallError::Request)?;
        if !response.status().is_success() {
            return Err(status_error(response, &payload).await);
        }
        let retry_after = extract_retry_after(response.headers(), None);
        let headers = response.headers().clone();
        let bytes = response
            .bytes_stream()
            .map_err(|_| io::Error::other("could not read the Claude response stream"));
        let lines = FramedRead::new(StreamReader::new(bytes), LinesCodec::new())
            .map_err(Into::into)
            .and_then(move |line| {
                let limit = limits::stream_error(Source::Claude, &line, &headers);
                async move {
                    match limit {
                        Some(error) => Err(error.into()),
                        None => Ok(line),
                    }
                }
            })
            .map_ok(move |line| names.restore_line(line));
        let stream = response_to_streaming_message(Box::pin(lines)).map(move |item| {
            item.map_err(|error| match error.downcast_ref::<ProviderError>() {
                Some(error) if limits::refusal(error).is_some() => error.clone(),
                _ => ProviderError::sanitized_stream_error(error, retry_after),
            })
        });
        Ok(Box::pin(stream))
    }
}

#[async_trait]
impl Provider for ClaudeProvider {
    fn get_name(&self) -> &'static str {
        "claude"
    }

    async fn stream(
        &self,
        model_config: &ModelConfig,
        system: &str,
        messages: &[Message],
        tools: &[Tool],
    ) -> Result<MessageStream, ProviderError> {
        Self::stream(self, model_config, system, messages, tools)
            .await
            .map_err(ProviderError::from)
    }
}

impl From<ClaudeCallError> for ProviderError {
    fn from(error: ClaudeCallError) -> Self {
        match error {
            ClaudeCallError::Rejected(error) => error,
            ClaudeCallError::Unauthorized => Self::Authentication(error.to_string()),
            ClaudeCallError::RateLimited(retry_delay) => Self::RateLimitExceeded {
                details: error.to_string(),
                retry_delay,
            },
            ClaudeCallError::ContextLengthExceeded => {
                Self::ContextLengthExceeded(error.to_string())
            }
            ClaudeCallError::InvalidModelRequest => Self::InvalidValue(error.to_string()),
            ClaudeCallError::Request => Self::NetworkError(error.to_string()),
            ClaudeCallError::InvalidBaseUrl | ClaudeCallError::Status(_) => {
                Self::RequestFailed(error.to_string())
            }
        }
    }
}

async fn status_error(response: Response, request: &Value) -> ClaudeCallError {
    let status = response.status();
    let retry_delay = extract_retry_after(response.headers(), None);
    let headers = response.headers().clone();
    let body = crate::rejection::read_body(response).await;
    if let Some(error) = limits::classify(Source::Claude, status, &headers, body.as_ref()) {
        return ClaudeCallError::Rejected(
            crate::rejection::Rejection::new(status, body.as_ref(), request).wrap(error),
        );
    }
    let classification = match status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => ClaudeCallError::Unauthorized,
        StatusCode::TOO_MANY_REQUESTS => ClaudeCallError::RateLimited(retry_delay),
        StatusCode::PAYLOAD_TOO_LARGE => ClaudeCallError::ContextLengthExceeded,
        StatusCode::BAD_REQUEST => {
            let too_long = body
                .as_ref()
                .and_then(|body| body.get("error")?.get("message")?.as_str())
                .is_some_and(|message| message.to_ascii_lowercase().contains("prompt is too long"));
            if too_long {
                ClaudeCallError::ContextLengthExceeded
            } else {
                ClaudeCallError::Status(StatusCode::BAD_REQUEST)
            }
        }
        status => ClaudeCallError::Status(status),
    };
    ClaudeCallError::Rejected(
        Rejection::new(status, body.as_ref(), request).wrap(classification.into()),
    )
}
