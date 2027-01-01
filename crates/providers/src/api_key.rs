use std::error::Error;
use std::fmt;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use crate::limits::{self, Source};
use async_trait::async_trait;
use futures_util::{StreamExt as _, TryStreamExt as _, stream::poll_fn};
use oi_kit_provider_types::{
    base::MessageStream,
    canonical::maybe_get_canonical_model,
    conversation::message::Message,
    errors::ProviderError,
    formats::{
        anthropic::{self, ANTHROPIC_PROVIDER_NAME},
        google,
        openai::extract_reasoning_effort,
        openai_responses::{
            create_responses_request_for_model, is_encrypted_reasoning_error, strip_reasoning_items,
        },
    },
    model::ModelConfig,
    retry::{RetryConfig, retry_operation},
};
use oi_kit_providers::anthropic::{ANTHROPIC_API_VERSION, AnthropicProviderBuilder};
use oi_kit_providers::api_client::{ApiClient, AuthMethod};
use oi_kit_providers::base::Provider;
use oi_kit_providers::google::{GOOGLE_API_HOST, GOOGLE_PROVIDER_NAME, GoogleProvider};
use oi_kit_providers::http_status::{extract_retry_after, map_http_error};
use oi_kit_providers::openai::OpenAiProviderBuilder;
use rmcp::model::Tool;
use serde_json::Value;
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    io::StreamReader,
};

use crate::openai_compatible::{CompatibleBaseUrl, OPENAI_COMPATIBLE_PROVIDER_NAME, address};
use crate::rejection::Rejection;

const OPENAI_HOST: &str = "https://api.openai.com";
const ANTHROPIC_HOST: &str = "https://api.anthropic.com";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApiKeyProvider {
    OpenAi,
    Anthropic,
    Google,
}

impl ApiKeyProvider {
    fn default_host(self) -> &'static str {
        match self {
            Self::OpenAi => OPENAI_HOST,
            Self::Anthropic => ANTHROPIC_HOST,
            Self::Google => GOOGLE_API_HOST,
        }
    }
}

pub struct ApiKey(String);

impl ApiKey {
    pub fn new(key: impl Into<String>) -> Self {
        Self(key.into())
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey([hidden])")
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error("the API key is empty")]
    EmptyKey,
    #[error("the base URL is invalid")]
    InvalidBaseUrl,
    #[error("could not build the {provider:?} client")]
    Client {
        provider: ApiKeyProvider,
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
    #[error("could not build the OpenAI-compatible client")]
    OpenAiCompatibleClient {
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
}

pub fn build_api_key_provider(
    provider: ApiKeyProvider,
    key: ApiKey,
) -> Result<Arc<dyn Provider>, BuildError> {
    build_at(provider, provider.default_host(), key)
}

pub fn build_worker_openai_provider(key: ApiKey) -> Result<impl Provider, BuildError> {
    Ok(OpenAiRunProvider::new(openai_client(OPENAI_HOST, key)?))
}

pub fn build_worker_api_key_provider(
    provider: ApiKeyProvider,
    key: ApiKey,
) -> Result<Arc<dyn Provider>, BuildError> {
    build_worker_at(provider, provider.default_host(), key)
}

pub fn build_worker_openai_compatible_provider(
    base_url: &str,
    key: ApiKey,
) -> Result<Arc<dyn Provider>, BuildError> {
    Ok(Arc::new(OpenAiRunProvider::openai_compatible(
        base_url, key,
    )?))
}

#[cfg(any(test, feature = "test-support"))]
pub fn build_worker_api_key_provider_at(
    provider: ApiKeyProvider,
    host: &str,
    key: ApiKey,
) -> Result<Arc<dyn Provider>, BuildError> {
    build_worker_at(provider, host, key)
}

fn build_worker_at(
    provider: ApiKeyProvider,
    host: &str,
    ApiKey(key): ApiKey,
) -> Result<Arc<dyn Provider>, BuildError> {
    if provider == ApiKeyProvider::OpenAi {
        return Ok(Arc::new(OpenAiRunProvider::new(openai_client(
            host,
            ApiKey(key),
        )?)));
    }
    if key.trim().is_empty() {
        return Err(BuildError::EmptyKey);
    }
    let mut key = reqwest::header::HeaderValue::from_str(&key)
        .map_err(|source| client_error(provider, source))?;
    key.set_sensitive(true);
    let client = reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|source| client_error(provider, source))?;
    let host = reqwest::Url::parse(host).map_err(|source| client_error(provider, source))?;
    Ok(Arc::new(KeyRunProvider {
        provider,
        client,
        host,
        key,
    }))
}

struct KeyRunProvider {
    provider: ApiKeyProvider,
    client: reqwest::Client,
    host: reqwest::Url,
    key: reqwest::header::HeaderValue,
}

#[async_trait]
impl Provider for KeyRunProvider {
    fn get_name(&self) -> &str {
        match self.provider {
            ApiKeyProvider::Anthropic => ANTHROPIC_PROVIDER_NAME,
            ApiKeyProvider::Google => GOOGLE_PROVIDER_NAME,
            ApiKeyProvider::OpenAi => "openai",
        }
    }

    async fn stream(
        &self,
        config: &ModelConfig,
        system: &str,
        messages: &[Message],
        tools: &[Tool],
    ) -> Result<MessageStream, ProviderError> {
        // The oi-kit clients retry 429 responses internally. The worker must publish the
        // cooldown on the first response so other workers stop using this key.
        let invalid_request = || ProviderError::InvalidValue("Invalid model request".into());
        let mut url = self.host.clone();
        let (request, payload) = match self.provider {
            ApiKeyProvider::Anthropic => {
                let mut payload = anthropic::create_request(
                    ANTHROPIC_PROVIDER_NAME,
                    config,
                    system,
                    messages,
                    tools,
                    anthropic::AnthropicFormatOptions {
                        mid_conversation_system: true,
                        ..anthropic::AnthropicFormatOptions::default()
                    },
                )
                .map_err(|_| invalid_request())?;
                payload["stream"] = Value::Bool(true);
                url.set_path("/v1/messages");
                let mut request = self
                    .client
                    .post(url)
                    .header("x-api-key", self.key.clone())
                    .header("anthropic-version", ANTHROPIC_API_VERSION);
                if anthropic::block_binding_behavior(&payload).is_some() {
                    request =
                        request.header("anthropic-beta", anthropic::THINKING_BINDING_CONTROLS_BETA);
                }
                (request, payload)
            }
            ApiKeyProvider::Google => {
                let payload = google::create_request(config, system, messages, tools)
                    .map_err(|_| invalid_request())?;
                url.path_segments_mut()
                    .map_err(|()| invalid_request())?
                    .clear()
                    .extend([
                        "v1beta",
                        "models",
                        &format!("{}:streamGenerateContent", config.model_name),
                    ]);
                url.set_query(Some("alt=sse"));
                (
                    self.client
                        .post(url)
                        .header("x-goog-api-key", self.key.clone()),
                    payload,
                )
            }
            ApiKeyProvider::OpenAi => return Err(invalid_request()),
        };
        crate::prefix::record(&payload);
        let response = request
            .json(&payload)
            .send()
            .await
            .map_err(|_| ProviderError::NetworkError("Provider request failed".into()))?;
        let response = checked_status(response, &payload, self.provider, None).await?;
        let retry_after = extract_retry_after(response.headers(), None);
        let headers = response.headers().clone();
        let bytes = response
            .bytes_stream()
            .map_err(|_| io::Error::other("Provider response stream failed"));
        let lines = Box::pin(
            FramedRead::new(StreamReader::new(bytes), LinesCodec::new())
                .map_err(Into::into)
                .and_then(move |line| {
                    let error = limits::stream_error(Source::Key, &line, &headers);
                    async move {
                        match error {
                            Some(e) => Err(e.into()),
                            None => Ok(line),
                        }
                    }
                }),
        );
        let mut stream: MessageStream = match self.provider {
            ApiKeyProvider::Anthropic => Box::pin(
                anthropic::response_to_streaming_message(lines).map(move |item| {
                    item.map_err(|error| match error.downcast_ref::<ProviderError>() {
                        Some(e) if limits::refusal(e).is_some() => e.clone(),
                        _ => ProviderError::sanitized_stream_error(error, retry_after),
                    })
                }),
            ),
            ApiKeyProvider::Google => Box::pin(google::response_to_streaming_message(lines).map(
                move |item| {
                    item.map_err(|error| match error.downcast_ref::<ProviderError>() {
                        Some(e) if limits::refusal(e).is_some() => e.clone(),
                        _ => ProviderError::sanitized_stream_error(error, retry_after),
                    })
                },
            )),
            ApiKeyProvider::OpenAi => return Err(invalid_request()),
        };
        // Upstream stream decoders can log fields from the raw provider response.
        Ok(Box::pin(poll_fn(move |cx| {
            tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
                stream.as_mut().poll_next(cx)
            })
        })))
    }
}

fn openai_client(host: &str, ApiKey(key): ApiKey) -> Result<ApiClient, BuildError> {
    if key.trim().is_empty() {
        return Err(BuildError::EmptyKey);
    }
    ApiClient::with_timeout_and_tls(
        host.to_owned(),
        AuthMethod::BearerToken(key),
        REQUEST_TIMEOUT,
        None,
    )
    .map_err(|source| client_error(ApiKeyProvider::OpenAi, source))
}

enum ResponsesTarget {
    OpenAi(ApiClient),
    OpenAiCompatible {
        client: reqwest::Client,
        responses_url: reqwest::Url,
        authorization: reqwest::header::HeaderValue,
        key: ApiKey,
    },
}

impl fmt::Debug for ResponsesTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OpenAi(client) => f.debug_tuple("OpenAi").field(client).finish(),
            Self::OpenAiCompatible { responses_url, .. } => f
                .debug_struct("OpenAiCompatible")
                .field("responses_url", responses_url)
                .finish_non_exhaustive(),
        }
    }
}

impl ResponsesTarget {
    const fn provider_name(&self) -> &'static str {
        match self {
            Self::OpenAi(_) => "openai",
            Self::OpenAiCompatible { .. } => OPENAI_COMPATIBLE_PROVIDER_NAME,
        }
    }

    fn redacted_secret(&self) -> Option<&str> {
        match self {
            Self::OpenAi(_) => None,
            Self::OpenAiCompatible {
                key: ApiKey(key), ..
            } => Some(key.as_str()),
        }
    }
}

/// A Responses API client that exposes the first rate limit to the worker.
#[derive(Debug)]
pub struct OpenAiRunProvider {
    target: ResponsesTarget,
}

impl OpenAiRunProvider {
    #[must_use]
    pub fn new(client: ApiClient) -> Self {
        Self {
            target: ResponsesTarget::OpenAi(client),
        }
    }

    /// # Errors
    /// Returns a [`BuildError`] if the key is empty, the base URL is invalid, or the HTTP client cannot be built.
    pub fn openai_compatible(base_url: &str, ApiKey(key): ApiKey) -> Result<Self, BuildError> {
        if key.trim().is_empty() {
            return Err(BuildError::EmptyKey);
        }
        let base = CompatibleBaseUrl::parse(base_url)?;
        let mut bearer = zeroize::Zeroizing::new(Vec::with_capacity("Bearer ".len() + key.len()));
        bearer.extend_from_slice(b"Bearer ");
        bearer.extend_from_slice(key.as_bytes());
        let mut authorization =
            reqwest::header::HeaderValue::from_maybe_shared(bytes::Bytes::from_owner(bearer))
                .map_err(|source| BuildError::OpenAiCompatibleClient {
                    source: source.into(),
                })?;
        authorization.set_sensitive(true);
        let client = address::client_builder(&base)
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|source| BuildError::OpenAiCompatibleClient {
                source: source.into(),
            })?;
        Ok(Self {
            target: ResponsesTarget::OpenAiCompatible {
                client,
                responses_url: base.endpoint("responses"),
                authorization,
                key: ApiKey(key),
            },
        })
    }

    async fn post(
        &self,
        config: &ModelConfig,
        payload: &Value,
    ) -> Result<reqwest::Response, ProviderError> {
        crate::prefix::record(payload);
        let secret = self.target.redacted_secret();
        let is_compatible = matches!(self.target, ResponsesTarget::OpenAiCompatible { .. });
        let request = || async {
            let response = match &self.target {
                ResponsesTarget::OpenAi(client) => {
                    client
                        .request("v1/responses")
                        .model_headers(config)?
                        .streaming(true)
                        .response_post(payload)
                        .await?
                }
                ResponsesTarget::OpenAiCompatible {
                    client,
                    responses_url,
                    authorization,
                    ..
                } => {
                    let mut headers = reqwest::header::HeaderMap::new();
                    if let Some(request_headers) = &config.request_headers {
                        for (name, value) in request_headers {
                            let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
                                .map_err(|_| {
                                    ProviderError::InvalidValue(
                                        "Invalid model request header".into(),
                                    )
                                })?;
                            let value =
                                reqwest::header::HeaderValue::from_str(value).map_err(|_| {
                                    ProviderError::InvalidValue(
                                        "Invalid model request header".into(),
                                    )
                                })?;
                            headers.insert(name, value);
                        }
                    }
                    headers.insert(reqwest::header::AUTHORIZATION, authorization.clone());
                    client
                        .post(responses_url.clone())
                        .headers(headers)
                        .json(payload)
                        .send()
                        .await
                        .map_err(|error| {
                            if address::is_address_not_allowed(&error) {
                                ProviderError::InvalidValue(
                                    "The server address is not allowed.".into(),
                                )
                            } else {
                                ProviderError::from(error)
                            }
                        })?
                }
            };
            checked_status(response, payload, ApiKeyProvider::OpenAi, secret).await
        };
        if config
            .request_params
            .as_ref()
            .and_then(|params| params.get("patina_single_attempt"))
            .and_then(Value::as_bool)
            == Some(true)
        {
            return request().await;
        }
        retry_operation(&RetryConfig::default(), || async {
            match request().await {
                Err(error @ ProviderError::Http { status, .. })
                    if status == reqwest::StatusCode::TOO_MANY_REQUESTS
                        || (is_compatible && status.is_redirection()) =>
                {
                    Ok(Err(error))
                }
                result => result.map(Ok),
            }
        })
        .await?
    }
}

pub(crate) fn build_openai_request(
    config: &ModelConfig,
    system: &str,
    messages: &[Message],
    tools: &[Tool],
) -> Result<Value, ProviderError> {
    let (wire_model, _) = extract_reasoning_effort(&config.model_name);
    let mut request_config = config.clone();
    if let Some(params) = &mut request_config.request_params {
        params.remove("patina_single_attempt");
    }
    if request_config.reasoning.is_none() {
        request_config.reasoning = Some(
            maybe_get_canonical_model("openai", &config.model_name)
                .and_then(|model| model.reasoning)
                .unwrap_or(true),
        );
    }
    let mut payload = create_responses_request_for_model(
        &request_config,
        &wire_model,
        &config.model_name,
        system,
        messages,
        tools,
    )?;
    payload["stream"] = Value::Bool(true);
    Ok(payload)
}

#[async_trait]
impl Provider for OpenAiRunProvider {
    fn get_name(&self) -> &'static str {
        self.target.provider_name()
    }

    async fn stream(
        &self,
        config: &ModelConfig,
        system: &str,
        messages: &[Message],
        tools: &[Tool],
    ) -> Result<MessageStream, ProviderError> {
        // Oi-kit's OpenAiProvider retries 429s internally before exposing them.
        let mut payload = match &self.target {
            ResponsesTarget::OpenAi(_) => build_openai_request(config, system, messages, tools)?,
            ResponsesTarget::OpenAiCompatible { .. } => {
                crate::openai_compatible::build_request(config, system, messages, tools)?
            }
        };
        let cut_limits =
            matches!(self.target, ResponsesTarget::OpenAiCompatible { .. }).then(|| {
                (
                    payload.get("max_output_tokens").and_then(Value::as_i64),
                    config.context_limit,
                )
            });
        let response = match self.post(config, &payload).await {
            Err(ProviderError::Http { source, .. }) if matches!(source.as_ref(), ProviderError::RequestFailed(message) if message == REJECTED_REASONING) =>
            {
                crate::fallback::before_retry().await;
                strip_reasoning_items(&mut payload);
                self.post(config, &payload).await?
            }
            result => result?,
        };
        let headers = response.headers().clone();
        let id = oi_kit_providers::http_status::extract_request_id(&headers);
        let retry = limits::retry_after(&headers);
        let bytes = response.bytes_stream().map_err(io::Error::other);
        let lines = FramedRead::new(StreamReader::new(bytes), LinesCodec::new())
            .map_err(Into::into)
            .and_then(move |line| {
                let error = limits::stream_error(Source::Key, &line, &headers);
                async move {
                    match error {
                        Some(e) => Err(e.into()),
                        None => Ok(line),
                    }
                }
            });
        Ok(Box::pin(
            oi_kit_provider_types::formats::openai_responses::responses_api_to_streaming_message(
                Box::pin(lines),
            )
            .map(move |item| {
                item.map(|(mut message, mut usage)| {
                    if let Some(u) = &mut usage {
                        u.request_id.clone_from(&id);
                    }
                    if let Some((max_output_tokens, context_limit)) = cut_limits {
                        crate::openai_compatible::mark_cut_answer(
                            &mut message,
                            &mut usage,
                            max_output_tokens,
                            context_limit,
                        );
                    }
                    (message, usage)
                })
                .map_err(|error| match error.downcast_ref::<ProviderError>() {
                    Some(e) if limits::refusal(e).is_some() => e.clone(),
                    _ => ProviderError::sanitized_stream_error(error, retry),
                })
            }),
        ))
    }
}

const REJECTED_REASONING: &str = "encrypted content could not be verified";

async fn checked_status(
    response: reqwest::Response,
    request: &Value,
    provider: ApiKeyProvider,
    secret: Option<&str>,
) -> Result<reqwest::Response, ProviderError> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let headers = response.headers().clone();
    let body = crate::rejection::read_body(response).await;
    let detail = Rejection::with_secret(status, body.as_ref(), request, secret);
    let source = match provider {
        ApiKeyProvider::Anthropic => Source::AnthropicKey,
        ApiKeyProvider::Google | ApiKeyProvider::OpenAi => Source::Key,
    };
    if let Some(error) = limits::classify(source, status, &headers, body.as_ref()) {
        return Err(detail.wrap(error));
    }
    let retry_delay = extract_retry_after(&headers, body.as_ref());
    // The upstream classifier logs its input and error verbatim.
    let classification = tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
        map_http_error(status, body, "", None)
    });
    let classification = match classification {
        ProviderError::RateLimitExceeded { .. } => ProviderError::RateLimitExceeded {
            retry_delay,
            details: String::new(),
        },
        ProviderError::Authentication(_) => ProviderError::Authentication(String::new()),
        ProviderError::ContextLengthExceeded(_) => {
            ProviderError::ContextLengthExceeded(String::new())
        }
        ProviderError::ServerError(_) => ProviderError::ServerError(String::new()),
        ProviderError::CreditsExhausted { .. } => ProviderError::CreditsExhausted {
            details: String::new(),
            top_up_url: None,
        },
        ProviderError::RequestFailed(text) if is_encrypted_reasoning_error(&text) => {
            ProviderError::RequestFailed(REJECTED_REASONING.into())
        }
        _ => ProviderError::RequestFailed(String::new()),
    };
    Err(detail.wrap(classification))
}

fn build_at(
    provider: ApiKeyProvider,
    host: &str,
    ApiKey(key): ApiKey,
) -> Result<Arc<dyn Provider>, BuildError> {
    if key.trim().is_empty() {
        return Err(BuildError::EmptyKey);
    }
    let client_error = |source| client_error(provider, source);
    let built: Arc<dyn Provider> = match provider {
        ApiKeyProvider::OpenAi => {
            let client = openai_client(host, ApiKey(key))?;
            // `native_openai` routes OpenAI's own models to the Responses API, as Goose does
            // for api.openai.com; other OpenAI-compatible hosts would stay on Chat Completions.
            Arc::new(
                OpenAiProviderBuilder::new(client)
                    .native_openai(true)
                    .build(),
            )
        }
        ApiKeyProvider::Anthropic => {
            let client = ApiClient::with_timeout_and_tls(
                host.to_owned(),
                AuthMethod::ApiKey {
                    header_name: "x-api-key".to_owned(),
                    key,
                },
                REQUEST_TIMEOUT,
                None,
            )
            .and_then(|client| client.with_header("anthropic-version", ANTHROPIC_API_VERSION))
            .map_err(client_error)?;
            Arc::new(AnthropicProviderBuilder::new(client).build())
        }
        ApiKeyProvider::Google => Arc::new(
            GoogleProvider::new(host.to_owned(), key, None, None, None).map_err(client_error)?,
        ),
    };
    Ok(built)
}

fn client_error(
    provider: ApiKeyProvider,
    source: impl Into<Box<dyn Error + Send + Sync>>,
) -> BuildError {
    BuildError::Client {
        provider,
        source: source.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_server::{Reply, Server};
    use reqwest::StatusCode;
    use serde_json::json;

    #[tokio::test]
    async fn api_key_provider_formats_base64_images_and_native_search() {
        use oi_kit_provider_types::{
            conversation::message::MessageContentBlock,
            model::{WebSearchMode, WebSearchParam},
        };
        use rmcp::model::ImageContent;

        let server = Server::start(|_| Reply::json(StatusCode::BAD_REQUEST, &json!({}))).await;
        let messages =
            [Message::user()
                .with_text("describe")
                .with_content(MessageContentBlock::Image(ImageContent::new(
                    "cG5n",
                    "image/png",
                )))];
        for (provider, model) in [
            (ApiKeyProvider::Anthropic, "claude-sonnet-4-6"),
            (ApiKeyProvider::Google, "gemini-2.5-flash"),
        ] {
            let client =
                build_worker_api_key_provider_at(provider, &server.base, ApiKey::new("test-key"))
                    .unwrap();
            let mut config = ModelConfig::new(model)
                .with_default_max_tokens(Some(128))
                .with_web_search(WebSearchParam {
                    mode: WebSearchMode::Live,
                    allowed_domains: Vec::new(),
                    max_uses: None,
                });
            config.supports_vision = Some(true);
            assert!(client.stream(&config, "", &messages, &[]).await.is_err());
        }
        let requests = server.seen();
        assert_eq!(
            requests[0].body["messages"][0]["content"][1]["source"],
            json!({"type":"base64","media_type":"image/png","data":"cG5n"})
        );
        assert_eq!(requests[0].body["tools"][0]["type"], "web_search_20250305");
        assert_eq!(
            requests[1].body["contents"][0]["parts"][1]["inline_data"],
            json!({"mime_type":"image/png","data":"cG5n"})
        );
        assert_eq!(requests[1].body["tools"], json!([{"googleSearch":{}}]));
    }

    #[tokio::test]
    async fn openai_single_attempt_does_not_forward_the_local_flag() {
        let server = Server::start(|_| {
            Reply::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": {"type": "server_error", "message": "Server error"}}),
            )
        })
        .await;
        let provider = build_worker_api_key_provider_at(
            ApiKeyProvider::OpenAi,
            &server.base,
            ApiKey::new("test-key"),
        )
        .unwrap();
        let config = ModelConfig::new("gpt-5.4-mini").with_merged_request_params(
            std::collections::HashMap::from([
                ("patina_single_attempt".into(), json!(true)),
                ("prompt_cache_key".into(), json!("a".repeat(64))),
            ]),
        );
        assert!(provider.stream(&config, "", &[], &[]).await.is_err());
        let requests = server.seen();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].body.get("patina_single_attempt").is_none());
        assert_eq!(requests[0].body["prompt_cache_key"], "a".repeat(64));
    }

    #[tokio::test]
    async fn provider_rejection_preserves_fields_and_retry_policy() {
        for (status, error_type, code, message, expected, category, attempts) in [
            (
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "unsupported_value",
                "Unsupported value: 'minimal' is not supported with the 'gpt-5.4-mini' model.",
                "Unsupported value: 'minimal' is not supported with the 'gpt-5.4-mini' model.",
                "request",
                1,
            ),
            (
                StatusCode::UNAUTHORIZED,
                "invalid_request_error",
                "invalid_api_key",
                "Incorrect API key provided: sk-...abcd",
                "Incorrect API key provided: [redacted]",
                "auth",
                1,
            ),
            (
                StatusCode::NOT_FOUND,
                "invalid_request_error",
                "model_not_found",
                "The model does not exist.",
                "The model does not exist.",
                "request",
                1,
            ),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "internal_error",
                "The server had an error.",
                "The server had an error.",
                "server",
                RetryConfig::default().max_retries + 1,
            ),
        ] {
            let server = Server::start(move |_| {
                Reply::json(
                    status,
                    &json!({"error": {"type": error_type, "code": code, "message": message}}),
                )
            })
            .await;
            let provider = OpenAiRunProvider::new(
                openai_client(&server.base, ApiKey::new("test-key")).unwrap(),
            );
            let Err(error) = provider
                .stream(
                    &ModelConfig::new("gpt-5.4-mini"),
                    "",
                    &[Message::user().with_text("Hi")],
                    &[],
                )
                .await
            else {
                panic!("expected a rejection");
            };
            assert_eq!(server.seen().len(), attempts);
            let ProviderError::Http {
                status: received,
                error_type: received_type,
                error_code,
                message,
                source,
            } = error
            else {
                panic!("expected an HTTP rejection");
            };
            assert_eq!(received, status);
            assert_eq!(source.telemetry_type(), category);
            assert_eq!(received_type.as_deref(), Some(error_type));
            assert_eq!(error_code.as_deref(), Some(code));
            assert_eq!(message.as_deref(), Some(expected));
        }
    }

    #[test]
    fn debug_output_hides_the_key() {
        let key = ApiKey::new("sk-secret-value");

        assert_eq!(format!("{key:?}"), "ApiKey([hidden])");
    }

    #[test]
    fn build_rejects_an_empty_key() {
        let result = build_api_key_provider(ApiKeyProvider::OpenAi, ApiKey::new("  "));

        assert!(matches!(result, Err(BuildError::EmptyKey)));
    }

    #[test]
    fn build_succeeds_for_every_provider() {
        for provider in [
            ApiKeyProvider::OpenAi,
            ApiKeyProvider::Anthropic,
            ApiKeyProvider::Google,
        ] {
            assert!(
                build_api_key_provider(provider, ApiKey::new("test-key")).is_ok(),
                "{provider:?}"
            );
        }
    }

    #[tokio::test]
    async fn ledger_fallback_openai_preserves_unguarded_resend_and_stops_on_refusal() {
        let server = Server::start(|_| {
            Reply::json(
                StatusCode::BAD_REQUEST,
                &json!({"error":{"type":"invalid_request_error","message":REJECTED_REASONING}}),
            )
        })
        .await;
        let provider = build_worker_api_key_provider_at(
            ApiKeyProvider::OpenAi,
            &server.base,
            ApiKey::new("fixture"),
        )
        .unwrap();
        let config = ModelConfig::new("gpt-5.2").with_merged_request_params(
            std::collections::HashMap::from([("patina_single_attempt".into(), json!(true))]),
        );
        let send = || provider.stream(&config, "", &[], &[]);
        assert!(send().await.is_err());
        assert_eq!(server.seen().len(), 2);
        let result = crate::fallback::guard(send(), (), |()| async { Err("unavailable") }).await;
        assert!(matches!(result, Err("unavailable")));
        assert_eq!(server.seen().len(), 3);
    }
}
