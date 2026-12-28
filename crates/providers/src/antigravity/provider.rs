// Adapted from pi-antigravity src/stream/stream.ts, src/client/client.ts and src/utils/util.ts
// at 09c16ae49b6bcc9c93171e4b9ffdae2bd2fefedf (MIT).

use std::{borrow::Cow, collections::HashMap, fmt, io, sync::Arc, time::Duration};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::{StreamExt as _, TryStreamExt as _};
use oi_kit_provider_types::{
    base::{MessageStream, Provider},
    conversation::message::Message,
    errors::ProviderError,
    formats::google::{create_request, response_to_streaming_message},
    model::ModelConfig,
};
use oi_kit_providers::http_status::extract_retry_after;
use patina_contracts::admin::{ModelCapabilities, ModelThinkingMode};
use reqwest::{Response, StatusCode};
use rmcp::model::Tool;
use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    io::StreamReader,
};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    auth::{PROJECT_BASES, base_url},
    project::USER_AGENT,
    variants::{THINKING_LEVELS, level_of, variant_id},
};
use crate::key_check::token_limit;
use crate::limits::{self, Source};
use crate::rate_limits::iso_timestamp;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const METADATA_TIMEOUT: Duration = Duration::from_secs(15);
const CLAUDE_BRIDGE_THINKING_BUDGET: i32 = 1024;
const READ_TIMEOUT: Duration = Duration::from_mins(2);

#[derive(Debug, thiserror::Error)]
pub enum AntigravityCallError {
    #[error("invalid Antigravity endpoint base URL")]
    InvalidBaseUrl,
    #[error("could not build the Antigravity model request")]
    InvalidModelRequest,
    #[error("Antigravity request failed")]
    Request,
    #[error("Antigravity rejected the subscription credential")]
    Unauthorized,
    #[error("Antigravity is rate limiting requests")]
    RateLimited(Option<Duration>),
    #[error("the conversation is too long for the Antigravity model")]
    ContextLengthExceeded,
    #[error("Antigravity returned status {0}")]
    Status(StatusCode),
    #[error(transparent)]
    Rejected(ProviderError),
    #[error("Antigravity returned an unreadable model catalog")]
    InvalidMetadata,
}

/// A signed-in Antigravity account as one run uses it.
#[derive(Clone)]
pub struct AntigravityAccess {
    pub access_token: Arc<Zeroizing<String>>,
    pub project_id: String,
}

/// Cloud Code endpoints in the order they are tried.
#[derive(Clone)]
pub struct AntigravityBackend {
    client: reqwest::Client,
    bases: Vec<String>,
}

impl fmt::Debug for AntigravityBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AntigravityBackend")
            .field("bases", &self.bases)
            .finish_non_exhaustive()
    }
}

impl AntigravityBackend {
    pub fn new() -> Result<Self, AntigravityCallError> {
        Self::with_bases(&PROJECT_BASES, false)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_test_bases(bases: &[&str]) -> Result<Self, AntigravityCallError> {
        Self::with_bases(bases, true)
    }

    pub(super) fn with_bases(
        bases: &[&str],
        allow_test_http: bool,
    ) -> Result<Self, AntigravityCallError> {
        let bases = bases
            .iter()
            .map(|base| base_url(base, allow_test_http))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| AntigravityCallError::InvalidBaseUrl)?;
        if bases.is_empty() {
            return Err(AntigravityCallError::InvalidBaseUrl);
        }
        let client = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_TIMEOUT)
            .build()
            .map_err(|_| AntigravityCallError::Request)?;
        Ok(Self { client, bases })
    }

    /// The models the account may call, from `fetchAvailableModels`.
    pub async fn list_models(
        &self,
        access: &AntigravityAccess,
    ) -> Result<Vec<AntigravityModel>, AntigravityCallError> {
        let body = json!({ "project": access.project_id });
        let response = self
            .post(
                access,
                "fetchAvailableModels",
                &body,
                Some(METADATA_TIMEOUT),
                Fallback::OnAnyFailure,
            )
            .await?;
        if response.status() != StatusCode::OK {
            return Err(status_error(&response));
        }
        let catalog: Value = crate::key_check::read_metadata(response)
            .await
            .ok_or(AntigravityCallError::InvalidMetadata)?;
        let models = catalog["models"]
            .as_object()
            .ok_or(AntigravityCallError::InvalidMetadata)?;
        if models
            .iter()
            .any(|(id, info)| !crate::key_check::valid_id(id) || !info.is_object())
            || catalog
                .get("groupedModels")
                .is_some_and(|groups| !groups.is_object())
        {
            return Err(AntigravityCallError::InvalidMetadata);
        }
        Ok(catalog_entries(models, &catalog["groupedModels"]))
    }

    /// Sends the request to each endpoint until one answers; a failure `fallback` allows
    /// moves on to the next, anything else is the answer.
    async fn post(
        &self,
        access: &AntigravityAccess,
        method: &str,
        body: &Value,
        timeout: Option<Duration>,
        fallback: Fallback,
    ) -> Result<Response, AntigravityCallError> {
        crate::prefix::record(body);
        let mut last = AntigravityCallError::Request;
        let mut retry = None;
        for base in &self.bases {
            if let Some(code) = retry {
                crate::fallback::before_retry().await;
                crate::prefix::retry(code);
            }
            let mut request = self
                .client
                .post(format!("{base}/v1internal:{method}"))
                .bearer_auth(access.access_token.as_str())
                .header("User-Agent", USER_AGENT)
                .json(body);
            if let Some(timeout) = timeout {
                request = request.timeout(timeout);
            }
            match request.send().await {
                Ok(response) if fallback.allows_status(response.status()) => {
                    retry = matches!(fallback, Fallback::WhenNotStarted).then_some("http_503");
                    last = if matches!(fallback, Fallback::WhenNotStarted) {
                        model_status_error(response, body).await
                    } else {
                        AntigravityCallError::Status(response.status())
                    };
                }
                Ok(response) => return Ok(response),
                Err(error) if fallback.allows_error(&error) => {
                    retry = matches!(fallback, Fallback::WhenNotStarted).then_some("connect");
                    last = AntigravityCallError::Request;
                }
                Err(_) => return Err(AntigravityCallError::Request),
            }
        }
        Err(last)
    }
}

#[derive(Clone, Copy)]
enum Fallback {
    OnAnyFailure,
    /// A generation an endpoint may already have started is sent again only when it cannot
    /// have reached that endpoint or the endpoint refused it outright; a gateway 5xx or a
    /// connection lost mid-request could mean it runs, and is billed, twice.
    WhenNotStarted,
}

impl Fallback {
    fn allows_status(self, status: StatusCode) -> bool {
        match self {
            Self::OnAnyFailure => status.is_server_error(),
            Self::WhenNotStarted => status == StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    fn allows_error(self, error: &reqwest::Error) -> bool {
        match self {
            Self::OnAnyFailure => true,
            Self::WhenNotStarted => error.is_connect(),
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AntigravityModel {
    pub id: String,
    pub display_name: Option<String>,
    pub efforts: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<ModelCapabilities>,
    pub quota: Option<AntigravityQuota>,
}

/// What is left of one model's quota. Cloud Code meters each model on its own, not the account.
#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AntigravityQuota {
    pub remaining_percent: f64,
    pub resets_at: Option<String>,
}

fn parse_quota(info: &Value) -> Option<AntigravityQuota> {
    let remaining_fraction = info["remainingFraction"]
        .as_f64()
        .filter(|fraction| fraction.is_finite())?;
    let resets_at = info["resetTime"]
        .as_str()
        .and_then(|time| DateTime::parse_from_rfc3339(time).ok())
        .map(|time| iso_timestamp(time.with_timezone(&Utc)));
    Some(AntigravityQuota {
        remaining_percent: (remaining_fraction.clamp(0.0, 1.0) * 1000.0).round() / 10.0,
        resets_at,
    })
}

/// A model family Antigravity sells in thinking levels: each level is its own model id,
/// `{family}-{suffix}`, with a fixed level.
struct Family<'a> {
    id: &'a str,
    display_name: Option<&'a str>,
    suffixes: Vec<&'a str>,
    offered: Vec<String>,
}

fn families<'a>(grouped: &'a Value, models: &Map<String, Value>) -> Vec<Family<'a>> {
    let Some(groups) = grouped.as_object() else {
        return Vec::new();
    };
    groups
        .iter()
        .map(|(id, group)| {
            let suffixes: Vec<&str> = group["supportedThinkingLevels"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|level| level["thinkingSuffix"].as_str())
                .collect();
            let offered = THINKING_LEVELS
                .into_iter()
                .filter(|level| suffixes.contains(level))
                .filter(|level| {
                    let variant = variant_id(id, level);
                    models
                        .get(&variant)
                        .is_some_and(|info| usable_model(&variant, info))
                })
                .map(str::to_owned)
                .collect();
            Family {
                id,
                display_name: group["displayName"].as_str(),
                suffixes,
                offered,
            }
        })
        .filter(|family| !family.offered.is_empty())
        .collect()
}

/// The catalog the operator sees. A family is one entry offering its levels as efforts, with the
/// tightest quota of its variants; the variants themselves stay hidden because a run reaches
/// them through the family and an effort. Models outside any family are listed as they are, and
/// their efforts stay unknown because the response names none for them.
fn catalog_entries(models: &Map<String, Value>, grouped: &Value) -> Vec<AntigravityModel> {
    let families = families(grouped, models);
    let mut entries: Vec<AntigravityModel> = Vec::new();
    let mut family_entries: HashMap<usize, usize> = HashMap::new();
    for (id, info) in models.iter().filter(|(id, info)| usable_model(id, info)) {
        let quota = parse_quota(&info["quotaInfo"]);
        let family = families.iter().position(|family| {
            id.strip_prefix(family.id)
                .and_then(|rest| rest.strip_prefix('-'))
                .is_some_and(|suffix| family.suffixes.contains(&suffix))
        });
        let Some(family) = family else {
            entries.push(AntigravityModel {
                id: id.clone(),
                display_name: info["displayName"].as_str().map(str::to_owned),
                efforts: Vec::new(),
                capabilities: standalone_capabilities(info),
                quota,
            });
            continue;
        };
        if let Some(&index) = family_entries.get(&family) {
            let entry = &mut entries[index];
            entry.quota = tighter(entry.quota.take(), quota);
            if let Some(known) = &mut entry.capabilities {
                let limits = token_limits(info);
                known.context_window = smaller(known.context_window, limits.context_window);
                known.max_output_tokens =
                    smaller(known.max_output_tokens, limits.max_output_tokens);
            }
        } else {
            family_entries.insert(family, entries.len());
            entries.push(AntigravityModel {
                id: families[family].id.to_owned(),
                display_name: families[family].display_name.map(str::to_owned),
                efforts: families[family].offered.clone(),
                capabilities: Some(ModelCapabilities {
                    thinking_supported: Some(true),
                    thinking_mode: Some(ModelThinkingMode::Variant),
                    ..token_limits(info)
                }),
                quota,
            });
        }
    }
    entries
}

fn token_limits(info: &Value) -> ModelCapabilities {
    ModelCapabilities {
        context_window: token_limit(&info["maxTokens"], 16_000_000),
        max_output_tokens: token_limit(&info["maxOutputTokens"], 2_000_000),
        ..ModelCapabilities::default()
    }
}

fn standalone_capabilities(info: &Value) -> Option<ModelCapabilities> {
    let supported = info["supportsThinking"].as_bool();
    let known = ModelCapabilities {
        thinking_supported: supported,
        thinking_mode: (supported == Some(false)).then_some(ModelThinkingMode::Disabled),
        ..token_limits(info)
    };
    (known != ModelCapabilities::default()).then_some(known)
}

fn smaller(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    a.into_iter().chain(b).min()
}

fn tighter(a: Option<AntigravityQuota>, b: Option<AntigravityQuota>) -> Option<AntigravityQuota> {
    match (a, b) {
        (Some(a), Some(b)) if b.remaining_percent < a.remaining_percent => Some(b),
        (Some(a), _) => Some(a),
        (None, b) => b,
    }
}

fn usable_model(id: &str, info: &Value) -> bool {
    !id.to_ascii_lowercase().ends_with("-disabled")
        && info["disabled"] != Value::Bool(true)
        && info["isInternal"] != Value::Bool(true)
        && info["apiProvider"].as_str() != Some("API_PROVIDER_INTERNAL")
}

pub struct AntigravityProvider {
    backend: AntigravityBackend,
    access: AntigravityAccess,
}

impl fmt::Debug for AntigravityProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AntigravityProvider")
            .finish_non_exhaustive()
    }
}

impl AntigravityProvider {
    #[must_use]
    pub const fn new(access: AntigravityAccess, backend: AntigravityBackend) -> Self {
        Self { backend, access }
    }

    pub async fn stream(
        &self,
        model_config: &ModelConfig,
        system: &str,
        messages: &[Message],
        tools: &[Tool],
    ) -> Result<MessageStream, AntigravityCallError> {
        let body = generate_request(&self.access, model_config, system, messages, tools)?;
        let response = self
            .backend
            .post(
                &self.access,
                "streamGenerateContent?alt=sse",
                &body,
                None,
                Fallback::WhenNotStarted,
            )
            .await?;
        if !response.status().is_success() {
            return Err(model_status_error(response, &body).await);
        }
        let headers = response.headers().clone();
        let bytes = response
            .bytes_stream()
            .map_err(|_| io::Error::other("could not read the Antigravity response stream"));
        let lines = FramedRead::new(StreamReader::new(bytes), LinesCodec::new())
            .map_err(Into::into)
            .and_then(move |line| {
                let limit = limits::stream_error(Source::Antigravity, &line, &headers);
                async move {
                    match limit {
                        Some(error) => Err(error.into()),
                        None => Ok(line),
                    }
                }
            })
            .map_ok(|line| unwrap_response_line(&line));
        let stream = response_to_streaming_message(Box::pin(lines)).map(|item| {
            item.map_err(|error| match error.downcast_ref::<ProviderError>() {
                Some(
                    error @ (ProviderError::RateLimitExceeded { .. }
                    | ProviderError::CreditsExhausted { .. }
                    | ProviderError::Authentication(_)),
                ) => error.clone(),
                Some(ProviderError::RequestFailed(_)) => {
                    ProviderError::RequestFailed("Antigravity reported a response failure".into())
                }
                _ => ProviderError::stream_decode_error("invalid Antigravity response stream"),
            })
        });
        Ok(Box::pin(stream))
    }
}

#[async_trait]
impl Provider for AntigravityProvider {
    fn get_name(&self) -> &'static str {
        "antigravity"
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

impl From<AntigravityCallError> for ProviderError {
    fn from(error: AntigravityCallError) -> Self {
        match error {
            AntigravityCallError::Rejected(error) => error,
            AntigravityCallError::Unauthorized => Self::Authentication(error.to_string()),
            AntigravityCallError::RateLimited(retry_delay) => Self::RateLimitExceeded {
                details: error.to_string(),
                retry_delay,
            },
            AntigravityCallError::ContextLengthExceeded => {
                Self::ContextLengthExceeded(error.to_string())
            }
            AntigravityCallError::InvalidModelRequest => Self::InvalidValue(error.to_string()),
            AntigravityCallError::Request => Self::NetworkError(error.to_string()),
            AntigravityCallError::InvalidBaseUrl
            | AntigravityCallError::Status(_)
            | AntigravityCallError::InvalidMetadata => Self::RequestFailed(error.to_string()),
        }
    }
}

fn effective_model_config(
    model_config: &ModelConfig,
    non_gemini: bool,
    level_variant: bool,
) -> Cow<'_, ModelConfig> {
    let Some(params) = &model_config.request_params else {
        return Cow::Borrowed(model_config);
    };
    if !(params.contains_key("prompt_cache_key")
        || non_gemini && params.contains_key("web_search")
        || level_variant && params.contains_key("thinking_effort"))
    {
        return Cow::Borrowed(model_config);
    }
    let mut config = model_config.clone();
    if let Some(params) = &mut config.request_params {
        params.remove("prompt_cache_key");
        if non_gemini {
            params.remove("web_search");
        }
        if level_variant {
            params.remove("thinking_effort");
        }
        if params.is_empty() {
            config.request_params = None;
        }
    }
    Cow::Owned(config)
}

// Unverified against the live Cloud Code endpoint: flip to `false` if a live probe rejects
// `functionResponse.parts[].inlineData` on Gemini 3+, so Antigravity degrades tool-result
// images to text without affecting the official Gemini API key path.
const ANTIGRAVITY_SUPPORTS_TOOL_RESULT_IMAGES: bool = true;

const IMAGE_OMITTED_NO_TOOL_MEDIA: &str =
    "[image omitted: this model does not support images in tool results]";

/// Cloud Code wraps the Gemini request in an envelope naming the project and the caller.
pub(super) fn generate_request(
    access: &AntigravityAccess,
    model_config: &ModelConfig,
    system: &str,
    messages: &[Message],
    tools: &[Tool],
) -> Result<Value, AntigravityCallError> {
    generate_request_with_tool_result_images(
        access,
        model_config,
        system,
        messages,
        tools,
        ANTIGRAVITY_SUPPORTS_TOOL_RESULT_IMAGES,
    )
}

pub(super) fn generate_request_with_tool_result_images(
    access: &AntigravityAccess,
    model_config: &ModelConfig,
    system: &str,
    messages: &[Message],
    tools: &[Tool],
    allow_tool_result_images: bool,
) -> Result<Value, AntigravityCallError> {
    let non_gemini = !model_config.model_name.starts_with("gemini-");
    let level_variant = level_of(&model_config.model_name).is_some();
    let effective_config = effective_model_config(model_config, non_gemini, level_variant);
    let mut request = create_request(&effective_config, system, messages, tools)
        .map_err(|_| AntigravityCallError::InvalidModelRequest)?;
    let claude = model_config.model_name.starts_with("claude-");
    if level_variant {
        // The id already fixes the level, so the formatter's own level or budget stays out of
        // the request: it could only repeat the id or contradict it.
        request["generationConfig"]["thinkingConfig"] = json!({ "includeThoughts": true });
    } else if claude && let Some(effort) = model_config.thinking_effort() {
        let enabled = effort != oi_kit_provider_types::thinking::ThinkingEffort::Off;
        // Cloud Code's Claude bridge accepts a budget, not Anthropic's adaptive effort.
        request["generationConfig"]["thinkingConfig"] = json!({
            "includeThoughts": enabled,
            "thinkingBudget": if enabled { CLAUDE_BRIDGE_THINKING_BUDGET } else { 0 },
        });
    }
    let body = request
        .as_object_mut()
        .ok_or(AntigravityCallError::InvalidModelRequest)?;
    if !allow_tool_result_images {
        downgrade_tool_result_images(body);
    }
    if claude {
        prepare_claude_replay(body);
    }
    let trajectory = Uuid::new_v4();
    let mut labels = Map::new();
    labels.insert("last_step_index".into(), json!("0"));
    labels.insert("request_id".into(), json!(format!("{trajectory}-0")));
    labels.insert("trajectory_id".into(), json!(trajectory.to_string()));
    for (label, value) in [
        ("used_claude", claude),
        ("used_claude_conservative", claude),
        ("used_non_gemini_model", non_gemini),
    ] {
        labels.insert(label.into(), json!(value.to_string()));
    }
    // Cloud Code expects a negative decimal int64 string. Preserve the
    // request-local fallback for callers without a Patina session (smoke).
    let session = model_config
        .request_param::<String>("prompt_cache_key")
        .and_then(|key| u64::from_str_radix(key.get(..16)?, 16).ok())
        .unwrap_or_else(rand::random::<u64>)
        >> 1;
    body.insert("sessionId".into(), json!(format!("-{}", session.max(1))));
    body.insert("labels".into(), Value::Object(labels));
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis());
    Ok(json!({
        "project": access.project_id,
        "model": model_config.model_name,
        "request": request,
        "requestType": "agent",
        "userAgent": "antigravity",
        "requestId": format!("agent/{}/{millis}/{trajectory}/1", Uuid::new_v4()),
    }))
}

/// Antigravity returns Claude's thoughts without text and parameterless calls without `args`,
/// but its Claude bridge rejects both on replay: the empty string is dropped on the way to
/// Anthropic, which then finds `thinking` and `tool_use.input` missing.
fn prepare_claude_replay(body: &mut Map<String, Value>) {
    let Some(contents) = body.get_mut("contents").and_then(Value::as_array_mut) else {
        return;
    };
    for content in contents.iter_mut() {
        let Some(parts) = content.get_mut("parts").and_then(Value::as_array_mut) else {
            continue;
        };
        parts.retain(|part| {
            part.get("thought") != Some(&Value::Bool(true))
                || part
                    .get("text")
                    .and_then(Value::as_str)
                    .is_some_and(|text| !text.is_empty())
        });
        for part in parts {
            if let Some(call) = part.get_mut("functionCall").and_then(Value::as_object_mut) {
                call.entry("args").or_insert_with(|| json!({}));
            }
        }
    }
    contents.retain(|content| {
        content
            .get("parts")
            .and_then(Value::as_array)
            .is_none_or(|parts| !parts.is_empty())
    });
}

fn is_inline_image_part(part: &Value) -> bool {
    part.get("inlineData")
        .and_then(|inline| inline.get("mimeType"))
        .and_then(Value::as_str)
        .is_some_and(|mime| {
            mime.as_bytes()
                .get(..6)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"image/"))
        })
}

fn downgrade_tool_result_images(body: &mut Map<String, Value>) {
    let Some(contents) = body.get_mut("contents").and_then(Value::as_array_mut) else {
        return;
    };
    for content in contents {
        let Some(parts) = content.get_mut("parts").and_then(Value::as_array_mut) else {
            continue;
        };
        for part in parts {
            let Some(response) = part
                .get_mut("functionResponse")
                .and_then(Value::as_object_mut)
            else {
                continue;
            };
            let omitted = response
                .get_mut("parts")
                .and_then(Value::as_array_mut)
                .map_or(0, |media| {
                    let before = media.len();
                    media.retain(|entry| !is_inline_image_part(entry));
                    before.saturating_sub(media.len())
                });
            if omitted == 0 {
                continue;
            }
            if response
                .get("parts")
                .and_then(Value::as_array)
                .is_some_and(Vec::is_empty)
            {
                response.remove("parts");
            }
            append_omitted_image_notices(response, omitted);
        }
    }
}

fn append_omitted_image_notices(response: &mut Map<String, Value>, count: usize) {
    let Some(text) = response
        .get_mut("response")
        .and_then(Value::as_object_mut)
        .and_then(|inner| inner.get_mut("content"))
        .and_then(Value::as_object_mut)
        .and_then(|content| content.get_mut("text"))
    else {
        return;
    };
    let Some(existing) = text.as_str() else {
        return;
    };
    let mut updated = String::new();
    if !existing.is_empty() {
        updated.push_str(existing);
    }
    for _ in 0..count {
        if !updated.is_empty() {
            updated.push('\n');
        }
        updated.push_str(IMAGE_OMITTED_NO_TOOL_MEDIA);
    }
    *text = Value::String(updated);
}

/// Cloud Code puts each Gemini chunk under `response`; the Gemini parser expects it bare.
fn unwrap_response_line(line: &str) -> String {
    let Some(data) = line.strip_prefix("data: ") else {
        return line.to_owned();
    };
    match serde_json::from_str::<Value>(data) {
        Ok(Value::Object(mut chunk)) => match chunk.remove("response") {
            Some(response) => format!("data: {response}"),
            None => format!("data: {}", Value::Object(chunk)),
        },
        _ => line.to_owned(),
    }
}

fn status_error(response: &Response) -> AntigravityCallError {
    match response.status() {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => AntigravityCallError::Unauthorized,
        StatusCode::TOO_MANY_REQUESTS => {
            AntigravityCallError::RateLimited(extract_retry_after(response.headers(), None))
        }
        StatusCode::PAYLOAD_TOO_LARGE => AntigravityCallError::ContextLengthExceeded,
        status => AntigravityCallError::Status(status),
    }
}

async fn model_status_error(response: Response, request: &Value) -> AntigravityCallError {
    let status = response.status();
    let classification = status_error(&response);
    let headers = response.headers().clone();
    let body = crate::rejection::read_body(response).await;
    if let Some(error) = limits::classify(Source::Antigravity, status, &headers, body.as_ref()) {
        return AntigravityCallError::Rejected(
            crate::rejection::Rejection::new(status, body.as_ref(), request).wrap(error),
        );
    }
    let detail = crate::rejection::Rejection::new(status, body.as_ref(), request);
    AntigravityCallError::Rejected(detail.wrap(classification.into()))
}
