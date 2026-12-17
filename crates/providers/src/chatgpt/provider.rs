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
    fmt, io,
    time::{Duration, SystemTime},
};

use crate::rejection::Rejection;
use async_trait::async_trait;
use futures_util::{StreamExt as _, TryStreamExt as _};
use oi_kit_provider_types::{
    base::{MessageStream, Provider},
    conversation::message::Message,
    errors::ProviderError,
    formats::openai_responses::{
        create_responses_request, is_encrypted_reasoning_error, responses_api_to_streaming_message,
        strip_reasoning_items,
    },
    model::ModelConfig,
};
use oi_kit_providers::http_status::extract_retry_after;
use reqwest::{Response, StatusCode};
use rmcp::model::Tool;
use serde_json::{Value, json};
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    io::StreamReader,
};

use super::{ChatGptAccess, ChatGptBackend, ChatGptError, DEFAULT_BACKEND_URL};

pub struct ChatGptProvider {
    backend: ChatGptBackend,
    access: ChatGptAccess,
}

impl fmt::Debug for ChatGptProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ChatGptProvider")
            .field("expires_at", &self.access.expires_at)
            .finish_non_exhaustive()
    }
}

impl ChatGptProvider {
    pub fn new(access: impl Into<ChatGptAccess>) -> Result<Self, ChatGptError> {
        Self::with_backend(access, DEFAULT_BACKEND_URL)
    }

    pub fn with_backend(
        access: impl Into<ChatGptAccess>,
        backend: &str,
    ) -> Result<Self, ChatGptError> {
        Ok(Self::from_backend(
            access,
            ChatGptBackend::with_backend(backend)?,
        ))
    }

    pub fn from_backend(access: impl Into<ChatGptAccess>, backend: ChatGptBackend) -> Self {
        Self {
            backend,
            access: access.into(),
        }
    }

    #[must_use]
    pub fn access(&self) -> &ChatGptAccess {
        &self.access
    }

    /// Use this entry point when deciding whether to refresh a stored credential.
    pub async fn stream(
        &self,
        model_config: &ModelConfig,
        system: &str,
        messages: &[Message],
        tools: &[Tool],
    ) -> Result<MessageStream, ChatGptError> {
        let mut request = codex_request(model_config, system, messages, tools)?;
        let mut response = self.post(&request).await?;
        if response.status() == StatusCode::BAD_REQUEST {
            let body = read_error_body(&mut response).await;
            let can_retry = request["input"]
                .as_array()
                .is_some_and(|items| items.iter().any(|item| item["type"] == "reasoning"))
                && body.as_deref().is_some_and(|body| {
                    is_encrypted_reasoning_error(&String::from_utf8_lossy(body))
                });
            if !can_retry {
                return Err(response_error(&response, body.as_deref(), &request));
            }
            strip_reasoning_items(&mut request);
            crate::fallback::before_retry().await;
            crate::prefix::retry("http_400_reasoning");
            response = self.post(&request).await?;
        }
        if !response.status().is_success() {
            let body = read_error_body(&mut response).await;
            return Err(response_error(&response, body.as_deref(), &request));
        }

        let bytes = response
            .bytes_stream()
            .map_err(|_| io::Error::other("could not read the ChatGPT response stream"));
        let lines = FramedRead::new(StreamReader::new(bytes), LinesCodec::new())
            .map_err(Into::into)
            .and_then(|line| async move {
                match stream_rate_limit(&line) {
                    Some(error) => Err(error.into()),
                    None => Ok(line),
                }
            });
        let lines = Box::pin(lines);
        let stream = responses_api_to_streaming_message(lines).map(|item| {
            item.map_err(|error| match error.downcast_ref::<ProviderError>() {
                Some(ProviderError::RateLimitExceeded { retry_delay, .. }) => {
                    rate_limit_error(*retry_delay)
                }
                Some(ProviderError::ContextLengthExceeded(_)) => {
                    ProviderError::from(ChatGptError::BackendContextLengthExceeded)
                }
                Some(ProviderError::RequestFailed(_)) => {
                    ProviderError::RequestFailed("ChatGPT reported a response failure".into())
                }
                _ => ProviderError::stream_decode_error("invalid ChatGPT response stream"),
            })
        });
        Ok(Box::pin(stream))
    }

    async fn post(&self, request: &Value) -> Result<Response, ChatGptError> {
        crate::prefix::record(request);
        self.backend
            .responses(&self.access, request["prompt_cache_key"].as_str())?
            .json(request)
            .send()
            .await
            .map_err(|_| ChatGptError::BackendRequest)
    }
}

#[async_trait]
impl Provider for ChatGptProvider {
    fn get_name(&self) -> &'static str {
        "chatgpt_codex"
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

impl From<ChatGptError> for ProviderError {
    fn from(error: ChatGptError) -> Self {
        match error {
            ChatGptError::BackendRejection(error) => error,
            ChatGptError::AccessTokenExpired
            | ChatGptError::InvalidCredential
            | ChatGptError::BackendStatus(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) => {
                Self::Authentication(error.to_string())
            }
            ChatGptError::InvalidModelRequest => Self::InvalidValue(error.to_string()),
            ChatGptError::BackendRequest => Self::NetworkError(error.to_string()),
            ChatGptError::BackendRateLimited(delay) => rate_limit_error(delay),
            ChatGptError::BackendContextLengthExceeded => {
                Self::ContextLengthExceeded(error.to_string())
            }
            ChatGptError::BackendStatus(StatusCode::TOO_MANY_REQUESTS) => rate_limit_error(None),
            ChatGptError::BackendStatus(status) if status.is_server_error() => {
                Self::ServerError(error.to_string())
            }
            _ => Self::RequestFailed(error.to_string()),
        }
    }
}

fn rate_limit_error(retry_delay: Option<Duration>) -> ProviderError {
    ProviderError::RateLimitExceeded {
        details: "ChatGPT is rate limiting requests".into(),
        retry_delay,
    }
}

struct UsageLimit {
    reset: Option<Duration>,
}

fn usage_limit(error: &Value, now: SystemTime) -> Option<UsageLimit> {
    if ![&error["type"], &error["code"]].into_iter().any(|value| {
        matches!(
            value.as_str(),
            Some("usage_limit_reached" | "rate_limit_exceeded" | "rate_limit_error")
        )
    }) {
        return None;
    }
    let delay = error["resets_at"]
        .as_u64()
        .and_then(|seconds| SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(seconds)))
        .map(|reset| reset.duration_since(now).unwrap_or_default())
        .or_else(|| error["resets_in_seconds"].as_u64().map(Duration::from_secs));
    Some(UsageLimit { reset: delay })
}

fn stream_rate_limit(line: &str) -> Option<ProviderError> {
    let payload = line.strip_prefix("data:").unwrap_or(line);
    if !payload.contains("limit") {
        return None;
    }
    let event: Value = serde_json::from_str(payload).ok()?;
    let error = match event["type"].as_str()? {
        "error" => event.get("error").unwrap_or(&event),
        "response.failed" => &event["response"]["error"],
        _ => return None,
    };
    Some(rate_limit_error(
        usage_limit(error, SystemTime::now())?.reset,
    ))
}

fn response_error(response: &Response, body: Option<&[u8]>, request: &Value) -> ChatGptError {
    let status = response.status();
    let now = SystemTime::now();
    let body = body.and_then(|body| serde_json::from_slice::<Value>(body).ok());
    let error = body.as_ref().and_then(|body| body.get("error"));
    let window = error.and_then(|error| usage_limit(error, now));
    let classification = if status == StatusCode::TOO_MANY_REQUESTS
        || (status == StatusCode::FORBIDDEN && window.is_some())
        || (status == StatusCode::BAD_REQUEST && window.is_some())
    {
        let header = extract_retry_after(response.headers(), None);
        ChatGptError::BackendRateLimited(header.max(window.and_then(|window| window.reset)))
    } else if status == StatusCode::PAYLOAD_TOO_LARGE
        || (status == StatusCode::BAD_REQUEST
            && error.and_then(|error| error["code"].as_str()) == Some("context_length_exceeded"))
    {
        ChatGptError::BackendContextLengthExceeded
    } else {
        ChatGptError::BackendStatus(status)
    };
    ChatGptError::BackendRejection(
        Rejection::new(status, body.as_ref(), request).wrap(classification.into()),
    )
}

fn codex_request(
    model_config: &ModelConfig,
    system: &str,
    messages: &[Message],
    tools: &[Tool],
) -> Result<Value, ChatGptError> {
    let mut config = model_config.clone();
    config.supports_vision.get_or_insert(true);
    if let Some(params) = &mut config.request_params {
        params.retain(|key, _| {
            matches!(
                key.as_str(),
                "reasoning"
                    | "reasoning_effort"
                    | "web_search"
                    | "response_format"
                    | "prompt_cache_key"
            )
        });
    }
    config.max_tokens = None;
    let mut request = create_responses_request(&config, "", messages, tools)
        .map_err(|_| ChatGptError::InvalidModelRequest)?;
    let body = request
        .as_object_mut()
        .ok_or(ChatGptError::InvalidModelRequest)?;

    // The subscription endpoint rejects public API request options such as max_output_tokens.
    let effort = body
        .remove("reasoning")
        .and_then(|mut reasoning| reasoning.as_object_mut()?.remove("effort"))
        .unwrap_or_else(|| json!("medium"));
    let include = merge_codex_include(body.remove("include"));
    body.retain(|key, _| {
        matches!(
            key.as_str(),
            "model" | "input" | "tools" | "text" | "prompt_cache_key"
        )
    });
    body.insert("reasoning".into(), json!({ "effort": effort }));
    body.insert("store".into(), json!(false));
    body.insert("stream".into(), json!(true));
    body.insert("include".into(), Value::Array(include));
    if uses_developer_prompt(&config.model_name) {
        if !system.is_empty() {
            let input = body
                .get_mut("input")
                .and_then(Value::as_array_mut)
                .ok_or(ChatGptError::InvalidModelRequest)?;
            input.insert(
                0,
                json!({
                    "role": "developer",
                    "content": [{ "type": "input_text", "text": system }],
                }),
            );
        }
    } else {
        body.insert("instructions".into(), json!(system));
    }
    if body
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|items| !items.is_empty())
    {
        body.insert("tool_choice".into(), json!("auto"));
        body.insert("parallel_tool_calls".into(), json!(true));
    }
    Ok(request)
}

fn merge_codex_include(existing: Option<Value>) -> Vec<Value> {
    let mut include = vec![Value::String("reasoning.encrypted_content".into())];
    if let Some(Value::Array(items)) = existing {
        for item in items {
            if !include.contains(&item) {
                include.push(item);
            }
        }
    }
    include
}

fn uses_developer_prompt(model_name: &str) -> bool {
    let Some(version) = model_name.strip_prefix("gpt-") else {
        return false;
    };
    let version = version.split('-').next().unwrap_or_default();
    let (major, minor) = version.split_once('.').unwrap_or((version, "0"));
    matches!(
        (major.parse::<u32>(), minor.parse::<u32>()),
        (Ok(major), Ok(minor)) if (major, minor) >= (6, 2)
    )
}

async fn read_error_body(response: &mut Response) -> Option<Vec<u8>> {
    const MAX_ERROR_BYTES: usize = 16 * 1024;
    let mut body = Vec::new();
    // Inspect a bounded excerpt for the retry condition without exposing the response body.
    while body.len() < MAX_ERROR_BYTES {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                body.extend_from_slice(&chunk[..chunk.len().min(MAX_ERROR_BYTES - body.len())]);
            }
            Ok(None) => break,
            Err(_) => return None,
        }
    }
    Some(body)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use futures_util::stream;
    use oi_kit_provider_types::{
        conversation::message::InferenceMetadata,
        model::{WebSearchMode, WebSearchParam},
    };
    use rmcp::model::{CallToolRequestParams, CallToolResult, ContentBlock};

    use super::*;

    #[tokio::test]
    async fn codex_request_replays_encrypted_reasoning_without_storing() {
        let fixture = include_str!("../../tests/fixtures/responses-history.sse");
        let lines = fixture.lines().map(|line| Ok(line.to_owned()));
        let events = responses_api_to_streaming_message(stream::iter(lines));
        let mut events = std::pin::pin!(events);
        let mut assistant = None;
        while let Some(event) = events.next().await {
            if let Some(mut message) = event.unwrap().0
                && let Some(finalized) = message.metadata.responses_finalized.take()
            {
                message.content = finalized;
                assistant = Some(message);
            }
        }
        let mut assistant = assistant.unwrap();
        let model = "gpt-5.2";
        assistant.metadata.inference = Some(InferenceMetadata {
            provider: "chatgpt".into(),
            requested_model: model.into(),
            resolved_model: None,
            provider_session_id: None,
        });
        let assistant = serde_json::from_value(serde_json::to_value(assistant).unwrap()).unwrap();
        let messages = [Message::user().with_text("Lookup"), assistant];
        let body = codex_request(&ModelConfig::new(model), "", &messages, &[]).unwrap();
        assert_eq!(body["store"], false);
        assert_eq!(body["stream"], true);
        assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
        let input = body["input"].as_array().unwrap();
        assert_eq!(input[1]["id"], "rs_order");
        assert_eq!(input[1]["encrypted_content"], "opaque-responses");
        assert_eq!(
            input[1]["summary"],
            json!([
                {"type": "summary_text", "text": "First summary."},
                {"type": "summary_text", "text": "Second summary."}
            ])
        );
        assert_eq!(input[2]["id"], "fc_order");
        assert_eq!(input[2]["call_id"], "call_order");
        assert_eq!(input[3]["id"], "msg_order");
        assert_eq!(input[3]["status"], "completed");
        assert_eq!(input[3]["phase"], "commentary");

        let switched = codex_request(&ModelConfig::new("gpt-5.1"), "", &messages, &[])
            .unwrap()
            .to_string();
        for opaque in ["rs_order", "fc_order", "msg_order", "opaque-responses"] {
            assert!(
                !switched.contains(opaque),
                "{opaque} leaked after a model switch"
            );
        }
    }

    #[test]
    fn codex_request_preserves_web_search_tool_and_sources_include() {
        let live_config = ModelConfig::new("gpt-5.2")
            .with_merged_request_params(HashMap::from([
                ("reasoning_effort".into(), json!("high")),
                ("service_tier".into(), json!("default")),
                ("prompt_cache_key".into(), json!("a".repeat(64))),
            ]))
            .with_web_search(WebSearchParam {
                mode: WebSearchMode::Live,
                allowed_domains: vec!["docs.rs".into()],
                max_uses: None,
            });
        let messages = [Message::user().with_text("Lookup")];
        let body = codex_request(&live_config, "", &messages, &[]).unwrap();

        assert_eq!(body["reasoning"], json!({ "effort": "high" }));
        assert!(body.get("service_tier").is_none());
        assert_eq!(body["prompt_cache_key"], "a".repeat(64));
        assert_eq!(
            body["tools"],
            json!([{
                "type": "web_search",
                "external_web_access": true,
                "filters": { "allowed_domains": ["docs.rs"] },
            }])
        );
        assert_eq!(
            body["include"],
            json!([
                "reasoning.encrypted_content",
                "web_search_call.action.sources"
            ])
        );

        let cached_config = ModelConfig::new("gpt-5.2").with_web_search(WebSearchParam {
            mode: WebSearchMode::Cached,
            allowed_domains: Vec::new(),
            max_uses: None,
        });
        let cached = codex_request(&cached_config, "", &messages, &[]).unwrap();
        assert_eq!(
            cached["tools"],
            json!([{
                "type": "web_search",
                "external_web_access": false,
            }])
        );
        assert_eq!(
            cached["include"],
            json!([
                "reasoning.encrypted_content",
                "web_search_call.action.sources"
            ])
        );
    }

    #[test]
    fn codex_request_sets_tool_choice_for_search_only() {
        let messages = [Message::user().with_text("Search")];
        let config = ModelConfig::new("gpt-5.2").with_web_search(WebSearchParam {
            mode: WebSearchMode::Live,
            allowed_domains: Vec::new(),
            max_uses: None,
        });
        let body = codex_request(&config, "", &messages, &[]).unwrap();
        assert_eq!(body["tools"].as_array().unwrap().len(), 1);
        assert_eq!(body["tool_choice"], "auto");
        assert_eq!(body["parallel_tool_calls"], true);

        let plain = codex_request(&ModelConfig::new("gpt-5.2"), "", &messages, &[]).unwrap();
        assert!(plain.get("tools").is_none());
        assert!(plain.get("tool_choice").is_none());
        assert!(plain.get("parallel_tool_calls").is_none());
    }

    #[test]
    fn codex_request_preserves_tool_result_images() {
        let messages = [
            Message::user()
                .with_text("Read this page")
                .with_image("dXNlcg==", "image/jpeg"),
            Message::assistant()
                .with_tool_request("call_fetch", Ok(CallToolRequestParams::new("web_fetch"))),
            Message::user().with_tool_response(
                "call_fetch",
                Ok(CallToolResult::success(vec![
                    ContentBlock::text("Rendered page 1 of 1"),
                    ContentBlock::image("aW1n", "image/png"),
                ])),
            ),
        ];

        let config = ModelConfig::new("gpt-5.2");
        let enabled = codex_request(&config, "", &messages, &[]).unwrap();
        let enabled_input = enabled["input"].as_array().unwrap();
        assert_eq!(
            enabled_input[0]["content"][1],
            json!({
                "type": "input_image",
                "image_url": "data:image/jpeg;base64,dXNlcg==",
            })
        );
        assert_eq!(
            enabled_input[2],
            json!({
                "type": "function_call_output",
                "call_id": "call_fetch",
                "output": [
                    { "type": "input_text", "text": "Rendered page 1 of 1" },
                    { "type": "input_image", "image_url": "data:image/png;base64,aW1n" },
                ],
            })
        );

        let mut no_vision_config = ModelConfig::new("gpt-5.2");
        no_vision_config.supports_vision = Some(false);
        let no_vision = codex_request(&no_vision_config, "", &messages, &[]).unwrap();
        let no_vision_input = no_vision["input"].as_array().unwrap();
        assert_eq!(
            no_vision_input[0]["content"][1],
            json!({
                "type": "input_text",
                "text": "[image omitted: model does not support vision]",
            })
        );
        assert_eq!(
            no_vision_input[2],
            json!({
                "type": "function_call_output",
                "call_id": "call_fetch",
                "output": "Rendered page 1 of 1\n[image omitted: model does not support vision]",
            })
        );
        let serialized = no_vision.to_string();
        assert!(!serialized.contains("dXNlcg=="));
        assert!(!serialized.contains("aW1n"));
    }
}
