use std::{sync::Arc, time::Duration};

use hyper::StatusCode;

use oi_kit_provider_types::{
    base::Provider,
    conversation::message::Message,
    errors::ProviderError,
    model::{ModelConfig, WebSearchMode, WebSearchParam},
};
use rmcp::model::{CallToolRequestParams, CallToolResult, ContentBlock, Tool};
use serde_json::{Value, json};
use zeroize::Zeroizing;

use super::{
    AntigravityAccess, AntigravityBackend, AntigravityCallError, AntigravityProvider,
    provider::{generate_request, generate_request_with_tool_result_images},
};
use crate::test_server::{Reply, Server};

fn access() -> AntigravityAccess {
    AntigravityAccess {
        access_token: Arc::new(Zeroizing::new("test-access-secret".into())),
        project_id: "test-project".into(),
    }
}

#[test]
fn session_id_survives_steps_but_request_ids_do_not() {
    let encode = |key: &str, text: &str| {
        let config = ModelConfig::new("gemini-3-pro").with_merged_request_params(
            std::collections::HashMap::from([("prompt_cache_key".into(), json!(key))]),
        );
        generate_request(
            &access(),
            &config,
            "",
            &[Message::user().with_text(text)],
            &[],
        )
        .unwrap()
    };
    let first = encode(&"a".repeat(64), "start");
    let next = encode(&"a".repeat(64), "continue");
    let other = encode(&"b".repeat(64), "start");
    let id = &first["request"]["sessionId"];
    assert!(id.as_str().unwrap().parse::<i64>().unwrap() < 0);
    assert_eq!(id, &next["request"]["sessionId"]);
    assert_ne!(id, &other["request"]["sessionId"]);
    assert_ne!(first["requestId"], next["requestId"]);
    assert_ne!(
        first["request"]["labels"]["request_id"],
        next["request"]["labels"]["request_id"]
    );
    assert!(!first.to_string().contains("prompt_cache_key"));
}

fn text_chunk(text: &str) -> Value {
    json!({ "response": {
        "candidates": [{ "content": { "role": "model", "parts": [{ "text": text }] } }],
        "responseId": "test-response",
    }})
}

fn finish_chunk() -> Value {
    json!({ "response": {
        "candidates": [{
            "content": { "role": "model", "parts": [{ "text": "" }] },
            "finishReason": "STOP",
        }],
        "usageMetadata": { "promptTokenCount": 2, "candidatesTokenCount": 1, "totalTokenCount": 3 },
        "responseId": "test-response",
    }})
}

async fn complete(
    provider: &AntigravityProvider,
    model: &str,
) -> Result<(Message, Option<i64>), ProviderError> {
    let provider: &dyn Provider = provider;
    let (message, usage) = provider
        .complete(
            &ModelConfig::new(model),
            "Be concise.",
            &[Message::user().with_text("Hi")],
            &[],
        )
        .await?;
    Ok((message, usage.usage.total_tokens))
}

#[tokio::test]
async fn streams_through_the_cloud_code_envelope() {
    let server =
        Server::start(|_| Reply::sse(&[text_chunk("Hel"), text_chunk("lo"), finish_chunk()])).await;
    let backend = AntigravityBackend::with_test_bases(&[&server.base]).unwrap();
    let provider = AntigravityProvider::new(access(), backend);

    let (message, total) = complete(&provider, "gemini-3-pro").await.unwrap();

    assert_eq!(message.as_concat_text(), "Hello");
    assert_eq!(total, Some(3));
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    let request = &seen[0];
    assert_eq!(request.path, "/v1internal:streamGenerateContent?alt=sse");
    assert_eq!(request.authorization, "Bearer test-access-secret");
    assert!(request.user_agent.starts_with("antigravity/"));
    assert_eq!(request.body["project"], "test-project");
    assert_eq!(request.body["model"], "gemini-3-pro");
    assert_eq!(request.body["requestType"], "agent");
    assert_eq!(request.body["userAgent"], "antigravity");
    assert_eq!(
        request.body["request"]["contents"][0]["parts"][0]["text"],
        "Hi"
    );
    assert_eq!(
        request.body["request"]["systemInstruction"]["parts"][0]["text"],
        "Be concise."
    );
    assert_eq!(
        request.body["request"]["labels"]["used_non_gemini_model"],
        "false"
    );
}

#[tokio::test]
async fn labels_a_claude_model_as_non_gemini() {
    let server = Server::start(|_| Reply::sse(&[text_chunk("ok"), finish_chunk()])).await;
    let backend = AntigravityBackend::with_test_bases(&[&server.base]).unwrap();
    let provider = AntigravityProvider::new(access(), backend);

    complete(&provider, "claude-sonnet-4-6").await.unwrap();

    let labels = &server.seen()[0].body["request"]["labels"];
    assert_eq!(labels["used_claude"], "true");
    assert_eq!(labels["used_non_gemini_model"], "true");
}

#[tokio::test]
async fn moves_to_the_next_endpoint_after_a_server_error() {
    let failing = Server::start(|_| Reply::json(StatusCode::SERVICE_UNAVAILABLE, &json!({}))).await;
    let working = Server::start(|_| Reply::sse(&[text_chunk("ok"), finish_chunk()])).await;
    let backend = AntigravityBackend::with_test_bases(&[&failing.base, &working.base]).unwrap();
    let provider = AntigravityProvider::new(access(), backend);

    let (message, _) = complete(&provider, "gemini-3-pro").await.unwrap();

    assert_eq!(message.as_concat_text(), "ok");
    assert_eq!(failing.seen().len(), 1);
    assert_eq!(working.seen().len(), 1);
}

#[tokio::test]
async fn does_not_send_a_generation_again_after_a_gateway_error() {
    let failing = Server::start(|_| Reply::json(StatusCode::BAD_GATEWAY, &json!({}))).await;
    let other = Server::start(|_| Reply::sse(&[finish_chunk()])).await;
    let backend = AntigravityBackend::with_test_bases(&[&failing.base, &other.base]).unwrap();
    let provider = AntigravityProvider::new(access(), backend);

    let error = provider
        .stream(
            &ModelConfig::new("gemini-3-pro"),
            "",
            &[Message::user().with_text("Hi")],
            &[],
        )
        .await
        .err()
        .unwrap();

    assert!(matches!(
        ProviderError::from(error),
        ProviderError::Http {
            status: StatusCode::BAD_GATEWAY,
            ..
        }
    ));
    assert!(other.seen().is_empty());
}

#[tokio::test]
async fn does_not_retry_another_endpoint_after_a_client_error() {
    let refusing = Server::start(|_| Reply::json(StatusCode::UNAUTHORIZED, &json!({}))).await;
    let other = Server::start(|_| Reply::sse(&[finish_chunk()])).await;
    let backend = AntigravityBackend::with_test_bases(&[&refusing.base, &other.base]).unwrap();
    let provider = AntigravityProvider::new(access(), backend);

    let error = provider
        .stream(
            &ModelConfig::new("gemini-3-pro"),
            "",
            &[Message::user().with_text("Hi")],
            &[],
        )
        .await
        .err()
        .unwrap();

    assert!(matches!(
        ProviderError::from(error),
        ProviderError::Http {
            status: StatusCode::UNAUTHORIZED,
            ..
        }
    ));
    assert!(other.seen().is_empty());
}

#[tokio::test]
async fn a_rate_limit_carries_its_retry_after() {
    let server = Server::start(|_| Reply {
        retry_after: Some("7"),
        ..Reply::json(StatusCode::TOO_MANY_REQUESTS, &json!({}))
    })
    .await;
    let backend = AntigravityBackend::with_test_bases(&[&server.base]).unwrap();
    let provider = AntigravityProvider::new(access(), backend);

    let error = complete(&provider, "gemini-3-pro").await.unwrap_err();

    let ProviderError::Http { source, .. } = error else {
        panic!("expected an HTTP error");
    };
    let ProviderError::RateLimitExceeded { retry_delay, .. } = *source else {
        panic!("expected a rate limit");
    };
    assert_eq!(retry_delay, Some(Duration::from_secs(7)));
}

#[tokio::test]
async fn a_failure_inside_the_stream_does_not_leak_the_server_text() {
    let server = Server::start(|_| {
        Reply::sse(&[json!({ "error": { "code": 500, "message": "secret internal detail" } })])
    })
    .await;
    let backend = AntigravityBackend::with_test_bases(&[&server.base]).unwrap();
    let provider = AntigravityProvider::new(access(), backend);

    let error = complete(&provider, "gemini-3-pro").await.unwrap_err();

    assert!(!error.to_string().contains("secret internal detail"));
}

#[tokio::test]
async fn lists_only_models_the_account_may_call() {
    let server = Server::start(|_| {
        Reply::json(
            StatusCode::OK,
            &json!({ "models": {
                "gemini-3-pro": { "displayName": "Gemini 3 Pro" },
                "claude-sonnet-4-6": { "displayName": "Claude Sonnet 4.6" },
                "gemini-old-disabled": { "displayName": "Old" },
                "internal-model": { "apiProvider": "API_PROVIDER_INTERNAL" },
                "hidden-model": { "isInternal": true },
            }}),
        )
    })
    .await;
    let backend = AntigravityBackend::with_test_bases(&[&server.base]).unwrap();

    let models = backend.list_models(&access()).await.unwrap();

    let mut ids: Vec<_> = models.iter().map(|model| model.id.as_str()).collect();
    ids.sort_unstable();
    assert_eq!(ids, ["claude-sonnet-4-6", "gemini-3-pro"]);
    let seen = server.seen();
    assert_eq!(seen[0].path, "/v1internal:fetchAvailableModels");
    assert_eq!(seen[0].body, json!({ "project": "test-project" }));
}

#[test]
fn refuses_plain_http_outside_tests() {
    assert!(matches!(
        AntigravityBackend::with_bases(&["http://cloudcode.example"], false),
        Err(AntigravityCallError::InvalidBaseUrl)
    ));
}

fn read_tool() -> Tool {
    Tool::new(
        "read",
        "Read a file",
        Arc::new(
            json!({"type": "object", "properties": {}})
                .as_object()
                .unwrap()
                .clone(),
        ),
    )
}

#[test]
fn generate_request_passes_google_search_for_gemini_only() {
    let messages = [Message::user().with_text("Search")];
    let unfiltered = ModelConfig::new("gemini-3-pro").with_web_search(WebSearchParam {
        mode: WebSearchMode::Live,
        allowed_domains: Vec::new(),
        max_uses: None,
    });
    let body = generate_request(&access(), &unfiltered, "Be concise.", &messages, &[]).unwrap();
    assert_eq!(body["request"]["tools"], json!([{ "googleSearch": {} }]));

    let restricted = ModelConfig::new("gemini-3-pro").with_web_search(WebSearchParam {
        mode: WebSearchMode::Live,
        allowed_domains: vec!["docs.rs".into()],
        max_uses: None,
    });
    let skipped = generate_request(&access(), &restricted, "Be concise.", &messages, &[]).unwrap();
    assert!(skipped["request"].get("tools").is_none());

    let tools = [read_tool()];
    let with_tools = generate_request(&access(), &restricted, "", &messages, &tools).unwrap();
    assert!(with_tools["request"]["tools"]["functionDeclarations"].is_array());
    assert!(with_tools["request"].get("toolConfig").is_none());
}

#[test]
fn generate_request_strips_google_search_for_claude_models() {
    let messages = [Message::user().with_text("Search")];
    let config = ModelConfig::new("claude-sonnet-4-6").with_web_search(WebSearchParam {
        mode: WebSearchMode::Live,
        allowed_domains: Vec::new(),
        max_uses: None,
    });
    let body = generate_request(&access(), &config, "Be concise.", &messages, &[]).unwrap();
    assert!(body["request"].get("tools").is_none());
    assert_eq!(body["request"]["labels"]["used_claude"], "true");
    assert_eq!(body["request"]["labels"]["used_non_gemini_model"], "true");

    let tools = [read_tool()];
    let with_tools = generate_request(&access(), &config, "", &messages, &tools).unwrap();
    assert!(with_tools["request"]["tools"]["functionDeclarations"].is_array());
    assert!(with_tools["request"].get("toolConfig").is_none());
}

#[test]
fn provider_request_antigravity_wraps_gemini_schema_and_claude_thinking() {
    use oi_kit_provider_types::thinking::ThinkingEffort;

    let messages = [Message::user().with_text("Classify")];
    let schema = json!({"type": "object", "properties": {"label": {"type": "string"}}});
    let config = ModelConfig::new("gemini-2.5-flash")
        .with_merged_request_params(std::collections::HashMap::from([(
            "response_format".into(),
            json!({"type": "json_schema", "json_schema": {"schema": schema}}),
        )]))
        .with_thinking_effort(ThinkingEffort::Off);
    let body = generate_request(&access(), &config, "", &messages, &[]).unwrap();
    let generation = &body["request"]["generationConfig"];
    assert_eq!(generation["responseMimeType"], "application/json");
    assert_eq!(generation["responseJsonSchema"], schema);
    assert_eq!(generation["thinkingConfig"], json!({"thinkingBudget": 0}));

    let config = ModelConfig::new("claude-sonnet-4-6").with_thinking_effort(ThinkingEffort::High);
    let body = generate_request(&access(), &config, "", &messages, &[]).unwrap();
    assert_eq!(
        body["request"]["generationConfig"]["thinkingConfig"],
        json!({
            "thinkingBudget": 1024,
            "includeThoughts": true
        })
    );
}

#[test]
fn claude_replay_drops_textless_thoughts_and_gives_calls_args() {
    use oi_kit_provider_types::conversation::message::MessageContentBlock;

    let thought = |text: &str| {
        let mut block = MessageContentBlock::thinking(text, "sig");
        if let MessageContentBlock::Thinking(thinking) = &mut block {
            thinking.metadata = Some(serde_json::Map::from_iter([(
                "thought".into(),
                json!(true),
            )]));
        }
        block
    };
    let messages = [
        Message::user().with_text("Count"),
        Message::assistant()
            .with_content(thought(""))
            .with_content(thought("Reasoning"))
            .with_tool_request("call_list", Ok(CallToolRequestParams::new("list"))),
        Message::user().with_tool_response(
            "call_list",
            Ok(CallToolResult::success(vec![ContentBlock::text("3")])),
        ),
    ];
    let parts = |model: &str| {
        let body =
            generate_request(&access(), &ModelConfig::new(model), "", &messages, &[]).unwrap();
        body["request"]["contents"][1]["parts"].clone()
    };

    let claude = parts("claude-sonnet-5-5-high");
    assert_eq!(claude.as_array().unwrap().len(), 2);
    assert_eq!(claude[0]["text"], "Reasoning");
    assert_eq!(claude[1]["functionCall"]["args"], json!({}));

    let gemini = parts("gemini-4-hydrogen-high");
    assert_eq!(gemini.as_array().unwrap().len(), 3);
    assert!(gemini[2]["functionCall"].get("args").is_none());
}

fn tool_image_messages() -> [Message; 3] {
    [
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
    ]
}

#[test]
fn generate_request_preserves_tool_result_images_on_gemini_3_and_degrades_when_guarded() {
    let messages = tool_image_messages();
    let gemini_3 = ModelConfig::new("gemini-3-pro");

    let enabled = generate_request(&access(), &gemini_3, "Be concise.", &messages, &[]).unwrap();
    let enabled_contents = enabled["request"]["contents"].as_array().unwrap();
    assert_eq!(
        enabled_contents[0]["parts"][1],
        json!({ "inline_data": { "mime_type": "image/jpeg", "data": "dXNlcg==" } })
    );
    assert_eq!(
        enabled_contents[2]["parts"],
        json!([{
            "functionResponse": {
                "id": "call_fetch",
                "name": "web_fetch",
                "response": { "content": { "text": "Rendered page 1 of 1" } },
                "parts": [{
                    "inlineData": { "mimeType": "image/png", "data": "aW1n" }
                }]
            }
        }])
    );

    let guarded = generate_request_with_tool_result_images(
        &access(),
        &gemini_3,
        "Be concise.",
        &messages,
        &[],
        false,
    )
    .unwrap();
    let guarded_contents = guarded["request"]["contents"].as_array().unwrap();
    assert_eq!(
        guarded_contents[0]["parts"][1],
        json!({ "inline_data": { "mime_type": "image/jpeg", "data": "dXNlcg==" } })
    );
    assert_eq!(
        guarded_contents[2]["parts"],
        json!([{
            "functionResponse": {
                "id": "call_fetch",
                "name": "web_fetch",
                "response": {
                    "content": {
                        "text": "Rendered page 1 of 1\n[image omitted: this model does not support images in tool results]"
                    }
                }
            }
        }])
    );
    assert!(!guarded_contents[2].to_string().contains("aW1n"));
}

#[test]
fn generate_request_degrades_tool_result_images_on_pre_gemini_3_claude_and_non_vision() {
    let messages = tool_image_messages();

    for model in ["gemini-2.5-pro", "claude-sonnet-4-6"] {
        let degraded =
            generate_request(&access(), &ModelConfig::new(model), "", &messages, &[]).unwrap();
        let contents = degraded["request"]["contents"].as_array().unwrap();
        assert_eq!(
            contents[0]["parts"][1],
            json!({ "inline_data": { "mime_type": "image/jpeg", "data": "dXNlcg==" } })
        );
        assert_eq!(
            contents[2]["parts"],
            json!([{
                "functionResponse": {
                    "id": "call_fetch",
                    "name": "web_fetch",
                    "response": {
                        "content": {
                            "text": "Rendered page 1 of 1\n[image omitted: this model does not support images in tool results]"
                        }
                    }
                }
            }])
        );
        assert!(!contents[2].to_string().contains("aW1n"));
    }

    let mut no_vision_config = ModelConfig::new("gemini-3-pro");
    no_vision_config.supports_vision = Some(false);
    let no_vision = generate_request(&access(), &no_vision_config, "", &messages, &[]).unwrap();
    let no_vision_contents = no_vision["request"]["contents"].as_array().unwrap();
    assert_eq!(
        no_vision_contents[0]["parts"][1],
        json!({ "text": "[image omitted: model does not support vision]" })
    );
    assert_eq!(
        no_vision_contents[2]["parts"],
        json!([{
            "functionResponse": {
                "id": "call_fetch",
                "name": "web_fetch",
                "response": {
                    "content": {
                        "text": "Rendered page 1 of 1\n[image omitted: model does not support vision]"
                    }
                }
            }
        }])
    );
    let serialized = no_vision.to_string();
    assert!(!serialized.contains("dXNlcg=="));
    assert!(!serialized.contains("aW1n"));
}
