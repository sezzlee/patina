use std::{collections::HashMap, sync::Arc};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hyper::StatusCode;
use oi_kit_provider_types::{
    base::Provider,
    conversation::message::{Message, MessageContentBlock},
    errors::ProviderError,
    model::{ModelConfig, WebSearchMode, WebSearchParam},
};
use rmcp::model::{CallToolRequestParams, CallToolResult, ContentBlock, Tool};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::{
    ClaudeAccess, ClaudeAuth, ClaudeBackend, ClaudeCallError, ClaudeError, ClaudeModel,
    ClaudeProvider, auth::parse_pasted_code,
};
use crate::test_server::{Reply, Server};

#[test]
fn authorize_url_carries_the_claude_code_client_and_pkce_challenge() {
    let pending = ClaudeAuth::new().unwrap().start_login().unwrap();
    assert_eq!(pending.authorize_url.host_str(), Some("claude.ai"));
    assert_eq!(pending.authorize_url.path(), "/oauth/authorize");
    let params: HashMap<_, _> = pending.authorize_url.query_pairs().into_owned().collect();
    assert_eq!(params["code"], "true");
    assert_eq!(params["response_type"], "code");
    assert_eq!(
        params["redirect_uri"],
        "https://platform.claude.com/oauth/code/callback"
    );
    assert!(params["scope"].contains("user:inference"));
    assert_eq!(params["state"], pending.state);
    assert_eq!(params["code_challenge_method"], "S256");
    assert_eq!(
        params["code_challenge"],
        URL_SAFE_NO_PAD.encode(Sha256::digest(pending.verifier.as_bytes()))
    );
}

#[test]
fn pasted_code_accepts_code_hash_state_url_and_query() {
    let expected = Some(("abc".to_owned(), "xyz".to_owned()));
    assert_eq!(parse_pasted_code(" abc#xyz \n"), expected);
    assert_eq!(
        parse_pasted_code("https://platform.claude.com/oauth/code/callback?code=abc&state=xyz"),
        expected
    );
    assert_eq!(parse_pasted_code("code=abc&state=xyz"), expected);
    assert_eq!(parse_pasted_code("abc"), None);
    assert_eq!(parse_pasted_code("#xyz"), None);
    assert_eq!(parse_pasted_code("a#b#c"), None);
}

#[tokio::test]
async fn login_exchanges_the_code_and_reads_the_account() {
    let server = Server::start(|_| {
        Reply::json(
            StatusCode::OK,
            &json!({
                "access_token": "fake-access",
                "refresh_token": "fake-refresh",
                "expires_in": 3600,
                "account": {"uuid": "account-1", "email_address": "user@example.invalid"},
            }),
        )
    })
    .await;
    let auth = ClaudeAuth::with_test_endpoints(&server.base).unwrap();
    let pending = auth.start_login().unwrap();

    let wrong = auth.complete_login(&pending, "code#other-state").await;
    assert!(matches!(wrong, Err(ClaudeError::StateMismatch)));
    let sign_in = auth
        .complete_login(&pending, &format!("the-code#{}", pending.state))
        .await
        .unwrap();

    assert_eq!(sign_in.tokens.access_token, "fake-access");
    assert_eq!(sign_in.tokens.refresh_token, "fake-refresh");
    assert_eq!(sign_in.account_id.as_deref(), Some("account-1"));
    assert_eq!(sign_in.email.as_deref(), Some("user@example.invalid"));
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].path, "/v1/oauth/token");
    assert_eq!(seen[0].body["grant_type"], "authorization_code");
    assert_eq!(seen[0].body["code"], "the-code");
    assert_eq!(seen[0].body["code_verifier"], pending.verifier.as_str());
}

#[tokio::test]
async fn refresh_keeps_the_refresh_token_when_none_is_returned() {
    let server = Server::start(|_| {
        Reply::json(
            StatusCode::OK,
            &json!({"access_token": "new-access", "expires_in": 3600}),
        )
    })
    .await;
    let auth = ClaudeAuth::with_test_endpoints(&server.base).unwrap();

    let tokens = auth.refresh("old-refresh").await.unwrap();

    assert_eq!(tokens.access_token, "new-access");
    assert_eq!(tokens.refresh_token, "old-refresh");
    assert_eq!(server.seen()[0].body["grant_type"], "refresh_token");
}

#[tokio::test]
async fn refused_refresh_grant_is_reported_as_refused() {
    let server =
        Server::start(|_| Reply::json(StatusCode::BAD_REQUEST, &json!({"error": "invalid_grant"})))
            .await;
    let auth = ClaudeAuth::with_test_endpoints(&server.base).unwrap();

    let refused = auth.refresh("old-refresh").await;

    assert!(matches!(refused, Err(ClaudeError::RefreshRefused)));
}

#[tokio::test]
async fn model_list_reads_the_anthropic_catalog_with_the_subscription_credentials() {
    let server = Server::start(|_| {
        Reply::json(
            StatusCode::OK,
            &json!({
                "data": [
                    {"type": "model", "id": "claude-opus-4-5", "display_name": "Claude Opus 4.5",
                     "created_at": "2025-11-24T00:00:00Z", "max_input_tokens":1_000_000, "max_tokens":128_000,
                     "capabilities": {
                         "effort": {"supported": true, "low": {"supported": true},
                                    "medium": {"supported": true}, "high": {"supported": true},
                                    "max": {"supported": true}},
                         "thinking": {"supported": true, "types": {
                             "adaptive": {"supported": true}, "disabled": {"supported": true}}}
                     }},
                    {"type": "model", "id": "claude-image-1", "display_name": "Image"},
                    {"type": "model", "id": "claude-sonnet-4-5", "display_name": "Sonnet",
                     "capabilities": "unexpected"},
                    {"type": "model", "id": "claude-haiku-4-5", "display_name": ""}
                ],
                "has_more": false, "first_id": "claude-opus-4-5", "last_id": "claude-haiku-4-5"
            }),
        )
    })
    .await;
    let access = ClaudeAccess {
        access_token: Arc::new(Zeroizing::new("test-access-secret".into())),
    };

    let models = ClaudeBackend::with_test_base(&server.base)
        .unwrap()
        .list_models(&access)
        .await
        .unwrap();

    assert_eq!(
        models,
        [
            ClaudeModel {
                id: "claude-opus-4-5".into(),
                display_name: Some("Claude Opus 4.5".into()),
                capabilities: Some(
                    serde_json::from_value(json!({
                        "contextWindow":1_000_000, "maxOutputTokens":128_000,
                    "thinkingSupported":true, "thinkingMode":"adaptive",
                        "reasoningEfforts":["none","low","medium","high","xhigh"]
                    }))
                    .unwrap()
                ),
                efforts: ["none", "low", "medium", "high", "xhigh"]
                    .map(Into::into)
                    .into(),
            },
            ClaudeModel {
                id: "claude-sonnet-4-5".into(),
                display_name: Some("Sonnet".into()),
                efforts: Vec::new(),
                capabilities: None,
            },
            ClaudeModel {
                id: "claude-haiku-4-5".into(),
                display_name: None,
                efforts: Vec::new(),
                capabilities: None,
            },
        ]
    );
    let seen = &server.seen()[0];
    assert_eq!(seen.path, "/v1/models?limit=1000");
    assert_eq!(seen.authorization, "Bearer test-access-secret");
    assert!(seen.beta.contains("oauth-2025-04-20"));
}

#[tokio::test]
async fn model_list_reports_a_refused_token_and_an_unreadable_answer() {
    for (status, body) in [
        (StatusCode::UNAUTHORIZED, json!({})),
        (StatusCode::INTERNAL_SERVER_ERROR, json!({})),
        (StatusCode::OK, json!({"data": "not a list"})),
    ] {
        let server = Server::start(move |_| Reply::json(status, &body)).await;
        let access = ClaudeAccess {
            access_token: Arc::new(Zeroizing::new("test-access-secret".into())),
        };

        let result = ClaudeBackend::with_test_base(&server.base)
            .unwrap()
            .list_models(&access)
            .await;

        assert!(result.is_err(), "{status}");
    }
}

#[tokio::test]
async fn usage_reads_the_five_hour_and_seven_day_windows_with_the_subscription_credentials() {
    let server = Server::start(|_| {
        Reply::json(
            StatusCode::OK,
            &json!({
                "five_hour": {"utilization": 12.0, "resets_at": "2026-12-16T22:00:00.123456+02:00"},
                "seven_day": {"utilization": 100.0, "resets_at": "2026-12-20T08:30:00+00:00"},
                "seven_day_opus": null,
                "extra_usage": {"is_enabled": false},
            }),
        )
    })
    .await;
    let access = ClaudeAccess {
        access_token: Arc::new(Zeroizing::new("test-access-secret".into())),
    };

    let limits = ClaudeBackend::with_test_base(&server.base)
        .unwrap()
        .read_usage(&access)
        .await
        .unwrap()
        .unwrap();

    let wire = serde_json::to_value(&limits).unwrap();
    assert_eq!(
        wire["primary"],
        json!({"usedPercent": 12.0, "windowMinutes": 300, "resetsAt": "2026-12-16T20:00:00.123Z"})
    );
    assert_eq!(
        wire["secondary"],
        json!({"usedPercent": 100.0, "windowMinutes": 10080, "resetsAt": "2026-12-20T08:30:00.000Z"})
    );
    assert_eq!(wire["ordinaryUsageAllowed"], Value::Null);
    assert!(wire["checkedAt"].is_string());
    let seen = &server.seen()[0];
    assert_eq!(seen.path, "/api/oauth/usage");
    assert_eq!(seen.authorization, "Bearer test-access-secret");
    assert_eq!(seen.beta, "oauth-2025-04-20");
}

#[tokio::test]
async fn usage_keeps_a_window_the_account_reports_alone_and_none_when_it_reports_neither() {
    let access = ClaudeAccess {
        access_token: Arc::new(Zeroizing::new("test-access-secret".into())),
    };
    for (body, expect_primary) in [
        (
            json!({"five_hour": {"utilization": 3.5, "resets_at": null}, "seven_day": null}),
            true,
        ),
        (json!({"five_hour": null, "seven_day": null}), false),
    ] {
        let server = Server::start(move |_| Reply::json(StatusCode::OK, &body)).await;

        let limits = ClaudeBackend::with_test_base(&server.base)
            .unwrap()
            .read_usage(&access)
            .await
            .unwrap();

        match limits {
            Some(limits) => {
                assert!(expect_primary);
                assert_eq!(limits.primary.unwrap().resets_at, None);
                assert!(limits.secondary.is_none());
            }
            None => assert!(!expect_primary),
        }
    }
}

#[tokio::test]
async fn usage_reports_a_refused_token_a_server_error_and_an_unreadable_answer() {
    for (status, body) in [
        (StatusCode::UNAUTHORIZED, json!({})),
        (StatusCode::INTERNAL_SERVER_ERROR, json!({})),
        (StatusCode::OK, json!({"five_hour": "busy"})),
    ] {
        let server = Server::start(move |_| Reply::json(status, &body)).await;
        let access = ClaudeAccess {
            access_token: Arc::new(Zeroizing::new("test-access-secret".into())),
        };

        let result = ClaudeBackend::with_test_base(&server.base)
            .unwrap()
            .read_usage(&access)
            .await;

        assert!(result.is_err(), "{status}");
    }
}

fn provider(server: &Server) -> ClaudeProvider {
    ClaudeProvider::new(
        ClaudeAccess {
            access_token: Arc::new(Zeroizing::new("test-access-secret".into())),
        },
        ClaudeBackend::with_test_base(&server.base).unwrap(),
    )
}

fn sse(events: &[Value]) -> Reply {
    Reply::sse(events)
}

fn text_events(text: &str) -> Vec<Value> {
    vec![
        json!({"type": "message_start", "message": {
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-sonnet-4-5",
            "content": [], "usage": {"input_tokens": 2, "output_tokens": 0},
        }}),
        json!({"type": "content_block_start", "index": 0,
            "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 0,
            "delta": {"type": "text_delta", "text": text}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"},
            "usage": {"output_tokens": 1}}),
        json!({"type": "message_stop"}),
    ]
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

#[tokio::test]
async fn streams_as_claude_code_and_restores_tool_names() {
    let server = Server::start(|_| {
        sse(&[
            json!({"type": "message_start", "message": {
                "id": "msg_1", "type": "message", "role": "assistant",
                "model": "claude-sonnet-4-5", "content": [],
                "usage": {"input_tokens": 2, "output_tokens": 0},
            }}),
            json!({"type": "content_block_start", "index": 0, "content_block": {
                "type": "tool_use", "id": "toolu_1", "name": "mcp_Read", "input": {},
            }}),
            json!({"type": "content_block_delta", "index": 0,
                "delta": {"type": "input_json_delta", "partial_json": "{}"}}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"},
                "usage": {"output_tokens": 1}}),
            json!({"type": "message_stop"}),
        ])
    })
    .await;
    let provider = provider(&server);
    let provider: &dyn Provider = &provider;

    let (message, _) = provider
        .complete(
            &ModelConfig::new("claude-sonnet-4-5"),
            "Be concise.",
            &[Message::user().with_text("Hi")],
            &[read_tool()],
        )
        .await
        .unwrap();

    let tool_name = message
        .content
        .iter()
        .find_map(|content| content.as_tool_request())
        .and_then(|request| request.tool_call.as_ref().ok())
        .map(|call| call.name.to_string());
    assert_eq!(tool_name.as_deref(), Some("read"));
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    let request = &seen[0];
    assert_eq!(request.path, "/v1/messages?beta=true");
    assert_eq!(request.authorization, "Bearer test-access-secret");
    assert!(request.user_agent.starts_with("claude-cli/"));
    assert!(request.beta.contains("oauth-2025-04-20"));
    assert_eq!(request.body["stream"], true);
    assert_eq!(request.body["tools"][0]["name"], "mcp_Read");
    let system = request.body["system"].as_array().unwrap();
    assert!(
        system[0]["text"]
            .as_str()
            .unwrap()
            .starts_with("x-anthropic-billing-header:")
    );
    assert!(
        system
            .iter()
            .any(|block| block["text"].as_str() == Some("Be concise."))
    );
}

#[tokio::test]
async fn streams_web_search_server_tool_unprefixed_and_preserves_results() {
    let server = Server::start(|_| {
        sse(&[
            json!({"type": "message_start", "message": {
                "id": "msg_1", "type": "message", "role": "assistant",
                "model": "claude-sonnet-4-5", "content": [],
                "usage": {"input_tokens": 2, "output_tokens": 0},
            }}),
            json!({"type": "content_block_start", "index": 0, "content_block": {
                "type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {},
            }}),
            json!({"type": "content_block_delta", "index": 0,
                "delta": {"type": "input_json_delta", "partial_json": "{\"query\":\"rust\"}"}}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "content_block_start", "index": 1, "content_block": {
                "type": "web_search_tool_result",
                "tool_use_id": "srvtoolu_1",
                "content": [{
                    "type": "web_search_result",
                    "url": "https://docs.rs/serde",
                    "title": "serde",
                    "encrypted_content": "enc_payload",
                }],
            }}),
            json!({"type": "content_block_stop", "index": 1}),
            json!({"type": "content_block_start", "index": 2, "content_block": {
                "type": "tool_use", "id": "toolu_1", "name": "mcp_Read", "input": {},
            }}),
            json!({"type": "content_block_delta", "index": 2,
                "delta": {"type": "input_json_delta", "partial_json": "{}"}}),
            json!({"type": "content_block_stop", "index": 2}),
            json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"},
                "usage": {"output_tokens": 1, "server_tool_use": {"web_search_requests": 1}}}),
            json!({"type": "message_stop"}),
        ])
    })
    .await;
    let provider = provider(&server);
    let provider: &dyn Provider = &provider;
    let config = ModelConfig::new("claude-sonnet-4-5").with_web_search(WebSearchParam {
        mode: WebSearchMode::Live,
        allowed_domains: vec!["docs.rs".into()],
        max_uses: Some(2),
    });

    let (message, _) = provider
        .complete(
            &config,
            "Be concise.",
            &[Message::user().with_text("Hi")],
            &[read_tool()],
        )
        .await
        .unwrap();

    let seen = server.seen();
    let tools = seen[0].body["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 2);
    assert_eq!(tools[0]["name"], "mcp_Read");
    assert_eq!(tools[1]["type"], "web_search_20250305");
    assert_eq!(tools[1]["name"], "web_search");
    assert_eq!(tools[1]["allowed_domains"], json!(["docs.rs"]));
    assert_eq!(tools[1]["max_uses"], 2);

    let server_use = message
        .content
        .iter()
        .find_map(MessageContentBlock::as_server_tool_use)
        .unwrap();
    assert_eq!(server_use.id, "srvtoolu_1");
    assert_eq!(server_use.name, "web_search");
    assert_eq!(server_use.input, json!({"query": "rust"}));
    let server_result = message
        .content
        .iter()
        .find_map(MessageContentBlock::as_server_tool_result)
        .unwrap();
    assert_eq!(server_result.tool_use_id, "srvtoolu_1");
    assert_eq!(server_result.name, "web_search");
    let tool_name = message
        .content
        .iter()
        .find_map(MessageContentBlock::as_tool_request)
        .and_then(|request| request.tool_call.as_ref().ok())
        .map(|call| call.name.to_string());
    assert_eq!(tool_name.as_deref(), Some("read"));
}

#[tokio::test]
async fn streams_tool_result_images_through_disguise_and_omits_when_vision_disabled() {
    let server = Server::start(|_| sse(&text_events("Total is $42."))).await;
    let provider = provider(&server);
    let provider: &dyn Provider = &provider;
    let web_fetch = Tool::new(
        "web_fetch",
        "Fetch a web page",
        Arc::new(
            json!({"type": "object", "properties": {}})
                .as_object()
                .unwrap()
                .clone(),
        ),
    );
    let messages = [
        Message::user()
            .with_text("Read this invoice")
            .with_image("dXNlcg==", "image/jpeg"),
        Message::assistant()
            .with_tool_request("toolu_1", Ok(CallToolRequestParams::new("web_fetch"))),
        Message::user().with_tool_response(
            "toolu_1",
            Ok(CallToolResult::success(vec![
                ContentBlock::text("Rendered page 1 of 1"),
                ContentBlock::image("iVBORw0KGgo=", "image/png"),
            ])),
        ),
    ];

    provider
        .complete(
            &ModelConfig::new("claude-sonnet-4-5"),
            "Be concise.",
            &messages,
            std::slice::from_ref(&web_fetch),
        )
        .await
        .unwrap();

    let mut no_vision = ModelConfig::new("claude-sonnet-4-5");
    no_vision.supports_vision = Some(false);
    provider
        .complete(&no_vision, "Be concise.", &messages, &[web_fetch])
        .await
        .unwrap();

    let seen = server.seen();
    assert_eq!(seen.len(), 2);

    let vision_body = &seen[0].body;
    assert_eq!(vision_body["tools"][0]["name"], "mcp_Web_fetch");
    assert_eq!(
        vision_body["messages"][1]["content"][0]["name"],
        "mcp_Web_fetch"
    );
    assert_eq!(vision_body["messages"][0]["content"][1]["type"], "image");
    assert_eq!(
        vision_body["messages"][0]["content"][1]["source"],
        json!({ "type": "base64", "media_type": "image/jpeg", "data": "dXNlcg==" })
    );
    let tool_result = &vision_body["messages"][2]["content"][0];
    assert_eq!(tool_result["type"], "tool_result");
    assert_eq!(tool_result["tool_use_id"], "toolu_1");
    assert_eq!(
        tool_result["content"],
        json!([
            { "type": "text", "text": "Rendered page 1 of 1" },
            {
                "type": "image",
                "source": {
                    "type": "base64",
                    "media_type": "image/png",
                    "data": "iVBORw0KGgo=",
                }
            }
        ])
    );

    let no_vision_body = &seen[1].body;
    assert_eq!(no_vision_body["messages"][0]["content"][1]["type"], "text");
    assert_eq!(
        no_vision_body["messages"][0]["content"][1]["text"],
        "[image omitted: model does not support vision]"
    );
    let omitted = &no_vision_body["messages"][2]["content"][0];
    assert_eq!(omitted["type"], "tool_result");
    assert_eq!(omitted["tool_use_id"], "toolu_1");
    assert_eq!(
        omitted["content"],
        "Rendered page 1 of 1\n[image omitted: model does not support vision]"
    );
    let serialized = no_vision_body.to_string();
    assert!(!serialized.contains("dXNlcg=="));
    assert!(!serialized.contains("iVBORw0KGgo="));
}

#[tokio::test]
async fn streams_text_and_usage() {
    let server = Server::start(|_| sse(&text_events("Hello"))).await;
    let provider = provider(&server);
    let provider: &dyn Provider = &provider;

    let (message, usage) = provider
        .complete(
            &ModelConfig::new("claude-sonnet-4-5"),
            "",
            &[Message::user().with_text("Hi")],
            &[],
        )
        .await
        .unwrap();

    assert_eq!(message.as_concat_text(), "Hello");
    assert_eq!(usage.usage.total_tokens, Some(3));
}

#[tokio::test]
async fn statuses_map_to_typed_errors() {
    for (status, body, expected_type) in [
        (StatusCode::UNAUTHORIZED, json!({}), "auth"),
        (
            StatusCode::BAD_REQUEST,
            json!({"error": {"type": "invalid_request_error", "message": "prompt is too long: 300000 tokens"}}),
            "context_length",
        ),
        (
            StatusCode::BAD_REQUEST,
            json!({"error": {"type": "invalid_request_error", "message": "secret server detail"}}),
            "request",
        ),
    ] {
        let server = Server::start(move |_| Reply::json(status, &body)).await;
        let error = provider(&server)
            .stream(
                &ModelConfig::new("claude-sonnet-4-5"),
                "",
                &[Message::user().with_text("Hi")],
                &[],
            )
            .await
            .err()
            .unwrap();
        let ProviderError::Http {
            status: received,
            source,
            ..
        } = ProviderError::from(error)
        else {
            panic!("expected an HTTP error");
        };
        assert_eq!(received, status);
        assert_eq!(source.telemetry_type(), expected_type);
    }
}

#[tokio::test]
async fn rate_limit_carries_retry_after() {
    let server = Server::start(|_| Reply {
        retry_after: Some("9"),
        ..Reply::json(StatusCode::TOO_MANY_REQUESTS, &json!({}))
    })
    .await;

    let error = provider(&server)
        .stream(
            &ModelConfig::new("claude-sonnet-4-5"),
            "",
            &[Message::user().with_text("Hi")],
            &[],
        )
        .await
        .err()
        .unwrap();

    let ProviderError::Http { source, .. } = ProviderError::from(error) else {
        panic!("expected an HTTP error");
    };
    let ProviderError::RateLimitExceeded { retry_delay, .. } = *source else {
        panic!("expected a rate limit");
    };
    assert_eq!(retry_delay, Some(std::time::Duration::from_secs(9)));
}

#[test]
fn plain_http_is_refused_outside_loopback() {
    assert!(matches!(
        ClaudeBackend::with_test_base("http://example.com"),
        Err(ClaudeCallError::InvalidBaseUrl)
    ));
    assert!(matches!(
        ClaudeAuth::with_test_endpoints("http://example.com"),
        Err(ClaudeError::InvalidBaseUrl)
    ));
}

#[tokio::test]
async fn stream_errors_preserve_recovery_and_redact_details() {
    use futures_util::StreamExt as _;
    for kind in ["rate_limit_error", "request_too_large"] {
        let server = Server::start(move |_| Reply {
            retry_after: Some("9"),
            ..sse(&[
                json!({"type":"error","error":{"type":kind,"message":"private provider message"}}),
            ])
        })
        .await;
        let mut stream = provider(&server)
            .stream(
                &ModelConfig::new("claude-sonnet-4-5"),
                "",
                &[Message::user().with_text("Hi")],
                &[],
            )
            .await
            .unwrap();
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(!error.to_string().contains("private provider message"));
        if kind == "rate_limit_error" {
            let ProviderError::RateLimitExceeded { retry_delay, .. } = error else {
                panic!("missing rate limit")
            };
            assert_eq!(retry_delay, Some(std::time::Duration::from_secs(9)));
        } else {
            assert!(matches!(error, ProviderError::ContextLengthExceeded(_)));
        }
    }
}
