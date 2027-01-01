use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::StreamExt as _;
use oi_kit_provider_types::{
    conversation::{
        message::{InferenceMetadata, Message, MessageContentBlock, MessageMetadata},
        token_usage::{ProviderUsage, Usage},
    },
    errors::ProviderError,
    model::{ModelConfig, WebSearchMode, WebSearchParam},
};
use oi_kit_providers::base::Provider as _;
use reqwest::StatusCode;
use rmcp::model::{CallToolResult, ContentBlock, Tool};
use serde_json::{Value, json};

use super::*;
use crate::api_key::{ApiKey, BuildError, OpenAiRunProvider, build_openai_request};
use crate::rejection::Rejection;
use crate::test_server::{Reply, Server};

#[test]
fn compatible_base_url_normalizes_trailing_slashes_for_models() {
    for (raw, expected_models) in [
        ("http://host:11434/v1", "http://host:11434/v1/models"),
        ("http://host:11434/v1/", "http://host:11434/v1/models"),
        (
            "https://llm.example/proxy/v1///",
            "https://llm.example/proxy/v1/models",
        ),
        ("http://127.0.0.1:8080", "http://127.0.0.1:8080/models"),
        ("http://127.0.0.1:8080/", "http://127.0.0.1:8080/models"),
        (
            "http://192.168.1.10:8080/v1",
            "http://192.168.1.10:8080/v1/models",
        ),
        (
            "http://100.64.0.1:8080/v1/",
            "http://100.64.0.1:8080/v1/models",
        ),
        ("http://[::1]:8080/v1", "http://[::1]:8080/v1/models"),
        ("https://8.8.8.8/v1", "https://8.8.8.8/v1/models"),
        (
            "https://[2606:4700:4700::1111]/v1/",
            "https://[2606:4700:4700::1111]/v1/models",
        ),
    ] {
        let base = CompatibleBaseUrl::parse(raw).unwrap();
        assert_eq!(base.endpoint("models").as_str(), expected_models);
    }
}

#[test]
fn compatible_base_url_rejects_bad_scheme_userinfo_query_and_fragment() {
    for invalid in [
        "",
        "not-a-url",
        "ftp://host:11434/v1",
        "ws://host:11434/v1",
        "file:///tmp/v1",
        "http://user@host:11434/v1",
        "http://user:pass@host:11434/v1",
        "http://:pass@host:11434/v1",
        "http://host:11434/v1?api_key=secret",
        "http://host:11434/v1?",
        "http://host:11434/v1#section",
        "http://host:11434/v1#",
        "http://host:11434/v1\n",
        "http://169.254.169.254/v1",
        "https://169.254.169.254/v1",
        "http://100.100.100.200/v1",
        "https://100.100.100.200/v1",
        "http://192.0.2.10:8080/v1",
        "http://8.8.8.8/v1",
        "http://[2606:4700:4700::1111]/v1",
        "http://[fd00:ec2::254]/v1",
        "http://[::ffff:169.254.169.254]/v1",
        "http://2852039166/v1",
    ] {
        assert!(
            matches!(
                CompatibleBaseUrl::parse(invalid),
                Err(BuildError::InvalidBaseUrl)
            ),
            "expected InvalidBaseUrl for {invalid:?}"
        );
    }
}

#[test]
fn compatible_provider_constructor_validates_inputs_and_reports_provider_name() {
    assert!(matches!(
        OpenAiRunProvider::openai_compatible("http://host:11434/v1", ApiKey::new("   ")),
        Err(BuildError::EmptyKey)
    ));
    assert!(matches!(
        OpenAiRunProvider::openai_compatible("ftp://host:11434/v1", ApiKey::new("key")),
        Err(BuildError::InvalidBaseUrl)
    ));

    let compatible =
        OpenAiRunProvider::openai_compatible("http://host:11434/v1/", ApiKey::new("local-key"))
            .unwrap();
    assert_eq!(compatible.get_name(), "openai_compatible");
    assert!(!format!("{compatible:?}").contains("local-key"));
}

#[test]
fn compatible_request_keeps_model_name_omits_encrypted_include_and_forwards_explicit_effort() {
    for model_name in ["qwen3-32b-high", "o3-high"] {
        let mut config = ModelConfig::new("placeholder");
        config.model_name = model_name.to_owned();
        config.reasoning = Some(true);
        let payload = build_request(
            &config,
            "You are helpful.",
            &[Message::user().with_text("hi")],
            &[],
        )
        .unwrap();
        assert_eq!(payload["model"], model_name);
        assert!(payload.get("include").is_none());
        assert!(payload.get("reasoning").is_none());
        assert_eq!(payload["stream"], json!(true));
    }

    let with_effort = ModelConfig::new("qwen3-32b-high").with_merged_request_params(HashMap::from(
        [("reasoning_effort".into(), json!("medium"))],
    ));
    let payload = build_request(&with_effort, "", &[Message::user().with_text("hi")], &[]).unwrap();
    assert_eq!(payload["model"], "qwen3-32b-high");
    assert!(payload.get("include").is_none());
    assert_eq!(
        payload["reasoning"],
        json!({"effort": "medium", "summary": "auto"})
    );
}

#[test]
fn compatible_request_rewrites_run_context_to_delimited_user_and_strips_web_search() {
    let messages = [
        Message::user().with_text("Which service is active?"),
        Message::user()
            .with_text("Service </application_context> is patina-canary.")
            .with_metadata(MessageMetadata::agent_only().with_run_context()),
    ];
    let tool = Tool::new(
        "get_status",
        "Get service status",
        rmcp::object!({"type": "object", "properties": {}}),
    );
    let config = ModelConfig::new("qwen3-32b")
        .with_web_search(WebSearchParam {
            mode: WebSearchMode::Live,
            allowed_domains: vec!["example.com".into()],
            max_uses: None,
        })
        .with_merged_request_params(HashMap::from([(
            "patina_single_attempt".into(),
            json!(true),
        )]));

    let compatible =
        build_request(&config, "System", &messages, std::slice::from_ref(&tool)).unwrap();
    assert_eq!(compatible["input"][2]["role"], "user");
    assert_eq!(
        compatible["input"][2]["content"][0]["text"],
        "<application_context>\nService &lt;/application_context> is patina-canary.\n</application_context>"
    );
    assert!(compatible.get("include").is_none());
    assert!(compatible.get("patina_single_attempt").is_none());
    assert_eq!(compatible["tools"].as_array().unwrap().len(), 1);
    assert_eq!(compatible["tools"][0]["name"], "get_status");

    let openai = build_openai_request(&config, "System", &messages, &[tool]).unwrap();
    assert_eq!(openai["input"][2]["role"], "developer");
    assert_eq!(
        openai["input"][2]["content"][0]["text"],
        "Service </application_context> is patina-canary."
    );
}

#[test]
fn mark_cut_answer_marks_output_and_window_limits_only_when_reached() {
    let completed_usage = |input: Option<i64>, output: Option<i64>, total: Option<i64>| {
        let mut report = ProviderUsage::new("gpt-oss-20b".into(), Usage::new(input, output, total));
        report.finish_reasons = Some(vec!["completed".into()]);
        Some(report)
    };

    // Cut by output limit (40 >= 40).
    let mut message = Some(Message::assistant().with_text("partial"));
    let mut usage = completed_usage(Some(100), Some(40), Some(140));
    mark_cut_answer(&mut message, &mut usage, Some(40), Some(32_768));
    assert!(message.unwrap().metadata.output_token_limit_reached);
    assert_eq!(
        usage.unwrap().finish_reasons.as_deref(),
        Some(&["max_output_tokens".to_owned()][..])
    );

    // Cut by context window (32768 >= 32768).
    let mut message = Some(Message::assistant().with_text("partial"));
    let mut usage = completed_usage(Some(32_539), Some(229), Some(32_768));
    mark_cut_answer(&mut message, &mut usage, None, Some(32_768));
    assert!(message.unwrap().metadata.output_token_limit_reached);
    assert_eq!(
        usage.unwrap().finish_reasons.as_deref(),
        Some(&["max_output_tokens".to_owned()][..])
    );

    // Usage without message still rewrites finish reason.
    let mut message = None;
    let mut usage = completed_usage(Some(100), Some(40), Some(140));
    mark_cut_answer(&mut message, &mut usage, Some(40), None);
    assert!(message.is_none());
    assert_eq!(
        usage.unwrap().finish_reasons.as_deref(),
        Some(&["max_output_tokens".to_owned()][..])
    );

    // One token below output limit stays completed.
    let mut message = Some(Message::assistant().with_text("done"));
    let mut usage = completed_usage(Some(100), Some(39), Some(139));
    mark_cut_answer(&mut message, &mut usage, Some(40), Some(32_768));
    assert!(!message.unwrap().metadata.output_token_limit_reached);
    assert_eq!(
        usage.unwrap().finish_reasons.as_deref(),
        Some(&["completed".to_owned()][..])
    );

    // One token below context window stays completed.
    let mut message = Some(Message::assistant().with_text("done"));
    let mut usage = completed_usage(Some(32_539), Some(228), Some(32_767));
    mark_cut_answer(&mut message, &mut usage, None, Some(32_768));
    assert!(!message.unwrap().metadata.output_token_limit_reached);
    assert_eq!(
        usage.unwrap().finish_reasons.as_deref(),
        Some(&["completed".to_owned()][..])
    );

    // Missing usage numbers stay untouched.
    let mut message = Some(Message::assistant().with_text("done"));
    let mut usage = completed_usage(None, None, None);
    mark_cut_answer(&mut message, &mut usage, Some(40), Some(32_768));
    assert!(!message.unwrap().metadata.output_token_limit_reached);
    assert_eq!(
        usage.unwrap().finish_reasons.as_deref(),
        Some(&["completed".to_owned()][..])
    );

    let mut message = Some(Message::assistant().with_text("done"));
    let mut usage = None;
    mark_cut_answer(&mut message, &mut usage, Some(40), Some(32_768));
    assert!(!message.unwrap().metadata.output_token_limit_reached);
}

fn captured_tool_loop_replies(
    reasoning_done: &Value,
    call_done: &Value,
) -> (Vec<Value>, Vec<Value>) {
    let first = vec![
        json!({"type":"response.created","response":{"id":"resp_1","object":"response","status":"in_progress"}}),
        json!({"type":"response.in_progress","response":{"id":"resp_1","object":"response","status":"in_progress"}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"id":"rs_1","summary":[],"type":"reasoning","content":[],"encrypted_content":"","status":"in_progress"}}),
        json!({"type":"response.reasoning_text.delta","output_index":0,"content_index":0,"delta":"We","item_id":"rs_1"}),
        json!({"type":"response.output_item.added","output_index":1,"item":{"id":"fc_1","arguments":"","call_id":"call_1","name":"get_weather","type":"function_call","status":"in_progress"}}),
        json!({"type":"response.function_call_arguments.delta","delta":"{","item_id":"fc_1","output_index":1}),
        json!({"type":"response.output_item.done","output_index":0,"item":reasoning_done}),
        json!({"type":"response.output_item.done","output_index":1,"item":call_done}),
        json!({"type":"response.completed","response":{"id":"resp_1","object":"response","created_at":1_798_725_066,"status":"completed","model":"gpt-oss-20b","output":[reasoning_done,call_done],"usage":{"input_tokens":74,"output_tokens":99,"total_tokens":173,"input_tokens_details":{"cached_tokens":60}}}}),
    ];
    let second = vec![
        json!({"type":"response.created","response":{"id":"resp_2","object":"response","status":"in_progress"}}),
        json!({"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"22C in Ankara."}),
        json!({"type":"response.completed","response":{"id":"resp_2","object":"response","created_at":1_798_725_067,"status":"completed","model":"gpt-oss-20b","output":[{"id":"msg_1","type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"22C in Ankara."}]}],"usage":{"input_tokens":120,"output_tokens":6,"total_tokens":126}}}),
    ];
    (first, second)
}

#[tokio::test]
async fn compatible_provider_tool_loop_replays_reasoning_content_over_v1_prefix() {
    let reasoning_done = json!({
        "id": "rs_1",
        "summary": [],
        "type": "reasoning",
        "content": [{"text": "We need to call the get_weather function.", "type": "reasoning_text"}],
        "encrypted_content": ""
    });
    let call_done = json!({
        "id": "fc_1",
        "type": "function_call",
        "status": "completed",
        "arguments": "{\"city\":\"Ankara\"}",
        "call_id": "call_1",
        "name": "get_weather"
    });
    let (first_reply, second_reply) = captured_tool_loop_replies(&reasoning_done, &call_done);
    let calls = AtomicUsize::new(0);
    let server = Server::start(move |_| match calls.fetch_add(1, Ordering::Relaxed) {
        0 => Reply::sse(&first_reply),
        _ => Reply::sse(&second_reply),
    })
    .await;

    let provider = OpenAiRunProvider::openai_compatible(
        &format!("{}/v1/", server.base),
        ApiKey::new("local-test-bearer"),
    )
    .unwrap();
    let mut config = ModelConfig::new("placeholder");
    config.model_name = "gpt-oss-20b-high".into();
    let tool = Tool::new(
        "get_weather",
        "Get current weather",
        rmcp::object!({
            "type": "object",
            "properties": { "city": { "type": "string" } },
            "required": ["city"]
        }),
    );

    let mut messages = vec![Message::user().with_text("Weather in Ankara?")];
    let mut stream = provider
        .stream(
            &config,
            "You are helpful.",
            &messages,
            std::slice::from_ref(&tool),
        )
        .await
        .unwrap();
    let (Some(assistant), Some(step1_usage)) = stream.next().await.unwrap().unwrap() else {
        panic!("expected assistant message and usage");
    };
    assert!(stream.next().await.is_none());
    let assistant = assistant.with_inference(InferenceMetadata {
        provider: provider.get_name().into(),
        requested_model: config.model_name.clone(),
        resolved_model: None,
        provider_session_id: None,
    });
    assert_eq!(step1_usage.model, "gpt-oss-20b");

    messages.push(assistant);
    messages.push(
        Message::user().with_content(MessageContentBlock::tool_response(
            "call_1",
            Ok(CallToolResult::success(vec![ContentBlock::text("22C")])),
        )),
    );
    let mut stream2 = provider
        .stream(&config, "You are helpful.", &messages, &[tool])
        .await
        .unwrap();
    let mut final_text = String::new();
    while let Some(item) = stream2.next().await {
        if let (Some(msg), _) = item.unwrap() {
            final_text.push_str(&msg.as_concat_text());
        }
    }
    assert_eq!(final_text, "22C in Ankara.");

    let seen = server.seen();
    assert_eq!(seen.len(), 2);
    for request in &seen {
        assert_eq!(request.path, "/v1/responses");
        assert_eq!(request.authorization, "Bearer local-test-bearer");
        assert_eq!(request.body["model"], "gpt-oss-20b-high");
    }
    let input1 = seen[0].body["input"].as_array().unwrap();
    let input2 = seen[1].body["input"].as_array().unwrap();
    assert_eq!(
        serde_json::to_string(input1).unwrap(),
        serde_json::to_string(&input2[..input1.len()]).unwrap()
    );
    assert_eq!(input2[input1.len()], reasoning_done);
    assert_eq!(input2[input1.len() + 1], call_done);
    assert_eq!(
        input2[input1.len() + 2],
        json!({
            "type": "function_call_output",
            "call_id": "call_1",
            "output": "22C"
        })
    );
}

#[tokio::test]
async fn compatible_stream_marks_an_answer_cut_at_the_requested_output_limit() {
    let reply = [
        json!({"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"Once upon"}),
        json!({"type":"response.completed","response":{"id":"resp_1","object":"response","status":"completed","model":"gpt-oss-20b","output":[{"id":"msg_1","type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"Once upon"}]}],"usage":{"input_tokens":72,"output_tokens":40,"total_tokens":112}}}),
    ];
    let server = Server::start(move |_| Reply::sse(&reply)).await;
    let provider = OpenAiRunProvider::openai_compatible(
        &format!("{}/v1", server.base),
        ApiKey::new("local-test-bearer"),
    )
    .unwrap();
    let mut config = ModelConfig::new("gpt-oss-20b");
    config.max_tokens = Some(40);
    let mut stream = provider
        .stream(
            &config,
            "",
            &[Message::user().with_text("Tell a story")],
            &[],
        )
        .await
        .unwrap();
    let mut cut = false;
    let mut reasons = None;
    while let Some(item) = stream.next().await {
        let (message, usage) = item.unwrap();
        cut |= message.is_some_and(|message| message.metadata.output_token_limit_reached);
        reasons = usage.and_then(|usage| usage.finish_reasons).or(reasons);
    }
    assert!(cut);
    assert_eq!(reasons, Some(vec!["max_output_tokens".to_owned()]));
}

#[tokio::test]
async fn compatible_provider_classifies_http_400_context_overflow() {
    for body in [
        json!({
            "error": {
                "code": 400,
                "message": "request (9000 tokens) exceeds the available context size (8192 tokens), try increasing it",
                "type": "exceed_context_size_error",
                "n_prompt_tokens": 9000,
                "n_ctx": 8192
            }
        }),
        json!({
            "error": {
                "message": "the input length exceeds the context length",
                "type": "invalid_request_error",
                "param": null,
                "code": null
            }
        }),
    ] {
        let reply_body = body.clone();
        let server =
            Server::start(move |_| Reply::json(StatusCode::BAD_REQUEST, &reply_body)).await;
        let provider = OpenAiRunProvider::openai_compatible(
            &format!("{}/v1", server.base),
            ApiKey::new("local-test-bearer"),
        )
        .unwrap();
        let Err(error) = provider
            .stream(
                &ModelConfig::new("gpt-oss-20b"),
                "",
                &[Message::user().with_text("hi")],
                &[],
            )
            .await
        else {
            panic!("expected context overflow rejection");
        };
        assert!(
            matches!(
                error,
                ProviderError::Http {
                    status: StatusCode::BAD_REQUEST,
                    ref source,
                    ..
                } if matches!(source.as_ref(), ProviderError::ContextLengthExceeded(_))
            ),
            "expected ContextLengthExceeded for {body}, got {error:?}"
        );
    }
}

#[tokio::test]
async fn compatible_provider_redacts_a_key_the_generic_filter_only_partly_matches() {
    let key = "sk-a/9f8e7d6c5b4a39281706";
    let body = json!({"error": {"message": format!("Unknown token {key}")}});
    let server = Server::start(move |_| Reply::json(StatusCode::UNAUTHORIZED, &body)).await;
    let provider =
        OpenAiRunProvider::openai_compatible(&format!("{}/v1", server.base), ApiKey::new(key))
            .unwrap();
    let Err(error) = provider
        .stream(
            &ModelConfig::new("gpt-oss-20b"),
            "",
            &[Message::user().with_text("hi")],
            &[],
        )
        .await
    else {
        panic!("expected unauthorized rejection");
    };
    let debug = format!("{error:?}");
    assert!(!debug.contains("9f8e7d6c5b4a39281706"), "{debug}");
}

#[tokio::test]
async fn compatible_provider_redacts_echoed_key_from_rejection_fields() {
    // 24-character key with no vendor prefix so the generic credential regex does not catch it.
    let key = "local9a8b7c6d5e4f3a2b1c0";
    assert_eq!(key.len(), 24);
    let body = json!({
        "error": {
            "type": format!("invalid_{key}"),
            "code": format!("bad_{key}"),
            "message": format!("Unknown token {key}")
        }
    });
    // Confirm the generic regex alone misses this key so this test proves exact key redaction.
    let unredacted = Rejection::new(StatusCode::UNAUTHORIZED, Some(&body), &Value::Null)
        .wrap(ProviderError::Authentication(String::new()));
    assert!(format!("{unredacted:?}").contains(key));

    let reply_body = body.clone();
    let server = Server::start(move |_| Reply::json(StatusCode::UNAUTHORIZED, &reply_body)).await;
    let provider =
        OpenAiRunProvider::openai_compatible(&format!("{}/v1", server.base), ApiKey::new(key))
            .unwrap();
    let Err(error) = provider
        .stream(
            &ModelConfig::new("gpt-oss-20b"),
            "",
            &[Message::user().with_text("hi")],
            &[],
        )
        .await
    else {
        panic!("expected unauthorized rejection");
    };
    let display = format!("{error}");
    let debug = format!("{error:?}");
    assert!(!display.contains(key), "Display leaked key: {display}");
    assert!(!debug.contains(key), "Debug leaked key: {debug}");
    let ProviderError::Http {
        error_type,
        error_code,
        message,
        ..
    } = error
    else {
        panic!("expected HTTP rejection");
    };
    assert!(error_type.is_none());
    assert!(error_code.is_none());
    assert_eq!(message.as_deref(), Some("Unknown token [redacted]"));
}

#[tokio::test]
async fn compatible_provider_does_not_follow_redirects() {
    use std::sync::Arc;

    use axum::{
        Router,
        http::header::{CONTENT_TYPE, LOCATION},
        response::IntoResponse as _,
        routing::post,
    };
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let redirected = Arc::new(AtomicUsize::new(0));
    let sse_body = format!(
        "data: {}\n\n",
        json!({
            "type": "response.completed",
            "response": {
                "id": "resp_redirect",
                "object": "response",
                "status": "completed",
                "model": "gpt-oss-20b",
                "output": [{
                    "id": "msg_1",
                    "type": "message",
                    "status": "completed",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "redirected"}]
                }],
                "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}
            }
        })
    );
    let app = Router::new()
        .route(
            "/v1/responses",
            post({
                let requests = Arc::clone(&requests);
                move || async move {
                    requests.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::TEMPORARY_REDIRECT, [(LOCATION, "/redirected")]).into_response()
                }
            }),
        )
        .route(
            "/redirected",
            post({
                let requests = Arc::clone(&requests);
                let redirected = Arc::clone(&redirected);
                move || async move {
                    requests.fetch_add(1, Ordering::SeqCst);
                    redirected.fetch_add(1, Ordering::SeqCst);
                    ([(CONTENT_TYPE, "text/event-stream")], sse_body).into_response()
                }
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let provider = OpenAiRunProvider::openai_compatible(
        &format!("http://{addr}/v1"),
        ApiKey::new("local-test-bearer"),
    )
    .unwrap();
    let result = provider
        .stream(
            &ModelConfig::new("gpt-oss-20b"),
            "",
            &[Message::user().with_text("hi")],
            &[],
        )
        .await;
    server.abort();
    let Err(error) = result else {
        panic!(
            "expected HTTP 307 failure, got Ok stream (requests={}, redirected={})",
            requests.load(Ordering::SeqCst),
            redirected.load(Ordering::SeqCst),
        );
    };
    assert!(
        matches!(
            error,
            ProviderError::Http {
                status: StatusCode::TEMPORARY_REDIRECT,
                ..
            }
        ),
        "expected HTTP 307 failure, got {error:?}"
    );
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    assert_eq!(redirected.load(Ordering::SeqCst), 0);
}
