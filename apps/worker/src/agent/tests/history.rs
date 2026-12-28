use oi_kit_provider_types::conversation::message::{
    ServerToolResultContent, ServerToolUseContent, WebCitationContent,
};
use patina_store::session_history::HistoryItem;
use rmcp::model::{CallToolRequestParams, CallToolResult};

use super::*;

#[test]
fn single_step_forwards_image_urls_and_detail_on_responses() {
    use oi_kit_provider_types::formats::openai_responses::create_responses_request;

    let input = json!({"kind":"text", "text":"classify", "images":[
        {"url":"https://cdn.example.com/image.png", "detail":"high"},
        {"mediaType":"image/png", "data":"iVBORw0KGgo=", "detail":"low"}
    ]});
    let mut config = ModelConfig::new("gpt-5.2").with_default_max_tokens(Some(256));
    config.supports_vision = Some(true);
    let message = Input::user_message(&input, "openai")
        .ok()
        .expect("valid input");
    let body = create_responses_request(&config, "", &[message], &[]).expect("valid request");
    assert_eq!(
        body["input"][0]["content"][1],
        json!({"type":"input_image","image_url":"https://cdn.example.com/image.png","detail":"high"})
    );
    assert_eq!(
        body["input"][0]["content"][2],
        json!({"type":"input_image","image_url":"data:image/png;base64,iVBORw0KGgo=","detail":"low"})
    );
    assert_eq!(body["max_output_tokens"], 256);
    assert!(matches!(
        Input::user_message(&input, "claude"),
        Err(RunError::Failed(RunFailure {
            code: FailureCode::ImageUrlUnsupported,
            ..
        }))
    ));
}

fn search_assistant_message() -> Message {
    let mut assistant = Message::assistant()
        .with_content(MessageContentBlock::ServerToolUse(ServerToolUseContent {
            id: "srvtoolu_1".to_owned(),
            name: "web_search".to_owned(),
            input: json!({ "query": "rust release" }),
            raw: Some(json!({
                "type": "server_tool_use",
                "id": "srvtoolu_1",
                "name": "web_search",
                "input": { "query": "rust release" }
            })),
        }))
        .with_content(MessageContentBlock::ServerToolResult(
            ServerToolResultContent {
                tool_use_id: "srvtoolu_1".to_owned(),
                name: "web_search".to_owned(),
                is_error: false,
                raw: json!({
                    "type": "web_search_tool_result",
                    "tool_use_id": "srvtoolu_1",
                    "content": [{
                        "type": "web_search_result",
                        "url": "https://example.com/rust",
                        "title": "Rust Release",
                        "encrypted_content": "opaque-encrypted-blob"
                    }]
                }),
            },
        ))
        .with_text("Rust shipped.")
        .with_content(MessageContentBlock::WebCitation(WebCitationContent {
            url: "https://example.com/rust".to_owned(),
            title: Some("Rust Release".to_owned()),
            cited_text: Some("Rust shipped.".to_owned()),
            start_index: None,
            end_index: None,
            encrypted_index: Some("enc-index-1".to_owned()),
        }));
    assistant.id = Some("msg_search_1".to_owned());
    assistant.metadata.inference = Some(InferenceMetadata {
        provider: "claude".to_owned(),
        requested_model: "claude-sonnet-4-5".to_owned(),
        resolved_model: None,
        provider_session_id: None,
    });
    assistant
}

#[tokio::test]
async fn interrupted_formats_preserve_only_counters_seen_before_the_stream_stalled() {
    use futures_util::{FutureExt, stream};
    let anthropic = stream::iter([Ok(r#"data: {"type":"message_start","message":{"usage":{"input_tokens":11,"cache_read_input_tokens":4}}}"#.to_owned())]).chain(stream::pending());
    let google = stream::iter([Ok(
        r#"data: {"usageMetadata":{"promptTokenCount":9}}"#.to_owned()
    )])
    .chain(stream::pending());
    for (mut stream, expected) in [
        (
            Box::pin(anthropic::response_to_streaming_message(anthropic))
                as std::pin::Pin<Box<dyn futures_util::Stream<Item = _>>>,
            15,
        ),
        (Box::pin(google::response_to_streaming_message(google)), 9),
    ] {
        let ((), seen) = observe_stream_usage(async {
            assert!(stream.next().now_or_never().is_none());
        })
        .await;
        assert_eq!(seen.input_tokens, Some(expected));
        assert_eq!(seen.output_tokens, None);
    }
    let lines = stream::iter([
        Ok(r#"data: {"type":"message_start","message":{"usage":{"input_tokens":8,"output_tokens":1}}}"#.to_owned()),
        Ok(r#"data: {"type":"message_delta","delta":{},"usage":{"output_tokens":7}}"#.to_owned()),
    ]).chain(stream::pending());
    let ((), seen) = observe_stream_usage(async {
        let mut response = Box::pin(anthropic::response_to_streaming_message(lines));
        assert!(response.next().now_or_never().is_none());
    })
    .await;
    assert_eq!((seen.input_tokens, seen.output_tokens), (Some(8), Some(7)));
}

// Anthropic attaches a citation to one text block. Joining an uncited block to
// the cited one would widen the citation when the turn is replayed.
#[tokio::test]
async fn anthropic_citation_stays_with_the_text_block_it_cites() {
    let events = [
        r#"data: {"type":"message_start","message":{"id":"msg_1","role":"assistant","content":[],"model":"claude-sonnet-5-5","usage":{"input_tokens":10,"output_tokens":0}}}"#,
        r#"data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
        r#"data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"My guess is yes. "}}"#,
        r#"data: {"type":"content_block_stop","index":0}"#,
        r#"data: {"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}"#,
        r#"data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Shannon was born "}}"#,
        r#"data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"in 1916."}}"#,
        r#"data: {"type":"content_block_delta","index":1,"delta":{"type":"citations_delta","citation":{"type":"web_search_result_location","url":"https://en.wikipedia.org/wiki/Claude_Shannon","title":"Claude Shannon","cited_text":"born April 30, 1916","encrypted_index":"Eo8B"}}}"#,
        r#"data: {"type":"content_block_stop","index":1}"#,
        r#"data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":12}}"#,
        r#"data: {"type":"message_stop"}"#,
    ];
    let lines = futures_util::stream::iter(events.map(|line| Ok(line.to_owned())));
    let mut messages = std::pin::pin!(
        oi_kit_provider_types::formats::anthropic::response_to_streaming_message(lines)
    );
    let mut turn = Turn {
        assistant: Message::assistant(),
        text: String::new(),
        usage: None,
    };
    while let Some(item) = messages.next().await {
        if let (Some(message), _) = item.unwrap() {
            assert!(turn.append(message).is_ok());
        }
    }

    let content = &turn.assistant.content;
    let texts: Vec<&str> = content
        .iter()
        .filter_map(MessageContentBlock::as_text)
        .collect();
    assert_eq!(texts, ["My guess is yes. ", "Shannon was born in 1916."]);
    assert!(
        matches!(content.get(2), Some(MessageContentBlock::WebCitation(_))),
        "the citation follows the block it cites"
    );
}

#[test]
fn replay_preserves_order_and_only_keeps_opaque_blocks_for_the_source_model() {
    let mut turn = Turn {
        assistant: Message::assistant(),
        text: String::new(),
        usage: None,
    };
    let mut first = Message::assistant().with_text("before");
    first.id = Some("response-id".into());
    first.metadata.inference = Some(InferenceMetadata {
        provider: "source".into(),
        requested_model: "model".into(),
        resolved_model: Some("model".into()),
        provider_session_id: Some("native-session".into()),
    });
    assert!(turn.append(first).is_ok());

    let mut second = Message::assistant()
        .with_thinking("reasoning", "opaque")
        .with_tool_request("call", Ok(CallToolRequestParams::new("example")))
        .with_text("after");
    let MessageContentBlock::ToolRequest(call) = &mut second.content[1] else {
        panic!("expected tool request");
    };
    call.metadata = Some(serde_json::Map::from_iter([(
        "thoughtSignature".into(),
        json!("signed-call"),
    )]));
    let MessageContentBlock::Text(text) = &mut second.content[2] else {
        panic!("expected text");
    };
    text.meta = Some(serde_json::from_value(json!({"thoughtSignature": "signed-text"})).unwrap());
    assert!(turn.append(second).is_ok());
    assert_eq!(turn.text, "beforeafter");
    let item = serde_json::to_value(StoredMessage {
        version: HISTORY_VERSION,
        message: turn.assistant.clone(),
    })
    .unwrap();
    let snapshot = || SessionHistory {
        head_seq: 1,
        turns_omitted: 0,
        items: vec![HistoryItem {
            turn_first_seq: 1,
            provider: "source".into(),
            model: "model".into(),
            item: item.clone(),
        }],
    };
    let Ok(same) = request_history(snapshot(), "source", "model") else {
        panic!("could not replay the same model");
    };
    assert_eq!(same[0][0], turn.assistant);
    for (provider, model) in [("another", "model"), ("source", "another")] {
        let Ok(switched) = request_history(snapshot(), provider, model) else {
            panic!("could not replay after switching models");
        };
        let assistant = &switched[0][0];
        assert!(assistant.id.is_none());
        assert!(assistant.metadata.inference.is_none());
        assert_eq!(assistant.content.len(), 3);
        assert_eq!(assistant.content[0].as_text(), Some("before"));
        let MessageContentBlock::ToolRequest(call) = &assistant.content[1] else {
            panic!("expected tool request");
        };
        assert_eq!(call.id, "call");
        assert!(call.metadata.is_none());
        let MessageContentBlock::Text(text) = &assistant.content[2] else {
            panic!("expected text");
        };
        assert_eq!(text.text, "after");
        assert!(text.meta.is_none());
    }
}

#[test]
fn same_model_replay_preserves_encrypted_search_blocks() {
    let assistant = search_assistant_message();
    let Ok(encoded) = encode_history([assistant.clone()].into_iter()) else {
        panic!("failed to encode search history");
    };
    let snapshot = SessionHistory {
        head_seq: 1,
        turns_omitted: 0,
        items: vec![HistoryItem {
            turn_first_seq: 1,
            provider: "claude".to_owned(),
            model: "claude-sonnet-4-5".to_owned(),
            item: encoded[0].clone(),
        }],
    };
    let Ok(replayed) = request_history(snapshot, "claude", "claude-sonnet-4-5") else {
        panic!("same model replay failed");
    };
    assert_eq!(replayed[0][0], assistant);
}

#[test]
fn model_switch_strips_server_search_and_citations() {
    let assistant = search_assistant_message();
    let search_only = Message::assistant().with_content(MessageContentBlock::ServerToolUse(
        ServerToolUseContent {
            id: "srvtoolu_paused".to_owned(),
            name: "web_search".to_owned(),
            input: json!({ "query": "paused" }),
            raw: None,
        },
    ));
    let Ok(encoded) = encode_history([search_only, assistant].into_iter()) else {
        panic!("failed to encode switched history");
    };
    let snapshot = || SessionHistory {
        head_seq: 2,
        turns_omitted: 0,
        items: encoded
            .iter()
            .cloned()
            .map(|item| HistoryItem {
                turn_first_seq: 1,
                provider: "claude".to_owned(),
                model: "claude-sonnet-4-5".to_owned(),
                item,
            })
            .collect(),
    };
    for (provider, model) in [("openai", "gpt-5.4"), ("claude", "claude-opus-4-6")] {
        let Ok(replayed) = request_history(snapshot(), provider, model) else {
            panic!("switched model replay failed");
        };
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].len(), 1);
        let message = &replayed[0][0];
        assert!(message.id.is_none());
        assert!(message.metadata.inference.is_none());
        assert_eq!(message.content.len(), 1);
        assert_eq!(message.content[0].as_text(), Some("Rust shipped."));
    }
}

#[test]
fn model_switch_keeps_router_url_image_metadata() {
    let mut message = Input::user_message(
        &json!({"text":"inspect","images":[{"url":"https://example.com/a.png","detail":"low"}]}),
        "openai",
    )
    .unwrap_or_else(|_| panic!("expected valid URL image"));
    let MessageContentBlock::Image(image) = &mut message.content[1] else {
        panic!("expected URL image");
    };
    image
        .meta
        .as_mut()
        .expect("image metadata")
        .0
        .insert("providerOpaque".into(), json!("keep private"));
    let snapshot = || SessionHistory {
        head_seq: 1,
        turns_omitted: 0,
        items: vec![HistoryItem {
            turn_first_seq: 1,
            provider: "openai".into(),
            model: "gpt-4.1".into(),
            item: encode_history([message.clone()].into_iter())
                .unwrap_or_else(|_| panic!("could not encode history item"))
                .remove(0),
        }],
    };
    let Ok(supported) = request_history(snapshot(), "openai", "gpt-5") else {
        panic!("could not replay to OpenAI");
    };
    let MessageContentBlock::Image(image) = &supported[0][0].content[1] else {
        panic!("expected replayed URL image");
    };
    assert_eq!(
        image.meta.as_ref().expect("image metadata").0,
        json!({
            "patinaImageUrl":"https://example.com/a.png","patinaImageDetail":"low"
        })
        .as_object()
        .expect("object")
        .clone()
    );
    let Ok(unsupported) = request_history(snapshot(), "anthropic", "claude") else {
        panic!("could not replay to Anthropic");
    };
    assert_eq!(unsupported[0][0].content.len(), 1);
}

#[test]
fn encode_history_keeps_tool_images_for_parked_checkpoints() {
    let user_with_image = Message::user()
        .with_text("inspect")
        .with_image("USER_IMG_B64", "image/png");
    let tool_response = Message::user().with_tool_response(
        "call-1",
        Ok(CallToolResult::success(vec![
            ContentBlock::text("caption"),
            ContentBlock::image("TOOL_IMG_B64", "image/jpeg"),
        ])),
    );
    let Ok(encoded) = encode_history([user_with_image, tool_response].into_iter()) else {
        panic!("failed to encode checkpoint messages");
    };
    let restored: Vec<Message> = encoded
        .into_iter()
        .map(|item| {
            serde_json::from_value::<StoredMessage>(item)
                .unwrap()
                .message
        })
        .collect();
    assert!(matches!(
        &restored[0].content[1],
        MessageContentBlock::Image(image) if image.data == "USER_IMG_B64"
    ));
    let MessageContentBlock::ToolResponse(response) = &restored[1].content[0] else {
        panic!("expected tool response");
    };
    let result = response.tool_result.as_ref().unwrap();
    assert!(matches!(
        &result.content[1],
        ContentBlock::Image(image) if image.data == "TOOL_IMG_B64" && image.mime_type == "image/jpeg"
    ));
}
