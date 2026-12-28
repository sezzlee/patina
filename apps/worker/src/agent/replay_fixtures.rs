use futures_util::{StreamExt, stream};
use oi_kit_provider_types::{
    conversation::message::InferenceMetadata,
    formats::{anthropic, google, openai_responses as responses},
};
use patina_store::session_history::{HistoryItem, SessionHistory};
use rmcp::model::CallToolResult;

use super::{history::encode_history, *};

fn collect(messages: impl IntoIterator<Item = Message>, provider: &str, model: &str) -> Turn {
    let mut turn = Turn {
        assistant: Message::assistant(),
        text: String::new(),
        usage: None,
    };
    for message in messages {
        assert!(turn.append(message).is_ok());
    }
    turn.assistant.metadata.inference = Some(InferenceMetadata {
        provider: provider.into(),
        requested_model: model.into(),
        resolved_model: None,
        provider_session_id: None,
    });
    turn
}

fn replay(turns: Vec<Message>, source: (&str, &str), destination: (&str, &str)) -> Vec<Message> {
    let Ok(items) = encode_history(turns.into_iter()) else {
        panic!("history encoding failed");
    };
    let snapshot = SessionHistory {
        head_seq: i64::try_from(items.len()).unwrap(),
        turns_omitted: 0,
        items: items
            .into_iter()
            .map(|item| HistoryItem {
                turn_first_seq: 1,
                provider: source.0.into(),
                model: source.1.into(),
                item,
            })
            .collect(),
    };
    let Ok(mut history) = request_history(snapshot, destination.0, destination.1) else {
        panic!("history replay failed");
    };
    let mut older = history[0].clone();
    older[0] = Message::user().with_text("old".repeat(16_384));
    history.insert(0, older);
    let current = [Message::user().with_text("Continue")];
    let request = context::Request {
        observation: None,
        tools: &[],
        instructions: "",
        output_schema: None,
        history: &history,
        history_omitted: false,
        prefix: &[],
        current: &current,
    };
    let prepared = request.prepare(32_768).unwrap();
    let messages = request.messages_after_dropping(prepared.turns_dropped);
    assert_eq!(prepared.turns_dropped, 1);
    assert_eq!(&messages[1..messages.len() - 1], history[1]);
    // Skip the omission note when comparing the retained wire sequence with the fixture.
    messages[1..].to_vec()
}

fn tool_result(id: &str) -> Message {
    Message::user().with_tool_response(id, Ok(CallToolResult::success(Vec::new())))
}

#[tokio::test]
async fn responses_replays_finalized_items_in_wire_order() {
    let fixture = include_str!("../../../../crates/providers/tests/fixtures/responses-history.sse");
    let lines = fixture.lines().map(|line| Ok(line.to_owned()));
    let messages = responses::responses_api_to_streaming_message(stream::iter(lines))
        .map(|event| event.unwrap().0)
        .filter_map(std::future::ready)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(messages[0].content[0].as_text(), Some("Ready"));
    let mut finalized: Vec<_> = fixture
        .lines()
        .filter_map(|line| {
            let event: Value = serde_json::from_str(line.strip_prefix("data: ")?).unwrap();
            if event["type"] != "response.output_item.done" {
                return None;
            }
            Some((
                event["output_index"].as_u64().unwrap(),
                event["item"].clone(),
            ))
        })
        .collect();
    finalized.sort_by_key(|(index, _)| *index);
    let expected: Vec<_> = finalized.into_iter().map(|(_, item)| item).collect();
    let model = "gpt-5.2";
    for provider in ["openai", "chatgpt"] {
        let source = (provider, model);
        let turn = collect(messages.clone(), provider, model);
        assert_eq!(turn.text, "Ready");
        assert!(matches!(
            turn.assistant.content.as_slice(),
            [
                MessageContentBlock::Thinking(_),
                MessageContentBlock::ToolRequest(_),
                MessageContentBlock::Text(_),
            ]
        ));
        let turns = vec![
            Message::user().with_text("Lookup"),
            turn.assistant,
            tool_result("call_order"),
        ];
        let request = |destination: (&str, &str)| {
            responses::create_responses_request(
                &ModelConfig::new(destination.1),
                "",
                &replay(turns.clone(), source, destination),
                &[],
            )
            .unwrap()
        };
        let same = request(source);
        assert_eq!(same["store"], false);
        let input = same["input"].as_array().unwrap();
        assert_eq!(&input[1..4], expected.as_slice());
        assert_eq!(input[4]["call_id"], "call_order");
        for destination in [(provider, "gpt-5.1"), ("other-provider", model)] {
            let switched = request(destination).to_string();
            for field in [
                "opaque-responses",
                "rs_order",
                "msg_order",
                "fc_order",
                "commentary",
                "First summary.",
            ] {
                assert!(!switched.contains(field), "{field} leaked after a switch");
            }
            assert!(switched.contains("call_order"));
        }
    }
}

#[test]
fn gemini_replays_signatures_on_original_parts_across_tool_rounds() {
    let first = json!([
        {"text": "Thinking", "thought": true, "thoughtSignature": "sig-thought"},
        {"text": "Checking", "thoughtSignature": "sig-text"},
        {"inlineData": {"mimeType": "image/png", "data": "AA=="}, "thoughtSignature": "sig-image"},
        {"functionCall": {"id": "call-a", "name": "lookup", "args": {}}, "thoughtSignature": "sig-a"},
        {"functionCall": {"id": "call-b", "name": "lookup", "args": {}}}
    ]);
    let second = json!([
        {"functionCall": {"id": "call-c", "name": "lookup", "args": {}}, "thoughtSignature": "sig-c"}
    ]);
    let model = "gemini-3-pro-preview";
    let source = ("google", model);
    let assistant = |parts: Value| {
        let response = json!({"candidates": [{"content": {"role": "model", "parts": parts}}]});
        collect(
            [google::response_to_message(response).unwrap()],
            source.0,
            model,
        )
        .assistant
    };
    let turns = vec![
        Message::user().with_text("Lookup"),
        assistant(first),
        tool_result("call-a").with_tool_response("call-b", Ok(CallToolResult::success(Vec::new()))),
        assistant(second),
        tool_result("call-c"),
        collect([Message::assistant().with_text("Done")], source.0, model).assistant,
    ];
    let request = |destination: (&str, &str)| {
        google::create_request(
            &ModelConfig::new(destination.1),
            "",
            &replay(turns.clone(), source, destination),
            &[],
        )
        .unwrap()
    };
    let same = request(source);
    let first = &same["contents"][1]["parts"];
    assert_eq!(
        first[0],
        json!({"text": "Thinking", "thought": true, "thoughtSignature": "sig-thought"})
    );
    assert_eq!(
        first[1],
        json!({"text": "Checking", "thoughtSignature": "sig-text"})
    );
    assert_eq!(first[2]["inline_data"]["data"], "AA==");
    assert_eq!(first[2]["thoughtSignature"], "sig-image");
    assert_eq!(first[3]["functionCall"]["id"], "call-a");
    assert_eq!(first[3]["thoughtSignature"], "sig-a");
    assert_eq!(first[4]["functionCall"]["id"], "call-b");
    assert!(first[4].get("thoughtSignature").is_none());
    assert_eq!(same["contents"][3]["parts"][0]["thoughtSignature"], "sig-c");
    for destination in [("google", "another-model"), ("other-provider", model)] {
        let switched = request(destination);
        // A switch strips the original signatures before Gemini fills unsigned first calls.
        for message in switched["contents"].as_array().unwrap() {
            for part in message["parts"].as_array().unwrap() {
                let expected = match part["functionCall"]["id"].as_str() {
                    Some("call-a" | "call-c") => Some("skip_thought_signature_validator"),
                    _ => None,
                };
                assert_eq!(
                    part.get("thoughtSignature").and_then(Value::as_str),
                    expected
                );
            }
        }
        let switched = switched.to_string();
        assert!(!switched.contains("Thinking"));
        for visible in ["Checking", "AA==", "call-a", "call-b", "call-c"] {
            assert!(
                switched.contains(visible),
                "{visible} was lost after a switch"
            );
        }
    }
}

#[test]
fn anthropic_replays_signed_and_redacted_thinking_before_tool_use() {
    let content = json!([
        {"type": "thinking", "thinking": "Thinking", "signature": "sig-anthropic"},
        {"type": "redacted_thinking", "data": "opaque-anthropic"},
        {"type": "tool_use", "id": "toolu_1", "name": "lookup", "input": {"city": "Oslo"}}
    ]);
    let source = ("anthropic", "claude-sonnet-4-6");
    let message = anthropic::response_to_message(&json!({
        "id": "msg_anthropic", "content": content
    }))
    .unwrap();
    let turns = vec![
        Message::user().with_text("Lookup"),
        collect([message], source.0, source.1).assistant,
        tool_result("toolu_1"),
    ];
    let request = |destination: (&str, &str)| {
        anthropic::create_request(
            source.0,
            &ModelConfig::new(destination.1),
            "",
            &replay(turns.clone(), source, destination),
            &[],
            anthropic::AnthropicFormatOptions::default(),
        )
        .unwrap()
    };
    assert_eq!(request(source)["messages"][1]["content"], content);
    for destination in [
        ("anthropic", "claude-opus-4-6"),
        ("other-provider", source.1),
    ] {
        let switched = request(destination);
        assert_eq!(switched["messages"][1]["content"], json!([content[2]]));
    }
}
