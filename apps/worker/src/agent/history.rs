use oi_kit_provider_types::conversation::message::{Message, MessageContentBlock, MessageMetadata};
use patina_store::session_history::SessionHistory;
use rmcp::model::{ContentBlock, Role};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{RunError, request::supports_image_urls};

pub(super) const HISTORY_VERSION: u32 = 1;
const HISTORY_TOOL_IMAGE_OMITTED: &str = "[page image omitted from saved session history; call web_fetch again if you need to re-inspect the page]";

#[derive(Deserialize, Serialize)]
pub(super) struct StoredMessage {
    pub(super) version: u32,
    #[serde(with = "HistoryMessage")]
    pub(super) message: Message,
}

#[derive(Deserialize, Serialize)]
#[serde(remote = "Message", rename_all = "camelCase")]
pub(super) struct HistoryMessage {
    id: Option<String>,
    role: Role,
    created: i64,
    // The oi-kit Message deserializer can sanitize and log content on read.
    content: Vec<MessageContentBlock>,
    metadata: MessageMetadata,
}

// Tool-result images stay live during the run, but committing multi-megabyte base64
// blobs to session_history would exhaust HISTORY_LOAD_MAX_BYTES and waste vision tokens
// on every later turn. Top-level user images and parked mid-turn checkpoints stay intact.
fn strip_tool_images_for_history(messages: &mut [Message]) {
    for message in messages {
        for block in &mut message.content {
            let MessageContentBlock::ToolResponse(response) = block else {
                continue;
            };
            let Ok(result) = &mut response.tool_result else {
                continue;
            };
            for item in &mut result.content {
                if matches!(item, ContentBlock::Image(_)) {
                    *item = ContentBlock::text(HISTORY_TOOL_IMAGE_OMITTED);
                }
            }
        }
    }
}

pub(super) fn encode_session_history(mut messages: Vec<Message>) -> Result<Vec<Value>, RunError> {
    // Workflow limits belong to this run and its recovery checkpoints.
    messages.retain(|message| message.role != Role::User || !message.is_turn_context());
    strip_tool_images_for_history(&mut messages);
    encode_history(messages.into_iter())
}

pub(super) fn encode_history(
    messages: impl Iterator<Item = Message>,
) -> Result<Vec<Value>, RunError> {
    messages
        .map(|message| {
            serde_json::to_value(StoredMessage {
                version: HISTORY_VERSION,
                message,
            })
        })
        .collect::<Result<_, _>>()
        .map_err(|_| RunError::Store)
}

pub(super) fn request_history(
    history: SessionHistory,
    provider: &str,
    model: &str,
) -> Result<Vec<Vec<Message>>, RunError> {
    let mut turns: Vec<Vec<Message>> = Vec::new();
    let mut turn_start = None;
    for item in history.items {
        let StoredMessage {
            version,
            mut message,
        } = serde_json::from_value(item.item).map_err(|_| RunError::Store)?;
        if version != HISTORY_VERSION {
            return Err(RunError::Store);
        }
        if item.provider != provider || item.model != model {
            message.id = None;
            message.metadata.inference = None;
            message.metadata.responses_output = None;
            message.content.retain_mut(|block| match block {
                MessageContentBlock::Thinking(_)
                | MessageContentBlock::RedactedThinking(_)
                | MessageContentBlock::Reasoning(_)
                | MessageContentBlock::ConversationCompacted(_)
                | MessageContentBlock::ServerToolUse(_)
                | MessageContentBlock::ServerToolResult(_)
                | MessageContentBlock::WebCitation(_) => false,
                MessageContentBlock::ToolRequest(call) => {
                    call.metadata = None;
                    call.tool_meta = None;
                    true
                }
                MessageContentBlock::ToolResponse(result) => {
                    result.metadata = None;
                    true
                }
                MessageContentBlock::Text(text) => {
                    text.meta = None;
                    true
                }
                MessageContentBlock::Image(image)
                    if !supports_image_urls(provider)
                        && image
                            .meta
                            .as_ref()
                            .is_some_and(|meta| meta.0.contains_key("patinaImageUrl")) =>
                {
                    false
                }
                MessageContentBlock::Image(image) => {
                    if let Some(meta) = &mut image.meta {
                        meta.0.retain(|key, _| {
                            supports_image_urls(provider)
                                && matches!(key.as_str(), "patinaImageUrl" | "patinaImageDetail")
                        });
                        if meta.0.is_empty() {
                            image.meta = None;
                        }
                    }
                    true
                }
                _ => true,
            });
        }
        if !message.content.is_empty() || message.metadata.responses_output.is_some() {
            if turn_start != Some(item.turn_first_seq) {
                turn_start = Some(item.turn_first_seq);
                turns.push(Vec::new());
            }
            turns.last_mut().ok_or(RunError::Store)?.push(message);
        }
    }
    patina_store::session_history::retain_interrupted_tail(&mut turns);
    Ok(turns)
}
