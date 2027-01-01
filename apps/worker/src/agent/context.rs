use std::{borrow::Cow, io};

use oi_kit_provider_types::{
    conversation::message::{Message, MessageContentBlock, ToolResponse},
    model::DEFAULT_CONTEXT_LIMIT,
};
use patina_contracts::v1::FailureCode;
use patina_providers::OPENAI_COMPATIBLE_PROVIDER_NAME;
use rmcp::model::{ContentBlock, ImageContent, Tool};
use serde::Serialize;
use serde_json::Value;

use super::{RunError, failure};

const OMITTED: &str = "Earlier conversation was omitted.";
const MESSAGE_OVERHEAD: usize = 16;
const IMAGE_TOKENS: usize = 16_384;

pub(super) fn omission_note() -> Message {
    Message::user().with_text(OMITTED)
}

pub(super) struct Budget {
    #[cfg(test)]
    pub(super) limit: usize,
    pub(super) input: usize,
}

impl Budget {
    pub(super) fn for_run(
        run: &super::ClaimedRun,
        provider: &str,
        config: &super::ModelConfig,
    ) -> Result<Self, RunError> {
        let output = config.max_output_tokens();
        if provider == OPENAI_COMPATIBLE_PROVIDER_NAME {
            let window = run
                .pinned
                .as_ref()
                .and_then(|model| model.capabilities.context_window)
                .ok_or_else(|| {
                    RunError::Failed(failure(
                        FailureCode::UnsupportedCapability,
                        &format!(
                            "Model {} has no context window; set it on the provider key, then start a new session.",
                            config.model_name
                        ),
                    ))
                })?;
            return Ok(Self::from_limit(window, output));
        }
        if let Some(model) = &run.pinned {
            if let Some(input) = model.capabilities.input_token_limit {
                return Ok(Self::from_limit(input, 0));
            }
            if let Some(window) = model.capabilities.context_window {
                return Ok(Self::from_limit(window, output));
            }
        }
        Ok(Self::new(provider, &config.model_name, output))
    }

    pub(super) fn new(provider: &str, model: &str, output: i32) -> Self {
        let limit = patina_store::admin::models::bundled_context(provider, model)
            .unwrap_or(DEFAULT_CONTEXT_LIMIT);
        Self::from_limit(limit, output)
    }

    pub(super) fn from_limit(limit: usize, output: i32) -> Self {
        let margin = limit.div_ceil(20).clamp(64, 2_048);
        let input = limit
            .saturating_sub(usize::try_from(output).unwrap_or_default())
            .saturating_sub(margin);
        Self {
            #[cfg(test)]
            limit,
            input,
        }
    }

    pub(super) fn tighten(&mut self, rejected_estimate: usize) {
        let estimate = self.input.min(rejected_estimate);
        self.input = estimate.saturating_sub(estimate.div_ceil(10));
    }
}

#[derive(Clone, Copy)]
pub(super) struct Request<'a> {
    pub(super) instructions: &'a str,
    pub(super) output_schema: Option<&'a Value>,
    pub(super) history: &'a [Vec<Message>],
    pub(super) history_omitted: bool,
    pub(super) prefix: &'a [Message],
    pub(super) current: &'a [Message],
    pub(super) tools: &'a [Tool],
    // Reported input includes cache reads and writes. The local delta counts new bytes pessimistically.
    pub(super) observation: Option<(usize, usize)>,
}

#[derive(Clone, Copy)]
pub(super) struct Prepared {
    pub(super) turns_dropped: usize,
    pub(super) estimated_tokens: usize,
}

#[derive(Debug)]
pub(super) struct TooLong;

impl<'a> Request<'a> {
    pub(super) fn prepare(&self, budget: usize) -> Result<Prepared, TooLong> {
        let mut estimate = self.estimate();

        let mut turns_dropped = 0;
        if self.pressure_for(estimate) > budget && !self.history.is_empty() {
            if !self.history_omitted {
                estimate = estimate.saturating_add(message_tokens(&omission_note()));
            }
            for turn in self.history {
                estimate -= messages_tokens(turn);
                turns_dropped += 1;
                if self.pressure_for(estimate) <= budget {
                    break;
                }
            }
        }
        let estimated_tokens = self.pressure_for(estimate);
        if estimated_tokens > budget {
            return Err(TooLong);
        }
        Ok(Prepared {
            turns_dropped,
            estimated_tokens,
        })
    }

    pub(super) fn pressure(&self) -> usize {
        self.pressure_for(self.estimate())
    }

    pub(super) fn pressure_for(&self, local: usize) -> usize {
        self.observation.map_or(local, |(input, baseline)| {
            input
                .saturating_add(local.saturating_sub(baseline))
                .saturating_sub(baseline.saturating_sub(local))
        })
    }

    pub(super) fn local_budget(&self, budget: usize) -> usize {
        self.observation.map_or(budget, |(input, baseline)| {
            budget
                .saturating_add(baseline.saturating_sub(input))
                .saturating_sub(input.saturating_sub(baseline))
        })
    }

    pub(super) fn estimate(&self) -> usize {
        let overhead = MESSAGE_OVERHEAD
            .saturating_add(json_bytes(&self.instructions))
            .saturating_add(self.output_schema.map_or(0, json_bytes))
            .saturating_add(if self.tools.is_empty() {
                0
            } else {
                json_bytes(&self.tools)
            });
        let note = self.history_omitted.then(omission_note);
        self.history.iter().fold(
            overhead
                .saturating_add(note.as_ref().map_or(0, message_tokens))
                .saturating_add(messages_tokens(self.prefix))
                .saturating_add(messages_tokens(self.current)),
            |total, turn| total.saturating_add(messages_tokens(turn)),
        )
    }

    pub(super) fn messages_after_dropping(&self, dropped: usize) -> Cow<'a, [Message]> {
        if self.history.is_empty() && self.prefix.is_empty() && !self.history_omitted {
            return Cow::Borrowed(self.current);
        }
        Cow::Owned(
            (dropped > 0 || self.history_omitted)
                .then(omission_note)
                .into_iter()
                .chain(
                    self.history[dropped..]
                        .iter()
                        .flatten()
                        .chain(self.prefix)
                        .chain(self.current)
                        .cloned(),
                )
                .collect(),
        )
    }
}

pub(super) fn messages_tokens(messages: &[Message]) -> usize {
    messages
        .iter()
        .map(message_tokens)
        .fold(0, usize::saturating_add)
}

pub(super) fn message_tokens(message: &Message) -> usize {
    let content = message.content.iter().map(|block| match block {
        MessageContentBlock::Image(image) => image_tokens(image),
        MessageContentBlock::ToolResponse(response) => tool_response_tokens(response),
        _ => json_bytes(block),
    });
    let content = content.fold(0, usize::saturating_add);
    let native = message
        .metadata
        .responses_output
        .as_ref()
        .map_or(0, json_bytes);
    MESSAGE_OVERHEAD.saturating_add(content.max(native))
}

pub(super) fn tool_response_tokens(response: &ToolResponse) -> usize {
    let payload = match &response.tool_result {
        Ok(result) => result.content.iter().fold(
            json_bytes(&result.structured_content).saturating_add(json_bytes(&result.meta)),
            |total, block| {
                total.saturating_add(match block {
                    ContentBlock::Image(image) => image_tokens(image),
                    _ => json_bytes(block),
                })
            },
        ),
        Err(error) => json_bytes(error),
    };
    MESSAGE_OVERHEAD
        .saturating_add(response.id.len())
        .saturating_add(json_bytes(&response.metadata))
        .saturating_add(payload)
}

fn image_tokens(image: &ImageContent) -> usize {
    IMAGE_TOKENS
        .saturating_add(image.mime_type.len())
        .saturating_add(json_bytes(&image.meta))
        .saturating_add(json_bytes(&image.annotations))
}

// Bound text and JSON at one token per UTF-8 byte. Inline images use a separate
// allowance for vision tokens since base64 length measures transport size.
fn json_bytes(value: &impl Serialize) -> usize {
    #[derive(Default)]
    struct Bytes(usize);

    impl io::Write for Bytes {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut bytes = Bytes::default();
    serde_json::to_writer(&mut bytes, value).map_or(usize::MAX, |()| bytes.0)
}

#[cfg(test)]
mod tests {
    use oi_kit_provider_types::model::DEFAULT_CONTEXT_LIMIT;
    use rmcp::model::{CallToolRequestParams, CallToolResult, Role};

    use super::*;

    fn prepare<'a>(
        history: &'a [Vec<Message>],
        current: &'a [Message],
        budget: usize,
    ) -> Result<(Prepared, Cow<'a, [Message]>), TooLong> {
        let request = Request {
            observation: None,
            tools: &[],
            instructions: "System",
            output_schema: None,
            history,
            history_omitted: false,
            prefix: &[],
            current,
        };
        let prepared = request.prepare(budget)?;
        Ok((
            prepared,
            request.messages_after_dropping(prepared.turns_dropped),
        ))
    }

    #[test]
    fn context_budget_uses_catalog_and_default() {
        let canonical = Budget::new("openai", "gpt-4.1", 128);
        assert!(canonical.limit > DEFAULT_CONTEXT_LIMIT);
        let fallback = Budget::new("openai", "unknown-test-model", 128);
        assert_eq!(fallback.limit, DEFAULT_CONTEXT_LIMIT);
    }

    #[test]
    fn subscription_models_use_their_catalog_limits() {
        for (provider, model) in [
            ("claude", "claude-sonnet-5-5"),
            ("claude", "claude-opus-5-6"),
            ("claude", "claude-sonnet-5-6"),
            ("antigravity", "claude-sonnet-5-5-high"),
            ("antigravity", "gemini-4-hydrogen-high"),
            ("antigravity", "gemini-4-hydrogen-tiered-xhigh"),
            ("antigravity", "gemini-3.5-flash-lite"),
            ("chatgpt_codex", "gpt-6.2-sol"),
        ] {
            let limit = Budget::new(provider, model, 128).limit;
            assert!(limit > DEFAULT_CONTEXT_LIMIT, "{provider} {model}: {limit}");
        }
        let unknown = Budget::new("antigravity", "unknown-test-model-high", 128);
        assert_eq!(unknown.limit, DEFAULT_CONTEXT_LIMIT);
    }

    #[test]
    fn context_budget_reserves_output_and_margin() {
        let budget = Budget::from_limit(512, 128);
        assert_eq!((budget.limit, budget.input), (512, 320));
    }

    #[test]
    fn context_drops_oldest_whole_turns_and_adds_one_plain_note() {
        let newest = vec![
            Message::user().with_text("recent"),
            Message::assistant()
                .with_thinking("opaque", "signature")
                .with_text("recent reply"),
        ];
        let history = [
            vec![
                Message::user().with_text("too old".repeat(250)),
                Message::assistant().with_text("reply"),
            ],
            vec![
                Message::user().with_text("also old".repeat(200)),
                Message::assistant().with_text("reply"),
            ],
            newest.clone(),
        ];
        let current = [Message::user().with_text("next")];
        let (prepared, messages) = prepare(&history, &current, 650).unwrap();
        assert_eq!(prepared.turns_dropped, 2);
        assert_eq!(messages[0].role, Role::User);
        assert_eq!(messages[0].content[0].as_text(), Some(OMITTED));
        assert_eq!(messages.len(), 1 + newest.len() + current.len());
        assert_eq!(&messages[1..3], &newest);
        assert_eq!(&messages[3..], &current);
    }

    fn step(id: &str, text: &str) -> [Message; 2] {
        [
            Message::assistant().with_tool_request(id, Ok(CallToolRequestParams::new("read"))),
            Message::user().with_tool_response(
                id,
                Ok(CallToolResult::success(vec![ContentBlock::text(text)])),
            ),
        ]
    }

    #[test]
    fn context_preserves_current_run_while_any_history_remains() {
        let current = [Message::user().with_text("now")]
            .into_iter()
            .chain(step("previous", &"x".repeat(300)))
            .chain(step("latest", "result"))
            .collect::<Vec<_>>();
        let history = [
            vec![Message::user().with_text("old".repeat(500))],
            vec![Message::user().with_text("recent")],
        ];
        let (prepared, messages) = prepare(&history, &current, 1_500).unwrap();
        assert_eq!(prepared.turns_dropped, 1);
        assert_eq!(&messages[2..], current);
    }

    #[test]
    fn context_rejects_oversize_instructions_user_input_or_latest_step() {
        let current = [Message::user().with_text("long".repeat(512))];
        assert!(prepare(&[], &current, 512).is_err());
        let current = [Message::user().with_text("small")];
        assert!(
            Request {
                observation: None,
                tools: &[],
                instructions: &"long".repeat(512),
                output_schema: None,
                history: &[],
                history_omitted: false,
                prefix: &[],
                current: &current,
            }
            .prepare(512)
            .is_err()
        );
        let current = [Message::user().with_text("small")]
            .into_iter()
            .chain(step("latest", &"x".repeat(2_000)))
            .collect::<Vec<_>>();
        assert!(prepare(&[], &current, 512).is_err());
    }

    #[test]
    fn context_estimate_includes_images() {
        let current = [Message::user()
            .with_text("look")
            .with_image("AA==", "image/png")];
        assert!(prepare(&[], &current, 512).is_err());
    }
}
