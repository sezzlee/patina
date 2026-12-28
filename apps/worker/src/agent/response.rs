use std::collections::HashSet;

use oi_kit_provider_types::conversation::{
    message::{InferenceMetadata, Message, MessageContentBlock},
    token_usage::{ProviderUsage, Usage},
};
use patina_contracts::v1::{FailureCode, FailureReason, RunFailure, RunResult, WebCitation};
use patina_store::costs::Completion;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;

use super::{
    AgentRun, HistoryMessage, RunError, attempts, context, failure, operator_cost,
    request::is_gemini_provider,
};

pub(super) const MAX_TEXT_BYTES: usize = 16 * 1024 * 1024;

pub(super) fn output_limit(message: &str) -> RunError {
    RunError::Failed(RunFailure {
        reason: Some(FailureReason::OutputLimit),
        ..failure(FailureCode::ProviderError, message)
    })
}

impl AgentRun<'_> {
    pub(super) async fn finish_text(
        &self,
        text: String,
        citations: Vec<WebCitation>,
        validator: Option<&jsonschema::Validator>,
        part_id: &str,
    ) -> Result<RunResult, RunError> {
        if text.is_empty() && validator.is_none() {
            return Err(RunError::Failed(failure(
                FailureCode::ProviderError,
                "The generation contained no text.",
            )));
        }
        if let Some(validator) = validator
            && !serde_json::from_str(&text).is_ok_and(|value| validator.is_valid(&value))
        {
            return Err(RunError::Failed(RunFailure {
                code: FailureCode::ProviderError,
                message: "The final answer did not match the output schema.".into(),
                reason: Some(FailureReason::OutputSchemaMismatch),
            }));
        }
        self.emit_citations(&citations, part_id).await?;
        Ok(RunResult::Text { text, citations })
    }

    async fn emit_citations(
        &self,
        citations: &[WebCitation],
        part_id: &str,
    ) -> Result<(), RunError> {
        for (index, citation) in citations.iter().enumerate() {
            let mut payload = serde_json::Map::from_iter([
                ("partId".to_owned(), json!(part_id)),
                ("sourceId".to_owned(), json!(format!("src-{}", index + 1))),
                ("url".to_owned(), json!(citation.url)),
            ]);
            if let Some(title) = &citation.title {
                payload.insert("title".to_owned(), json!(title));
            }
            if let Some(cited_text) = &citation.cited_text {
                payload.insert("citedText".to_owned(), json!(cited_text));
            }
            self.emit("citation", &Value::Object(payload)).await?;
        }
        Ok(())
    }
}

pub(super) fn append_response_text(target: &mut String, chunk: &str) -> Result<(), RunError> {
    if chunk.len() > MAX_TEXT_BYTES - target.len() {
        return Err(output_limit(
            "The generation exceeded the response size limit.",
        ));
    }
    target.push_str(chunk);
    Ok(())
}

pub(super) type CitationKey = (String, Option<String>, Option<String>);

pub(super) fn collect_citations(
    content: &[MessageContentBlock],
    seen: &mut HashSet<CitationKey>,
    out: &mut Vec<WebCitation>,
) {
    for block in content {
        let MessageContentBlock::WebCitation(citation) = block else {
            continue;
        };
        if citation.url.is_empty() {
            continue;
        }
        let key = (
            citation.url.clone(),
            citation.title.clone(),
            citation.cited_text.clone(),
        );
        if seen.insert(key) {
            out.push(WebCitation {
                url: citation.url.clone(),
                title: citation.title.clone(),
                cited_text: citation.cited_text.clone(),
            });
        }
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct Turn {
    pub(super) text: String,
    #[serde(with = "HistoryMessage")]
    pub(super) assistant: Message,
    pub(super) usage: Option<ProviderUsage>,
}

impl Turn {
    pub(super) async fn record_call(
        &self,
        pool: &PgPool,
        receipt: patina_store::ledger::provider::Receipt,
        failed: bool,
        interrupted: bool,
    ) -> Result<(), RunError> {
        let (call_usage, web_search) = operator_cost::usage(self.usage.as_ref());
        let estimated_output = (call_usage.output_tokens.is_none()
            && !self.assistant.content.is_empty())
        .then(|| i64::try_from(context::message_tokens(&self.assistant)).unwrap_or(i64::MAX));
        let completion = Completion {
            reasons: operator_cost::reasons(self.usage.as_ref()),
            stop: Some(if interrupted {
                "interrupted"
            } else if failed {
                "stream_error"
            } else if self.output_exhausted() {
                "output_limit"
            } else if self.paused() {
                "paused"
            } else if self.interrupted() {
                "interrupted"
            } else {
                "completed"
            }),
            truncated: (!interrupted).then(|| self.output_exhausted()),
        };
        let response = if failed {
            None
        } else {
            Some(serde_json::to_vec(self).map_err(|_| RunError::Store)?)
        };
        attempts::finish(
            pool,
            receipt,
            patina_store::ledger::provider::Observation::Usage {
                usage: &call_usage,
                search: web_search,
                estimated_output,
                completion,
                response: response.as_deref(),
            },
        )
        .await?;
        Ok(())
    }

    pub(super) fn keep_interrupted_usage(&mut self, model: &str, buffered: Usage) {
        if buffered != Usage::default() {
            self.usage
                .get_or_insert_with(|| ProviderUsage::new(model.to_owned(), buffered))
                .usage = buffered;
        }
    }

    pub(super) fn stamp(&mut self, provider: &str, model: &str) {
        self.assistant
            .metadata
            .inference
            .get_or_insert_with(|| InferenceMetadata {
                provider: provider.into(),
                requested_model: model.into(),
                resolved_model: None,
                provider_session_id: None,
            });
    }

    pub(super) fn append(&mut self, message: Message) -> Result<(), RunError> {
        let metadata = &mut self.assistant.metadata;
        let incoming = message.metadata;
        metadata.output_token_limit_reached |= incoming.output_token_limit_reached;
        metadata.user_visible &= incoming.user_visible;
        metadata.agent_visible &= incoming.agent_visible;
        metadata.steer |= incoming.steer;
        metadata.turn_context |= incoming.turn_context;
        metadata.compaction_summary |= incoming.compaction_summary;
        metadata.hide_response |= incoming.hide_response;
        metadata.inference = incoming.inference.or(metadata.inference.take());
        metadata.usage = incoming.usage.or(metadata.usage.take());
        metadata.operation_logs.extend(incoming.operation_logs);
        if let Some(operations) = incoming.operations {
            metadata
                .operations
                .get_or_insert_with(Default::default)
                .extend(*operations);
        }
        self.assistant.id = message.id.or(self.assistant.id.take());
        let finalized = incoming.responses_finalized;
        if finalized.is_some() {
            self.text.clear();
            self.assistant.content.clear();
        }
        let preserve_boundaries = finalized.is_some() || incoming.responses_output.is_some();
        let mut opens_text_block = incoming.text_block_start;
        if incoming.responses_output.is_some() {
            metadata.responses_output = incoming.responses_output;
        }
        for block in finalized.unwrap_or(message.content) {
            if let Some(text) = block.as_text() {
                append_response_text(&mut self.text, text)?;
            }
            let opens_block = matches!(block, MessageContentBlock::Text(_))
                && std::mem::take(&mut opens_text_block);
            if !preserve_boundaries
                && !opens_block
                && let MessageContentBlock::Text(text) = &block
                && let Some(MessageContentBlock::Text(previous)) = self.assistant.content.last_mut()
                && text.meta.is_none()
                && text.annotations.is_none()
                && previous.meta.is_none()
                && previous.annotations.is_none()
            {
                previous.text.push_str(&text.text);
                continue;
            }
            self.assistant.content.push(block);
        }
        Ok(())
    }

    pub(super) fn paused(&self) -> bool {
        self.usage.as_ref().is_some_and(|report| {
            report
                .finish_reasons
                .as_ref()
                .is_some_and(|reasons| reasons.iter().any(|reason| reason == "pause_turn"))
        })
    }

    fn has_finish_reason(&self, matches: impl Fn(&str) -> bool) -> bool {
        self.usage
            .as_ref()
            .and_then(|report| report.finish_reasons.as_ref())
            .is_some_and(|reasons| reasons.iter().any(|reason| matches(reason)))
    }

    pub(super) fn output_exhausted(&self) -> bool {
        self.assistant.metadata.output_token_limit_reached
            || self.has_finish_reason(|reason| {
                matches!(
                    reason,
                    "length" | "max_tokens" | "MAX_TOKENS" | "max_output_tokens"
                )
            })
    }

    pub(super) fn interrupted(&self) -> bool {
        // Gemini emits STOP for complete text and function calls alike. EOF
        // and other terminal reasons cannot authorize dispatch or a commit.
        if self
            .assistant
            .metadata
            .inference
            .as_ref()
            .is_some_and(|m| is_gemini_provider(&m.provider))
        {
            return !self.output_exhausted()
                && !self.has_finish_reason(|reason| reason.eq_ignore_ascii_case("stop"));
        }
        self.has_finish_reason(|reason| matches!(reason, "content_filter" | "cancelled"))
            || (!self.output_exhausted() && self.has_finish_reason(|reason| reason == "incomplete"))
    }

    pub(super) fn incomplete(&self) -> bool {
        self.output_exhausted() || self.interrupted()
    }
}
