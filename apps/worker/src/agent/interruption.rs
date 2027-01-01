use super::{
    Arc, HistoryTurn, Message, Mutex, PoisonError, Role, RunError, compaction::Conversation,
    context, encode_session_history, ledger, tool_calls,
};
use patina_store::session_history::PartialTurn;

/// The supervisor may drop the execution future after its cancellation grace.
/// Move the owned buffers back on drop, without cloning history on every step
/// or holding a lock across an await.
#[derive(Clone, Default)]
pub(crate) struct Interrupted(Arc<Mutex<Saved>>);

#[derive(Default)]
struct Saved {
    buffers: Option<Box<Buffers>>,
    completed: Option<Message>,
}

// A finished stream may still be closing its accounting or anomaly check.
// Copy its message only if the worker exits during that window.
pub(super) struct Closing<'a>(Option<(&'a Interrupted, &'a Message)>);

impl Closing<'_> {
    pub(super) fn recorded(mut self) {
        self.0 = None;
    }
}

impl Drop for Closing<'_> {
    fn drop(&mut self) {
        if let Some((destination, message)) = self.0 {
            destination
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .completed = Some(message.clone());
        }
    }
}

pub(super) struct Capture<'a> {
    pub(super) destination: &'a Interrupted,
    pub(super) buffers: Option<Box<Buffers>>,
}

pub(super) struct Buffers {
    pub(super) turn: HistoryTurn,
    pub(super) conversation: Conversation,
    pub(super) messages: Vec<Message>,
    pub(super) response: Option<ledger::Response>,
    pub(super) tools: tool_calls::Progress,
}

impl Drop for Capture<'_> {
    fn drop(&mut self) {
        if let Some(buffers) = self.buffers.take() {
            self.destination
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .buffers = Some(buffers);
        }
    }
}

impl Interrupted {
    pub(super) fn closing<'a>(&'a self, turn: Option<&'a super::Turn>) -> Closing<'a> {
        Closing(
            turn.filter(|t| !t.incomplete())
                .map(|t| (self, &t.assistant)),
        )
    }

    pub(crate) fn take(&self) -> Result<Option<PartialTurn>, RunError> {
        let Saved {
            buffers: saved,
            completed,
        } = std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
        let Some(Buffers {
            mut turn,
            mut messages,
            mut conversation,
            response,
            mut tools,
        }) = saved.map(|buffers| *buffers)
        else {
            return Ok(None);
        };
        if let Some(assistant) = completed.or_else(|| {
            response
                .filter(|r| !r.turn.incomplete())
                .map(|r| r.turn.assistant)
        }) {
            messages.push(assistant);
            tools.reserve(&mut messages)?;
        }
        if !messages.iter().any(|m| {
            m.role == Role::Assistant
                && (!m.content.is_empty() || m.metadata.responses_output.is_some())
        }) {
            return Ok(None);
        }
        let pending = tools.finish(&mut messages)?;
        encode_turn(&mut turn, &mut conversation, messages)?;
        Ok(Some(PartialTurn::new(turn, pending)))
    }
}

/// Capture compacted replay before restoring the original results for the ledger.
pub(super) fn encode_turn(
    turn: &mut HistoryTurn,
    conversation: &mut Conversation,
    mut messages: Vec<Message>,
) -> Result<(), RunError> {
    if conversation.compacted.is_some()
        || !conversation.removed_results.is_empty()
        || !conversation.history_edits.is_empty()
    {
        let settings = context::Request {
            observation: None,
            instructions: "",
            output_schema: None,
            history: &[],
            history_omitted: false,
            prefix: &[],
            current: &[],
            tools: &[],
        };
        let replay = conversation
            .request(settings, &messages)
            .messages_after_dropping(0)
            .into_owned();
        turn.compaction = Some(encode_session_history(replay)?);
    }
    conversation.restore_ledger(&mut messages);
    turn.items = encode_session_history(messages)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::request_history;
    use crate::tests::{tool_calls::turn, wire_prompt};
    use oi_kit_provider_types::{
        formats::{anthropic, openai_responses},
        model::ModelConfig,
    };
    use patina_store::session_history::{Ending, HistoryItem, SessionHistory};
    use serde_json::json;

    #[test]
    fn rejection_drops_steering_and_replaces_only_the_last_results_in_both_histories() {
        use patina_store::session_history::PendingTool;
        use rmcp::model::{CallToolResult, ContentBlock};
        let mut results = Message::user();
        for id in ["done", "unknown", "unstarted"] {
            results = results.with_tool_response(
                id,
                Ok(CallToolResult::success(vec![ContentBlock::text(
                    "bad payload",
                )])),
            );
        }
        let mut uncertain = CallToolResult::error(vec![ContentBlock::text("outcome unknown")]);
        uncertain.meta = Some(rmcp::model::MetaObject(
            [("patinaOutcome".into(), json!("uncertain"))]
                .into_iter()
                .collect(),
        ));
        results = results.with_tool_response("reported", Ok(uncertain));
        let items = encode_session_history(vec![
            Message::user().with_text("Inspect"),
            turn(&[
                ("done", "lookup", json!({})),
                ("unknown", "lookup", json!({})),
                ("unstarted", "lookup", json!({})),
                ("reported", "lookup", json!({})),
            ]),
            results,
            Message::user().with_text("unaccepted steer"),
        ])
        .ok()
        .unwrap();
        let mut compacted = encode_session_history(vec![Message::user().with_text("Summary")])
            .ok()
            .unwrap();
        let history = |replay| HistoryTurn {
            session_id: patina_contracts::SessionId(uuid::Uuid::now_v7()),
            base_seq: 0,
            provider: "openai".into(),
            model: "gpt-5.4".into(),
            items: items.clone(),
            compaction: Some(replay),
        };
        // A summary may retain the latest exchange or replace it completely.
        let summary = vec![compacted[0].clone(), items[3].clone()];
        let replay = PartialTurn::from_answer(history(summary))
            .finish(Ending::RequestRejected)
            .unwrap()
            .compaction
            .unwrap();
        assert_eq!(replay.len(), 2);
        assert_eq!(replay[0]["message"]["content"][0]["text"], "Summary");
        compacted.extend_from_slice(&items[1..]);
        let partial = PartialTurn::new(
            history(compacted),
            vec![
                PendingTool {
                    index: 1,
                    id: "unknown".into(),
                    started: true,
                },
                PendingTool {
                    index: 2,
                    id: "unstarted".into(),
                    started: false,
                },
            ],
        );
        let saved = partial.finish(Ending::RequestRejected).unwrap();
        let compacted = saved.compaction.unwrap();
        assert_eq!(compacted[0]["message"]["content"][0]["text"], "Summary");
        assert_eq!(compacted[1..], saved.items[1..]);
        assert_eq!(saved.items.len(), 4);
        let results: super::super::StoredMessage =
            serde_json::from_value(saved.items[2].clone()).unwrap();
        for (block, (id, text)) in results.message.content.iter().zip([
            (
                "done",
                "Result omitted: the provider rejected the request that contained it.",
            ),
            (
                "unknown",
                "Outcome unknown: the run ended while this call was in progress.",
            ),
            (
                "unstarted",
                "Not run: the run failed before this call started.",
            ),
            ("reported", "outcome unknown"),
        ]) {
            assert_eq!(block.as_tool_response().unwrap().id, id);
            assert_eq!(block.as_tool_response_text().as_deref(), Some(text));
        }
        assert_eq!(results.message.content.len(), 4);
        assert_eq!(
            saved.items[3]["message"]["content"][0]["text"],
            "This turn ended without an answer: the run failed."
        );
    }

    #[test]
    fn interrupted_batch_extends_the_wire_prefix_and_pairs_every_call() {
        for (provider, model) in [("openai", "gpt-5.4"), ("anthropic", "claude-sonnet-4-6")] {
            let config = ModelConfig::new(model).with_cache_ttl("1h");
            let first = vec![
                Message::user().with_text("Earlier"),
                Message::assistant().with_text("Previous answer"),
            ];
            let prefix = wire_prompt(provider, &config, "system", &first, &[]);
            let saved = Interrupted::default();
            let mut messages = vec![
                Message::user().with_text("Look up"),
                Message::user()
                    .with_text("Resources at decision. Private snapshot.")
                    .with_metadata(
                        oi_kit_provider_types::conversation::message::MessageMetadata::agent_only()
                            .with_run_context(),
                    ),
                turn(&[
                    ("settled", "lookup", json!({})),
                    ("call_a", "lookup", json!({})),
                    ("call_b", "lookup", json!({})),
                ]),
            ];
            let result =
                rmcp::model::CallToolResult::success(vec![rmcp::model::ContentBlock::text(
                    "saved discovery",
                )]);
            let block = super::super::MessageContentBlock::tool_response("settled", Ok(result));
            let mut tools = tool_calls::Progress::new([(0, block)].into());
            tools.reserve(&mut messages).ok().unwrap();
            tools.started(1);
            drop(Capture {
                destination: &saved,
                buffers: Some(Box::new(Buffers {
                    turn: HistoryTurn {
                        session_id: patina_contracts::SessionId(uuid::Uuid::now_v7()),
                        base_seq: 2,
                        provider: provider.into(),
                        model: model.into(),
                        items: vec![],
                        compaction: None,
                    },
                    conversation: Conversation::new(vec![first.clone()]),
                    messages,
                    tools,
                    response: None,
                })),
            });
            let partial = saved
                .take()
                .ok()
                .flatten()
                .unwrap()
                .finish(Ending::Cancelled)
                .unwrap();
            let history = SessionHistory {
                head_seq: 6,
                turns_omitted: 0,
                items: partial
                    .items
                    .into_iter()
                    .map(|item| HistoryItem {
                        turn_first_seq: 3,
                        provider: provider.into(),
                        model: model.into(),
                        item,
                    })
                    .collect(),
            };
            let mut replay = first;
            replay.extend(
                request_history(history, provider, model)
                    .ok()
                    .unwrap()
                    .remove(0),
            );
            let note = replay.last().unwrap();
            assert!(!note.metadata.user_visible && note.metadata.agent_visible);
            assert_eq!(
                note.as_concat_text(),
                "This turn ended without an answer: the run was cancelled."
            );
            replay.push(Message::user().with_text("Continue"));
            let wire = wire_prompt(provider, &config, "system", &replay, &[]);
            assert!(wire.starts_with(&prefix));
            let text = String::from_utf8(wire).unwrap();
            assert!(!text.contains("Private snapshot"));
            let mut end = 0;
            for fact in [
                "saved discovery",
                "Outcome unknown: the run ended while this call was in progress.",
                "Not run: the run was cancelled before this call started.",
                "This turn ended without an answer: the run was cancelled.",
                "Continue",
            ] {
                end += text[end..].find(fact).unwrap() + fact.len();
            }
            assert_pairs(provider, &config, &replay);
            assert_repair_checkpoint(provider, &config, replay);
        }
    }

    // A takeover between dispatch and recording the model response must
    // reconstruct the same request without opening a second repair attempt.
    fn assert_repair_checkpoint(provider: &str, config: &ModelConfig, mut replay: Vec<Message>) {
        let input = replay.pop().unwrap();
        let base = vec![replay];
        let mut conversation = Conversation::new(base.clone());
        assert!(conversation.repair().ok().unwrap());
        let snapshot = ledger::Snapshot::capture(&conversation, &base)
            .ok()
            .unwrap();
        let mut restored = snapshot
            .restore(base, provider == "anthropic")
            .ok()
            .unwrap();
        assert!(!restored.repair().ok().unwrap());
        let mut messages = restored.history.remove(0);
        messages.push(input);
        assert_pairs(provider, config, &messages);
        let wire =
            String::from_utf8(wire_prompt(provider, config, "system", &messages, &[])).unwrap();
        assert!(!wire.contains("saved discovery"));
        assert_eq!(wire.matches("Result omitted:").count(), 1);
        assert!(wire.contains("Outcome unknown: the run ended while this call was in progress."));
        assert!(wire.contains("Not run: the run was cancelled before this call started."));
    }

    #[test]
    fn compacted_interruptions_stop_at_an_unmarked_turn_even_after_a_model_switch() {
        use rmcp::model::{CallToolResult, ContentBlock};
        let batch = |id: &str| {
            let call = turn(&[(id, "lookup", json!({}))]).with_thinking("thought", "signature");
            let result = CallToolResult::success(vec![ContentBlock::text(format!("{id} payload"))]);
            let messages = vec![
                Message::user().with_text("Inspect"),
                call,
                Message::user().with_tool_response(id, Ok(result)),
            ];
            let history = HistoryTurn {
                session_id: patina_contracts::SessionId(uuid::Uuid::now_v7()),
                base_seq: 0,
                provider: "openai".into(),
                model: "source".into(),
                items: encode_session_history(messages).ok().unwrap(),
                compaction: None,
            };
            PartialTurn::from_answer(history)
                .finish(Ending::Expired)
                .unwrap()
                .items
        };
        let mut old = batch("old");
        let mut unmarked = batch("legacy");
        // Keep exactly the same ending text as a marked turn.
        unmarked.last_mut().unwrap()["message"]["metadata"]["operations"] = serde_json::Value::Null;
        old.extend(unmarked);
        let mut recent = batch("first");
        recent.extend(batch("second"));
        let history = SessionHistory {
            head_seq: 16,
            turns_omitted: 0,
            items: [(1, old), (9, recent)]
                .into_iter()
                .flat_map(|(turn_first_seq, items)| {
                    items.into_iter().map(move |item| HistoryItem {
                        turn_first_seq,
                        provider: "openai".into(),
                        model: "source".into(),
                        item,
                    })
                })
                .collect(),
        };
        let base = request_history(history, "openai", "destination")
            .ok()
            .unwrap();
        let mut conversation = Conversation::new(base);
        assert!(conversation.repair().ok().unwrap());
        let messages: Vec<_> = conversation.history.into_iter().flatten().collect();
        let wire = wire_prompt(
            "openai",
            &ModelConfig::new("gpt-5.4"),
            "system",
            &messages,
            &[],
        );
        let wire = std::str::from_utf8(&wire).unwrap();
        assert!(wire.contains("old payload") && wire.contains("legacy payload"));
        assert!(!wire.contains("first payload") && !wire.contains("second payload"));
        assert_eq!(wire.matches("Result omitted:").count(), 2);
        assert_eq!(wire.matches("the run expired.").count(), 4);
        assert!(!wire.contains("signature"));
    }

    fn assert_pairs(provider: &str, config: &ModelConfig, replay: &[Message]) {
        if provider == "anthropic" {
            let body = anthropic::create_request(
                provider,
                config,
                "system",
                replay,
                &[],
                anthropic::AnthropicFormatOptions::default(),
            )
            .unwrap();
            for (i, id) in ["settled", "call_a", "call_b"].into_iter().enumerate() {
                let call = &body["messages"][3]["content"][i];
                let result = &body["messages"][4]["content"][i];
                assert_eq!(call["type"], "tool_use");
                assert_eq!(call["id"], id);
                assert_eq!(result["type"], "tool_result");
                assert_eq!(result["tool_use_id"], id);
            }
        } else {
            let body =
                openai_responses::create_responses_request(config, "system", replay, &[]).unwrap();
            let items = body["input"].as_array().unwrap();
            let start = items
                .iter()
                .position(|item| item["type"] == "function_call")
                .unwrap();
            assert_eq!(
                items
                    .iter()
                    .filter(|item| item.get("call_id").is_some())
                    .count(),
                6
            );
            for (i, id) in ["settled", "call_a", "call_b"].into_iter().enumerate() {
                let call = &items[start + i];
                let result = &items[start + 3 + i];
                assert_eq!(call["type"], "function_call");
                assert_eq!(call["call_id"], id);
                assert_eq!(result["type"], "function_call_output");
                assert_eq!(result["call_id"], id);
            }
        }
    }
}
