use super::{AgentRun, Instant, Message, MessageMetadata, ModelConfig, RunError, context};
use patina_store::run_control::{DecisionResources, decision_resources};
use std::fmt::Write as _;

impl AgentRun<'_> {
    pub(super) async fn ledger_resources(
        &self,
    ) -> Result<patina_contracts::v1::ExecutionResources, RunError> {
        use patina_store::ledger::{Reader, resource_snapshot};
        let mut snapshot = Box::pin(resource_snapshot(
            self.pool,
            Reader::Worker(self.run.fence),
            self.run.fence.run_id.0,
            None,
            None,
        ))
        .await?
        .ok_or(RunError::FenceLost)?;
        // Keep the previous model-facing projection for runs outside split groups.
        if !self.run.uses_children() {
            snapshot.counters = None;
            snapshot.resources.work.remaining_children = None;
            snapshot.resources.work.remaining_descendants = None;
        }
        Ok(snapshot)
    }
    pub(super) async fn resource_note(
        &self,
        nested_caller: bool,
        provider: &str,
        config: &ModelConfig,
        context_left: usize,
    ) -> Result<Option<Message>, RunError> {
        if patina_store::execution::is_ledger(&self.run.execution_policy_version) {
            let (snapshot, workflow) = if nested_caller {
                let fenced = Box::pin(patina_store::ledger::fenced_resource_snapshot(
                    self.pool,
                    self.run.fence,
                ))
                .await?
                .ok_or(RunError::FenceLost)?;
                (fenced.view, Some(fenced.workflow.ok_or(RunError::Store)?))
            } else {
                (self.ledger_resources().await?, None)
            };
            let r = &snapshot.resources;
            let funding = match r.credit.mode {
                patina_contracts::v1::FundingMode::Metered => "credits",
                patina_contracts::v1::FundingMode::ServiceFunded => "service units",
            };
            let mut text = format!(
                "Resources at decision. Execution time remaining: {} ms. Wall time remaining: {} ms. Available {funding}: {}. Pending: {}.",
                r.time.execution_remaining_ms,
                r.time.wall_remaining_ms,
                r.credit.local_available,
                r.credit.root_pending
            );

            if self.run.uses_children()
                && let (Some(children), Some(descendants)) =
                    (r.work.remaining_children, r.work.remaining_descendants)
            {
                let _ = write!(
                    text,
                    " Children remaining here {children}. Descendants remaining in this branch {descendants}. Remaining depth {}. Parallel slots in use {} of {}. Waiting releases this run's slot.",
                    r.work.remaining_depth,
                    r.work.active_slots,
                    r.work.active_slots + r.work.available_parallel_slots
                );
            }
            if let Some(cap) = workflow {
                let _ = write!(
                    text,
                    " Workflow calls remaining {}. Invocations remaining in this branch {}. Invocation attempts remaining {}. This run can reserve {} more attempts for workflow calls. The next call can fit up to {} steps before definition limits.",
                    cap.calls, cap.invocations, cap.attempts, cap.reservation_left, cap.per_call
                );
                if !self.run.uses_children() {
                    let _ = write!(
                        text,
                        " Remaining depth {}. Waiting releases this run's slot.",
                        r.work.remaining_depth
                    );
                }
                text.push_str(" A workflow needs one depth level and its agent or gateway steps need one more.");
            }
            if let Some(n) = r.work.remaining_model_attempts {
                let _ = write!(text, " Model attempts remaining: {n}.");
            }
            if let Some(n) = r.work.remaining_model_turns {
                let _ = write!(text, " Model turns remaining: {n}.");
            }
            if let Some(cap) = output_cap(provider, config) {
                let _ = write!(text, " Max output tokens per generation: {cap}.");
            } else {
                text.push_str(" The provider does not enforce the output token limit.");
            }
            let _ = write!(
                text,
                " Estimated context remaining before this observation: {context_left} tokens."
            );
            return Ok(Some(
                Message::user()
                    .with_text(text)
                    .with_metadata(MessageMetadata::agent_only()),
            ));
        }
        let remaining = decision_resources(self.pool, self.run.fence).await?;
        let ms = self
            .deadline
            .map(|at| at.saturating_duration_since(Instant::now()).as_millis());
        Ok(note(ms, &remaining, output_cap(provider, config)))
    }
}

pub(crate) fn is_observation(message: &Message) -> bool {
    !message.metadata.user_visible
        && message.has_only_text_content()
        && message
            .as_concat_text()
            .starts_with("Resources at decision. ")
}
pub(crate) fn definition() -> Result<patina_tools::Definition, patina_tools::CatalogError> {
    patina_tools::Definition::new(
        "resources".into(),
        "Inspect this execution's limits, balances, time and outstanding allocations.".into(),
        serde_json::json!({"type":"object","properties":{},"additionalProperties":false})
            .as_object()
            .ok_or(patina_tools::CatalogError::Schema)?
            .clone(),
        false,
        patina_tools::ResultBudget::new(4096, 4096)?,
    )
}

pub(super) fn ledger_reserve(children: bool, nested_caller: bool) -> usize {
    let base = if children { 768 } else { 512 };
    let workflow = if nested_caller { 448 } else { 0 };
    context::message_tokens(&Message::user().with_text("9".repeat(base + workflow)))
}

// The ChatGPT subscription formatter removes the public token cap.
fn output_cap(provider: &str, config: &ModelConfig) -> Option<i32> {
    (provider != "chatgpt_codex").then(|| config.max_output_tokens())
}

fn note(ms: Option<u128>, remaining: &DecisionResources, cap: Option<i32>) -> Option<Message> {
    let mut facts = Vec::new();
    if let Some(ms) = ms {
        facts.push(format!("Execution time remaining: {ms} ms."));
    }
    if let Some(calls) = remaining.calls {
        facts.push(format!("Model calls remaining: {calls}."));
    }
    if let Some(cap) = cap {
        facts.push(format!("Max output tokens per generation: {cap}."));
    }
    if let Some(credits) = remaining.credits {
        facts.push(format!("Available credits: {credits}."));
    }
    (!facts.is_empty()).then(|| {
        Message::user()
            .with_text(format!("Resources at decision. {}", facts.join(" ")))
            .with_metadata(MessageMetadata::agent_only())
    })
}

// Leave room before compaction for the largest possible snapshot. Only the
// actual message goes into the provider request and its cost estimate.
pub(super) fn reserve() -> usize {
    note(
        Some(u128::MAX),
        &DecisionResources {
            calls: Some(i64::MAX),
            credits: Some(i64::MAX),
        },
        Some(i32::MAX),
    )
    .as_ref()
    .map_or(0, context::message_tokens)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{encode_session_history, request_history};
    use crate::tests::{tool_calls::turn, wire_prompt};
    use patina_store::session_history::{HistoryItem, SessionHistory};
    use rmcp::model::{CallToolResult, ContentBlock};
    use serde_json::json;

    #[test]
    fn unmetered_subscription_omits_unenforced_and_unbounded_limits() {
        let cap = output_cap(
            "chatgpt_codex",
            &ModelConfig::new("gpt-5.4").with_max_tokens(Some(128)),
        );
        let mut counters = DecisionResources {
            calls: None,
            credits: None,
        };
        assert!(note(None, &counters, cap).is_none());
        counters.calls = Some(1);
        let message = note(Some(700), &counters, cap).unwrap();
        assert_eq!(
            message.content[0].as_text(),
            Some(
                "Resources at decision. Execution time remaining: 700 ms. Model calls remaining: 1."
            )
        );
    }

    #[test]
    fn tool_loop_and_stored_turn_keep_the_serialized_resource_prefix() {
        for (provider, model) in [
            ("openai", "gpt-5.4"),
            ("anthropic", "claude-sonnet-4-5"),
            ("google", "gemini-2.5-pro"),
        ] {
            let config = ModelConfig::new(model)
                .with_max_tokens(Some(4096))
                .with_cache_ttl("1h");
            let wire =
                |messages: &[Message]| wire_prompt(provider, &config, "system", messages, &[]);
            let snapshot = |ms, calls| {
                note(
                    Some(ms),
                    &DecisionResources {
                        calls: Some(calls),
                        credits: Some(87),
                    },
                    output_cap(provider, &config),
                )
                .unwrap()
            };
            let mut messages = vec![
                Message::user().with_text("Read the report"),
                snapshot(48200, 3),
            ];
            let first = wire(&messages);
            assert!(std::str::from_utf8(&first).unwrap().contains("Resources at decision. Execution time remaining: 48200 ms. Model calls remaining: 3. Max output tokens per generation: 4096. Available credits: 87."));
            messages.extend([
                turn(&[("call_1", "read", json!({}))]),
                Message::user().with_tool_response(
                    "call_1",
                    Ok(CallToolResult::success(vec![ContentBlock::text("report")])),
                ),
                snapshot(41500, 2),
            ]);
            let second = wire(&messages);
            assert!(second.starts_with(&first), "{provider} tool loop");
            messages.push(Message::assistant().with_text("Done."));
            let stored = encode_session_history(messages).ok().unwrap();
            let history = SessionHistory {
                head_seq: i64::try_from(stored.len()).unwrap(),
                turns_omitted: 0,
                items: stored
                    .into_iter()
                    .map(|item| HistoryItem {
                        turn_first_seq: 1,
                        provider: provider.into(),
                        model: model.into(),
                        item,
                    })
                    .collect(),
            };
            let mut replay = request_history(history, provider, model)
                .ok()
                .unwrap()
                .pop()
                .unwrap();
            replay.extend([Message::user().with_text("Continue"), snapshot(60000, 3)]);
            assert!(
                wire(&replay).starts_with(&second),
                "{provider} turn boundary"
            );
        }
    }
}
