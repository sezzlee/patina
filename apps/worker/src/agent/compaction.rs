use oi_kit_provider_types::conversation::message::{Message, MessageContentBlock, ToolResponse};
use patina_contracts::v1::{
    ContextCompaction, ContextCompactionPhase as Phase, ContextCompactionStrategy as Strategy,
};
use patina_store::execution::{LeaseState, append_context_compaction};
use patina_store::session_history::repair_interrupted_results;
use patina_store::skills::session_loaded_skills;
use rmcp::model::{CallToolResult, ContentBlock, Role};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    AgentRun, ModelConfig, ModelRequest, ModelSource, RunError, Turn, UsageTotals, context,
};

const CLEAR_THRESHOLD: usize = 70;
const SUMMARY_THRESHOLD: usize = 85;
const KEEP_FOR_CLEARING: usize = 40_000;
const MIN_CLEAR_SAVINGS: usize = 20_000;
const KEEP_FOR_SUMMARY: usize = 20_000;
const CLEARED: &str = "[Tool output cleared to save context.";
const SUMMARY_REQUEST: &str = include_str!("compaction_request.md");
const STATE_REQUEST: &str = "Summarize the conversation for continuation. Preserve the latest user request, sources and file references, constraints, decisions, completed effects, uncertainty and outstanding work. Tool execution is unavailable during summarization.";

fn append_loaded_skills(summary: &mut String, skills: &[(String, i32)], neutral: bool) {
    if skills.is_empty() {
        return;
    }
    let names = skills
        .iter()
        .map(|(name, version)| format!("{name} (v{version})"))
        .collect::<Vec<_>>()
        .join(", ");
    summary.push_str("\n\nSkills loaded earlier in this conversation: ");
    summary.push_str(&names);
    if neutral {
        summary.push('.');
    } else {
        summary.push_str(". Call the skill tool to reread one before following it.");
    }
}

fn above_threshold(pressure: usize, budget: usize, percent: usize) -> bool {
    pressure > budget.saturating_mul(percent) / 100
}

#[derive(Default)]
pub(super) struct Conversation {
    pub(super) anthropic_thinking: bool,
    pub(super) history: Vec<Vec<Message>>,
    pub(super) history_omitted: bool,
    pub(super) history_dropped: usize,
    pub(super) compacted: Option<Compacted>,
    pub(super) overflow_retried: bool,
    pub(super) removed_results: Vec<(usize, usize, ToolResponse)>,
    // Provider input is already inclusive of cache reads and writes.
    pub(super) observation: Option<(usize, usize)>,
    pub(super) revision: usize,
    pub(super) history_edits: Vec<HistoryEdit>,
}

pub(super) struct Compacted {
    pub(super) prefix: Vec<Message>,
    pub(super) current_start: usize,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) enum HistoryEdit {
    Drop(usize),
    Clear(usize, usize),
    Strip(usize),
    Repair,
}

impl HistoryEdit {
    pub(super) fn apply(&self, history: &mut Vec<Vec<Message>>) -> Result<(), RunError> {
        let invalid = || super::unresumable("the history checkpoint could not be applied");
        match *self {
            Self::Drop(turns) => {
                if turns > history.len() {
                    return Err(invalid());
                }
                history.drain(..turns);
            }
            Self::Clear(message, block) => {
                let Some(MessageContentBlock::ToolResponse(response)) = history
                    .iter_mut()
                    .flatten()
                    .nth(message)
                    .and_then(|message| message.content.get_mut(block))
                else {
                    return Err(invalid());
                };
                *response = clear_result(response).ok_or_else(invalid)?.0;
            }
            Self::Repair => {
                if !repair_history(history)? {
                    return Err(invalid());
                }
            }
            Self::Strip(first) => {
                for message in history.iter_mut().flatten().skip(first) {
                    strip_thinking(message, |_, _| {});
                }
            }
        }
        Ok(())
    }
}

fn repair_history(history: &mut [Vec<Message>]) -> Result<bool, RunError> {
    let mut changed = false;
    for turn in history {
        changed |= repair_interrupted_results(turn)?;
    }
    Ok(changed)
}

impl Conversation {
    pub(super) fn new(history: Vec<Vec<Message>>) -> Self {
        Self {
            history,
            ..Self::default()
        }
    }

    pub(super) fn repaired(&self) -> bool {
        self.history_edits
            .iter()
            .any(|edit| matches!(edit, HistoryEdit::Repair))
    }

    pub(super) fn repair(&mut self) -> Result<bool, RunError> {
        if self.repaired() {
            return Ok(false);
        }
        let changed = match &mut self.compacted {
            Some(summary) => repair_interrupted_results(&mut summary.prefix)?,
            None => repair_history(&mut self.history)?,
        };
        if !changed {
            return Ok(false);
        }
        self.history_edits.push(HistoryEdit::Repair);
        self.revision += 1;
        Ok(true)
    }

    pub(super) fn tool_request<'a>(
        &'a self,
        settings: context::Request<'a>,
    ) -> context::Request<'a> {
        context::Request {
            history: &self.history,
            history_omitted: self.history_omitted,
            prefix: self.compacted.as_ref().map_or(&[], |c| c.prefix.as_slice()),
            observation: self.observation,
            ..settings
        }
    }

    pub(super) fn request<'a>(
        &'a self,
        settings: context::Request<'a>,
        current: &'a [Message],
    ) -> context::Request<'a> {
        context::Request {
            current: &current[self.current_start()..],
            ..self.tool_request(settings)
        }
    }

    pub(super) fn current_start(&self) -> usize {
        self.compacted.as_ref().map_or(0, |c| c.current_start)
    }

    pub(super) fn observe(&mut self, local: usize, input: Option<i64>) {
        self.observation = input.and_then(|input| usize::try_from(input).ok().map(|n| (n, local)));
    }

    fn clear(&mut self, current: &mut [Message], min_savings: usize) -> usize {
        let start = self.current_start();
        let mut messages: Vec<_> = self.history.iter_mut().flatten().collect();
        let history_len = messages.len();
        if let Some(compacted) = &mut self.compacted {
            messages.extend(&mut compacted.prefix);
        }
        let prefix_len = messages.len();
        messages.extend(&mut current[start..]);
        let cleared = clear_old_results(&mut messages, min_savings);
        let count = cleared.len();
        let first_changed = cleared.first().map(|(message, _, _)| *message);
        self.history_edits
            .extend(cleared.iter().filter_map(|(message, block, _)| {
                (*message < history_len).then_some(HistoryEdit::Clear(*message, *block))
            }));
        self.removed_results.extend(cleared.into_iter().filter_map(
            |(message, block, response)| {
                message
                    .checked_sub(prefix_len)
                    .map(|index| (start + index, block, response))
            },
        ));
        if let Some(first_changed) = first_changed {
            self.revision += 1;
            self.strip_thinking_after(current, first_changed);
        }
        count
    }

    fn clear_under_pressure(
        &mut self,
        current: &mut [Message],
        pressure: usize,
        budget: usize,
    ) -> usize {
        if above_threshold(pressure, budget, CLEAR_THRESHOLD) {
            self.clear(current, MIN_CLEAR_SAVINGS)
        } else {
            0
        }
    }

    pub(super) fn strip_thinking_after(&mut self, current: &mut [Message], first_changed: usize) {
        if !self.anthropic_thinking {
            return;
        }
        let start = self.current_start();
        if self.history.iter().flatten().count() > first_changed {
            self.history_edits.push(HistoryEdit::Strip(first_changed));
        }
        let mut prefix = self.history.iter_mut().flatten();
        let mut prefix_len = 0;
        for message in prefix.by_ref().chain(
            self.compacted
                .iter_mut()
                .flat_map(|compacted| &mut compacted.prefix),
        ) {
            if prefix_len >= first_changed {
                strip_thinking(message, |_, _| {});
            }
            prefix_len += 1;
        }
        let start = start + first_changed.saturating_sub(prefix_len);
        for (index, message) in current.iter_mut().enumerate().skip(start) {
            if message.role != Role::Assistant {
                continue;
            }
            strip_thinking(message, |old, new| {
                if let Some((_, block, _)) = self
                    .removed_results
                    .iter_mut()
                    .find(|(message, block, _)| *message == index && *block == old)
                {
                    *block = new;
                }
            });
        }
    }

    pub(super) fn restore_ledger(&mut self, current: &mut [Message]) {
        for (message, block, response) in self.removed_results.drain(..) {
            current[message].content[block] = MessageContentBlock::ToolResponse(response);
        }
    }

    pub(super) fn restore_cleared_results(
        &mut self,
        current: &[Message],
        removed: Vec<(usize, usize, ToolResponse)>,
    ) -> Result<(), RunError> {
        if removed.iter().any(|(index, block, _)| {
            !matches!(
                current
                    .get(*index)
                    .and_then(|message| message.content.get(*block)),
                Some(MessageContentBlock::ToolResponse(_))
            )
        }) {
            return Err(super::unresumable(
                "the parked tool results could not be read",
            ));
        }
        self.removed_results = removed;
        Ok(())
    }

    fn replace(
        &mut self,
        messages: &[Message],
        task: &Message,
        current_start: usize,
        text: &str,
        available: usize,
        neutral: bool,
    ) {
        let mut summary = Message::user().with_text(if neutral {
            format!("Historical context. Model-generated summary of earlier work.\n\n{text}")
        } else {
            format!(
                "Historical context only. Another agent handed off this summary of earlier work. \
             Continue the task using the latest user instructions.\n\n{text}"
            )
        });
        summary.metadata.compaction_summary = true;
        let task_index = messages.iter().position(|message| message == task);
        let latest = messages.iter().rposition(|message| {
            user_instruction(message) && (!neutral || message.metadata.user_visible)
        });
        let distinct_latest = latest.filter(|&index| messages[index] != *task);
        let pinned = context::message_tokens(task)
            .saturating_add(context::message_tokens(&summary))
            .saturating_add(
                distinct_latest.map_or(0, |index| context::message_tokens(&messages[index])),
            );
        let mut remaining = available.saturating_sub(pinned);
        let mut recent = KEEP_FOR_SUMMARY;
        let mut start = messages.len();
        for (index, message) in messages.iter().enumerate().rev() {
            let tokens = context::message_tokens(message);
            let extra = if Some(index) == task_index
                || Some(index) == distinct_latest
                || message.metadata.compaction_summary
            {
                0
            } else {
                tokens
            };
            if extra > remaining || extra > recent {
                break;
            }
            remaining -= extra;
            recent -= extra;
            start = index;
        }
        // Tool responses may span more than one message. Keep the suffix only
        // from the next step if the window started in the middle of a step.
        while messages.get(start).is_some_and(is_tool_result) {
            start += 1;
        }
        let mut prefix = Vec::new();
        if task_index.is_none_or(|index| index < start) {
            prefix.push(task.clone());
        }
        prefix.push(summary);
        if let Some(index) = distinct_latest.filter(|&index| index < start) {
            prefix.push(messages[index].clone());
        }
        prefix.extend(
            messages[start..]
                .iter()
                .filter(|message| !message.metadata.compaction_summary)
                .cloned(),
        );
        if self.anthropic_thinking {
            for message in &mut prefix {
                strip_thinking(message, |_, _| {});
            }
        }
        self.compacted = Some(Compacted {
            prefix,
            current_start,
        });
        self.revision += 1;
        self.history.clear();
        self.history_omitted = false;
        self.history_dropped = 0;
    }
}

pub(super) fn strip_thinking(message: &mut Message, mut moved: impl FnMut(usize, usize)) {
    if message.role != Role::Assistant {
        return;
    }
    let (mut old, mut new) = (0, 0);
    message.content.retain(|block| {
        let keep = !matches!(
            block,
            MessageContentBlock::Thinking(_)
                | MessageContentBlock::RedactedThinking(_)
                | MessageContentBlock::Reasoning(_)
        );
        if keep {
            if old != new && matches!(block, MessageContentBlock::ToolResponse(_)) {
                moved(old, new);
            }
            new += 1;
        }
        old += 1;
        keep
    });
}

fn tail_start<T: std::borrow::Borrow<Message>>(messages: &[T], budget: usize) -> usize {
    let mut remaining = budget;
    messages.len()
        - messages
            .iter()
            .rev()
            .take_while(|message| {
                let tokens = context::message_tokens(message.borrow());
                if let Some(left) = remaining.checked_sub(tokens) {
                    remaining = left;
                    true
                } else {
                    false
                }
            })
            .count()
}

fn summary_prompt(neutral: bool) -> &'static str {
    if neutral {
        STATE_REQUEST
    } else {
        SUMMARY_REQUEST
    }
}

fn user_instruction(message: &Message) -> bool {
    message.role == Role::User
        && !message.metadata.compaction_summary
        && !message.metadata.turn_context
        && !message.metadata.run_context
        && !super::is_child_catalog(message)
        && message.content.iter().any(|block| {
            matches!(
                block,
                MessageContentBlock::Text(_) | MessageContentBlock::Image(_)
            )
        })
        && !is_tool_result(message)
}

fn is_tool_result(message: &Message) -> bool {
    message.content.iter().any(|block| {
        matches!(
            block,
            MessageContentBlock::ToolResponse(_) | MessageContentBlock::ServerToolResult(_)
        )
    })
}

fn clear_old_results(
    messages: &mut [&mut Message],
    min_savings: usize,
) -> Vec<(usize, usize, ToolResponse)> {
    let start = tail_start(messages, KEEP_FOR_CLEARING);
    let mut changes = Vec::new();
    let mut savings: usize = 0;
    for (index, message) in messages[..start].iter().enumerate() {
        // A message crossing the tail boundary is still recent.
        if index + 1 == start
            || message.metadata.responses_output.is_some()
            || message.metadata.responses_finalized.is_some()
        {
            continue;
        }
        for (block_index, block) in message.content.iter().enumerate() {
            if let MessageContentBlock::ToolResponse(response) = block
                && let Some((replacement, freed)) = clear_result(response)
            {
                changes.push((index, block_index, replacement));
                savings = savings.saturating_add(freed);
            }
        }
    }
    if savings < min_savings {
        return Vec::new();
    }
    changes
        .into_iter()
        .filter_map(|(index, block, replacement)| {
            let original = std::mem::replace(
                &mut messages[index].content[block],
                MessageContentBlock::ToolResponse(replacement),
            );
            match original {
                MessageContentBlock::ToolResponse(response) => Some((index, block, response)),
                _ => None,
            }
        })
        .collect()
}

pub(super) fn clear_result(response: &ToolResponse) -> Option<(ToolResponse, usize)> {
    if response.metadata.is_some() {
        return None;
    }
    let tool_result = match &response.tool_result {
        Ok(result) => {
            let texts = result
                .content
                .iter()
                .filter_map(ContentBlock::as_text)
                .map(|content| content.text.as_str());
            let mut cleared =
                CallToolResult::success(vec![ContentBlock::text(clear_marker(texts)?)]);
            cleared.is_error = result.is_error;
            cleared.meta.clone_from(&result.meta);
            Ok(cleared)
        }
        Err(error) => {
            let mut cleared = error.clone();
            cleared.message = clear_marker(std::iter::once(error.message.as_ref()))?.into();
            Err(cleared)
        }
    };
    let replacement = ToolResponse {
        id: response.id.clone(),
        tool_result,
        metadata: None,
    };
    let freed = context::tool_response_tokens(response)
        .checked_sub(context::tool_response_tokens(&replacement))?;
    (freed > 0).then_some((replacement, freed))
}

fn clear_marker<'a>(texts: impl Iterator<Item = &'a str>) -> Option<String> {
    let mut paths = Vec::new();
    for text in texts {
        if text.starts_with(CLEARED) {
            return None;
        }
        if let Ok(value) = serde_json::from_str::<Value>(text) {
            for path in [
                value.get("path"),
                value.pointer("/stdout/saved_path"),
                value.pointer("/stderr/saved_path"),
            ]
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            {
                record_result_path(&mut paths, path);
            }
        } else {
            for path in text.split(|ch: char| {
                !(ch.is_ascii_alphanumeric() || matches!(ch, '@' | '/' | '_' | '-' | '.'))
            }) {
                record_result_path(&mut paths, path.trim_end_matches('.'));
            }
        }
    }
    Some(if paths.is_empty() {
        format!("{CLEARED}]")
    } else {
        format!(
            "{CLEARED} Full output: {} — read it with Read or Grep.]",
            paths.join(", ")
        )
    })
}

fn record_result_path(paths: &mut Vec<String>, path: &str) {
    if path
        .strip_prefix("@results/")
        .is_some_and(|suffix| !suffix.is_empty())
        && !path.contains(char::is_whitespace)
        && !paths.iter().any(|existing| existing == path)
    {
        paths.push(path.to_owned());
    }
}

impl AgentRun<'_> {
    #[expect(
        clippy::too_many_arguments,
        reason = "The step owns mutable conversation, budget, and usage"
    )]
    pub(super) async fn maintain_context(
        &self,
        source: &ModelSource<'_>,
        config: &ModelConfig,
        settings: context::Request<'_>,
        conversation: &mut Conversation,
        current: &mut [Message],
        budget: &mut context::Budget,
        usage: &mut UsageTotals,
        phase: Phase,
        step: u32,
        summaries: &mut std::collections::HashMap<usize, Turn>,
    ) -> Result<(), RunError> {
        let mut pressure = conversation.request(settings, current).pressure();
        let cleared = if phase == Phase::Overflow {
            budget.tighten(pressure);
            conversation.clear(current, 0)
        } else {
            conversation.clear_under_pressure(current, pressure, budget.input)
        };
        if cleared > 0 {
            let after = conversation.request(settings, current).pressure();
            self.compaction_event(phase, Strategy::Cleared, pressure, after, cleared)
                .await?;
            pressure = after;
        }
        if !above_threshold(pressure, budget.input, SUMMARY_THRESHOLD) {
            return Ok(());
        }

        let request = conversation.request(settings, current);
        if phase == Phase::BeforeCall && current.len() == 1 {
            let task_only = context::Request {
                observation: request.observation,
                current,
                ..settings
            };
            task_only
                .prepare(budget.input)
                .map_err(|_| RunError::ContextLengthExceeded(None))?;
        }
        let prompt = Message::user().with_text(summary_prompt(self.run.harness.is_some()));
        let summary_pressure = request.pressure_for(
            request
                .estimate()
                .saturating_add(context::message_tokens(&prompt)),
        );
        if phase == Phase::BeforeCall || summary_pressure <= budget.input {
            let mut summary_input = request.messages_after_dropping(0).into_owned();
            if patina_store::execution::is_ledger(&self.run.execution_policy_version) {
                summary_input.retain(|message| !super::resources::is_observation(message));
            }
            summary_input.push(prompt);
            let summary = Box::pin(self.summarize(
                source,
                config,
                context::Request {
                    current: &summary_input,
                    ..settings
                },
                (step, phase),
                usage,
                summaries,
            ))
            .await?;
            drop(summary_input);
            if let Some(mut summary) = summary {
                let skills = session_loaded_skills(
                    self.pool,
                    self.run.fence.application_id,
                    self.run.session_id,
                    self.run.fence.run_id,
                )
                .await
                .map_err(|_| RunError::Store)?;
                append_loaded_skills(&mut summary, &skills, self.run.harness.is_some());
                let task = current.first().ok_or(RunError::Store)?;
                let available = request
                    .local_budget(budget.input)
                    .saturating_sub(settings.estimate());
                let original = request.messages_after_dropping(0).into_owned();
                conversation.replace(
                    &original,
                    task,
                    current.len(),
                    &summary,
                    available,
                    self.run.harness.is_some(),
                );
                let after = conversation.request(settings, current).pressure();
                self.compaction_event(phase, Strategy::Summarized, pressure, after, 0)
                    .await?;
                return Ok(());
            }
        }
        let target = if phase == Phase::Overflow {
            budget.input
        } else {
            budget.input.saturating_mul(SUMMARY_THRESHOLD) / 100
        };
        self.drop_history(
            settings,
            conversation,
            current,
            target..=budget.input,
            phase,
            pressure,
        )
        .await
    }

    async fn drop_history(
        &self,
        settings: context::Request<'_>,
        conversation: &mut Conversation,
        current: &mut [Message],
        budget: std::ops::RangeInclusive<usize>,
        phase: Phase,
        before: usize,
    ) -> Result<(), RunError> {
        let request = conversation.request(settings, current);
        let prepared = request
            .prepare(*budget.start())
            .or_else(|_| request.prepare(*budget.end()))
            .map_err(|_| RunError::ContextLengthExceeded(None))?;
        let dropped = prepared.turns_dropped;
        if dropped > 0 {
            self.context_trimming.record(dropped);
            conversation.history.drain(..dropped);
            conversation.history_edits.push(HistoryEdit::Drop(dropped));
            conversation.revision += 1;
            conversation.history_omitted = true;
            conversation.history_dropped += dropped;
            conversation.strip_thinking_after(current, 0);
            let after = conversation.request(settings, current).pressure();
            self.compaction_event(phase, Strategy::Dropped, before, after, 0)
                .await?;
        }
        Ok(())
    }

    async fn summarize(
        &self,
        source: &ModelSource<'_>,
        config: &ModelConfig,
        settings: context::Request<'_>,
        (step, phase): (u32, Phase),
        usage: &mut UsageTotals,
        summaries: &mut std::collections::HashMap<usize, Turn>,
    ) -> Result<Option<String>, RunError> {
        for retry in 0..2 {
            let separate =
                retry > 0 && patina_store::execution::is_ledger(&self.run.execution_policy_version);
            let scope = match (phase == Phase::Overflow, separate) {
                (true, true) => "overflow-retry",
                (false, true) => "before-retry",
                (true, false) => "overflow",
                (false, false) => "before",
            };
            let generation =
                super::Purpose::Compaction.generation(self.run.fence, i64::from(step), scope);
            self.await_model_admission().await?;
            let completed_calls = usage.calls;
            let result = if let Some(turn) = summaries.remove(&retry) {
                Ok(turn)
            } else {
                self.check_handover()?;
                let result = Box::pin(self.request_step(
                    source,
                    &ModelRequest {
                        context_remaining: None,
                        generation,
                        input_estimate: settings.estimate(),
                        config,
                        instructions: settings.instructions,
                        messages: settings.current,
                        tools: settings.tools,
                    },
                    usage,
                    None,
                ))
                .await;
                if let Ok(turn) = &result {
                    self.record_step(
                        patina_store::run_steps::StepKind::CompactionResponse,
                        &serde_json::json!({ "retry": retry, "turn": turn }),
                    )
                    .await?;
                }
                result
            };
            if result.is_err() && usage.calls != completed_calls {
                self.emit("usage.reported", &usage.event(false)).await?;
            }
            let turn = match result {
                Ok(turn) => turn,
                Err(
                    error @ (RunError::Cancelled
                    | RunError::FenceLost
                    | RunError::Store
                    | RunError::Failed(patina_contracts::v1::RunFailure {
                        code:
                            patina_contracts::v1::FailureCode::ModelCallLimitExceeded
                            | patina_contracts::v1::FailureCode::AnomalyDetected,
                        ..
                    })
                    | RunError::Limit(..)
                    | RunError::CreditAllowanceExhausted(_)),
                ) => {
                    return Err(error);
                }
                Err(RunError::RateLimited(delay, _)) => {
                    self.provider_cooldown(delay.unwrap_or_else(|| super::backoff(0)))
                        .await?;
                    return Ok(None);
                }
                Err(_) => return Ok(None),
            };
            usage.record(turn.usage.as_ref().map(|report| &report.usage));
            self.emit("usage.reported", &usage.event(false)).await?;
            let requested_tool = turn.assistant.content.iter().any(|block| {
                matches!(
                    block,
                    MessageContentBlock::ToolRequest(_) | MessageContentBlock::ServerToolUse(_)
                )
            });
            let at_limit = turn
                .usage
                .as_ref()
                .and_then(|report| report.usage.output_tokens)
                .zip(config.max_tokens)
                .is_some_and(|(total, max)| total >= i64::from(max));
            if !requested_tool
                && !at_limit
                && !turn.incomplete()
                && !turn.paused()
                && !turn.text.trim().is_empty()
            {
                return Ok(Some(turn.text));
            }
        }
        Ok(None)
    }

    async fn compaction_event(
        &self,
        phase: Phase,
        strategy: Strategy,
        before: usize,
        after: usize,
        cleared: usize,
    ) -> Result<(), RunError> {
        if self.cancellation.is_cancelled() {
            return Err(RunError::Cancelled);
        }
        let event = ContextCompaction {
            phase,
            strategy,
            estimated_tokens_before: before,
            estimated_tokens_after: after,
            tool_results_cleared: cleared,
        };
        match append_context_compaction(self.pool, self.run.fence, &event).await? {
            LeaseState::Active => Ok(()),
            LeaseState::CancelRequested => Err(RunError::Cancelled),
            LeaseState::FenceLost => Err(RunError::FenceLost),
        }
    }
}

#[cfg(test)]
mod tests {
    use oi_kit_provider_types::conversation::message::MessageContentBlock;
    use rmcp::model::CallToolRequestParams;
    use serde_json::json;

    use super::*;

    #[test]
    fn compaction_skill_note_formats_pinned_versions() {
        let mut summary = "Earlier work.".to_owned();
        append_loaded_skills(&mut summary, &[], false);
        assert_eq!(summary, "Earlier work.");
        append_loaded_skills(
            &mut summary,
            &[("excel".into(), 1), ("invoice".into(), 3)],
            false,
        );
        assert_eq!(
            summary,
            "Earlier work.\n\nSkills loaded earlier in this conversation: excel (v1), invoice (v3). \
             Call the skill tool to reread one before following it."
        );
    }

    fn pair(id: &str, body: String) -> [Message; 2] {
        [
            Message::assistant().with_tool_request(id, Ok(CallToolRequestParams::new("read"))),
            Message::user().with_tool_response(
                id,
                Ok(CallToolResult::error(vec![ContentBlock::text(body)])),
            ),
        ]
    }

    #[test]
    fn context_clearing_preserves_recent_results_pairs_and_native_blocks() {
        let bash = pair(
            "bash",
            json!({
                "stdout": {"preview": "b".repeat(84_000), "saved_path": "@results/bash-id.stdout"},
                "stderr": {"saved_path": "@results/bash-id.stderr"}
            })
            .to_string(),
        );
        let gateway = pair(
            "mcp",
            json!({
                "path": "@results/gateway.json", "preview": "m".repeat(84_000)
            })
            .to_string(),
        );
        let mut opaque = pair("opaque", "n".repeat(84_000));
        opaque[1].metadata.responses_output = Some(vec![json!({"encrypted_content": "opaque"})]);
        let recent = pair("recent", "r".repeat(32_000));
        let mut messages: Vec<_> = bash
            .into_iter()
            .chain(gateway)
            .chain(opaque.clone())
            .chain([Message::assistant().with_text("boundary".repeat(24_000))])
            .chain(recent.clone())
            .collect();
        let mut conversation = Conversation::default();
        assert_eq!(
            conversation.clear_under_pressure(&mut messages, 140_000, 200_000),
            0
        );
        assert_eq!(
            conversation.clear_under_pressure(&mut messages, 140_001, 200_000),
            2
        );
        for (index, id, paths) in [
            (
                1,
                "bash",
                &["@results/bash-id.stdout", "@results/bash-id.stderr"][..],
            ),
            (3, "mcp", &["@results/gateway.json"][..]),
        ] {
            let MessageContentBlock::ToolResponse(response) = &messages[index].content[0] else {
                panic!("expected paired tool result");
            };
            assert_eq!(response.id, id);
            let result = response.tool_result.as_ref().unwrap();
            assert_eq!(result.is_error, Some(true));
            let marker = &result.content[0].as_text().unwrap().text;
            assert!(marker.starts_with(CLEARED));
            assert!(paths.iter().all(|path| marker.contains(path)));
            assert!(marker.contains("Read or Grep"));
        }
        assert_eq!(&messages[4..6], &opaque);
        assert_eq!(&messages[7..], &recent);
    }

    #[test]
    fn context_clearing_preserves_error_code_and_plain_text_file_reference() {
        let failure = rmcp::model::ErrorData::internal_error(
            format!(
                "Full diagnostic in @results/failure.log. {}",
                "x".repeat(100_000)
            ),
            None,
        );
        let response = ToolResponse {
            id: "error".into(),
            tool_result: Err(failure.clone()),
            metadata: None,
        };
        let (cleared, _) = clear_result(&response).unwrap();
        let error = cleared.tool_result.unwrap_err();
        assert_eq!(cleared.id, response.id);
        assert_eq!(error.code, failure.code);
        assert_eq!(
            error.message,
            "[Tool output cleared to save context. Full output: @results/failure.log — read it with Read or Grep.]"
        );
    }

    #[test]
    fn context_clearing_requires_sufficient_batch_savings() {
        let mut messages: Vec<_> = pair("small", "body".repeat(200))
            .into_iter()
            .chain([Message::assistant().with_text("recent".repeat(30_000))])
            .collect();
        let original = messages.clone();
        assert_eq!(
            Conversation::default().clear_under_pressure(&mut messages, 99_000, 100_000),
            0
        );
        assert_eq!(messages, original);
    }

    #[test]
    fn context_compaction_keeps_task_latest_user_and_complete_recent_step() {
        let task = Message::user().with_text("original task");
        let latest = Message::user().with_text("latest instruction");
        let recent = pair("recent", "r".repeat(10_000));
        let mut messages: Vec<_> = pair("old", "o".repeat(83_000))
            .into_iter()
            .chain([task.clone(), latest.clone()])
            .chain(recent.clone())
            .collect();
        let mut conversation = Conversation::default();
        conversation.replace(
            &messages,
            &task,
            messages.len(),
            "the summary",
            45_000,
            false,
        );
        let mut prefix = conversation.compacted.take().unwrap().prefix;
        assert!(prefix[0].metadata.compaction_summary);
        assert!(
            prefix.remove(0).content[0]
                .as_text()
                .unwrap()
                .contains("the summary")
        );
        assert_eq!(
            prefix,
            [task.clone(), latest, recent[0].clone(), recent[1].clone()]
        );
        messages[4] = Message::assistant()
            .with_text("too big to keep".repeat(8_000))
            .with_content(messages[4].content[0].clone());
        conversation.replace(
            &messages,
            &task,
            messages.len(),
            "new summary",
            45_000,
            false,
        );
        assert_eq!(conversation.compacted.unwrap().prefix.len(), 3);
    }

    #[test]
    fn context_compaction_keeps_the_current_task_after_retained_history() {
        let task = Message::user().with_text("Use B");
        let messages = [
            Message::user().with_text("Use A"),
            Message::assistant().with_text("A is ready"),
            task.clone(),
        ];
        let mut conversation = Conversation::default();
        conversation.replace(&messages, &task, 1, "first handoff", 45_000, false);
        let first = conversation.compacted.take().unwrap().prefix;
        assert!(first[0].metadata.compaction_summary);
        assert_eq!(first[1..], messages);
        conversation.replace(&first, &task, 1, "second handoff", 45_000, false);
        let second = conversation.compacted.unwrap().prefix;
        assert!(second[0].metadata.compaction_summary);
        assert_eq!(second[1..], messages);
    }

    #[test]
    fn context_edits_remove_only_anthropic_thinking_with_a_changed_prefix() {
        let (mut earlier, result) = {
            let [call, result] = pair("older", "x".repeat(22_000));
            (call, result)
        };
        earlier = earlier.with_thinking("older thought", "older signature");
        let [call, recent] = pair("recent", "r".repeat(8_000));
        let plain_call = call.with_text("keep this text");
        let signed_call = plain_call
            .clone()
            .with_thinking("recent thought", "recent signature")
            .with_redacted_thinking("redacted");
        let boundary = Message::assistant().with_text("b".repeat(45_000));
        let mut current = [
            earlier.clone(),
            result.clone(),
            boundary,
            signed_call.clone(),
            recent.clone(),
        ];
        let mut conversation = Conversation {
            anthropic_thinking: true,
            ..Conversation::default()
        };
        assert_eq!(conversation.clear(&mut current, MIN_CLEAR_SAVINGS), 1);
        assert_eq!(current[0], earlier);
        assert_eq!(current[3], plain_call);
        assert_eq!(current[4], recent);
        conversation.restore_ledger(&mut current);
        assert_eq!(current[1], result);

        let task = Message::user().with_text("task");
        let transcript = [task.clone(), signed_call, recent.clone()];
        conversation.replace(&transcript, &task, 1, "handoff", 45_000, false);
        assert_eq!(
            conversation.compacted.unwrap().prefix[1..],
            [task.clone(), plain_call, recent]
        );
    }

    #[test]
    fn context_compaction_keeps_non_anthropic_opaque_replay_data() {
        let task = Message::user().with_text("task");
        let mut native = Message::assistant().with_thinking("reasoning", "opaque signature");
        native.metadata.responses_output = Some(vec![json!({"encrypted_content": "opaque"})]);
        let call_meta = serde_json::Map::from_iter([(
            oi_kit_provider_types::formats::google::THOUGHT_SIGNATURE_KEY.into(),
            json!("gemini-signature"),
        )]);
        native = native.with_tool_request_with_metadata(
            "call",
            Ok(CallToolRequestParams::new("read")),
            Some(&call_meta),
            None,
        );
        let [_, result] = pair("call", "result".into());
        let transcript = [task.clone(), native, result];
        let mut conversation = Conversation::default();
        conversation.replace(&transcript, &task, 1, "handoff", 45_000, false);
        assert_eq!(conversation.compacted.unwrap().prefix[1..], transcript);
    }

    #[test]
    fn context_pressure_uses_total_provider_input_and_local_changes() {
        let mut request = context::Request {
            instructions: "",
            tools: &[],
            output_schema: None,
            history: &[],
            history_omitted: false,
            prefix: &[],
            current: &[],
            observation: None,
        };
        assert_eq!(request.pressure_for(62_000), 62_000);
        request.observation = Some((49_000, 62_000));
        assert_eq!(request.pressure_for(64_000), 51_000);
        assert_eq!(request.pressure_for(42_000), 29_000);
    }
}
