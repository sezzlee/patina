use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use oi_kit_provider_types::{
    base::{MessageStream, Provider},
    conversation::message::{Message, MessageContentBlock, MessageMetadata},
    errors::ProviderError,
    model::ModelConfig,
};
use patina_contracts::{
    admin::ModelCallUsage,
    v1::{ContextCompactionPhase, ContextTrimmed, FailureCode},
};
use patina_store::{
    costs::{Completion, Purpose},
    execution::{ClaimedRun, Finished, LeaseState, append_run_event},
    run_control::{ControlKind, request_controls},
    run_messages::{self, CloseOutcome},
    session_history::{HistoryTurn, load_history},
};
use patina_tools::{Catalog, Definition, DispatchContext, DispatchOutcome, Dispatcher};
use rmcp::model::Role;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::model_request::ModelRequest;
use crate::parked_results::ParkedResults;
use crate::run_error::{PendingPark, RunError, SANDBOX_LOST, deadline_exceeded, failure};
use crate::subscriptions::SubscriptionSource;

mod attempts;
mod catalog;
mod checkpoint;
mod compaction;
mod context;
mod control;
mod delegation;
mod discovery;
mod evidence;
mod history;
mod inference;
mod interruption;
mod jobs;
pub(crate) use interruption::Interrupted;
mod ledger;
mod manifest;
mod operator_cost;
mod plans;
mod request;
pub(crate) mod resources;
mod response;
mod step;
mod text_stream;
mod tool_calls;
mod usage;

use catalog::{child_catalog_update, is_child_catalog};
use checkpoint::{CHECKPOINT_VERSION, Checkpoint, pending_park, unresumable};
use history::{HistoryMessage, StoredMessage, encode_session_history, request_history};
use inference::save_prefix;
use request::{
    Input, base_model, cache_config, is_gemini_25_or_older, model_config, provider_instructions,
    provider_tools, requested_effort,
};
use response::{CitationKey, Turn, append_response_text, collect_citations, output_limit};
use step::backoff;
use text_stream::TextPart;
use usage::UsageTotals;

fn profile_revoked() -> RunError {
    RunError::Failed(failure(
        FailureCode::UnsupportedCapability,
        "The application no longer has access to this profile.",
    ))
}

#[derive(Clone)]
pub(crate) struct AgentRun<'a> {
    pub(crate) gateways: &'a crate::gateway::Gateways,
    pub(crate) handover: &'a CancellationToken,
    pub(crate) ready: Option<&'a patina_worker::launcher::capacity::ReadyBox>,
    pub pool: &'a PgPool,
    pub run: &'a ClaimedRun,
    pub tool_cancel_grace: Duration,
    pub cancellation: CancellationToken,
    pub box_mutation: BoxMutation<'a>,
    pub deadline: Option<Instant>,
    pub context_trimming: ContextTrimming,
    pub interrupted: Interrupted,
    pub objects: Option<&'a dyn patina_object_store::ObjectStore>,
    #[cfg(test)]
    pub test_context_limit: Option<usize>,
}

#[derive(Clone, Default)]
pub(crate) struct BoxMutation<'a> {
    sent: Arc<AtomicBool>,
    open_jobs: Arc<AtomicBool>,
    tools: Option<&'a patina_worker::box_tools::BoxTools<'a>>,
    cursors: Arc<Mutex<HashMap<uuid::Uuid, patina_execution::jobs::JobCursor>>>,
}

impl BoxMutation<'_> {
    pub(crate) fn track<'a>(
        &'a self,
        definition: &Definition,
        context: DispatchContext<'a>,
    ) -> DispatchContext<'a> {
        if definition.mutates() {
            context.with_send_marker(&self.sent)
        } else {
            context
        }
    }

    fn settle(&self, outcome: &DispatchOutcome) {
        if !matches!(outcome, DispatchOutcome::Uncertain) {
            self.sent.store(false, Ordering::Release);
        }
    }

    pub(crate) fn pending(&self) -> bool {
        self.sent.load(Ordering::Acquire) || self.open_jobs.load(Ordering::Acquire)
    }
}

#[derive(Clone, Default)]
pub(crate) struct ContextTrimming(Arc<Mutex<ContextTrimmed>>);

impl ContextTrimming {
    fn record(&self, turns_dropped: usize) {
        let mut totals = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        totals.turns_dropped = totals.turns_dropped.saturating_add(turns_dropped);
    }

    pub(crate) fn snapshot(&self) -> ContextTrimmed {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(crate) enum ModelSource<'a> {
    ApiKey(&'a dyn Provider),
    Subscription(SubscriptionSource<'a>),
}

/// Tools that live outside the box: the application's gateway, external MCP servers,
/// and the platform Firecrawl scrape tool.
#[derive(Clone, Copy, Default)]
pub(crate) struct RemoteTools<'a> {
    pub(crate) gateway: Option<&'a crate::gateway::GatewayTools<'a>>,
    pub(crate) external: Option<&'a crate::gateway::ExternalTools<'a>>,
    pub(crate) platform: Option<&'a crate::gateway::platform::PlatformTools<'a>>,
}

impl AgentRun<'_> {
    #[cfg(test)]
    pub(crate) async fn execute(&self, source: ModelSource<'_>) -> Result<Finished, RunError> {
        self.execute_with_tools(source, &Catalog::default(), &patina_tools::NoTools)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn execute_with_tools(
        &self,
        source: ModelSource<'_>,
        catalog: &Catalog,
        dispatcher: &impl Dispatcher,
    ) -> Result<Finished, RunError> {
        Box::pin(self.execute_turns(source, catalog, dispatcher, None, None)).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep turn completion and history commit together"
    )]
    async fn execute_turns(
        &self,
        source: ModelSource<'_>,
        catalog: &Catalog,
        dispatcher: &impl Dispatcher,
        results: Option<&ParkedResults<'_>>,
        gateway: Option<&crate::gateway::GatewayTools<'_>>,
    ) -> Result<Finished, RunError> {
        let provider = match &source {
            ModelSource::ApiKey(provider) => provider.get_name(),
            ModelSource::Subscription(source) => source.provider_name(),
        };
        let skill_listing = dispatcher.skill_listing();
        let mut provider_tools =
            provider_tools(self.run, provider, catalog, skill_listing.is_some());
        let codex_filters = match &source {
            ModelSource::Subscription(source) => source.backends.codex_domain_filters,
            ModelSource::ApiKey(_) => true,
        };
        let (mut config, validator) = model_config(
            self.run,
            provider,
            !provider_tools.is_empty(),
            codex_filters,
        )?;
        if self
            .run
            .pinned
            .as_ref()
            .is_none_or(|model| model.variants.is_empty())
            && let ModelSource::Subscription(source) = &source
        {
            config.model_name = source
                .resolve_model(&config.model_name, requested_effort(self.run))
                .await?;
        }
        let mut user = Input::user_message(&self.run.input, provider)?;
        if let Some(attached) = dispatcher.attached() {
            user = user.with_text(attached);
        }
        let instructions = provider_instructions(self.run);

        let model = &config.model_name;
        #[cfg(test)]
        let mut budget = match self.test_context_limit {
            Some(limit) => context::Budget::from_limit(limit, self.run.max_output_tokens),
            None => context::Budget::for_run(self.run, provider, &config)?,
        };
        #[cfg(not(test))]
        let mut budget = context::Budget::for_run(self.run, provider, &config)?;
        let history = load_history(
            self.pool,
            self.run.fence.application_id,
            self.run.session_id,
        )
        .await?
        .ok_or(RunError::Store)?;
        let base_seq = history.head_seq;
        let turns_omitted = history.turns_omitted;
        let history = request_history(history, provider, model)?;
        crate::skills::announce(&mut user, &history, skill_listing.as_deref());
        self.announce_files(&mut user, &history).await?;
        if let Some(limits) = self.harness_limits() {
            user = user.with_text(limits);
        }
        let ledger_history = history.clone();
        if turns_omitted > 0 {
            tracing::info!(turns_omitted, "session history exceeded the load bound");
        }
        let mut conversation = compaction::Conversation::new(history);
        conversation.anthropic_thinking = matches!(provider, "anthropic" | "claude");
        conversation.history_omitted = turns_omitted > 0;
        let mut messages = vec![user];
        if let Some(context) = &self.run.context {
            messages.push(
                Message::user()
                    .with_text(context)
                    .with_metadata(MessageMetadata::agent_only().with_run_context()),
            );
        }
        if catalog.get(patina_tools::children::NAME).is_some()
            && let Some(update) =
                child_catalog_update(&self.run.child_agents, &conversation.history)
        {
            messages.push(update);
        }
        let mut usage = UsageTotals::default();
        let mut seen_calls = HashSet::new();
        let mut paused_citations = Vec::new();
        let mut seen_citations = HashSet::new();
        let mut first_step = 1;
        let mut resumed = None;
        let mut legacy_park = false;
        let mut replay = if self.run.resumed {
            self.replay().await?
        } else {
            ledger::Replay::default()
        };
        if self.run.resumed
            && replay.request.is_none()
            && let Some(resume) = Box::pin(patina_store::mcp_tasks::take_resume(
                self.pool,
                self.run.fence,
            ))
            .await?
        {
            let mut checkpoint: Checkpoint = serde_json::from_str(&resume.checkpoint)
                .map_err(|_| unresumable("the parked turn could not be read"))?;
            checkpoint.parked.workflow = resume.workflow;
            if resume.box_call != checkpoint.parked.box_call
                || ((resume.box_call || resume.workflow.is_some())
                    && resume.tool_call_id != checkpoint.parked.event_id)
            {
                return Err(unresumable("the parked call does not match its binding"));
            }
            legacy_park = checkpoint.version == 1;
            if !matches!(checkpoint.version, 1 | CHECKPOINT_VERSION) {
                return Err(unresumable(
                    "the parked turn has another checkpoint version",
                ));
            }
            if checkpoint.base_seq != base_seq {
                return Err(unresumable(
                    "the session history moved while the run was parked",
                ));
            }
            let mut saved = checkpoint.messages;
            let mut compacted = checkpoint.compacted;
            let mut removed_results = checkpoint.removed_results;
            if !checkpoint.results.is_empty() {
                let paths = results
                    .ok_or_else(crate::parked_results::unavailable)?
                    .restore(&checkpoint.results)
                    .await?;
                for item in saved
                    .iter_mut()
                    .chain(compacted.iter_mut().flat_map(|c| &mut c.prefix))
                {
                    if let Some(message) = item.get_mut("message") {
                        crate::parked_results::rewrite_paths(message, &paths);
                    }
                }
                for (_, _, response) in &mut removed_results {
                    let mut wrapped = json!({
                        "content": [MessageContentBlock::ToolResponse(response.clone())],
                    });
                    crate::parked_results::rewrite_paths(&mut wrapped, &paths);
                    let block = serde_json::from_value(wrapped["content"][0].take());
                    let Ok(MessageContentBlock::ToolResponse(restored)) = block else {
                        return Err(unresumable("the parked tool result could not be read"));
                    };
                    *response = restored;
                }
            }
            messages = saved
                .into_iter()
                .map(|item| {
                    serde_json::from_value::<StoredMessage>(item).map(|stored| stored.message)
                })
                .collect::<Result<_, _>>()
                .map_err(|_| unresumable("the parked turn could not be read"))?;
            if let Some(snapshot) = checkpoint.snapshot {
                conversation =
                    snapshot.restore(ledger_history.clone(), conversation.anthropic_thinking)?;
                removed_results = std::mem::take(&mut conversation.removed_results);
            } else if let Some(compacted) = compacted {
                if !(1..=messages.len()).contains(&compacted.current_start) {
                    return Err(unresumable("the parked compaction could not be read"));
                }
                let prefix = compacted
                    .prefix
                    .into_iter()
                    .map(|item| {
                        serde_json::from_value::<StoredMessage>(item).map(|stored| stored.message)
                    })
                    .collect::<Result<_, _>>()
                    .map_err(|_| unresumable("the parked compaction could not be read"))?;
                conversation.compacted = Some(compaction::Compacted {
                    current_start: compacted.current_start,
                    prefix,
                });
                conversation.history.clear();
                conversation.history_omitted = false;
            } else if checkpoint.history_dropped > 0 {
                if checkpoint.history_dropped > conversation.history.len() {
                    return Err(unresumable("the parked history boundary moved"));
                }
                conversation.history.drain(..checkpoint.history_dropped);
                conversation
                    .history_edits
                    .push(compaction::HistoryEdit::Drop(checkpoint.history_dropped));
                conversation.history_omitted = true;
                conversation.history_dropped = checkpoint.history_dropped;
            }
            conversation.overflow_retried = checkpoint.overflow_retried;
            conversation.observation = checkpoint.context_observation;
            if let Some(input) = checkpoint.input_budget {
                budget.input = budget.input.min(input);
            }
            conversation.restore_cleared_results(&messages, removed_results)?;
            usage = checkpoint.usage;
            seen_calls = checkpoint.seen;
            first_step = checkpoint.step;
            resumed = Some((checkpoint.parked, resume.outcome, resume.operation_id));
        }
        if legacy_park || (resumed.is_none() && conversation.history_omitted) {
            // A resumed request may have reloaded history that was cleared before parking.
            conversation.strip_thinking_after(&mut messages, 0);
        }
        let mut text_part = TextPart::default();
        let mut replay_phase = Some(ContextCompactionPhase::BeforeCall);
        let mut restore_preparation = false;
        let mut suffix_len = 0;
        let mut request_cursor = ledger::RequestCursor::default();
        if let Some(mut saved) = replay.request.take() {
            if saved.provider != provider || &saved.model != model {
                return Err(unresumable("the model changed during recovery"));
            }
            if saved.base_seq != base_seq {
                return Err(unresumable("the session history moved during recovery"));
            }
            first_step = saved.step;
            (conversation, messages) =
                saved.restore(ledger_history.clone(), conversation.anthropic_thinking)?;
            usage = saved.usage;
            budget.input = saved.input_budget;
            seen_citations = saved.continuation.citation_keys();
            seen_calls = saved.continuation.seen;
            paused_citations = saved.continuation.citations;
            text_part.paused = saved.continuation.paused_text;
            request_cursor = ledger::RequestCursor::resumed(
                messages.len(),
                ledger::ContinuationRef {
                    seen: &seen_calls,
                    citations: &paused_citations,
                    paused_text: &text_part.paused,
                },
            );
            replay_phase = saved.phase;
            suffix_len = saved.suffix_len;
            restore_preparation = replay_phase.is_some();
        }
        let turn = HistoryTurn {
            session_id: self.run.session_id,
            base_seq,
            provider: provider.into(),
            model: model.clone(),
            items: Vec::new(),
            compaction: None,
        };
        let mut capture = interruption::Capture {
            destination: &self.interrupted,
            buffers: Some(Box::new(interruption::Buffers {
                turn,
                conversation,
                messages,
                response: replay.response.take(),
                tools: tool_calls::Progress::new(replay.tools),
            })),
        };
        let interruption::Buffers {
            conversation,
            messages,
            response,
            tools,
            ..
        } = capture.buffers.as_deref_mut().ok_or(RunError::Store)?;
        if let Some((parked, _, _)) = &resumed {
            tools.resume(messages, parked)?;
        }
        if self.run.resumed {
            text_part
                .recover(
                    self,
                    first_step,
                    response
                        .as_ref()
                        .map(|response| response.turn.text.as_str()),
                )
                .await?;
        }
        let mut next_step = first_step;
        loop {
            let step = next_step;
            next_step = step.checked_add(1).ok_or(RunError::Store)?;
            text_part.step = step;
            let controls = request_controls(self.pool, self.run.fence, i64::from(step)).await?;
            let output_recovery = controls.recover_output;
            let notes = self.control_notes(&controls)?;
            // A rollback can begin between model calls. Never introduce a
            // new declaration into an already running attempt.
            if self.run.planning.is_none()
                && provider_tools
                    .iter()
                    .any(|t| t.name.as_ref() == patina_tools::children::NAME)
                && !patina_store::execution::split_fleet_ready(self.pool).await?
            {
                provider_tools.retain(|t| t.name.as_ref() != patina_tools::children::NAME);
            }
            let settings = context::Request {
                observation: None,
                instructions: &instructions,
                output_schema: self.run.output_schema.as_ref(),
                history: &[],
                history_omitted: false,
                prefix: &[],
                current: &[],
                tools: &provider_tools,
            };
            if let Some((parked, outcome, operation)) = resumed.take() {
                self.restore_delegated_usage(catalog, &mut usage).await?;
                let mut tool_turn = tool_calls::ToolTurn {
                    parent: delegation::Parent {
                        source: &source,
                        gateway,
                        usage: &mut usage,
                    },
                    catalog,
                    dispatcher,
                    seen: &mut seen_calls,
                    next_input_budget: budget.input,
                    context: conversation.tool_request(settings),
                    current_start: conversation.current_start(),
                    progress: tools,
                };
                let pending = self
                    .resume_tool_turn(messages, &mut tool_turn, &parked, &outcome, operation)
                    .await?;
                if let Some(pending) = pending {
                    return Err(pending_park(
                        step,
                        base_seq,
                        messages,
                        conversation,
                        &ledger_history,
                        budget.input,
                        &usage,
                        &seen_calls,
                        pending,
                    ));
                }
                self.observe_tools(step, catalog, messages).await?;
                continue;
            }
            if controls.stopped_at.is_some() {
                return Err(self.finish_loop());
            }
            let replayed = response.is_some();
            let turn = if let Some(response) = response.as_mut() {
                conversation.observation = response.observation;
                &mut response.turn
            } else {
                let continuation = ledger::ContinuationRef {
                    seen: &seen_calls,
                    citations: &paused_citations,
                    paused_text: &text_part.paused.clone(),
                };
                let step_result = self
                    .complete_step(
                        &source,
                        &config,
                        settings,
                        conversation,
                        messages,
                        &mut budget,
                        &mut usage,
                        &mut text_part,
                        base_seq,
                        provider,
                        continuation,
                        replay_phase,
                        catalog,
                        controls.call_limit_reached,
                        output_recovery,
                        notes,
                        suffix_len,
                        restore_preparation,
                        &mut replay.summaries,
                        &mut request_cursor,
                        &ledger_history,
                    )
                    .await;
                let turn = self.finish_context_usage(step_result, &usage).await?;
                let saved = response.insert(ledger::Response {
                    turn,
                    observation: conversation.observation,
                });
                self.record_step(patina_store::run_steps::StepKind::ModelResponse, saved)
                    .await?;
                &mut saved.turn
            };
            replay_phase = Some(ContextCompactionPhase::BeforeCall);
            suffix_len = 0;
            restore_preparation = false;
            usage.record(turn.usage.as_ref().map(|report| &report.usage));
            if replayed {
                // Responses checkpointed by older workers have no inference stamp.
                turn.stamp(provider, model);
                self.restore_delegated_usage(catalog, &mut usage).await?;
            }
            let has_tools = turn
                .assistant
                .content
                .iter()
                .any(|block| matches!(block, MessageContentBlock::ToolRequest(_)));
            let paused = !has_tools && turn.paused() && !turn.incomplete();
            let output_exhausted = turn.output_exhausted() && !turn.interrupted();
            let recover_output = output_exhausted
                && !output_recovery
                && !matches!(
                    self.run.harness.truncation_recovery,
                    Some(patina_contracts::admin::TruncationRecovery::Off)
                );
            let continue_for_messages = if !has_tools && !paused && !turn.incomplete() {
                match run_messages::close(self.pool, self.run.fence).await? {
                    CloseOutcome::Closed => false,
                    CloseOutcome::Pending => true,
                    CloseOutcome::CancelRequested => return Err(RunError::Cancelled),
                    CloseOutcome::FenceLost => return Err(RunError::FenceLost),
                }
            } else {
                false
            };
            let final_step = ((!has_tools && !paused) || turn.incomplete())
                && !recover_output
                && !continue_for_messages;
            self.emit("usage.reported", &usage.event(final_step))
                .await?;
            if turn.incomplete() {
                text_part.finish(self, &turn.text).await?;
                if recover_output {
                    let payload = control::recovery(&turn.text, &turn.assistant);
                    self.record_control(
                        ControlKind::OutputRecovery,
                        i64::from(next_step),
                        &payload,
                    )
                    .await?;
                    text_part.paused.clear();
                    *response = None;
                    continue;
                }
                if output_exhausted {
                    self.record_control(
                        ControlKind::OutputLimitExhausted,
                        i64::from(step),
                        &Value::Null,
                    )
                    .await?;
                    return Err(output_limit(
                        "The provider reached its output limit. No recovery attempts remain.",
                    ));
                }
                return Err(RunError::Failed(failure(
                    FailureCode::ProviderError,
                    "The model did not complete the generation.",
                )));
            }
            if paused {
                text_part.pause(self, &turn.text).await?;
                collect_citations(
                    &turn.assistant.content,
                    &mut seen_citations,
                    &mut paused_citations,
                );
                messages.push(response.take().ok_or(RunError::Store)?.turn.assistant);
                continue;
            }
            if !has_tools && !continue_for_messages {
                text_part.pause(self, &turn.text).await?;
                let part_id = text_part.finish(self, "").await?;
                collect_citations(
                    &turn.assistant.content,
                    &mut seen_citations,
                    &mut paused_citations,
                );
                messages.push(response.take().ok_or(RunError::Store)?.turn.assistant);
                let result = self
                    .finish_text(
                        text_part.paused,
                        paused_citations,
                        validator.as_ref(),
                        &part_id,
                    )
                    .await?;
                let mut saved = capture.buffers.take().ok_or(RunError::Store)?;
                interruption::encode_turn(
                    &mut saved.turn,
                    &mut saved.conversation,
                    saved.messages,
                )?;
                return Ok(Finished::SucceededWithHistory(result, saved.turn));
            }
            text_part.finish(self, &turn.text).await?;
            text_part.paused.clear();
            paused_citations.clear();
            seen_citations.clear();
            messages.push(response.take().ok_or(RunError::Store)?.turn.assistant);
            if continue_for_messages {
                continue;
            }
            let mut tool_turn = tool_calls::ToolTurn {
                parent: delegation::Parent {
                    source: &source,
                    gateway,
                    usage: &mut usage,
                },
                catalog,
                dispatcher,
                seen: &mut seen_calls,
                next_input_budget: budget.input,
                context: conversation.tool_request(settings),
                current_start: conversation.current_start(),
                progress: tools,
            };
            if let Some(pending) = self.complete_tool_turn(messages, &mut tool_turn).await? {
                return Err(pending_park(
                    step,
                    base_seq,
                    messages,
                    conversation,
                    &ledger_history,
                    budget.input,
                    &usage,
                    &seen_calls,
                    pending,
                ));
            }
            self.observe_tools(step, catalog, messages).await?;
        }
    }

    async fn emit(&self, event_type: &str, payload: &Value) -> Result<(), RunError> {
        if self.cancellation.is_cancelled() {
            return Err(RunError::Cancelled);
        }
        match append_run_event(self.pool, self.run.fence, event_type, payload).await? {
            LeaseState::Active => Ok(()),
            LeaseState::CancelRequested => Err(RunError::Cancelled),
            LeaseState::FenceLost => Err(RunError::FenceLost),
        }
    }
}

#[cfg(test)]
mod replay_fixtures;

#[cfg(test)]
mod tests;
