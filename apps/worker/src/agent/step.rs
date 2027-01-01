use std::collections::HashMap;
use std::time::Duration;

use oi_kit_provider_types::{conversation::message::Message, model::ModelConfig};
use patina_contracts::v1::{ContextCompactionPhase, FailureReason, LimitReason, RunFailure};
use patina_store::{
    costs::Purpose,
    provider_capacity::{CooldownReason, ModelAdmission, model_admission, record_run_cooldown},
    run_control::request_controls,
    run_messages,
};
use patina_tools::Catalog;
use rmcp::model::Role;
use tokio::time::Instant;

use super::{
    AgentRun, ModelSource, RunError, TextPart, Turn, UsageTotals, attempts, compaction, context,
    ledger, request::instruction_suffix, resources,
};
use crate::model_request::ModelRequest;
use crate::run_error::rate_limited_failure;

fn model_call_limit_exceeded() -> RunError {
    RunError::Limit(LimitReason::ModelCalls, None)
}

pub(super) fn workflow_note(
    turn: &patina_store::workflows::WorkflowTurn,
    time: Duration,
) -> String {
    format!(
        "Workflow attempt {}/{}; time remaining: {} ms.",
        turn.attempt,
        turn.max_attempts,
        time.as_millis()
    )
}

impl AgentRun<'_> {
    #[expect(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        reason = "One step updates context, usage, and answer streaming"
    )]
    pub(super) async fn complete_step(
        &self,
        source: &ModelSource<'_>,
        config: &ModelConfig,
        settings: context::Request<'_>,
        conversation: &mut compaction::Conversation,
        messages: &mut Vec<Message>,
        budget: &mut context::Budget,
        usage: &mut UsageTotals,
        text_part: &mut TextPart,
        base_seq: i64,
        provider: &str,
        continuation: ledger::ContinuationRef<'_>,
        mut phase: Option<ContextCompactionPhase>,
        catalog: &Catalog,
        call_limit_reached: bool,
        output_recovery: bool,
        notes: Vec<Message>,
        mut suffix_len: usize,
        mut restore_preparation: bool,
        summaries: &mut HashMap<usize, Turn>,
        request_cursor: &mut ledger::RequestCursor,
        ledger_history: &[Vec<Message>],
    ) -> Result<Turn, RunError> {
        let mut retries = 0_u32;
        let revision = conversation.revision;
        let mut overflow_detail = None;
        let mut fresh = matches!(phase, Some(ContextCompactionPhase::BeforeCall));
        let mut notes = notes;
        // A move or provider wait can settle jobs after the request was
        // checkpointed. Keep that prefix and commit the change as a new suffix.
        let mut jobs = Vec::new();
        if self.run.box_tools.enabled() && (fresh || self.run.resumed) {
            jobs = patina_store::execution::jobs::list(self.pool, self.run.fence).await?;
            jobs.retain(|j| !j.announced);
        }
        if !fresh && self.run.resumed && !jobs.is_empty() {
            phase = Some(ContextCompactionPhase::BeforeCall);
            restore_preparation = true;
            suffix_len = 0;
            fresh = true;
            notes.clear();
        }
        let workflow_turn = if fresh && self.run.workflow_id.is_some() {
            // Join the checkpointed suffix so retries and forks share the same
            // limits, and later steps can append updates without rewriting them.
            Some(
                patina_store::workflows::workflow_turn(self.pool, self.run.fence)
                    .await
                    .map_err(|_| RunError::Store)?,
            )
        } else {
            None
        };
        let presentation = resources::Presentation::for_run(
            self.run,
            catalog,
            settings.tools,
            workflow_turn.as_ref(),
        );
        if let Some(turn) = workflow_turn
            && !matches!(presentation, resources::Presentation::Delegation { .. })
        {
            let mut note = Message::user().with_text(workflow_note(
                &turn,
                self.deadline
                    .ok_or(RunError::Store)?
                    .saturating_duration_since(Instant::now()),
            ));
            note.metadata.turn_context = true;
            notes.push(note);
        }
        loop {
            if let Some(phase) = phase.take() {
                // An absent monthly note must not move the compaction threshold.
                let observation = match fresh.then_some(presentation) {
                    Some(resources::Presentation::Monthly)
                        if !patina_store::applications::has_monthly_budget(
                            self.pool,
                            self.run.fence.application_id,
                        )
                        .await? =>
                    {
                        None
                    }
                    other => other,
                };
                if !std::mem::take(&mut restore_preparation) {
                    self.check_handover()?;
                    request_cursor
                        .record(
                            self,
                            patina_store::run_steps::StepKind::ContextPreparation,
                            ledger::RequestRef {
                                suffix_len,
                                batch: None,
                                step: text_part.step,
                                provider,
                                model: &config.model_name,
                                base_seq,
                                conversation,
                                messages,
                                usage,
                                input_budget: budget.input,
                                continuation,
                                phase: Some(phase),
                            },
                            ledger_history,
                        )
                        .await?;
                }
                // The checkpoint includes completed tool results, even on the
                // last allowed call. Resume starts before the next request.
                if call_limit_reached {
                    return Err(model_call_limit_exceeded());
                }
                let mut batch = if fresh {
                    run_messages::pending(self.pool, self.run.fence).await?
                } else {
                    Vec::new()
                };
                let suffix = messages.split_off(
                    messages
                        .len()
                        .checked_sub(suffix_len)
                        .ok_or(RunError::Store)?,
                );
                let mut additions = if fresh {
                    instruction_suffix(&notes, &batch)
                } else {
                    suffix
                };
                // Each pending exit can include two saved paths and stream counts.
                let job_reserve = if fresh {
                    jobs.len().saturating_mul(640)
                } else {
                    0
                };
                let reserved = context::messages_tokens(&additions)
                    .saturating_add(job_reserve)
                    .saturating_add(observation.map_or(0, resources::Presentation::reserve))
                    .saturating_add(if observation.is_some() && self.run.planning.is_some() {
                        384
                    } else {
                        0
                    });
                budget.input = budget
                    .input
                    .checked_sub(reserved)
                    .ok_or_else(|| RunError::ContextLengthExceeded(overflow_detail.take()))?;
                Box::pin(self.maintain_context(
                    source,
                    config,
                    settings,
                    conversation,
                    messages,
                    budget,
                    usage,
                    phase,
                    text_part.step,
                    summaries,
                ))
                .await
                .map_err(|error| match error {
                    // If the tighter window cannot fit the retry, the original
                    // provider rejection still ended this step.
                    RunError::ContextLengthExceeded(None) => {
                        RunError::ContextLengthExceeded(overflow_detail.take())
                    }
                    other => other,
                })?;
                budget.input += reserved;
                let start = messages.len();
                loop {
                    messages.append(&mut additions);
                    // Sample after summaries and cooldowns. An overflow retry
                    // reuses the committed suffix.
                    self.await_model_admission().await?;
                    if fresh
                        && !jobs.is_empty()
                        && let Some(note) = Box::pin(self.job_note(&jobs)).await?
                    {
                        messages.push(note);
                    }
                    if let Some(presentation) = observation
                        && let Some(note) = self
                            .resource_note(
                                presentation,
                                provider,
                                config,
                                budget.input.saturating_sub(
                                    conversation.request(settings, messages).pressure(),
                                ),
                            )
                            .await?
                    {
                        messages.push(note);
                    }
                    suffix_len = messages.len() - start;
                    let request = conversation.request(settings, messages);
                    if suffix_len > 0 && request.pressure() > budget.input {
                        return Err(RunError::ContextLengthExceeded(overflow_detail));
                    }
                    self.check_handover()?;
                    if request_cursor
                        .record(
                            self,
                            patina_store::run_steps::StepKind::ModelRequest,
                            ledger::RequestRef {
                                suffix_len,
                                batch: fresh.then_some(&batch),
                                step: text_part.step,
                                provider,
                                model: &config.model_name,
                                base_seq,
                                conversation,
                                messages,
                                usage,
                                input_budget: budget.input,
                                continuation,
                                phase: None,
                            },
                            ledger_history,
                        )
                        .await?
                    {
                        break;
                    }
                    messages.truncate(start);
                    batch = run_messages::pending(self.pool, self.run.fence).await?;
                    additions = instruction_suffix(&notes, &batch);
                }
                fresh = false;
            } else {
                if call_limit_reached {
                    return Err(model_call_limit_exceeded());
                }
                self.await_model_admission().await?;
                self.check_handover()?;
            }
            let request = conversation.request(settings, messages);
            let estimated = request.estimate();
            let input = request.messages_after_dropping(0);
            match self
                .request_step(
                    source,
                    &ModelRequest {
                        context_remaining: Some(budget.input.saturating_sub(request.pressure())),
                        generation: {
                            let purpose = if output_recovery {
                                Purpose::TruncationRecovery
                            } else if self.run.workflow_id.is_some() {
                                Purpose::WorkflowStep
                            } else if self.run.team_root_id.is_some() {
                                Purpose::TeamTurn
                            } else {
                                Purpose::Main
                            };
                            let step = i64::from(text_part.step) - i64::from(output_recovery);
                            let scope =
                                match (conversation.overflow_retried, conversation.repaired()) {
                                    (true, true) => "overflow-repaired",
                                    (false, true) => "repaired",
                                    (true, false) => "overflow",
                                    (false, false) => "",
                                };
                            let resumed_scope;
                            let scope = if messages.iter().rev().take(suffix_len).any(|m| {
                                m.metadata.operation_note("patina", "job_resume").is_some()
                            }) {
                                resumed_scope = format!("{scope}-job-resume");
                                &resumed_scope
                            } else {
                                scope
                            };
                            let mut generation = purpose.generation(self.run.fence, step, scope);
                            generation.compacted = revision != conversation.revision;
                            generation
                        },
                        input_estimate: estimated,
                        config,
                        instructions: request.instructions,
                        messages: &input,
                        tools: request.tools,
                    },
                    usage,
                    Some(text_part),
                )
                .await
            {
                Err(error @ RunError::RequestRejected(..)) => {
                    if messages.iter().any(|m| m.role == Role::Assistant)
                        || !conversation.repair()?
                        || conversation.request(settings, messages).pressure() > budget.input
                    {
                        return Err(error);
                    }
                    // Checkpoint before admission can park the run. Keep the
                    // committed input and steering suffix byte-for-byte.
                    self.check_handover()?;
                    request_cursor
                        .record(
                            self,
                            patina_store::run_steps::StepKind::ModelRequest,
                            ledger::RequestRef {
                                suffix_len,
                                batch: None,
                                step: text_part.step,
                                provider,
                                model: &config.model_name,
                                base_seq,
                                conversation,
                                messages,
                                usage,
                                input_budget: budget.input,
                                continuation,
                                phase: None,
                            },
                            ledger_history,
                        )
                        .await?;
                }
                Err(RunError::ContextLengthExceeded(detail)) if !conversation.overflow_retried => {
                    overflow_detail = detail;
                    conversation.overflow_retried = true;
                    phase = Some(ContextCompactionPhase::Overflow);
                }
                Err(RunError::RateLimited(retry_delay, _)) => {
                    let delay = retry_delay.unwrap_or_else(|| backoff(retries));
                    retries = retries.saturating_add(1);
                    let until = self.provider_cooldown(delay).await?;
                    if request_controls(self.pool, self.run.fence, i64::from(text_part.step))
                        .await?
                        .call_limit_reached
                    {
                        return Err(attempts::exhausted(
                            patina_store::ledger::Dimension::ModelAttempts,
                        ));
                    }
                    self.wait_for_provider(until).await?;
                }
                Ok(turn) => {
                    conversation.observe(
                        estimated,
                        turn.usage
                            .as_ref()
                            .and_then(|report| report.usage.input_tokens),
                    );
                    return Ok(turn);
                }
                result => return result,
            }
        }
    }

    async fn cooling_until(&self) -> Result<Option<chrono::DateTime<chrono::Utc>>, RunError> {
        match model_admission(self.pool, self.run.fence).await? {
            ModelAdmission::Credit(reset) => {
                Err(RunError::Limit(LimitReason::ProviderCredit, reset))
            }
            ModelAdmission::Window(until, subscription) => Err(RunError::Limit(
                if subscription {
                    LimitReason::SubscriptionWindow
                } else {
                    LimitReason::RateLimit
                },
                Some(until),
            )),
            ModelAdmission::CoolingUntil(until) => Ok(Some(until)),
            ModelAdmission::Ready => Ok(None),
            ModelAdmission::CancelRequested => Err(RunError::Cancelled),
            ModelAdmission::FenceLost => Err(RunError::FenceLost),
        }
    }

    pub(super) async fn await_model_admission(&self) -> Result<(), RunError> {
        while let Some(until) = self.cooling_until().await? {
            self.wait_for_provider(until).await?;
        }
        Ok(())
    }

    pub(super) async fn provider_cooldown(
        &self,
        delay: Duration,
    ) -> Result<chrono::DateTime<chrono::Utc>, RunError> {
        let until = chrono::Utc::now()
            .checked_add_signed(
                chrono::TimeDelta::from_std(delay).unwrap_or(chrono::TimeDelta::MAX),
            )
            .unwrap_or(chrono::DateTime::<chrono::Utc>::MAX_UTC);
        record_run_cooldown(self.pool, self.run.fence, until, CooldownReason::Transient)
            .await?
            .ok_or(RunError::FenceLost)
    }

    async fn wait_for_provider(
        &self,
        until: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), RunError> {
        tracing::debug!(
            reason = "provider_cooldown",
            "running model request deferred"
        );
        let delay = (until - chrono::Utc::now()).to_std().unwrap_or_default();
        let now = Instant::now();
        let wake = now + delay.min(Duration::from_mins(1));
        let wake = self.deadline.map_or(wake, |at| wake.min(at));
        let cancelled = tokio::select! {
            biased;
            () = self.cancellation.cancelled() => true,
            () = tokio::time::sleep_until(wake) => false,
        };
        if self.deadline.is_some_and(|at| Instant::now() >= at) {
            Err(RunError::Failed(RunFailure {
                reason: Some(FailureReason::Deadline),
                ..rate_limited_failure()
            }))
        } else if cancelled {
            Err(RunError::Cancelled)
        } else {
            Ok(())
        }
    }
}

pub(super) fn backoff(retries: u32) -> Duration {
    let upper_ms = 1_000_u64 << retries.min(5);
    Duration::from_millis(rand::random_range(upper_ms / 2..=upper_ms))
}
