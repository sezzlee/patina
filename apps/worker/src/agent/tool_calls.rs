use std::collections::{HashMap, HashSet};

use oi_kit_provider_types::conversation::message::{Message, MessageContentBlock, ToolRequest};
use patina_contracts::v1::ToolOutcome;
use patina_store::{run_steps::StepKind, session_history::PendingTool};
use patina_tools::{Catalog, Definition, DispatchContext, DispatchOutcome, Dispatcher, ParkedCall};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::{AgentRun, PendingPark, RunError, context, delegation, failure};
use crate::gateway::UNAVAILABLE;

mod admission;
mod children;
mod direct;
mod invocation;
mod results;

use results::{ResultView, degrade_response_images, view};

const CONTEXT_REJECTION: &str =
    "The required tool result would exceed the remaining model context budget.";
const IMAGE_CONTEXT_BUDGET_NOTE: &str =
    "The page image could not be attached because it exceeds the remaining context budget.";
const CANCELLED: &str = "The run was cancelled before dispatch.";
const PERMISSION_DENIED: &str = "Permission denied.";

pub(super) struct ToolTurn<'a, D> {
    pub(super) catalog: &'a Catalog,
    pub(super) dispatcher: &'a D,
    pub(super) seen: &'a mut HashSet<String>,
    pub(super) progress: &'a mut Progress,
    pub(super) parent: super::delegation::Parent<'a>,
    pub(super) next_input_budget: usize,
    pub(super) current_start: usize,
    pub(super) context: context::Request<'a>,
}

// Budget placeholders look like real rejections. Track slots by position,
// including non-contiguous team batches, without inspecting result text.
#[derive(Default)]
pub(super) struct Progress {
    pending: std::collections::BTreeMap<usize, PendingTool>,
    replay: HashMap<usize, MessageContentBlock>,
    received: HashMap<usize, ResultView>,
}

impl Progress {
    pub(super) fn new(replay: HashMap<usize, MessageContentBlock>) -> Self {
        Self {
            replay,
            ..Self::default()
        }
    }

    pub(super) fn reserve(&mut self, messages: &mut Vec<Message>) -> Result<(), RunError> {
        let assistant = messages.last().ok_or(RunError::Store)?;
        let mut response = Message::user();
        for (index, call) in tool_requests(assistant).enumerate() {
            self.pending.insert(
                index,
                PendingTool {
                    index,
                    id: call.id.clone(),
                    started: false,
                },
            );
            response.content.push(placeholder(call));
        }
        if !response.content.is_empty() {
            messages.push(response);
        }
        Ok(())
    }

    pub(super) fn resume(&mut self, messages: &[Message], parked: &Parked) -> Result<(), RunError> {
        let assistant = messages
            .get(parked.response_index.wrapping_sub(1))
            .ok_or(RunError::Store)?;
        let assigned = tool_requests(assistant)
            .take(parked.index)
            .any(is_assignment);
        for (index, call) in tool_requests(assistant).enumerate().skip(parked.index) {
            if assigned && is_assignment(call) {
                continue;
            }
            self.pending.insert(
                index,
                PendingTool {
                    index,
                    id: call.id.clone(),
                    started: index == parked.index && !parked.box_call,
                },
            );
        }
        Ok(())
    }

    fn replayed(&mut self, index: usize) -> Option<MessageContentBlock> {
        let block = self.replay.remove(&index)?;
        self.pending.remove(&index);
        Some(block)
    }

    pub(super) fn started(&mut self, index: usize) {
        if let Some(slot) = self.pending.get_mut(&index) {
            slot.started = true;
        }
    }

    pub(super) fn finish(mut self, messages: &mut [Message]) -> Result<Vec<PendingTool>, RunError> {
        let mut pending = Vec::new();
        for (index, call) in self.pending {
            let block = self.replay.remove(&index).or_else(|| {
                self.received
                    .remove(&index)
                    .filter(|r| !matches!(r.outcome, ToolOutcome::Uncertain))
                    .map(|r| r.into_response(&call.id))
            });
            if let Some(block) = block {
                let slot = messages
                    .last_mut()
                    .and_then(|m| m.content.get_mut(index))
                    .ok_or(RunError::Store)?;
                *slot = block;
            } else {
                pending.push(call);
            }
        }
        Ok(pending)
    }
}

fn response_slot(
    messages: &mut [Message],
    response_index: usize,
    index: usize,
) -> Result<&mut MessageContentBlock, RunError> {
    messages
        .get_mut(response_index)
        .and_then(|m| m.content.get_mut(index))
        .ok_or(RunError::Store)
}

impl<D: Dispatcher> ToolTurn<'_, D> {
    fn place_response(
        &mut self,
        messages: &mut [Message],
        response_index: usize,
        index: usize,
        call_id: &str,
        result: ResultView,
    ) -> Result<(), RunError> {
        let has_images = !result.images.is_empty();
        let slot = messages
            .get_mut(response_index)
            .and_then(|response| response.content.get_mut(index))
            .ok_or(RunError::Store)?;
        *slot = result.into_response(call_id);
        self.progress.pending.remove(&index);
        if !has_images {
            return Ok(());
        }
        // Pre-dispatch admission checks only text budget; verify attached images fit IMAGE_TOKENS.
        let fits = context::Request {
            current: &messages[self.current_start..],
            ..self.context
        }
        .prepare(self.next_input_budget)
        .is_ok();
        if !fits {
            let slot = messages
                .get_mut(response_index)
                .and_then(|response| response.content.get_mut(index))
                .ok_or(RunError::Store)?;
            degrade_response_images(slot, IMAGE_CONTEXT_BUDGET_NOTE);
        }
        Ok(())
    }
}

fn placeholder(call: &ToolRequest) -> MessageContentBlock {
    ResultView::rejected(CONTEXT_REJECTION).into_response(&call.id)
}

fn tool_requests(assistant: &Message) -> impl Iterator<Item = &ToolRequest> {
    assistant
        .content
        .iter()
        .filter_map(MessageContentBlock::as_tool_request)
}

fn is_assignment(call: &ToolRequest) -> bool {
    call.tool_call.as_ref().is_ok_and(|params| {
        params.name == patina_tools::team::NAME
            && params
                .arguments
                .as_ref()
                .and_then(|a| a.get("action"))
                .is_some_and(|a| a == "assign")
    })
}

impl AgentRun<'_> {
    pub(super) async fn complete_tool_turn<D: Dispatcher>(
        &self,
        messages: &mut Vec<Message>,
        turn: &mut ToolTurn<'_, D>,
    ) -> Result<Option<Pending>, RunError> {
        let response_index = messages.len();
        turn.progress.reserve(messages)?;
        self.run_tool_calls(messages, turn, response_index, 0, None)
            .await
    }

    /// Fills the slot of a call that parked on a task from what the task produced, then runs the
    /// calls after it.
    #[expect(
        clippy::too_many_lines,
        reason = "All parked destinations continue the same ordered tool turn."
    )]
    pub(super) async fn resume_tool_turn<D: Dispatcher>(
        &self,
        messages: &mut [Message],
        turn: &mut ToolTurn<'_, D>,
        parked: &Parked,
        outcome: &str,
        operation: Option<Uuid>,
    ) -> Result<Option<Pending>, RunError> {
        let call = messages
            .get(parked.response_index.wrapping_sub(1))
            .and_then(|assistant| tool_requests(assistant).nth(parked.index))
            .cloned()
            .ok_or(RunError::Store)?;
        if let Some(block) = turn.progress.replayed(parked.index) {
            let slot = messages
                .get_mut(parked.response_index)
                .and_then(|message| message.content.get_mut(parked.index))
                .ok_or(RunError::Store)?;
            *slot = block;
            return self
                .run_tool_calls(
                    messages,
                    turn,
                    parked.response_index,
                    parked.index + 1,
                    None,
                )
                .await;
        }
        if parked.box_call {
            return self
                .run_tool_calls(
                    messages,
                    turn,
                    parked.response_index,
                    parked.index,
                    Some(parked.event_id),
                )
                .await;
        }
        // A workflow has already executed under the original authorization.
        // Delivery must not depend on today's discovery catalog.
        let (definition, outcome) = if let Some(kind) = parked.workflow {
            use patina_store::mcp_tasks::WorkflowResume;
            (
                None,
                match kind {
                    WorkflowResume::Delivered => DispatchOutcome::Succeeded(
                        patina_tools::ToolOutput::text(outcome.to_owned(), None),
                    ),
                    WorkflowResume::Rejected => {
                        DispatchOutcome::RejectedWithMessage(outcome.to_owned())
                    }
                },
            )
        } else {
            let admitted =
                ToolTurn::<D>::admit(self, turn.catalog, &call, true, Some(parked)).await;
            let definition = admitted
                .as_ref()
                .ok()
                .map(|invocation| invocation.definition);
            let limit = admitted
                .as_ref()
                .ok()
                .and_then(|invocation| turn.usable(invocation, messages).ok())
                .unwrap_or(0);
            let context = DispatchContext::new(&self.cancellation)
                .with_output_limit(limit)
                .with_tool_call_id(parked.event_id);
            let outcome = match admitted {
                Ok(invocation) => {
                    turn.dispatcher
                        .resume(
                            invocation.name,
                            &invocation.input,
                            outcome,
                            operation,
                            &context,
                        )
                        .await
                }
                _ if operation.is_some() => DispatchOutcome::Uncertain,
                _ => DispatchOutcome::RejectedWithMessage(UNAVAILABLE.into()),
            };
            (definition, outcome)
        };
        if let DispatchOutcome::Parked(call) = outcome {
            return Ok(Some(Pending {
                at: parked.clone(),
                call,
            }));
        }
        let mut result = view(outcome);
        if matches!(result.outcome, ToolOutcome::Uncertain) {
            self.complete_tool_call(parked.event_id, definition, false, result)
                .await?;
            return Err(RunError::BoxMutationUncertain);
        }
        let event = result.completion(parked.event_id, definition);
        let result = turn.progress.received.entry(parked.index).or_insert(result);
        self.tool_finished(
            parked.event_id,
            &result.outcome,
            &result.model,
            &result.images,
        )
        .await?;
        let result = turn
            .progress
            .received
            .remove(&parked.index)
            .ok_or(RunError::Store)?;
        turn.place_response(
            messages,
            parked.response_index,
            parked.index,
            &call.id,
            result,
        )?;
        self.record_tool_result(
            messages,
            parked.response_index,
            parked.index,
            None,
            Some(Completion::Resumed(None, event, None)),
        )
        .await?;
        if self.run.access == patina_store::execution::ClaimAccess::DeliverWorkflowResult {
            return Err(super::profile_revoked());
        }
        self.run_tool_calls(
            messages,
            turn,
            parked.response_index,
            parked.index + 1,
            None,
        )
        .await
    }

    async fn run_tool_calls<D: Dispatcher>(
        &self,
        messages: &mut [Message],
        turn: &mut ToolTurn<'_, D>,
        response_index: usize,
        start: usize,
        mut resumed: Option<Uuid>,
    ) -> Result<Option<Pending>, RunError> {
        let assistant = response_index
            .checked_sub(1)
            .and_then(|at| messages.get(at))
            .ok_or(RunError::Store)?;
        let calls: Vec<_> = tool_requests(assistant).cloned().collect();
        let assignments: Vec<_> = calls
            .iter()
            .enumerate()
            .filter(|(_, call)| is_assignment(call))
            .collect();
        for (index, call) in calls.iter().enumerate().skip(start) {
            self.check_handover()?;
            if self.cancellation.is_cancelled() {
                return Err(RunError::Cancelled);
            }
            // Complete the batch at its first slot. An intervening wait then checkpoints
            // every assignment result, including the slots after the wait.
            if assignments.len() > 1 && is_assignment(call) {
                if index == assignments[0].0 {
                    self.team_assignments(messages, turn, response_index, &assignments)
                        .await?;
                }
                continue;
            }
            let name = call
                .tool_call
                .as_ref()
                .map_or("", |params| params.name.as_ref());
            let existing = resumed.take();
            let fresh = existing.is_some() || turn.seen.insert(call.id.clone());
            if let Some(block) = turn.progress.replayed(index) {
                *response_slot(messages, response_index, index)? = block;
                continue;
            }
            let admitted = ToolTurn::<D>::admit(self, turn.catalog, call, fresh, None).await;
            let definition = admitted
                .as_ref()
                .ok()
                .map(|invocation| invocation.definition)
                .or_else(|| {
                    turn.catalog
                        .get(name)
                        .filter(|definition| definition.remote().is_none())
                });
            let invocation = admitted.and_then(|mut invocation| {
                invocation.output_limit = turn.usable(&invocation, messages)?;
                Ok(invocation)
            });
            let (result, completion) = match self
                .tool_call(
                    turn.catalog,
                    call,
                    definition,
                    invocation,
                    turn.dispatcher,
                    &mut turn.parent,
                    &messages[..response_index - 1],
                    existing,
                    index,
                    turn.progress,
                )
                .await?
            {
                Called::Done(result) => (result, None),
                Called::WithCompletion(result, completion) => (result, Some(completion)),
                Called::Parked(event_id, parked) => {
                    return Ok(Some(Pending {
                        at: Parked {
                            workflow: None,
                            box_call: matches!(*parked, ParkedCall::Box(_)),
                            response_index,
                            index,
                            event_id,
                            reference: definition
                                .and_then(Definition::remote)
                                .map(|target| target.reference.clone()),
                        },
                        call: parked,
                    }));
                }
            };
            let loaded_skill = if name == crate::skills::TOOL_NAME
                && matches!(result.outcome, ToolOutcome::Succeeded)
            {
                call.tool_call
                    .as_ref()
                    .ok()
                    .and_then(|params| params.arguments.as_ref())
                    .and_then(|args| args.get("name"))
                    .and_then(Value::as_str)
            } else {
                None
            };
            turn.place_response(messages, response_index, index, &call.id, result)?;
            self.record_tool_result(messages, response_index, index, loaded_skill, completion)
                .await?;
        }
        Ok(None)
    }

    async fn record_tool_result(
        &self,
        messages: &[Message],
        response_index: usize,
        index: usize,
        loaded_skill: Option<&str>,
        completion: Option<Completion>,
    ) -> Result<(), RunError> {
        let block = messages
            .get(response_index)
            .and_then(|message| message.content.get(index))
            .ok_or(RunError::Store)?;
        let result = super::ledger::ToolResultRef { index, block };
        if let Some(completion) = completion {
            let payload = serde_json::to_value(result).map_err(|_| RunError::Store)?;
            let saved = match completion {
                Completion::Resumed(box_call, event, job) => {
                    patina_store::execution::complete_resumed_call(
                        self.pool,
                        self.run.fence,
                        box_call,
                        job,
                        &event,
                        &payload,
                    )
                    .await?
                }
                Completion::Delegate(node, status, event) => super::attempts::accepted(
                    patina_store::ledger::delegate::complete(
                        self.pool,
                        self.run.fence,
                        node,
                        &status,
                        &event,
                        &payload,
                    )
                    .await?,
                )?,
            };
            return super::ledger::step_outcome(&saved);
        }
        if let Some(skill) = loaded_skill {
            let payload = serde_json::to_value(result).map_err(|_| RunError::Store)?;
            return super::ledger::step_outcome(
                &patina_store::skills::record_skill_result(
                    self.pool,
                    self.run.fence,
                    skill,
                    &payload,
                )
                .await?,
            );
        }
        self.record_step(StepKind::ToolResult, &result).await
    }

    async fn record_native_sample(&self, sample: Option<bool>) {
        if let Some(trivial) = sample
            && patina_store::box_capacity::record_operation(self.pool, self.run.fence, trivial)
                .await
                .is_err()
        {
            tracing::warn!("sandbox usage sample unavailable");
        }
    }
}

enum Completion {
    Delegate(Uuid, Value, Value),
    Resumed(
        Option<Uuid>,
        Value,
        Option<patina_store::execution::jobs::JobCall>,
    ),
}

enum Called {
    WithCompletion(ResultView, Completion),
    Done(ResultView),
    Parked(Uuid, Box<ParkedCall>),
}

/// Where in the turn a call parked on a task.
#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Parked {
    #[serde(skip)]
    pub(super) workflow: Option<patina_store::mcp_tasks::WorkflowResume>,
    #[serde(default)]
    pub(super) box_call: bool,
    #[serde(default)]
    reference: Option<String>,
    pub(super) response_index: usize,
    pub(super) index: usize,
    pub(super) event_id: Uuid,
}

pub(super) struct Pending {
    pub(super) at: Parked,
    pub(super) call: Box<ParkedCall>,
}
