use patina_tools::box_tools::{BASH, EDIT, GLOB, GREP, READ, WRITE};
use std::collections::{HashMap, HashSet};

use oi_kit_provider_types::conversation::message::{Message, MessageContentBlock, ToolRequest};
use patina_contracts::v1::ToolOutcome;
use patina_store::execution::{BoxMutationEvent, append_box_mutation_event};
use patina_store::{run_steps::StepKind, session_history::PendingTool};
use patina_tools::mcp::discovery::{CALL, SEARCH, Source};
use patina_tools::{
    Catalog, Definition, DispatchContext, DispatchOutcome, Dispatcher, MASKED, ParkedCall,
    ToolImage,
};
use rmcp::model::{CallToolResult, ContentBlock, MetaObject};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::timeout;
use uuid::Uuid;

use super::{
    AgentRun, LeaseState, RunError, SANDBOX_LOST, append_run_event, context, discovery::UNAVAILABLE,
};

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
            response
                .content
                .push(ResultView::rejected(CONTEXT_REJECTION).into_response(&call.id));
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

struct Invocation<'a> {
    call_id: &'a str,
    name: &'a str,
    definition: &'a Definition,
    input: Value,
    output_limit: usize,
}

struct ResultView {
    outcome: ToolOutcome,
    model: String,
    public: Option<String>,
    images: Vec<ToolImage>,
}

impl ResultView {
    fn completion(&mut self, event_id: Uuid, definition: Option<&Definition>) -> Value {
        let budget = definition.map(Definition::budget);
        if let Some(budget) = budget {
            self.model = budget.model_text(&self.model);
            self.public = self.public.as_deref().map(|text| budget.event_text(text));
        }
        let mut payload = json!({ "toolCallId": event_id, "outcome": self.outcome });
        if let Some(public) = &self.public {
            payload["output"] = json!(public);
        }
        payload
    }

    fn delegate(answer: super::delegation::Answer) -> Self {
        Self {
            outcome: if answer.is_ok() {
                ToolOutcome::Succeeded
            } else {
                ToolOutcome::Failed
            },
            model: answer.unwrap_or_else(|error| json!({"error":error}).to_string()),
            public: None,
            images: Vec::new(),
        }
    }

    fn rejected(reason: &str) -> Self {
        Self {
            outcome: ToolOutcome::Rejected,
            model: reason.to_owned(),
            public: None,
            images: Vec::new(),
        }
    }

    fn into_response(self, id: &str) -> MessageContentBlock {
        let mut content = Vec::with_capacity(1 + self.images.len());
        content.push(ContentBlock::text(self.model));
        for image in self.images {
            content.push(ContentBlock::image(image.data, image.mime_type));
        }
        let mut result = if matches!(self.outcome, ToolOutcome::Succeeded) {
            CallToolResult::success(content)
        } else {
            CallToolResult::error(content)
        };
        result.meta = Some(MetaObject(serde_json::Map::from_iter([(
            "patinaOutcome".to_owned(),
            json!(self.outcome),
        )])));
        MessageContentBlock::tool_response(id, Ok(result))
    }
}

impl<D: Dispatcher> ToolTurn<'_, D> {
    async fn admit<'a>(
        agent: &AgentRun<'_>,
        catalog: &'a Catalog,
        call: &'a ToolRequest,
        fresh: bool,
        parked: Option<&Parked>,
    ) -> Result<Invocation<'a>, &'static str> {
        if !fresh {
            return Err("Duplicate tool call id.");
        }
        let params = call
            .tool_call
            .as_ref()
            .map_err(|_| "Invalid tool request.")?;
        let name = params.name.as_ref();
        if !patina_tools::valid_name(name) {
            return Err("Invalid tool name.");
        }
        let definition = catalog
            .get(name)
            .ok_or("no tools available for this name")?;
        if let Some(target) = definition.remote() {
            if parked.is_none_or(|saved| saved.reference.is_some())
                || !matches!(target.source, Source::External { .. })
            {
                return Err("no tools available for this name");
            }
            agent.authorized_target(catalog, &target.reference).await?;
        }
        let input = Value::Object(params.arguments.clone().unwrap_or_default());
        if !definition.accepts(&input) {
            return Err(
                if matches!(
                    name,
                    patina_tools::plans::READ
                        | patina_tools::plans::AMEND
                        | patina_tools::plans::START
                ) {
                    r#"{"status":"rejected","code":"invalid_plan","field":"input","reason":"Invalid fields or limits."}"#
                } else {
                    "Invalid tool input."
                },
            );
        }
        let (definition, input) = if name == CALL {
            if let Some(saved) = parked
                && saved.reference.as_deref() != input["ref"].as_str()
            {
                return Err(UNAVAILABLE);
            }
            agent.resolve(catalog, &input).await?
        } else {
            (definition, input)
        };
        Ok(Invocation {
            call_id: &call.id,
            name: definition.name(),
            definition,
            input,
            output_limit: definition.budget().model_bytes(),
        })
    }

    fn usable(
        &self,
        invocation: &Invocation<'_>,
        messages: &[Message],
    ) -> Result<usize, &'static str> {
        let budget = self.next_input_budget;
        let request = context::Request {
            current: &messages[self.current_start..],
            ..self.context
        };
        // The placeholders reserve the response envelope and a rejection for each pending call.
        // JSON can use up to six bytes per byte of tool text.
        let maximum = invocation.output_limit;
        if budget
            .checked_sub(maximum.saturating_mul(6))
            .is_some_and(|remaining| request.prepare(remaining).is_ok())
        {
            return Ok(maximum);
        }
        // Discovery and workflow calls can run without a remote dispatcher.
        let local = matches!(
            invocation.name,
            SEARCH
                | "resources"
                | patina_tools::delegate::NAME
                | patina_tools::ask_user::NAME
                | patina_tools::team::NAME
                | patina_tools::children::NAME
                | patina_tools::plans::AMEND
                | patina_tools::plans::READ
                | patina_tools::plans::START
        ) || matches!(
            invocation.definition.remote().map(|t| &t.source),
            Some(Source::Workflow { .. })
        );
        let minimum = self
            .dispatcher
            .min_output_bytes()
            .or(local.then_some(128))
            .ok_or(CONTEXT_REJECTION)?;
        let remaining = budget
            .checked_sub(minimum.saturating_mul(6))
            .ok_or(CONTEXT_REJECTION)?;
        let prepared = request.prepare(remaining).map_err(|_| CONTEXT_REJECTION)?;
        Ok(maximum.min(budget.saturating_sub(prepared.estimated_tokens) / 6))
    }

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

fn tool_request(event_id: Uuid, definition: Option<&Definition>) -> Value {
    let budget = definition.map(Definition::budget);
    json!({
        "toolCallId": event_id,
        "name": definition.map_or("unknown_tool", Definition::name),
        "input": budget.map_or_else(|| MASKED.to_owned(), |budget| budget.event_text(MASKED)),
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
            Some(Completion::Resumed(None, event)),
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

    async fn team_assignments<D: Dispatcher>(
        &self,
        messages: &mut [Message],
        turn: &mut ToolTurn<'_, D>,
        response_index: usize,
        assignments: &[(usize, &ToolRequest)],
    ) -> Result<(), RunError> {
        use patina_store::teams::{Assignments, assign_batch};
        let definition = turn.catalog.get(patina_tools::team::NAME);
        let mut refusal = None;
        let mut pending = Vec::new();
        let mut inputs = Vec::new();
        for &(index, call) in assignments {
            let fresh = turn.seen.insert(call.id.clone());
            if let Some(block) = turn.progress.replayed(index) {
                if block
                    .as_tool_response()
                    .and_then(|response| response.tool_result.as_ref().ok())
                    .is_some_and(|result| result.is_error == Some(true))
                {
                    refusal = Some(block.as_tool_response_text().ok_or(RunError::Store)?);
                }
                *response_slot(messages, response_index, index)? = block;
                continue;
            }
            let admitted = ToolTurn::<D>::admit(self, turn.catalog, call, fresh, None)
                .await
                .and_then(|invocation| {
                    turn.usable(&invocation, messages)?;
                    Ok(invocation.input)
                });
            let input = match admitted {
                Ok(input) => input,
                Err(reason) => {
                    refusal.get_or_insert_with(|| reason.to_owned());
                    arguments(call)
                }
            };
            let event = Uuid::now_v7();
            self.tool_started(event, None, definition, input.clone())
                .await?;
            match self
                .request_tool(event, false, false, &tool_request(event, definition))
                .await?
            {
                LeaseState::FenceLost => return Err(RunError::FenceLost),
                LeaseState::CancelRequested => return Err(RunError::Cancelled),
                LeaseState::Active => {}
            }
            inputs.push((call.id.as_str(), input));
            pending.push((index, call, event));
        }
        if pending.is_empty() {
            return Ok(());
        }
        self.check_handover()?;
        if self.cancellation.is_cancelled() {
            return Err(RunError::Cancelled);
        }
        let mut results = Vec::new();
        if refusal.is_none() {
            let batch: Vec<_> = inputs.iter().map(|(id, input)| (*id, input)).collect();
            for (index, _, _) in &pending {
                turn.progress.started(*index);
            }
            match Box::pin(assign_batch(self.pool, self.run.fence, &batch)).await? {
                Assignments::Accepted(values) => results = values,
                Assignments::Refused(reason) => refusal = Some(reason.to_owned()),
            }
        }
        let mut results = results.into_iter();
        let mut events = Vec::new();
        for (index, _, event) in &pending {
            let mut result = if let Some(reason) = &refusal {
                ResultView::rejected(reason)
            } else {
                let value = results.next().ok_or(RunError::Store)?;
                view(DispatchOutcome::Succeeded(patina_tools::ToolOutput::text(
                    value.to_string(),
                    None,
                )))
            };
            events.push(result.completion(*event, definition));
            turn.progress.received.insert(*index, result);
        }
        for ((index, call, event), payload) in pending.into_iter().zip(events) {
            let result = turn.progress.received.get(&index).ok_or(RunError::Store)?;
            self.record_completion(event, definition, false, result, &payload)
                .await?;
            let result = turn
                .progress
                .received
                .remove(&index)
                .ok_or(RunError::Store)?;
            turn.place_response(messages, response_index, index, &call.id, result)?;
            self.record_tool_result(messages, response_index, index, None, None)
                .await?;
        }
        Ok(())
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
                Completion::Resumed(box_call, event) => {
                    patina_store::execution::complete_resumed_call(
                        self.pool,
                        self.run.fence,
                        box_call,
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

    #[expect(
        clippy::too_many_arguments,
        reason = "A resumed call keeps its original event identity"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "All deferred tools share one fenced dispatch and completion sequence."
    )]
    async fn tool_call(
        &self,
        registry: &Catalog,
        original: &ToolRequest,
        definition: Option<&Definition>,
        invocation: Result<Invocation<'_>, &'static str>,
        dispatcher: &impl Dispatcher,
        parent: &mut super::delegation::Parent<'_>,
        prior: &[Message],
        existing: Option<Uuid>,
        index: usize,
        progress: &mut Progress,
    ) -> Result<Called, RunError> {
        if self.run.execution_policy_version == patina_store::execution::AUTHORITY
            && let Ok(call) = &invocation
            && call.name == patina_tools::delegate::NAME
        {
            progress.started(index);
            let (node, answer) = Box::pin(self.ledger_delegate(
                parent,
                call.call_id,
                &call.input,
                prior,
                call.definition,
                call.output_limit,
            ))
            .await?;
            let Some(node) = node else {
                return Ok(Called::Done(ResultView::delegate(answer)));
            };
            let status = answer
                .as_ref()
                .map_or_else(|reason| json!(reason), |_| json!("succeeded"));
            let mut result = ResultView::delegate(answer);
            let event = result.completion(node, definition);
            let result = progress.received.entry(index).or_insert(result);
            self.tool_finished(node, &result.outcome, &result.model, &result.images)
                .await?;
            return Ok(Called::WithCompletion(
                progress.received.remove(&index).ok_or(RunError::Store)?,
                Completion::Delegate(node, status, event),
            ));
        }
        let event_id = existing.unwrap_or_else(Uuid::now_v7);
        let name = definition.map_or("unknown_tool", Definition::name);
        let args = invocation
            .as_ref()
            .map_or_else(|_| arguments(original), |v| v.input.clone());
        self.tool_started(event_id, None, definition, args).await?;
        let request = tool_request(event_id, definition);
        if let Ok(call) = &invocation
            && dispatcher.permits(name, &call.input)
            && dispatcher.needs_box(name, &call.input)
        {
            if existing.is_some() {
                return Err(RunError::Store);
            }
            return Ok(Called::Parked(event_id, Box::new(ParkedCall::Box(request))));
        }
        // Persist the intent before dispatch so lease recovery can see a possibly sent mutation.
        let mutation = definition.is_some_and(Definition::mutates)
            && invocation
                .as_ref()
                .is_ok_and(|call| dispatcher.permits(name, &call.input));
        if mutation {
            self.record_step(
                StepKind::ToolIntent,
                &json!({ "eventId": event_id, "name": name,
                "ref": definition.and_then(Definition::remote).map(|target| &target.reference) }),
            )
            .await?;
        }
        let state = self
            .request_tool(event_id, existing.is_some(), mutation, &request)
            .await?;
        let mut cancelled =
            matches!(state, LeaseState::CancelRequested) || self.cancellation.is_cancelled();
        let mut native_sample = None;
        if !cancelled && invocation.is_ok() {
            progress.started(index);
        }
        let result = match state {
            LeaseState::FenceLost => return Err(RunError::FenceLost),
            LeaseState::CancelRequested => ResultView::rejected(CANCELLED),
            LeaseState::Active if cancelled => ResultView::rejected(CANCELLED),
            LeaseState::Active => match invocation {
                Ok(_)
                    if name == patina_tools::ask_user::NAME
                        && patina_store::run_inputs::questions_exhausted(
                            self.pool,
                            self.run.fence,
                        )
                        .await? =>
                {
                    ResultView::rejected(
                        "No more questions: the run's total input wait limit has been reached.",
                    )
                }
                Ok(invocation)
                    if name == "resources"
                        && patina_store::execution::is_ledger(
                            &self.run.execution_policy_version,
                        ) =>
                {
                    let text = Box::pin(self.resource_result()).await?;
                    if text.len() > invocation.output_limit {
                        ResultView::rejected("Resource details exceed the available context.")
                    } else {
                        view(DispatchOutcome::Succeeded(patina_tools::ToolOutput::text(
                            text, None,
                        )))
                    }
                }
                Ok(invocation)
                    if matches!(
                        name,
                        patina_tools::plans::READ
                            | patina_tools::plans::AMEND
                            | patina_tools::plans::START
                    ) =>
                {
                    view(
                        Box::pin(self.plan_tool(
                            name,
                            invocation.call_id,
                            &invocation.input,
                            invocation.output_limit,
                        ))
                        .await?,
                    )
                }
                Ok(invocation) if name == patina_tools::children::NAME => {
                    match Box::pin(self.children(&invocation)).await? {
                        DispatchOutcome::Parked(parked) => {
                            return Ok(Called::Parked(event_id, parked));
                        }
                        outcome => view(outcome),
                    }
                }
                Ok(invocation) if name == patina_tools::team::NAME => {
                    use patina_store::teams::{Reply, command};
                    let data = match Box::pin(command(
                        self.pool,
                        self.run.fence,
                        invocation.call_id,
                        &invocation.input,
                    ))
                    .await?
                    {
                        Reply::Wait { any } => {
                            return Ok(Called::Parked(event_id, Box::new(ParkedCall::Member(any))));
                        }
                        Reply::Data(value) => Ok(value.to_string()),
                        Reply::Refused(reason) => Err(reason),
                        Reply::File(file) => self.team_file(&file).await,
                    };
                    match data {
                        Ok(text) if text.len() <= invocation.output_limit => view(
                            DispatchOutcome::Succeeded(patina_tools::ToolOutput::text(text, None)),
                        ),
                        Ok(_) => ResultView::rejected("Team result exceeds the available context."),
                        Err(reason) => ResultView::rejected(reason),
                    }
                }
                Ok(invocation) if name == patina_tools::delegate::NAME => {
                    let answer = Box::pin(self.delegate(
                        parent,
                        (event_id, invocation.call_id),
                        &invocation.input,
                        prior,
                        invocation.output_limit,
                    ))
                    .await?;
                    ResultView::delegate(answer)
                }
                Ok(invocation)
                    if matches!(
                        invocation.definition.remote().map(|t| &t.source),
                        Some(Source::Workflow { .. })
                    ) =>
                {
                    let Some(Source::Workflow {
                        snapshot,
                        index,
                        digest,
                        ..
                    }) = invocation.definition.remote().map(|t| &t.source)
                    else {
                        return Err(RunError::Store);
                    };
                    return Ok(Called::Parked(
                        event_id,
                        Box::new(ParkedCall::Workflow {
                            snapshot: *snapshot,
                            index: *index,
                            digest: digest.clone(),
                            input: invocation.input,
                        }),
                    ));
                }
                Ok(invocation) if name == SEARCH => view(
                    self.search(
                        registry,
                        dispatcher,
                        &invocation.input,
                        invocation.output_limit,
                    )
                    .await,
                ),
                Ok(invocation) if dispatcher.permits(name, &invocation.input) => {
                    let (outcome, sample) = self
                        .dispatch_tool(event_id, invocation, dispatcher, None)
                        .await;
                    native_sample = sample;
                    match outcome {
                        None => {
                            cancelled = true;
                            ResultView::rejected(CANCELLED)
                        }
                        Some(DispatchOutcome::Parked(parked)) => {
                            use patina_store::ledger::{Outcome, splits};
                            if matches!(
                                *parked,
                                ParkedCall::Input(patina_tools::InputWait::Write { .. })
                            ) && let Some(slot) = progress.pending.get_mut(&index)
                            {
                                slot.started = false;
                            }
                            let ParkedCall::Children { group_id, .. } = *parked else {
                                return Ok(Called::Parked(event_id, parked));
                            };
                            match splits::empty_result(self.pool, self.run.fence, group_id).await? {
                                Outcome::Applied(Some(result)) => view(DispatchOutcome::Succeeded(
                                    patina_tools::ToolOutput::text(result.to_string(), None),
                                )),
                                Outcome::Applied(None) => {
                                    return Ok(Called::Parked(event_id, parked));
                                }
                                Outcome::FenceLost => return Err(RunError::FenceLost),
                                Outcome::NotFound => ResultView::rejected("Unknown split group."),
                                _ => return Err(RunError::Store),
                            }
                        }
                        Some(outcome) => view(outcome),
                    }
                }
                Ok(_) => ResultView::rejected(PERMISSION_DENIED),
                Err(reason) => ResultView::rejected(reason),
            },
        };
        if cancelled {
            if let Some(slot) = progress.pending.get_mut(&index) {
                slot.started = false;
            }
            self.complete_tool_call(event_id, definition, mutation, result)
                .await?;
            return Err(RunError::Cancelled);
        }
        let mut result = result;
        let payload = result.completion(event_id, definition);
        let result = progress.received.entry(index).or_insert(result);
        // A result stays available even if shutdown interrupts the usage write.
        self.record_native_sample(native_sample).await;
        if mutation
            && matches!(name, BASH | WRITE | EDIT)
            && !matches!(
                result.outcome,
                ToolOutcome::Rejected | ToolOutcome::Uncertain
            )
        {
            self.checkpoint_workspace().await?;
        }
        if existing.is_some() && !matches!(result.outcome, ToolOutcome::Uncertain) {
            self.tool_finished(event_id, &result.outcome, &result.model, &result.images)
                .await?;
            return Ok(Called::WithCompletion(
                progress.received.remove(&index).ok_or(RunError::Store)?,
                Completion::Resumed(Some(event_id), payload),
            ));
        }
        self.record_completion(event_id, definition, mutation, result, &payload)
            .await?;
        Ok(Called::Done(
            progress.received.remove(&index).ok_or(RunError::Store)?,
        ))
    }

    async fn request_tool(
        &self,
        event_id: Uuid,
        resumed: bool,
        mutation: bool,
        request: &Value,
    ) -> Result<LeaseState, RunError> {
        Ok(if resumed {
            patina_store::execution::begin_resumed_box_call(
                self.pool,
                self.run.fence,
                event_id,
                mutation,
            )
            .await?
        } else if mutation {
            append_box_mutation_event(
                self.pool,
                self.run.fence,
                event_id,
                BoxMutationEvent::Requested,
                request,
            )
            .await?
        } else {
            append_run_event(self.pool, self.run.fence, "tool.requested", request).await?
        })
    }

    async fn complete_tool_call(
        &self,
        event_id: Uuid,
        definition: Option<&Definition>,
        mutation: bool,
        mut result: ResultView,
    ) -> Result<ResultView, RunError> {
        let payload = result.completion(event_id, definition);
        self.record_completion(event_id, definition, mutation, &result, &payload)
            .await?;
        Ok(result)
    }

    async fn record_completion(
        &self,
        event_id: Uuid,
        definition: Option<&Definition>,
        mutation: bool,
        result: &ResultView,
        payload: &Value,
    ) -> Result<(), RunError> {
        self.tool_finished(event_id, &result.outcome, &result.model, &result.images)
            .await?;
        // A started call may settle during cancellation, while this worker still owns the fence.
        let state = if mutation {
            append_box_mutation_event(
                self.pool,
                self.run.fence,
                event_id,
                BoxMutationEvent::Completed {
                    uncertain: matches!(result.outcome, ToolOutcome::Uncertain),
                },
                payload,
            )
            .await?
        } else {
            append_run_event(self.pool, self.run.fence, "tool.completed", payload).await?
        };
        match state {
            LeaseState::Active | LeaseState::CancelRequested
                if matches!(result.outcome, ToolOutcome::Uncertain)
                    && (self.box_mutation.pending()
                        || definition.is_some_and(Definition::mutates)) =>
            {
                Err(RunError::BoxMutationUncertain)
            }
            LeaseState::Active
                if self.run.box_tools.enabled()
                    && matches!(result.outcome, ToolOutcome::Uncertain) =>
            {
                if self.cancellation.is_cancelled() {
                    return Err(RunError::Cancelled);
                }
                Err(RunError::sandbox_stopped(false, SANDBOX_LOST))
            }
            LeaseState::Active if !self.cancellation.is_cancelled() => Ok(()),
            LeaseState::Active | LeaseState::CancelRequested => Err(RunError::Cancelled),
            LeaseState::FenceLost => Err(RunError::FenceLost),
        }
    }

    pub(super) async fn child_tools<D: Dispatcher>(
        &self,
        catalog: &Catalog,
        dispatcher: &D,
        assistant: &Message,
        seen: &mut HashSet<String>,
        child: &mut super::delegation::Child<'_>,
    ) -> Result<Message, RunError> {
        let mut response = Message::user();
        for block in &assistant.content {
            let MessageContentBlock::ToolRequest(call) = block else {
                continue;
            };
            self.check_handover()?;
            if self.cancellation.is_cancelled() {
                return Err(RunError::Cancelled);
            }
            let fresh = seen.insert(call.id.clone());
            if let Some(saved) = child.restore()? {
                response.content.push(saved);
                continue;
            }
            child.check(self).await?;
            let id = Uuid::now_v7();
            let admitted = ToolTurn::<D>::admit(self, catalog, call, fresh, None).await;
            let definition = admitted.as_ref().ok().map(|v| v.definition).or_else(|| {
                call.tool_call
                    .as_ref()
                    .ok()
                    .and_then(|p| catalog.get(p.name.as_ref()))
            });
            let args = admitted
                .as_ref()
                .map_or_else(|_| arguments(call), |v| v.input.clone());
            self.tool_started(id, Some(child.id), definition, args)
                .await?;
            let result = match admitted {
                Ok(invocation) if invocation.name == SEARCH => view(
                    self.search(
                        catalog,
                        dispatcher,
                        &invocation.input,
                        invocation.output_limit,
                    )
                    .await,
                ),
                Ok(invocation) if dispatcher.permits(invocation.name, &invocation.input) => {
                    let limit = invocation.definition.budget();
                    let (outcome, sample) = self
                        .dispatch_tool(id, invocation, dispatcher, Some(child.call))
                        .await;
                    self.record_native_sample(sample).await;
                    let mut result = outcome.map_or_else(|| ResultView::rejected(CANCELLED), view);
                    result.model = limit.model_text(&result.model);
                    result
                }
                Ok(_) => ResultView::rejected(PERMISSION_DENIED),
                Err(reason) => ResultView::rejected(reason),
            };
            let tool = self.tool_outcome(id, &result.outcome, &result.model, &result.images)?;
            let block = result.into_response(&call.id);
            child.save(self, &block, Some(tool)).await?;
            response.content.push(block);
        }
        Ok(response)
    }

    async fn dispatch_tool(
        &self,
        event_id: Uuid,
        invocation: Invocation<'_>,
        dispatcher: &impl Dispatcher,
        parent_call: Option<&str>,
    ) -> (Option<DispatchOutcome>, Option<bool>) {
        let path = json!([parent_call, invocation.call_id]).to_string();
        let context = DispatchContext::new(&self.cancellation)
            .with_model_call_path(&path)
            .with_output_limit(invocation.output_limit)
            .with_tool_call_id(event_id);
        let context = self.box_mutation.track(invocation.definition, context);
        let native = matches!(invocation.name, BASH | EDIT | WRITE | READ | GREP | GLOB);
        // v1 accepts only complete, exact commands. Never send command text to metrics.
        let trivial = invocation.name == BASH
            && matches!(
                invocation.input["command"].as_str(),
                Some("pwd" | "true" | "whoami" | "python3 --version")
            );
        let dispatch = dispatcher.dispatch(invocation.name, &invocation.input, &context);
        tokio::pin!(dispatch);
        let outcome = tokio::select! {
            biased;
            () = self.cancellation.cancelled() => match timeout(self.tool_cancel_grace, dispatch).await {
                Ok(outcome) => outcome,
                Err(_) if context.was_sent() => DispatchOutcome::Uncertain,
                Err(_) => return (None,None),
            },
            outcome = &mut dispatch => outcome,
        };
        self.box_mutation.settle(&outcome);
        (
            Some(outcome),
            (native && context.was_sent()).then_some(trivial),
        )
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

fn degrade_response_images(block: &mut MessageContentBlock, note: &str) {
    let MessageContentBlock::ToolResponse(response) = block else {
        return;
    };
    let Ok(result) = &mut response.tool_result else {
        return;
    };
    let mut noted = false;
    result.content.retain_mut(|item| {
        if !matches!(item, ContentBlock::Image(_)) {
            return true;
        }
        if noted {
            return false;
        }
        *item = ContentBlock::text(note);
        noted = true;
        true
    });
}

fn arguments(call: &ToolRequest) -> Value {
    Value::Object(
        call.tool_call
            .as_ref()
            .ok()
            .and_then(|p| p.arguments.clone())
            .unwrap_or_default(),
    )
}

fn child_outcome<T>(
    outcome: patina_store::ledger::Outcome<T>,
    success: impl FnOnce(T) -> DispatchOutcome,
) -> Result<DispatchOutcome, RunError> {
    use patina_store::ledger::{Dimension, Outcome};
    let reason = match outcome {
        Outcome::Applied(value) | Outcome::Replayed(value) => return Ok(success(value)),
        Outcome::FenceLost => return Err(RunError::FenceLost),
        Outcome::Overflow => return Err(RunError::Store),
        Outcome::Stopped => "The execution has stopped.",
        Outcome::Busy => "Child execution capacity is busy.",
        Outcome::NotFound => "The child agent, group or saved answer is unavailable.",
        Outcome::UnpricedModel => {
            "The API key model has no operator or catalog price for USD budget enforcement."
        }
        Outcome::Unavailable | Outcome::Unconfigured => "Child execution is unavailable.",
        Outcome::Conflict => "This group key already names a different split.",
        Outcome::InvalidLimits => "Invalid child limits or answer byte offset.",
        Outcome::AllowanceExhausted => "The execution allowance is exhausted.",
        Outcome::AllocationExceeded(Dimension::Children) => {
            "The child limit here would be exceeded."
        }
        Outcome::AllocationExceeded(Dimension::Descendants) => {
            "The descendant limit in this branch would be exceeded."
        }
        Outcome::AllocationExceeded(Dimension::Usd) => "The root USD ceiling has been reached.",
        Outcome::AllocationExceeded(Dimension::ApplicationBudget) => {
            "The application monthly USD budget has been reached."
        }
        Outcome::AllocationExceeded(_) => "The split would exceed an execution limit.",
        Outcome::DepthExceeded => "The split would exceed the depth limit.",
        Outcome::AuthorityExceeded => "Child execution is outside the permitted authority.",
        Outcome::CallCycle => "The child agent repeats an ancestor.",
    };
    Ok(DispatchOutcome::RejectedWithMessage(reason.into()))
}

fn child_result(value: &Value) -> DispatchOutcome {
    DispatchOutcome::Succeeded(patina_tools::ToolOutput::text(value.to_string(), None))
}

impl AgentRun<'_> {
    async fn children(&self, invocation: &Invocation<'_>) -> Result<DispatchOutcome, RunError> {
        use patina_store::ledger::splits;
        use patina_tools::children::{Action, parse};
        let Some(action) = parse(&invocation.input) else {
            return Ok(DispatchOutcome::RejectedWithMessage(
                "Invalid children action, fields or byte limits.".into(),
            ));
        };
        let fence = self.run.fence;
        match action {
            Action::Split { key, tasks } => {
                let selectors: Option<Vec<_>> = tasks
                    .iter()
                    .map(|task| {
                        self.run
                            .child_agents
                            .iter()
                            .find(|a| a.name == task.agent)
                            .map(patina_contracts::v1::ChildAgent::selector)
                    })
                    .collect();
                let Some(selectors) = selectors else {
                    return Ok(DispatchOutcome::RejectedWithMessage(
                        "Unknown child agent name.".into(),
                    ));
                };
                let batch: Vec<_> = tasks
                    .iter()
                    .zip(&selectors)
                    .map(|(t, selector)| splits::SplitTask {
                        agent: &t.agent,
                        selector,
                        input: &t.task,
                    })
                    .collect();
                child_outcome(splits::split(self.pool, fence, &key, &batch).await?, |g| {
                    child_result(&json!({"key":g.key,"children":g.children.len()}))
                })
            }
            Action::Wait { key, mode } => child_outcome(
                splits::join_by_key(self.pool, fence, &key).await?,
                |join| match join {
                    splits::Join::Empty(value) => child_result(&value),
                    splits::Join::Pending(group_id) => {
                        DispatchOutcome::Parked(Box::new(ParkedCall::Children { group_id, mode }))
                    }
                },
            ),
            Action::Read { key, index, offset } => {
                child_outcome(
                    splits::read(self.pool, fence, &key, index, offset).await?,
                    |page| {
                        // Escape-heavy text can exceed the budget even on an 8 KiB page.
                        let mut len = page.text.len();
                        loop {
                            let end = offset + len;
                            let value = json!({"key":key,"index":index,"text":&page.text[..len],"bytes":page.bytes,"nextOffset":(end<page.bytes).then_some(end)});
                            let text = value.to_string();
                            if text.len() <= invocation.output_limit {
                                return DispatchOutcome::Succeeded(patina_tools::ToolOutput::text(
                                    text, None,
                                ));
                            }
                            len = page.text.floor_char_boundary(len / 2);
                            if len == 0 {
                                return DispatchOutcome::RejectedWithMessage(
                                    CONTEXT_REJECTION.into(),
                                );
                            }
                        }
                    },
                )
            }
        }
    }
}

fn view(outcome: DispatchOutcome) -> ResultView {
    let status = outcome.outcome();
    let mut result = match outcome {
        DispatchOutcome::Succeeded(output) => ResultView {
            outcome: status,
            model: output.model,
            public: Some(output.public_summary.unwrap_or_else(|| MASKED.to_owned())),
            images: output.images,
        },
        DispatchOutcome::Failed(output) => ResultView {
            outcome: status,
            model: output.model,
            public: Some(output.public_summary.unwrap_or_else(|| MASKED.to_owned())),
            images: Vec::new(),
        },
        DispatchOutcome::InvalidOutput => ResultView {
            outcome: status,
            model: "Invalid gateway result.".into(),
            public: None,
            images: Vec::new(),
        },
        DispatchOutcome::Rejected => ResultView::rejected(PERMISSION_DENIED),
        DispatchOutcome::RejectedWithMessage(message) => ResultView::rejected(&message),
        DispatchOutcome::Uncertain | DispatchOutcome::Parked(_) => ResultView {
            outcome: status,
            model: "The operation may have taken effect. Its outcome is unknown.".to_owned(),
            public: None,
            images: Vec::new(),
        },
    };
    // PostgreSQL jsonb cannot represent a literal NUL in a JSON string.
    replace_nul(&mut result.model);
    if let Some(public) = &mut result.public {
        replace_nul(public);
    }
    result
}

fn replace_nul(text: &mut String) {
    if text.contains('\0') {
        *text = text.replace('\0', "\u{fffd}");
    }
}

enum Completion {
    Delegate(Uuid, Value, Value),
    Resumed(Option<Uuid>, Value),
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

impl AgentRun<'_> {
    /// A gateway step has no model turn, provider history, skills or sandbox.
    pub(crate) async fn execute_gateway(
        &self,
        gateway: Option<&crate::gateway::GatewayTools<'_>>,
    ) -> Result<patina_store::execution::Finished, RunError> {
        use patina_contracts::v1::{FailureCode, RunResult};
        use patina_store::execution::Finished;
        let changed = || {
            RunError::Failed(super::failure(
                FailureCode::ToolContractChanged,
                "The gateway tool contract changed.",
            ))
        };
        let gateway = gateway.ok_or_else(changed)?;
        let target = &self.run.input["target"];
        let name = gateway
            .direct_name(&target["contract"])
            .await?
            .ok_or_else(changed)?;
        let args = &self.run.input["arguments"];
        let catalog = gateway.catalog()?;
        let definition = catalog
            .get(name)
            .filter(|d| d.accepts(args))
            .ok_or_else(changed)?;
        let limit = target["maxOutputBytes"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(RunError::Store)?;
        let dispatcher = crate::gateway::RunTools {
            gateway: Some(gateway),
            external: None,
            platform: None,
            reporting: None,
            workspace: None,
            skills: None,
            delivery: None,
        };
        let resume = if self.run.resumed {
            patina_store::mcp_tasks::take_resume(self.pool, self.run.fence).await?
        } else {
            None
        };
        let id = resume
            .as_ref()
            .map_or_else(Uuid::now_v7, |r| r.tool_call_id);
        let context = DispatchContext::new(&self.cancellation)
            .with_workflow_output(
                limit,
                self.run
                    .output_schema
                    .as_ref()
                    .and_then(Value::as_object)
                    .ok_or(RunError::Store)?,
            )
            .with_tool_call_id(id);
        self.tool_started(id, None, Some(definition), args.clone())
            .await?;
        let outcome = if let Some(resume) = resume {
            dispatcher
                .resume(name, args, &resume.outcome, resume.operation_id, &context)
                .await
        } else {
            let event = json!({"toolCallId":id,"name":name,"input":MASKED});
            match self.request_tool(id, false, false, &event).await? {
                LeaseState::Active => dispatcher.dispatch(name, args, &context).await,
                LeaseState::FenceLost => return Err(RunError::FenceLost),
                LeaseState::CancelRequested => return Err(RunError::Cancelled),
            }
        };
        if let DispatchOutcome::Parked(call) = outcome {
            return Err(RunError::Park(Box::new(super::PendingPark {
                tool_call_id: id,
                call,
                checkpoint: json!({"target":"gateway","toolCallId":id}).to_string(),
            })));
        }
        let invalid = matches!(outcome, DispatchOutcome::InvalidOutput);
        // Direct results have their own validated byte limit and never enter model history.
        let mut result = view(outcome);
        let text = std::mem::take(&mut result.model);
        let payload = result.completion(id, Some(definition));
        result.model = text;
        self.record_completion(id, Some(definition), false, &result, &payload)
            .await?;
        let text = result.model;
        if invalid {
            return Err(RunError::Failed(super::failure(
                FailureCode::InvalidToolOutput,
                "Invalid gateway result.",
            )));
        }
        if !matches!(result.outcome, ToolOutcome::Succeeded) {
            return Err(RunError::Failed(super::failure(
                FailureCode::ToolGatewayUnavailable,
                "The gateway operation did not succeed.",
            )));
        }
        Ok(Finished::Succeeded(RunResult::Text {
            text,
            citations: Vec::new(),
        }))
    }
}

impl AgentRun<'_> {
    async fn team_file(&self, file: &patina_store::teams::File) -> Result<String, &'static str> {
        use sha2::{Digest, Sha256};
        let objects = self.objects.ok_or("File storage unavailable.")?;
        let bytes = objects
            .get(&file.key)
            .await
            .ok()
            .flatten()
            .ok_or("File unavailable.")?;
        if Sha256::digest(&bytes)[..] != file.digest
            || !file
                .current(self.pool)
                .await
                .map_err(|_| "File unavailable.")?
        {
            return Err("File changed.");
        }
        String::from_utf8(bytes.to_vec()).map_err(|_| "Only UTF-8 files can be presented.")
    }
}
