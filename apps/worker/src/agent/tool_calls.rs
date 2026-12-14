use patina_tools::box_tools::{BASH, EDIT, GLOB, GREP, READ, WRITE};
use std::collections::{HashMap, HashSet};

use oi_kit_provider_types::conversation::message::{Message, MessageContentBlock, ToolRequest};
use patina_contracts::v1::ToolOutcome;
use patina_store::execution::{BoxMutationEvent, append_box_mutation_event};
use patina_store::run_steps::StepKind;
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
    pub(super) replay: &'a mut HashMap<usize, MessageContentBlock>,
    pub(super) parent: super::delegation::Parent<'a>,
    pub(super) next_input_budget: usize,
    pub(super) current_start: usize,
    pub(super) context: context::Request<'a>,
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
            return Err("Invalid tool input.");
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
        let minimum = self
            .dispatcher
            .min_output_bytes()
            .or(matches!(
                invocation.name,
                patina_tools::delegate::NAME | patina_tools::ask_user::NAME
            )
            .then_some(128))
            .ok_or(CONTEXT_REJECTION)?;
        let remaining = budget
            .checked_sub(minimum.saturating_mul(6))
            .ok_or(CONTEXT_REJECTION)?;
        let prepared = request.prepare(remaining).map_err(|_| CONTEXT_REJECTION)?;
        Ok(maximum.min(budget.saturating_sub(prepared.estimated_tokens) / 6))
    }

    fn place_response(
        &self,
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

impl AgentRun<'_> {
    pub(super) async fn complete_tool_turn<D: Dispatcher>(
        &self,
        messages: &mut Vec<Message>,
        turn: &mut ToolTurn<'_, D>,
    ) -> Result<Option<Pending>, RunError> {
        let Some(assistant) = messages.last() else {
            return Err(RunError::Store);
        };
        let calls: Vec<_> = assistant
            .content
            .iter()
            .filter_map(|block| match block {
                MessageContentBlock::ToolRequest(call) => Some(call.clone()),
                _ => None,
            })
            .collect();
        let mut response = Message::user();
        response.content.extend(
            calls
                .iter()
                .map(|call| ResultView::rejected(CONTEXT_REJECTION).into_response(&call.id)),
        );
        let response_index = messages.len();
        messages.push(response);
        self.run_tool_calls(messages, turn, response_index, 0, None)
            .await
    }

    /// Fills the slot of a call that parked on a task from what the task produced, then runs the
    /// calls after it.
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
            .and_then(|assistant| {
                assistant
                    .content
                    .iter()
                    .filter_map(|block| match block {
                        MessageContentBlock::ToolRequest(call) => Some(call.clone()),
                        _ => None,
                    })
                    .nth(parked.index)
            })
            .ok_or(RunError::Store)?;
        if let Some(block) = turn.replay.remove(&parked.index) {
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
        let admitted = ToolTurn::<D>::admit(self, turn.catalog, &call, true, Some(parked)).await;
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
        if let DispatchOutcome::Parked(call) = outcome {
            return Ok(Some(Pending {
                at: parked.clone(),
                call,
            }));
        }
        let view = view(outcome);
        let result = self
            .complete_tool_call(parked.event_id, definition, false, view)
            .await?;
        if matches!(result.outcome, ToolOutcome::Uncertain) {
            return Err(RunError::BoxMutationUncertain);
        }
        turn.place_response(
            messages,
            parked.response_index,
            parked.index,
            &call.id,
            result,
        )?;
        self.record_tool_result(messages, parked.response_index, parked.index, None, None)
            .await?;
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
        let Some(assistant) = response_index
            .checked_sub(1)
            .and_then(|at| messages.get(at))
        else {
            return Err(RunError::Store);
        };
        let calls: Vec<_> = assistant
            .content
            .iter()
            .filter_map(|block| match block {
                MessageContentBlock::ToolRequest(call) => Some(call.clone()),
                _ => None,
            })
            .collect();
        for (index, call) in calls.iter().enumerate().skip(start) {
            self.check_handover()?;
            if self.cancellation.is_cancelled() {
                return Err(RunError::Cancelled);
            }
            let name = call
                .tool_call
                .as_ref()
                .map_or("", |params| params.name.as_ref());
            let existing = resumed.take();
            let fresh = existing.is_some() || turn.seen.insert(call.id.clone());
            if let Some(block) = turn.replay.remove(&index) {
                let slot = messages
                    .get_mut(response_index)
                    .and_then(|message| message.content.get_mut(index))
                    .ok_or(RunError::Store)?;
                *slot = block;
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
                    definition,
                    invocation,
                    turn.dispatcher,
                    &mut turn.parent,
                    &messages[..response_index - 1],
                    existing,
                )
                .await?
            {
                Called::Done(result) => (result, None),
                Called::Resumed(id, result, event) => (result, Some((id, event))),
                Called::Parked(event_id, parked) => {
                    return Ok(Some(Pending {
                        at: Parked {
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
        completion: Option<(Uuid, Value)>,
    ) -> Result<(), RunError> {
        let block = messages
            .get(response_index)
            .and_then(|message| message.content.get(index))
            .ok_or(RunError::Store)?;
        let result = super::ledger::ToolResultRef { index, block };
        if let Some((event_id, event)) = completion {
            let payload = serde_json::to_value(result).map_err(|_| RunError::Store)?;
            return super::ledger::step_outcome(
                &patina_store::execution::complete_resumed_box_call(
                    self.pool,
                    self.run.fence,
                    event_id,
                    &event,
                    &payload,
                )
                .await?,
            );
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
    async fn tool_call(
        &self,
        registry: &Catalog,
        definition: Option<&Definition>,
        invocation: Result<Invocation<'_>, &'static str>,
        dispatcher: &impl Dispatcher,
        parent: &mut super::delegation::Parent<'_>,
        prior: &[Message],
        existing: Option<Uuid>,
    ) -> Result<Called, RunError> {
        let event_id = existing.unwrap_or_else(Uuid::now_v7);
        let name = definition.map_or("unknown_tool", Definition::name);
        let budget = definition.map(Definition::budget);
        let request = json!({
            "toolCallId": event_id,
            "name": name,
            "input": budget.map_or_else(|| MASKED.to_owned(), |budget| budget.event_text(MASKED)),
        });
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
        let result = match state {
            LeaseState::FenceLost => return Err(RunError::FenceLost),
            LeaseState::CancelRequested => ResultView::rejected(CANCELLED),
            LeaseState::Active if self.cancellation.is_cancelled() => {
                ResultView::rejected(CANCELLED)
            }
            LeaseState::Active => match invocation {
                Ok(invocation) if name == patina_tools::delegate::NAME => {
                    let answer = Box::pin(self.delegate(
                        parent,
                        (event_id, invocation.call_id),
                        &invocation.input,
                        prior,
                        invocation.output_limit,
                    ))
                    .await?;
                    ResultView {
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
                Ok(invocation) if name == SEARCH => view(
                    self.search(registry, &invocation.input, invocation.output_limit)
                        .await,
                ),
                Ok(invocation) if dispatcher.permits(name, &invocation.input) => {
                    match self
                        .dispatch_tool(event_id, invocation, dispatcher, None)
                        .await
                    {
                        DispatchOutcome::Parked(parked) => {
                            return Ok(Called::Parked(event_id, parked));
                        }
                        outcome => view(outcome),
                    }
                }
                Ok(_) => ResultView::rejected(PERMISSION_DENIED),
                Err(reason) => ResultView::rejected(reason),
            },
        };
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
            let mut result = result;
            let event = result.completion(event_id, definition);
            return Ok(Called::Resumed(event_id, result, event));
        }
        self.complete_tool_call(event_id, definition, mutation, result)
            .await
            .map(Called::Done)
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
        // A started call may settle during cancellation, while this worker still owns the fence.
        let state = if mutation {
            append_box_mutation_event(
                self.pool,
                self.run.fence,
                event_id,
                BoxMutationEvent::Completed {
                    uncertain: matches!(result.outcome, ToolOutcome::Uncertain),
                },
                &payload,
            )
            .await?
        } else {
            append_run_event(self.pool, self.run.fence, "tool.completed", &payload).await?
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
                if self.run.box_tools.allows_reads()
                    && matches!(result.outcome, ToolOutcome::Uncertain) =>
            {
                if self.cancellation.is_cancelled() {
                    return Err(RunError::Cancelled);
                }
                Err(RunError::sandbox_stopped(false, SANDBOX_LOST))
            }
            LeaseState::Active if !self.cancellation.is_cancelled() => Ok(result),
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
        parent_call: &str,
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
            let result =
                match ToolTurn::<D>::admit(self, catalog, call, seen.insert(call.id.clone()), None)
                    .await
                {
                    Ok(invocation) if invocation.name == SEARCH => view(
                        self.search(catalog, &invocation.input, invocation.output_limit)
                            .await,
                    ),
                    Ok(invocation) if dispatcher.permits(invocation.name, &invocation.input) => {
                        let limit = invocation.definition.budget();
                        let mut result = view(
                            self.dispatch_tool(
                                Uuid::now_v7(),
                                invocation,
                                dispatcher,
                                Some(parent_call),
                            )
                            .await,
                        );
                        result.model = limit.model_text(&result.model);
                        result
                    }
                    Ok(_) => ResultView::rejected(PERMISSION_DENIED),
                    Err(reason) => ResultView::rejected(reason),
                };
            response.content.push(result.into_response(&call.id));
        }
        Ok(response)
    }

    async fn dispatch_tool(
        &self,
        event_id: Uuid,
        invocation: Invocation<'_>,
        dispatcher: &impl Dispatcher,
        parent_call: Option<&str>,
    ) -> DispatchOutcome {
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
                Err(_) => return DispatchOutcome::RejectedWithMessage(CANCELLED.to_owned()),
            },
            outcome = &mut dispatch => outcome,
        };
        self.box_mutation.settle(&outcome);
        if native
            && context.was_sent()
            && patina_store::box_capacity::record_operation(self.pool, self.run.fence, trivial)
                .await
                .is_err()
        {
            tracing::warn!("sandbox usage sample unavailable");
        }
        outcome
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

enum Called {
    Resumed(Uuid, ResultView, Value),
    Done(ResultView),
    Parked(Uuid, Box<ParkedCall>),
}

/// Where in the turn a call parked on a task.
#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Parked {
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
