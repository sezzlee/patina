use oi_kit_provider_types::conversation::message::{Message, ToolRequest};
use patina_contracts::v1::ToolOutcome;
use patina_store::execution::{
    BoxMutationEvent, LeaseState, ToolDispatch, append_box_mutation_event, append_rejected_tool,
    append_run_event,
};
use patina_store::run_steps::StepKind;
use patina_tools::box_tools::{
    BASH, EDIT, GLOB, GREP, JOB_STATUS, JOB_STOP, JOB_WAIT, READ, WRITE,
};
use patina_tools::mcp::discovery::{SEARCH, Source};
use patina_tools::{
    Catalog, Definition, DispatchContext, DispatchOutcome, Dispatcher, MASKED, ParkedCall,
};
use serde_json::{Value, json};
use std::sync::atomic::Ordering;
use tokio::time::timeout;
use uuid::Uuid;

use super::admission::Invocation;
use super::results::{ResultView, view};
use super::{AgentRun, CANCELLED, Called, Completion, PERMISSION_DENIED, Progress, RunError};
use crate::agent::SANDBOX_LOST;

pub(super) fn tool_request(event_id: Uuid, definition: Option<&Definition>) -> Value {
    let budget = definition.map(Definition::budget);
    json!({
        "toolCallId": event_id,
        "name": definition.map_or("unknown_tool", Definition::name),
        "input": budget.map_or_else(|| MASKED.to_owned(), |budget| budget.event_text(MASKED)),
    })
}

impl AgentRun<'_> {
    #[expect(
        clippy::too_many_arguments,
        reason = "A resumed call keeps its original event identity"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "All deferred tools share one fenced dispatch and completion sequence."
    )]
    pub(super) async fn tool_call(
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
        if let Ok(call) = &invocation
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
        let dispatch = if mutation {
            ToolDispatch::Mutation
        } else if definition.is_some_and(Definition::mutates) {
            ToolDispatch::Rejected
        } else {
            ToolDispatch::ReadOnly
        };
        let state = self
            .request_tool(event_id, existing.is_some(), dispatch, &request)
            .await?;
        let mut cancelled =
            matches!(state, LeaseState::CancelRequested) || self.cancellation.is_cancelled();
        let mut native_sample = None;
        let mut job = None;
        if !cancelled && invocation.is_ok() {
            progress.started(index);
        }
        let result = match state {
            LeaseState::FenceLost => return Err(RunError::FenceLost),
            LeaseState::CancelRequested => ResultView::rejected(CANCELLED),
            LeaseState::Active if cancelled => ResultView::rejected(CANCELLED),
            LeaseState::Active => match invocation {
                Ok(invocation)
                    if dispatcher.permits(name, &invocation.input)
                        && (matches!(name, JOB_STATUS | JOB_WAIT | JOB_STOP)
                            || (name == BASH && invocation.input["run_in_background"] == true)) =>
                {
                    let (outcome, number) = Box::pin(self.job_call(
                        event_id,
                        name,
                        &invocation.input,
                        invocation.output_limit,
                    ))
                    .await?;
                    job = mutation.then_some(patina_store::execution::jobs::JobCall {
                        id: event_id,
                        started: number,
                    });
                    native_sample = Some(false);
                    view(outcome)
                }
                Ok(invocation) if name == "resources" => {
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
                    let (outcome, sample, started) = self
                        .dispatch_tool(event_id, invocation, dispatcher, None)
                        .await;
                    if let Some(number) = started {
                        job = Some(patina_store::execution::jobs::JobCall {
                            id: event_id,
                            started: Some(number),
                        });
                    }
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
            && job.is_none()
            && matches!(name, BASH | WRITE | EDIT)
            && !matches!(
                result.outcome,
                ToolOutcome::Rejected | ToolOutcome::Uncertain
            )
        {
            let job_running = self.box_mutation.open_jobs.load(Ordering::Acquire);
            self.checkpoint_workspace(job_running).await?;
        }
        if (existing.is_some() || job.is_some())
            && !matches!(result.outcome, ToolOutcome::Uncertain)
        {
            self.tool_finished(event_id, &result.outcome, &result.model, &result.images)
                .await?;
            return Ok(Called::WithCompletion(
                progress.received.remove(&index).ok_or(RunError::Store)?,
                Completion::Resumed(existing, payload, job),
            ));
        }
        self.record_completion(event_id, definition, mutation, result, &payload)
            .await?;
        Ok(Called::Done(
            progress.received.remove(&index).ok_or(RunError::Store)?,
        ))
    }

    pub(super) async fn request_tool(
        &self,
        event_id: Uuid,
        resumed: bool,
        dispatch: ToolDispatch,
        request: &Value,
    ) -> Result<LeaseState, RunError> {
        Ok(if resumed {
            patina_store::execution::begin_resumed_box_call(
                self.pool,
                self.run.fence,
                event_id,
                dispatch,
            )
            .await?
        } else if dispatch == ToolDispatch::Mutation {
            append_box_mutation_event(
                self.pool,
                self.run.fence,
                event_id,
                BoxMutationEvent::Requested,
                request,
            )
            .await?
        } else if dispatch == ToolDispatch::Rejected {
            append_rejected_tool(self.pool, self.run.fence, request).await?
        } else {
            append_run_event(self.pool, self.run.fence, "tool.requested", request).await?
        })
    }

    pub(super) async fn complete_tool_call(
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

    pub(super) async fn record_completion(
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

    pub(super) async fn dispatch_tool(
        &self,
        event_id: Uuid,
        invocation: Invocation<'_>,
        dispatcher: &impl Dispatcher,
        parent_call: Option<&str>,
    ) -> (Option<DispatchOutcome>, Option<bool>, Option<i32>) {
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
        let dispatch = async {
            if invocation.name == BASH
                && parent_call.is_none()
                && invocation.input.get("timeout_ms").is_none()
                && self.box_mutation.tools.is_some()
            {
                return Box::pin(self.foreground(&invocation.input, &context)).await;
            }
            (
                dispatcher
                    .dispatch(invocation.name, &invocation.input, &context)
                    .await,
                None,
            )
        };
        tokio::pin!(dispatch);
        let (outcome, started) = tokio::select! {
            biased;
            () = self.cancellation.cancelled() => match timeout(self.tool_cancel_grace, dispatch).await {
                Ok(outcome) => outcome,
                Err(_) if context.was_sent() => (DispatchOutcome::Uncertain,None),
                Err(_) => return (None,None,None),
            },
            outcome = &mut dispatch => outcome,
        };
        self.box_mutation.settle(&outcome);
        (
            Some(outcome),
            (native && context.was_sent()).then_some(trivial),
            started,
        )
    }
}

pub(super) fn arguments(call: &ToolRequest) -> Value {
    Value::Object(
        call.tool_call
            .as_ref()
            .ok()
            .and_then(|p| p.arguments.clone())
            .unwrap_or_default(),
    )
}
