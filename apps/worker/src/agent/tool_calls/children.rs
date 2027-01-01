use std::collections::HashSet;

use oi_kit_provider_types::conversation::message::{Message, ToolRequest};
use patina_store::execution::LeaseState;
use patina_tools::mcp::discovery::SEARCH;
use patina_tools::{Catalog, DispatchOutcome, Dispatcher, ParkedCall};
use serde_json::{Value, json};
use uuid::Uuid;

use super::admission::Invocation;
use super::invocation::{arguments, tool_request};
use super::results::{ResultView, view};
use super::{
    AgentRun, CANCELLED, CONTEXT_REJECTION, PERMISSION_DENIED, RunError, ToolTurn, context,
    placeholder, response_slot, tool_requests,
};

impl AgentRun<'_> {
    pub(super) async fn team_assignments<D: Dispatcher>(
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
                .request_tool(
                    event,
                    false,
                    patina_store::execution::ToolDispatch::ReadOnly,
                    &tool_request(event, definition),
                )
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

    pub(in crate::agent) async fn child_tools<D: Dispatcher>(
        &self,
        catalog: &Catalog,
        dispatcher: &D,
        request: context::Request<'_>,
        budget: usize,
        seen: &mut HashSet<String>,
        child: &mut super::delegation::Child<'_>,
    ) -> Result<Message, RunError> {
        let assistant = request.prefix.last().ok_or(RunError::Store)?;
        let mut response = Message::user();
        response
            .content
            .extend(tool_requests(assistant).map(placeholder));
        for (index, call) in tool_requests(assistant).enumerate() {
            self.check_handover()?;
            if self.cancellation.is_cancelled() {
                return Err(RunError::Cancelled);
            }
            let fresh = seen.insert(call.id.clone());
            if let Some(saved) = child.restore()? {
                response.content[index] = saved;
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
            let admitted = admitted.and_then(|mut invocation| {
                let next = context::Request {
                    current: std::slice::from_ref(&response),
                    ..request
                };
                invocation.output_limit =
                    ToolTurn::output_limit(dispatcher, &invocation, next, budget)?;
                Ok(invocation)
            });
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
                    let (outcome, sample, _) = self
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
            response.content[index] = block;
        }
        Ok(response)
    }

    pub(super) async fn children(
        &self,
        invocation: &Invocation<'_>,
    ) -> Result<DispatchOutcome, RunError> {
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

    pub(super) async fn team_file(
        &self,
        file: &patina_store::teams::File,
    ) -> Result<String, &'static str> {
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
        Outcome::Unavailable | Outcome::GatewayUnavailable | Outcome::Unconfigured => {
            "Child execution is unavailable."
        }
        Outcome::Conflict => "This group key already names a different split.",
        Outcome::InvalidLimits => "Invalid child limits or answer byte offset.",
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
