use patina_contracts::v1::ToolOutcome;
use patina_store::execution::{LeaseState, ToolDispatch};
use patina_tools::{DispatchContext, DispatchOutcome, Dispatcher, MASKED};
use serde_json::{Value, json};
use uuid::Uuid;

use super::results::view;
use super::{AgentRun, RunError};

impl AgentRun<'_> {
    /// A gateway step has no model turn, provider history, skills or sandbox.
    pub(crate) async fn execute_gateway(
        &self,
        gateway: Option<&crate::gateway::GatewayTools<'_>>,
    ) -> Result<patina_store::execution::Finished, RunError> {
        use patina_contracts::v1::{FailureCode, RunResult};
        use patina_store::execution::Finished;
        let changed = crate::gateway::contract_changed;
        let gateway = gateway.ok_or_else(changed)?;
        let target = &self.run.input["target"];
        let name = gateway
            .direct_name(&target["contract"])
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
            match self
                .request_tool(id, false, ToolDispatch::ReadOnly, &event)
                .await?
            {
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
        let rejected = matches!(outcome, DispatchOutcome::Rejected);
        let invalid = matches!(outcome, DispatchOutcome::InvalidOutput);
        // Direct results have their own validated byte limit and never enter model history.
        let mut result = view(outcome);
        let text = std::mem::take(&mut result.model);
        let payload = result.completion(id, Some(definition));
        result.model = text;
        self.record_completion(id, Some(definition), false, &result, &payload)
            .await?;
        let text = result.model;
        if rejected {
            return Err(changed());
        }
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
