//! Answering what an external MCP server asks the end user during a tool call. Each round
//! ends the session that asked; the next one starts only after the end user has answered,
//! the run's permissions are read again and a slot is free, so nothing is held while a person
//! decides.

use super::{ExternalTool, ExternalTools, ToolKind, credential_deadline, finish, limit_size};
use crate::gateway::{gateway_failure, progress, tasks::TaskOutcome};
use patina_tools::{
    DispatchContext, DispatchOutcome, InputResult, InputWait, ParkedCall,
    mcp::{self, CallRound, Continuation, GatewayError, InputRequired},
};
use serde_json::Value;
use tokio::time::timeout_at;
use uuid::Uuid;

impl ExternalTools<'_> {
    pub(crate) async fn approved(
        &self,
        name: &str,
        input: &Value,
        context: &DispatchContext<'_>,
        workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
        pending: Option<patina_store::gateway::writes::PendingWrite>,
    ) -> DispatchOutcome {
        let Some(tool) = self
            .tools
            .get(name)
            .filter(|tool| tool.kind == ToolKind::Write)
        else {
            return DispatchOutcome::Rejected;
        };
        let Some(limit) = self.limits.get(&tool.server) else {
            return DispatchOutcome::Rejected;
        };
        self.dispatch_write(tool, input, context, workspace, limit, pending)
            .await
    }

    pub(super) async fn advance(
        &self,
        tool: &ExternalTool,
        input: &Value,
        binding: (Option<Uuid>, Option<i32>),
        response_limit: usize,
        mut round: i16,
        mut response: CallRound,
    ) -> Result<(i16, CallRound), GatewayError> {
        while let CallRound::InputRequired(asked) = &response {
            if round > 4 {
                return Err(GatewayError::Limit);
            }
            if !asked.requests.is_empty() {
                break;
            }
            let continuation = Continuation {
                answers: std::collections::BTreeMap::new(),
                state: asked.state.clone(),
            };
            response = self
                .answer(tool, input, binding, response_limit, &continuation)
                .await?;
            round += 1;
        }
        Ok((round, response))
    }

    pub(super) fn ask(
        tool: &ExternalTool,
        grant: Option<i32>,
        round: i16,
        asked: InputRequired,
        operation: Option<Uuid>,
    ) -> Box<ParkedCall> {
        Box::new(ParkedCall::Input(InputWait::Elicitation {
            server: tool.server,
            grant,
            definition: tool.definition.sha256(),
            round,
            asked,
            operation,
        }))
    }
    pub(crate) async fn continue_input(
        &self,
        name: &str,
        input: &Value,
        result: InputResult,
        operation: Option<Uuid>,
        context: &DispatchContext<'_>,
        workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
    ) -> DispatchOutcome {
        let InputResult::Elicitation {
            server,
            grant,
            definition,
            round,
            state,
            answers,
        } = result
        else {
            return DispatchOutcome::Rejected;
        };
        let Some(tool) = self.tools.get(name).filter(|tool| {
            tool.server == server
                && tool.definition.sha256() == definition
                && (tool.kind == ToolKind::Write) == operation.is_some()
        }) else {
            return if operation.is_some() {
                DispatchOutcome::Uncertain
            } else {
                DispatchOutcome::Rejected
            };
        };
        let response_limit = mcp::RESULT_BYTES
            + if workspace.is_some() {
                patina_execution::MAX_RUN_RESULT_BYTES
            } else {
                0
            };
        let response = async {
            let response = self
                .answer(
                    tool,
                    input,
                    (context.tool_call_id(), grant),
                    response_limit,
                    &Continuation { answers, state },
                )
                .await?;
            self.advance(
                tool,
                input,
                (context.tool_call_id(), grant),
                response_limit,
                round + 1,
                response,
            )
            .await
        }
        .await;
        self.record(tool.server, response.as_ref().err());
        let result = match response {
            Ok((_, CallRound::Complete(result))) => TaskOutcome::Completed { result },
            Ok((next_round, CallRound::InputRequired(asked))) => {
                return DispatchOutcome::Parked(Self::ask(
                    tool, grant, next_round, asked, operation,
                ));
            }
            Err(error) if operation.is_none() => return gateway_failure(&error),
            _ if operation.is_some() => return DispatchOutcome::Uncertain,
            _ => return gateway_failure(&GatewayError::Protocol),
        };
        let Ok(outcome) = serde_json::to_string(&result) else {
            return DispatchOutcome::Uncertain;
        };
        self.resumed(name, &outcome, operation, context, workspace)
            .await
    }
    /// Sends one answered round on a fresh session, after reading the run's permissions again.
    async fn answer(
        &self,
        tool: &ExternalTool,
        input: &Value,
        (tool_call, grant): (Option<Uuid>, Option<i32>),
        response_limit: usize,
        continuation: &Continuation,
    ) -> Result<CallRound, GatewayError> {
        let (server, credential) = self.authorize(tool).await?;
        if !server.asks
            || (tool.kind == ToolKind::Write && !server.writes)
            || server.grant_generation != grant
        {
            return Err(GatewayError::Policy);
        }
        let limit = self.limits.get(&tool.server).ok_or(GatewayError::Policy)?;
        limit.resize(limit_size(&server));
        let expires = credential_deadline(
            credential.expires_at,
            crate::gateway::call_deadline(self.deadline, self.timeout),
        );
        let slot = self
            .acquire(tool.server, limit, expires)
            .await
            .map_err(|_| GatewayError::Policy)?;
        let mut session = (self.connect)(&server.url, credential.as_session_auth())
            .await
            .map_err(|_| GatewayError::Policy)?;
        self.lists
            .watch(&session, self.run.application_id, tool.server);
        session.hold_until_closed(slot);
        session.answer_elicitation();
        let updates = session.progress();
        let result = timeout_at(expires, async {
            session
                .initialize()
                .await
                .map_err(|_| GatewayError::Policy)?;
            let server = self.allowed(tool).await?;
            if !server.asks
                || (tool.kind == ToolKind::Write && !server.writes)
                || server.grant_generation != grant
            {
                return Err(GatewayError::Policy);
            }
            progress::report(
                self.pool,
                self.run,
                tool_call,
                updates,
                session.call_round(
                    &tool.original_name,
                    input,
                    Value::Null,
                    response_limit,
                    Some(continuation),
                ),
            )
            .await
        })
        .await
        .map_err(|_| GatewayError::Transport)
        .flatten();
        finish(session, tool.server).await;
        result
    }
}
