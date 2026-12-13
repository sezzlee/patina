//! Answering what an external MCP server asks the end user during a tool call. Each round
//! ends the session that asked; the next one starts only after the end user has answered,
//! the run's permissions are read again and a slot is free, so nothing is held while a person
//! decides.

use std::collections::BTreeMap;

use patina_store::gateway::mcp_inputs::{self, InputsState, Round};
use patina_tools::mcp::{
    self, CallRound, Continuation, ElicitationAnswer, Endpoint, GatewayError, InputRequired,
    Session,
};
use rmcp::model::CallToolResult;
use serde_json::Value;
use tokio::time::{Instant, sleep, timeout_at};
use uuid::Uuid;

use super::{ExternalTool, ExternalTools, ToolKind, credential_deadline, finish, limit_size};
use crate::gateway::progress;

/// Rounds of questions one tool call may ask before Router gives up on it.
const MAX_ROUNDS: i16 = 4;
// Each check locks the run, so a long wait for the end user backs off to a slower pace.
const FIRST_WAIT: std::time::Duration = std::time::Duration::from_millis(250);
const LONGEST_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

impl ExternalTools<'_> {
    /// Carries a call that answered `input_required` to its end: puts each round's requests
    /// to the end user, then retries the call with their answers and the server's state.
    ///
    /// `Policy` means the round was never sent, so the server did not run the tool past
    /// the point where it asked. Every round is sent with the connection grant `grant` the
    /// call began with: an end user who authorizes again in between may have chosen another
    /// upstream account, which the server's state and the answers do not belong to.
    pub(super) async fn continue_rounds(
        &self,
        tool: &ExternalTool,
        input: &Value,
        tool_call: Option<Uuid>,
        response_limit: usize,
        grant: Option<i32>,
        mut asked: InputRequired,
    ) -> Result<CallToolResult, GatewayError> {
        for round in 1..=MAX_ROUNDS {
            let answers = if asked.requests.is_empty() {
                BTreeMap::new()
            } else {
                let tool_call = tool_call.ok_or(GatewayError::Policy)?;
                self.ask(tool, tool_call, round, &asked).await?
            };
            let continuation = Continuation {
                answers,
                state: asked.state.take(),
            };
            match self
                .answer(
                    tool,
                    input,
                    (tool_call, grant),
                    response_limit,
                    &continuation,
                )
                .await?
            {
                CallRound::Complete(result) => return Ok(result),
                CallRound::Task(_) => return Err(GatewayError::Protocol),
                CallRound::InputRequired(next) => asked = next,
            }
        }
        Err(GatewayError::Limit)
    }

    async fn ask(
        &self,
        tool: &ExternalTool,
        tool_call: Uuid,
        round: i16,
        asked: &InputRequired,
    ) -> Result<BTreeMap<String, ElicitationAnswer>, GatewayError> {
        let ids = mcp_inputs::open(
            self.pool,
            self.run,
            Round {
                tool_call_id: tool_call,
                server_id: tool.server,
                round,
                requests: &asked.requests,
            },
        )
        .await
        .map_err(|_| GatewayError::Policy)?
        .ok_or(GatewayError::Policy)?;
        let mut wait = FIRST_WAIT;
        loop {
            match mcp_inputs::state(self.pool, self.run, &ids).await {
                Ok(InputsState::Waiting) => {
                    sleep(wait).await;
                    wait = (wait * 2).min(LONGEST_WAIT);
                }
                Ok(InputsState::Answered(answers)) => return Ok(answers.into_iter().collect()),
                Ok(InputsState::Closed) | Err(_) => return Err(GatewayError::Policy),
            }
        }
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
            self.deadline.min(Instant::now() + self.timeout),
        );
        let slot = self
            .acquire(tool.server, limit, expires)
            .await
            .map_err(|_| GatewayError::Policy)?;
        let mut session = Session::connect(
            Endpoint::External,
            &server.url,
            &credential.token,
            mcp::DISCOVERY_BYTES,
        )
        .await
        .map_err(|_| GatewayError::Policy)?;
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
