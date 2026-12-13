use std::sync::atomic::{AtomicBool, Ordering};

use patina_contracts::v1::ApprovalOutcome;
use patina_execution::MAX_RUN_RESULT_BYTES;
use patina_store::gateway::{
    external_writes::{self, ExternalWrite, WriteRequest},
    writes::{self, ApprovalState, PendingWrite},
};
use patina_tools::{
    DispatchContext, DispatchOutcome,
    mcp::{self, CallRound, GatewayError, Session},
};
use rmcp::model::CallToolResult;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{Instant, sleep, timeout_at},
};

use super::{
    Called, ExternalLimit, ExternalTool, ExternalTools, credential_deadline, finish, fit_result,
    gateway_failure, limit_size,
};
use crate::gateway::{progress, writes::argument_preview};

const WAIT_POLL: std::time::Duration = std::time::Duration::from_millis(250);

struct ApprovedWrite<'a> {
    write: ExternalWrite<'a>,
    pending: PendingWrite,
    input: &'a Value,
    /// Set while the write may have reached the server; an error then is an unknown outcome.
    dispatched: AtomicBool,
}

impl ExternalTools<'_> {
    pub(super) async fn dispatch_write(
        &self,
        tool: &ExternalTool,
        input: &Value,
        context: &DispatchContext<'_>,
        workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
        limit: &ExternalLimit,
    ) -> DispatchOutcome {
        let Some(tool_call_id) = context.tool_call_id() else {
            return DispatchOutcome::RejectedWithMessage(
                "An external MCP write requires an active tool call.".into(),
            );
        };
        let Ok(arguments) = serde_json::to_vec(input) else {
            return DispatchOutcome::Rejected;
        };
        let write = ExternalWrite {
            server_id: tool.server,
            tool_call_id,
            tool_name: &tool.original_name,
            definition_sha256: tool.definition.sha256(),
            arguments_sha256: Sha256::digest(arguments).into(),
        };
        let summary = argument_preview(&tool.definition, input);
        let approved = tokio::select! {
            biased;
            () = context.cancellation().cancelled() => return DispatchOutcome::Rejected,
            result = timeout_at(self.deadline, self.wait_for_approval(write, &summary)) => result,
        };
        let pending = match approved {
            Ok(Ok(pending)) => pending,
            Ok(Err(message)) => return DispatchOutcome::RejectedWithMessage(message.into()),
            Err(_) => {
                return DispatchOutcome::RejectedWithMessage(
                    "External MCP write approval expired.".into(),
                );
            }
        };
        let call = ApprovedWrite {
            write,
            pending,
            input,
            dispatched: AtomicBool::new(false),
        };
        let deadline = self.deadline.min(Instant::now() + self.timeout);
        let send = async {
            let slot = self.acquire(tool.server, limit, deadline).await?;
            // Each round is held to the tool timeout; the end user's answers may take longer.
            let result = timeout_at(
                self.deadline,
                self.send_write(tool, &call, context, workspace.is_some(), slot),
            )
            .await
            .map_err(|_| GatewayError::Transport)?;
            if let Err(GatewayError::RateLimited(Some(retry))) = &result {
                self.cool_down(tool.server, *retry);
            }
            result
        };
        let result = tokio::select! {
            biased;
            () = context.cancellation().cancelled() => Err(GatewayError::Transport),
            result = Box::pin(send) => result,
        };
        match result {
            Ok(Called::Text(model)) => fit_result(model, context, workspace).await,
            Ok(Called::Parked(parked)) => DispatchOutcome::Parked(parked),
            Err(_) if call.dispatched.load(Ordering::Acquire) => DispatchOutcome::Uncertain,
            Err(error) => gateway_failure(&error),
        }
    }

    async fn wait_for_approval(
        &self,
        write: ExternalWrite<'_>,
        summary: &str,
    ) -> Result<PendingWrite, &'static str> {
        let pending = match external_writes::request_approval(self.pool, self.run, write, summary)
            .await
            .map_err(|_| "External MCP write approval could not be recorded.")?
        {
            WriteRequest::Allowed(pending) => return Ok(pending),
            WriteRequest::Asked(pending) => pending,
            WriteRequest::Refused => {
                return Err(
                    "External MCP writes need the operator's permission, approval forwarding and \
                     the end user's own active connection, and the end user must not have \
                     blocked the tool.",
                );
            }
        };
        loop {
            match external_writes::approval_state(self.pool, self.run, pending.approval_id).await {
                Ok(ApprovalState::Waiting) => sleep(WAIT_POLL).await,
                Ok(ApprovalState::Resolved(ApprovalOutcome::Approved)) => return Ok(pending),
                Ok(ApprovalState::Resolved(ApprovalOutcome::Declined)) => {
                    return Err("External MCP write approval was declined.");
                }
                Ok(ApprovalState::Resolved(ApprovalOutcome::Expired)) => {
                    return Err("External MCP write approval expired.");
                }
                Ok(ApprovalState::Closed) => {
                    return Err("External MCP write approval is no longer valid.");
                }
                Err(_) => return Err("External MCP write approval could not be checked."),
            }
        }
    }

    /// Authorizes before connecting, marks the write sent under the run's fence only after
    /// the handshake, and settles it only when the server's answer is known.
    async fn send_write(
        &self,
        tool: &ExternalTool,
        call: &ApprovedWrite<'_>,
        context: &DispatchContext<'_>,
        boxed: bool,
        slot: OwnedSemaphorePermit,
    ) -> Result<Called, GatewayError> {
        let (server, credential) = self.authorize(tool).await?;
        if !server.writes {
            return Err(GatewayError::Policy);
        }
        let limit = self.limits.get(&tool.server).ok_or(GatewayError::Policy)?;
        limit.resize(limit_size(&server));
        let expires = credential_deadline(credential.expires_at, Instant::now() + self.timeout);
        let mut session = (self.connect)(&server.url, &credential.token).await?;
        session.hold_until_closed(slot);
        if server.asks {
            session.answer_elicitation();
        }
        session.enable_tasks();
        let updates = session.progress();
        let response_limit = if boxed {
            MAX_RUN_RESULT_BYTES + mcp::RESULT_BYTES
        } else {
            mcp::RESULT_BYTES
        };
        let first = timeout_at(
            expires,
            self.send_on(
                &mut session,
                tool,
                call,
                context,
                (response_limit, server.grant_generation),
                updates,
            ),
        )
        .await
        .map_err(|_| GatewayError::Transport)
        .flatten();
        finish(session, tool.server).await;
        // Every round belongs to the one write that was approved and marked sent.
        let response = match first? {
            Ok(CallRound::Complete(result)) => Ok(result),
            Ok(CallRound::Task(task)) => {
                return Ok(Called::parked(
                    &server,
                    Some(call.pending.operation_id),
                    task,
                ));
            }
            Ok(CallRound::InputRequired(asked)) => {
                self.continue_rounds(
                    tool,
                    call.input,
                    Some(call.write.tool_call_id),
                    response_limit,
                    server.grant_generation,
                    asked,
                )
                .await
            }
            Err(error) => Err(error),
        };
        self.settle_write(tool, call, context, boxed, response)
            .await
            .map(Called::Text)
    }

    async fn send_on(
        &self,
        session: &mut Session,
        tool: &ExternalTool,
        call: &ApprovedWrite<'_>,
        context: &DispatchContext<'_>,
        (response_limit, grant): (usize, Option<i32>),
        updates: tokio::sync::watch::Receiver<Option<mcp::Progress>>,
    ) -> Result<Result<CallRound, GatewayError>, GatewayError> {
        session.initialize().await?;
        let current = self.allowed(tool).await?;
        if !current.writes || current.grant_generation != grant {
            return Err(GatewayError::Policy);
        }
        // The authorization transaction can commit even if its reply is lost.
        call.dispatched.store(true, Ordering::Release);
        let operation = call.pending.operation_id;
        if !external_writes::authorize(self.pool, self.run, call.write, call.pending)
            .await
            .map_err(|_| GatewayError::Transport)?
        {
            call.dispatched.store(false, Ordering::Release);
            return Err(GatewayError::Policy);
        }
        if !context.mark_sent() {
            if writes::settle(self.pool, self.run, operation, false)
                .await
                .map_err(|_| GatewayError::Transport)?
            {
                call.dispatched.store(false, Ordering::Release);
            }
            return Err(GatewayError::Policy);
        }
        Ok(progress::report(
            self.pool,
            self.run,
            Some(call.write.tool_call_id),
            updates,
            session.call_round(
                &tool.original_name,
                call.input,
                Value::Null,
                response_limit,
                None,
            ),
        )
        .await)
    }

    async fn settle_write(
        &self,
        tool: &ExternalTool,
        call: &ApprovedWrite<'_>,
        context: &DispatchContext<'_>,
        boxed: bool,
        response: Result<CallToolResult, GatewayError>,
    ) -> Result<String, GatewayError> {
        let operation = call.pending.operation_id;
        let result = match response {
            // The server answered without running the tool, or a later round was never sent.
            Err(GatewayError::Identity | GatewayError::Policy) => Err(GatewayError::Policy),
            Err(error @ (GatewayError::Rpc | GatewayError::RateLimited(_))) => Err(error),
            // Anything else may have run it: keep the write in flight for reconciliation.
            Err(error) => return Err(error),
            Ok(result) => Ok(result),
        };
        let succeeded = result
            .as_ref()
            .is_ok_and(|result| result.is_error != Some(true));
        if !writes::settle(self.pool, self.run, operation, succeeded)
            .await
            .map_err(|_| GatewayError::Transport)?
        {
            return Err(GatewayError::Transport);
        }
        call.dispatched.store(false, Ordering::Release);
        let rendered = mcp::render_result(result?, tool.definition.output_schema.as_ref())?;
        if !boxed && rendered.len() > mcp::MODEL_BYTES.min(context.output_limit()) {
            return Err(GatewayError::Limit);
        }
        Ok(rendered)
    }
}
