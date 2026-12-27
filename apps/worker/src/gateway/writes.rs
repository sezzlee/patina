use std::sync::atomic::{AtomicBool, Ordering};

use patina_execution::MAX_RUN_RESULT_BYTES;
use patina_store::gateway::{
    self,
    writes::{self, PendingWrite, WriteRequest},
};
use patina_tools::{
    DispatchContext, DispatchOutcome,
    mcp::{self, CallSigner, DiscoveredTool, Endpoint, GatewayError, Session},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{GatewayTools, RemoteTool, close, fit_result, gateway_failure};

struct ApprovedCall<'a> {
    request: WriteRequest<'a>,
    pending: PendingWrite,
    signer: CallSigner,
    input: &'a Value,
    dispatched: AtomicBool,
}

impl GatewayTools<'_> {
    pub(super) async fn dispatch_write(
        &self,
        tool: &RemoteTool,
        input: &Value,
        context: &DispatchContext<'_>,
        workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
        pending: Option<PendingWrite>,
    ) -> DispatchOutcome {
        let Some(tool_call_id) = context.tool_call_id() else {
            return DispatchOutcome::RejectedWithMessage(
                "Gateway write requires an active tool call.".into(),
            );
        };
        let signer = match CallSigner::configured() {
            Ok(signer) => signer,
            Err(error) => return gateway_failure(&error),
        };
        let Ok(arguments) = serde_json::to_vec(input) else {
            return DispatchOutcome::Rejected;
        };
        let request = WriteRequest {
            tool_call_id,
            tool_name: tool.identifier(),
            arguments_sha256: Sha256::digest(arguments).into(),
        };
        let pending = match writes::permitted(self.pool, self.run, request, pending).await {
            Ok(Some(writes::Permission::Send(write))) => write,
            Ok(Some(writes::Permission::RequestApproval)) => {
                if tool.user.is_some() && !mcp::user_catalog::safe_numbers(input) {
                    return DispatchOutcome::RejectedWithMessage("Invalid tool input.".into());
                }
                return DispatchOutcome::Parked(Box::new(patina_tools::ParkedCall::Input(
                    patina_tools::InputWait::Write {
                        server: None,
                        name: tool.identifier().to_owned(),
                        arguments: request.arguments_sha256,
                        catalog_arguments: tool.user.is_some().then(|| input.clone()),
                        summary: if tool.user.is_some() {
                            "Arguments hidden".into()
                        } else {
                            argument_preview(&tool.definition, input)
                        },
                    },
                )));
            }
            Ok(None) | Err(_) => return DispatchOutcome::RejectedWithMessage(
                "Gateway writes require an enabled tool and either gateway authorization or valid forwarded approval.".into(),
            ),
        };
        let call = ApprovedCall {
            request,
            pending,
            signer,
            input,
            dispatched: AtomicBool::new(false),
        };
        let deadline = crate::gateway::call_deadline(self.deadline, self.timeout);
        let result = tokio::select! {
            biased;
            () = context.cancellation().cancelled() => Err(GatewayError::Transport),
            result = Box::pin(self.limit.run(deadline, self.send_write(tool, &call, context, workspace.is_some()))) => result,
        };
        match result {
            Ok(model) => fit_result(model, context, workspace).await,
            Err(_) if call.dispatched.load(Ordering::Acquire) => DispatchOutcome::Uncertain,
            Err(error) => super::dispatch_failure(&error, context),
        }
    }

    async fn send_write(
        &self,
        tool: &RemoteTool,
        call: &ApprovedCall<'_>,
        context: &DispatchContext<'_>,
        boxed: bool,
    ) -> Result<String, GatewayError> {
        let initial = gateway::live_gateway(self.pool, self.run)
            .await
            .map_err(|_| GatewayError::Identity)?
            .ok_or(GatewayError::Policy)?;
        let mut session = Session::connect(
            Endpoint::ApplicationGateway,
            &initial.url,
            &initial.token,
            mcp::DISCOVERY_BYTES,
        )
        .await?;
        session.initialize().await?;
        super::confirm(&mut session, &initial).await?;
        // The authorization transaction can commit even if its reply is lost.
        call.dispatched.store(true, Ordering::Release);
        let Some(grant) =
            writes::authorize_write(self.pool, self.run, call.request, call.pending, &initial)
                .await
                .map_err(|_| GatewayError::Transport)?
        else {
            call.dispatched.store(false, Ordering::Release);
            return Err(GatewayError::Policy);
        };
        let operation = call.pending.operation_id;
        if !context.mark_sent() {
            let settled = writes::settle(self.pool, self.run, operation, false)
                .await
                .map_err(|_| GatewayError::Transport)?;
            if settled {
                call.dispatched.store(false, Ordering::Release);
            }
            return Err(GatewayError::Policy);
        }
        let metadata = self.metadata(&grant, operation, tool);
        let claims = json!({
            "aud": grant.url, "jti": operation, "metadata": metadata,
            "registrationGeneration": grant.registration, "tool": tool.original_name,
        });
        let response_limit = if context.workflow_schema().is_some() {
            mcp::RESULT_BYTES + context.output_limit()
        } else if boxed {
            MAX_RUN_RESULT_BYTES + mcp::RESULT_BYTES
        } else {
            mcp::RESULT_BYTES
        };
        let response = session
            .call_write(
                &tool.original_name,
                call.input,
                metadata,
                &call.signer,
                claims,
                response_limit,
            )
            .await;
        let result = match response {
            Err(GatewayError::Identity) => Err(GatewayError::Policy),
            // The request was sent. Keep the write in flight for reconciliation.
            Err(GatewayError::ResponseWithheld) => return Err(GatewayError::ResponseWithheld),
            Err(GatewayError::Rpc) if tool.user.is_some() => return Err(GatewayError::Rpc),
            Err(
                error @ (GatewayError::Rpc | GatewayError::RateLimited(_) | GatewayError::Signing),
            ) => Err(error),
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
        tokio::spawn(close(session));
        // Settlement records the gateway's known effect even if this step
        // cannot consume its result. A bad result never replays the write.
        let model = mcp::render_result(result?, tool.definition.output_schema.as_ref())?;
        super::validate_direct_result(model, context)
    }
}

pub(super) fn argument_preview(tool: &DiscoveredTool, input: &Value) -> String {
    let Some(args) = input.as_object() else {
        return "Arguments hidden".into();
    };
    let keys = tool
        .input_schema
        .get("properties")
        .and_then(Value::as_object);
    let mut selected = args
        .keys()
        .filter(|name| {
            name.len() <= 40
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
                && keys.is_some_and(|schema| schema.contains_key(*name))
        })
        .map(String::as_str)
        .take(8)
        .collect::<Vec<_>>();
    if selected.len() < args.len() {
        selected.push("…");
    }
    let summary = format!(
        "{} argument(s), values hidden: {}",
        args.len(),
        selected.join(", ")
    );
    patina_tools::ResultBudget::new(mcp::MODEL_BYTES, 128).map_or_else(
        |_| "Argument values hidden".into(),
        |budget| budget.event_text(&summary),
    )
}
