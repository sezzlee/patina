use patina_contracts::v1::{
    ApprovalDecision, DecideApprovalRequest, DecideMcpInputRequest, GatewayGrantAuthority,
    McpInput, ReconcileSubmissionRequest, Reconciliation, RotateGatewayGrant, RunAccepted,
    RunAccounting, RunMessageReceipt, RunResponse, SendRunMessageRequest, SubmitRunRequest,
};
use utoipa::openapi::{
    ObjectBuilder,
    path::{HttpMethod, ParameterBuilder, ParameterIn, PathItem},
    schema::Type,
};

use crate::openapi::operations::{
    Route, errors, idempotency_key, json, json_body, parameter, run_id, scoped, session_id,
};

pub(crate) fn operations() -> Vec<Route> {
    vec![
        submission(),
        by_key(),
        reconciliation(),
        get(),
        gateway_grant(HttpMethod::Get),
        gateway_grant(HttpMethod::Post),
        approval(false),
        approval(true),
        mcp_input(HttpMethod::Get),
        mcp_input(HttpMethod::Post),
        cancel(),
        messages(),
        accounting(),
    ]
}

fn approval(workflow: bool) -> Route {
    let (path, operation, approval_name) = if workflow {
        (
            "/v1/workflows/{id}/approvals/{approvalId}",
            scoped("decideWorkflowApproval").parameter(parameter(
                "id",
                ParameterIn::Path,
                true,
                crate::openapi::operations::reference::<patina_contracts::WorkflowId>(),
            )),
            "approvalId",
        )
    } else {
        (
            "/v1/runs/{run_id}/approvals/{approval_id}",
            scoped("decideApproval").parameter(run_id()),
            "approval_id",
        )
    };
    (
        path,
        PathItem::new(
            HttpMethod::Post,
            errors(
                operation
                    .parameter(approval_id(approval_name))
                    .request_body(Some(json_body::<DecideApprovalRequest>()))
                    .response(
                        "200",
                        json::<ApprovalDecision>("Approval decision recorded."),
                    ),
                &[
                    ("404", "The approval was not found."),
                    (
                        "409",
                        "The approval is no longer open, or was answered with a different decision. Repeating the recorded decision returns it again.",
                    ),
                ],
            ),
        ),
    )
}

fn mcp_input(method: HttpMethod) -> Route {
    let operation = if method == HttpMethod::Get {
        scoped("getMcpInput")
            .description(Some(
                "Read what an external MCP server asks the run's end user. The message, \
                 schema and address are the server's: show its name with them, never collect \
                 secrets through a form, and open an address only when the end user chooses to.",
            ))
            .response("200", json::<McpInput>("The open input."))
    } else {
        scoped("decideMcpInput")
            .request_body(Some(json_body::<DecideMcpInputRequest>()))
            .response("204", utoipa::openapi::Response::new("Answer recorded."))
    };
    (
        "/v1/runs/{run_id}/mcp-inputs/{input_id}",
        PathItem::new(
            method,
            errors(
                operation
                    .parameter(run_id())
                    .parameter(uuid_parameter("input_id")),
                &[
                    ("404", "The input was not found."),
                    ("409", "The input is no longer open."),
                ],
            ),
        ),
    )
}

fn uuid_parameter(name: &str) -> ParameterBuilder {
    parameter(
        name,
        ParameterIn::Path,
        true,
        ObjectBuilder::new().schema_type(Type::String).format(Some(
            utoipa::openapi::SchemaFormat::KnownFormat(utoipa::openapi::KnownFormat::Uuid),
        )),
    )
}

fn approval_id(name: &str) -> ParameterBuilder {
    parameter(
        name,
        ParameterIn::Path,
        true,
        ObjectBuilder::new().schema_type(Type::String).format(Some(
            utoipa::openapi::SchemaFormat::KnownFormat(utoipa::openapi::KnownFormat::Uuid),
        )),
    )
}

fn gateway_grant(method: HttpMethod) -> Route {
    let get = method == HttpMethod::Get;
    let mut operation = scoped(if get {
        "getGatewayGrant"
    } else {
        "rotateGatewayGrant"
    })
    .parameter(run_id())
    .response(
        "200",
        json::<GatewayGrantAuthority>("Live fenced gateway authority.").header(
            "Cache-Control",
            utoipa::openapi::header::HeaderBuilder::new()
                .schema(Some(
                    utoipa::openapi::schema::ObjectBuilder::new()
                        .schema_type(utoipa::openapi::schema::Type::String),
                ))
                .description(Some("no-store"))
                .build(),
        ),
    );
    if !get {
        operation = operation.request_body(Some(json_body::<RotateGatewayGrant>()));
    }
    (
        "/v1/runs/{run_id}/gateway-grant",
        PathItem::new(
            method,
            errors(
                operation,
                &[
                    ("404", "The run or live grant was not found."),
                    ("409", "The expected grant does not match the live grant."),
                ],
            ),
        ),
    )
}

fn submission() -> Route {
    (
        "/v1/sessions/{session_id}/runs",
        PathItem::new(
            HttpMethod::Post,
            errors(
                scoped("submitRun")
                    .parameter(session_id())
                    .parameter(idempotency_key())
                    .parameter(flag("includeReceipt", "Include the submission receipt."))
                    .parameter(parameter(
                        "wait",
                        ParameterIn::Query,
                        false,
                        ObjectBuilder::new()
                            .schema_type(Type::Integer)
                            .minimum(Some(1))
                            .maximum(Some(60)),
                    ))
                    .parameter(flag(
                        "includeAccounting",
                        "Return allowance-specific error details.",
                    ))
                    .request_body(Some(json_body::<SubmitRunRequest>()))
                    .response("200", json::<RunResponse>("Run completed within the wait."))
                    .response("202", json::<RunAccepted>("Run accepted or replayed.")),
                &[
                    ("403", "The profile or execution policy is forbidden."),
                    ("404", "The session or run was not found."),
                    (
                        "409",
                        "The idempotency key conflicts or the session is busy.",
                    ),
                    ("413", "Request body too large."),
                    (
                        "422",
                        "A requested model, limit or capability is unsupported.",
                    ),
                    ("429", "Capacity, quota or allowance exhausted."),
                ],
            ),
        ),
    )
}

fn by_key() -> Route {
    (
        "/v1/sessions/{session_id}/runs/by-idempotency-key",
        PathItem::new(
            HttpMethod::Get,
            errors(
                scoped("getRunByIdempotencyKey")
                    .parameter(session_id())
                    .parameter(idempotency_key())
                    .response("200", json::<RunResponse>("Current run state.")),
                &[("404", "The run was not found.")],
            ),
        ),
    )
}

fn reconciliation() -> Route {
    (
        "/v1/sessions/{session_id}/runs/reconcile",
        PathItem::new(
            HttpMethod::Post,
            errors(
                scoped("reconcileRunSubmission")
                    .parameter(session_id())
                    .parameter(idempotency_key())
                    .request_body(Some(json_body::<ReconcileSubmissionRequest>()))
                    .response(
                        "200",
                        json::<Reconciliation>("Submission reconciliation outcome."),
                    ),
                &[("413", "Request body too large.")],
            ),
        ),
    )
}

fn get() -> Route {
    (
        "/v1/runs/{run_id}",
        PathItem::new(
            HttpMethod::Get,
            errors(
                scoped("getRun")
                    .parameter(run_id())
                    .response("200", json::<RunResponse>("Current run state.")),
                &[("404", "The run was not found.")],
            ),
        ),
    )
}

fn messages() -> Route {
    (
        "/v1/runs/{run_id}/messages",
        PathItem::new(
            HttpMethod::Post,
            errors(
                scoped("sendRunMessage")
                    .description(Some(concat!(
                        "Queue nonblank user text (up to 8192 UTF-8 bytes, no NUL) for the next new model request of a standalone Patina run. ",
                        "Acceptance does not guarantee delivery. Observe message.queued and message.applied on the run stream."
                    )))
                    .parameter(run_id())
                    .parameter(idempotency_key())
                    .request_body(Some(json_body::<SendRunMessageRequest>()))
                    .response("202", json::<RunMessageReceipt>("Message accepted."))
                    .response("200", json::<RunMessageReceipt>("Original receipt for an identical retry while open.")),
                &[
                    ("404", "Run not found or inaccessible."),
                    ("409", "Key reused with different text, inbox closed or full (16 pending, 128 KiB)."),
                    ("413", "Request body too large."),
                    ("422", "Invalid instruction text."),
                ],
            ),
        ),
    )
}

fn cancel() -> Route {
    (
        "/v1/runs/{run_id}/cancel",
        PathItem::new(
            HttpMethod::Post,
            errors(
                scoped("cancelRun")
                    .parameter(run_id())
                    .response("202", json::<RunResponse>("Cancellation requested.")),
                &[("404", "The run was not found.")],
            ),
        ),
    )
}

fn accounting() -> Route {
    (
        "/v1/runs/{run_id}/accounting",
        PathItem::new(
            HttpMethod::Get,
            errors(
                scoped("getRunAccounting")
                    .parameter(run_id())
                    .response("200", json::<RunAccounting>("Run accounting.")),
                &[("404", "Run accounting was not found.")],
            ),
        ),
    )
}

fn flag(name: &str, description: &str) -> ParameterBuilder {
    parameter(
        name,
        ParameterIn::Query,
        false,
        ObjectBuilder::new()
            .schema_type(Type::Boolean)
            .default(Some(false.into())),
    )
    .description(Some(description))
}
