use patina_contracts::v1::{
    AnswerRunInputRequest, GatewayGrantAuthority, ReconcileSubmissionRequest, Reconciliation,
    RotateGatewayGrant, RunAccepted, RunAccounting, RunInputDetail, RunInputReceipt,
    RunMessageReceipt, RunResponse, SendRunMessageRequest, SubmitRunRequest,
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
        (
            "/v1/executions",
            PathItem::new(
                HttpMethod::Get,
                scoped("listExecutionRoots")
                    .parameter(parameter(
                        "experimentVariantId",
                        ParameterIn::Query,
                        true,
                        crate::openapi::operations::string().pattern(Some("^[a-z0-9._-]{1,64}$")),
                    ))
                    .parameter(parameter(
                        "after",
                        ParameterIn::Query,
                        false,
                        crate::openapi::operations::reference::<patina_contracts::RunId>(),
                    ))
                    .response(
                        "200",
                        json::<patina_contracts::v1::ExecutionRoots>(
                            "Up to 100 matching execution roots, in ID order.",
                        ),
                    ),
            ),
        ),
        (
            "/v1/executions/{root_id}",
            PathItem::new(
                HttpMethod::Get,
                errors(
                    scoped("getExecutionTree")
                        .parameter(uuid_parameter("root_id"))
                        .response(
                            "200",
                            json::<patina_contracts::v1::ExecutionTree>(
                                "Scoped execution evidence without payloads.",
                            ),
                        ),
                    &[("404", "The execution was not found.")],
                ),
            ),
        ),
        (
            "/v1/executions/{root_id}/resources",
            PathItem::new(
                HttpMethod::Get,
                errors(
                    scoped("getExecutionResources")
                        .parameter(uuid_parameter("root_id"))
                        .parameter(parameter(
                            "nodeId",
                            ParameterIn::Query,
                            false,
                            crate::openapi::operations::reference::<patina_contracts::RunId>(),
                        ))
                        .parameter(parameter(
                            "after",
                            ParameterIn::Query,
                            false,
                            crate::openapi::operations::reference::<patina_contracts::RunId>(),
                        ))
                        .response(
                            "200",
                            json::<patina_contracts::v1::ExecutionResources>(
                                "Pinned limits, live balances and up to 100 outstanding allocations in ID order.",
                            ),
                        ),
                    &[("404", "The execution or node was not found.")],
                ),
            ),
        ),
        submission(),
        by_key(),
        reconciliation(),
        get(),
        gateway_grant(HttpMethod::Get),
        gateway_grant(HttpMethod::Post),
        run_input(HttpMethod::Get),
        run_input(HttpMethod::Post),
        ("/v1/executions/{root_id}/resume", PathItem::new(HttpMethod::Post, errors(
             scoped("resumeExecution").description(Some("Amend a format 2 run or workflow root once. Credit pays outstanding overshoot first. Provider waits require an operator."))
             .parameter(uuid_parameter("root_id")).parameter(idempotency_key())
             .request_body(Some(json_body::<patina_contracts::v1::ResumeRunRequest>()))
             .response("202", json::<patina_contracts::v1::ResumeExecutionReceipt>("Root resumed."))
             .response("200", json::<patina_contracts::v1::ResumeExecutionReceipt>("Replayed receipt or a partial grant.")),
             &[("404","Execution root not found."),("409","Execution cannot resume, allowance unavailable or key reused."),("422","Invalid delta.")]))),
        ("/v1/runs/{run_id}/resume", PathItem::new(HttpMethod::Post, errors(
             scoped("resumeRun").description(Some("Resume a credit or model_calls wait, adding the supplied deltas once. Provider waits (rate_limit, subscription_window, provider_credit) return 409 conflict. Timed waits resume automatically at reset."))
             .parameter(run_id()).parameter(idempotency_key())
             .request_body(Some(json_body::<patina_contracts::v1::ResumeRunRequest>()))
             .response("202", json::<patina_contracts::v1::ResumeRunReceipt>("Run requeued."))
             .response("200", json::<patina_contracts::v1::ResumeRunReceipt>("Original receipt or a grant that left the execution waiting on credit.")),
             &[("404","Run not found or inaccessible."),("409","Provider wait requires an operator, run cannot resume, allowance unavailable or key reused."),("422","Invalid allowance delta.")]))),
        cancel(),
        messages(),
        accounting(),
    ]
}

fn run_input(method: HttpMethod) -> Route {
    let operation =
        if method == HttpMethod::Get {
            scoped("getRunInput")
            .description(Some(
                "Read the request and any answer. Treat MCP forms and URLs as untrusted content.",
            ))
            .response("200", json::<RunInputDetail>("Run input and any recorded answer."))
        } else {
            scoped("answerRunInput")
                .request_body(Some(json_body::<AnswerRunInputRequest>()))
                .response("200", json::<RunInputReceipt>("Stored answer receipt."))
        };
    (
        "/v1/runs/{run_id}/inputs/{input_id}",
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
                    (
                        "503",
                        "The policy requires compatible workers, resource limits and funding rates.",
                    ),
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
