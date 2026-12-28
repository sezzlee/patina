use patina_contracts::{
    WorkflowId,
    v1::{
        ListWorkflowEventsResponse, ListWorkflowInvocationsResponse, SubmitWorkflowRequest,
        Workflow,
    },
};
use utoipa::openapi::{
    Response,
    path::{HttpMethod, OperationBuilder, ParameterIn, PathItem},
};

use crate::openapi::operations::{
    Route, errors, idempotency_key, integer, json, json_body, parameter, reference, scoped,
};

const NOT_FOUND: (&str, &str) = ("404", "The workflow was not found.");

fn resource(name: &str) -> OperationBuilder {
    errors(
        scoped(name).parameter(parameter(
            "id",
            ParameterIn::Path,
            true,
            reference::<WorkflowId>(),
        )),
        &[NOT_FOUND],
    )
}

fn page(name: &str) -> OperationBuilder {
    resource(name)
        .parameter(parameter(
            "after",
            ParameterIn::Query,
            false,
            integer().minimum(Some(0)).default(Some(0.into())),
        ))
        .parameter(parameter(
            "limit",
            ParameterIn::Query,
            false,
            integer()
                .minimum(Some(1))
                .maximum(Some(500))
                .default(Some(200.into())),
        ))
}

fn grant(method: HttpMethod) -> Route {
    use patina_contracts::v1::{RotateWorkflowGatewayGrant, WorkflowGatewayGrantVersion};
    let operation = if method == HttpMethod::Get {
        resource("getWorkflowGatewayGrant")
    } else {
        errors(
            resource("rotateWorkflowGatewayGrant")
                .request_body(Some(json_body::<RotateWorkflowGatewayGrant>())),
            &[("409", "The expected grant does not match the live grant.")],
        )
    };
    (
        "/v1/workflows/{id}/gateway-grant",
        PathItem::new(
            method,
            operation.response(
                "200",
                json::<WorkflowGatewayGrantVersion>("Live standalone workflow grant version.")
                    .header(
                        "Cache-Control",
                        utoipa::openapi::header::HeaderBuilder::new()
                            .schema(Some(
                                utoipa::openapi::schema::ObjectBuilder::new()
                                    .schema_type(utoipa::openapi::schema::Type::String),
                            ))
                            .description(Some("no-store"))
                            .build(),
                    ),
            ),
        ),
    )
}

pub(crate) fn operations() -> Vec<Route> {
    vec![
        grant(HttpMethod::Get),
        grant(HttpMethod::Post),
        (
            "/v1/workflows",
            PathItem::new(
                HttpMethod::Post,
                errors(
                    scoped("submitWorkflow")
                        .parameter(idempotency_key())
                        .request_body(Some(json_body::<SubmitWorkflowRequest>()))
                        .response("202", json::<Workflow>("Accepted or replayed workflow.")),
                    &[
                        (
                            "403",
                            "Workflow authority or application policy envelope exceeded.",
                        ),
                        ("404", "Workflow or dependency unavailable."),
                        (
                            "409",
                            "Idempotency key conflict or gateway catalog mismatch.",
                        ),
                        ("413", "Request body too large."),
                        (
                            "422",
                            "Plan limit exceeded, unsupported definition or no registered gateway.",
                        ),
                        ("429", "The application reached its monthly USD budget."),
                        (
                            "503",
                            "A worker upgrade is in progress, or the application tool gateway could not list its tools. No workflow was created.",
                        ),
                    ],
                ),
            ),
        ),
        (
            "/v1/workflows/by-idempotency-key",
            PathItem::new(
                HttpMethod::Get,
                errors(
                    scoped("getWorkflowByIdempotencyKey")
                        .parameter(idempotency_key())
                        .response("200", json::<Workflow>("Matching workflow.")),
                    &[NOT_FOUND],
                ),
            ),
        ),
        (
            "/v1/workflows/{id}",
            PathItem::new(
                HttpMethod::Get,
                resource("getWorkflow").response("200", json::<Workflow>("Workflow snapshot.")),
            ),
        ),
        (
            "/v1/workflows/{id}/events",
            PathItem::new(
                HttpMethod::Get,
                page("listWorkflowEvents").response(
                    "200",
                    json::<ListWorkflowEventsResponse>("Events in sequence order."),
                ),
            ),
        ),
        (
            "/v1/workflows/{id}/invocations",
            PathItem::new(
                HttpMethod::Get,
                page("listWorkflowInvocations").response(
                    "200",
                    json::<ListWorkflowInvocationsResponse>("Invocations in ordinal order."),
                ),
            ),
        ),
        (
            "/v1/workflows/{id}/cancel",
            PathItem::new(
                HttpMethod::Post,
                resource("cancelWorkflow").response(
                    "200",
                    json::<Workflow>("Cancellation requested or already terminal."),
                ),
            ),
        ),
        (
            "/v1/workflows/{id}",
            PathItem::new(
                HttpMethod::Delete,
                errors(
                    resource("deleteWorkflow").response("204", Response::new("Workflow deleted.")),
                    &[("409", "The workflow is running.")],
                ),
            ),
        ),
    ]
}
