use patina_contracts::{
    ApplicationId, ProfileId, RunId, RunStatus, SessionId,
    admin::{
        ADMIN_RUNS_PAGE_DEFAULT, ADMIN_RUNS_PAGE_MAX, AdminRun, AdminRunDetail, AdminRunEvent,
        AdminRunEventPage, ListAdminProblemsResponse, ListAdminRunsResponse,
    },
};
use utoipa::{
    ToSchema,
    openapi::{
        ObjectBuilder,
        header::HeaderBuilder,
        path::{HttpMethod, ParameterBuilder, ParameterIn},
        schema::{KnownFormat, SchemaFormat},
    },
};

use crate::openapi::operations::{
    Route, errors, integer, json, parameter, reference, response, run_id, sse, string,
};

use super::{no_store, operation, route, schema_roots, validate};

const TAG: &str = "Runs";
const NOT_FOUND: (&str, &str) = ("404", "The run was not found.");
const EVENTS_GONE: (&str, &str) = ("410", "The run events are no longer available.");

schema_roots!(
    patina_contracts::v1::ExecutionPlans,
    patina_contracts::admin::AdminExecutionPlan,
    patina_contracts::v1::AnswerRunInputRequest,
    patina_contracts::v1::RunInputDetail,
    patina_contracts::v1::RunInputReceipt,
    patina_contracts::v1::ResumeRunRequest,
    patina_contracts::v1::ResumeRunReceipt,
    patina_contracts::v1::ResumeExecutionReceipt,
    patina_contracts::v1::ExecutionTree,
    ListAdminRunsResponse,
    ListAdminProblemsResponse,
    AdminRunDetail,
    AdminRunEventPage
);

pub(super) fn operations() -> Vec<Route> {
    vec![
        execution_tree_operation(),
        problems_operation(),
        route(
            "/applications/{application_id}/executions/{root_id}/plans/{plan_id}/publications/{receipt_id}",
            HttpMethod::Get,
            errors(
                validate(operation("getAdminPlanPublication", TAG))
                    .parameter(super::application_id())
                    .parameter(parameter(
                        "root_id",
                        ParameterIn::Path,
                        true,
                        reference::<RunId>(),
                    ))
                    .parameter(parameter(
                        "plan_id",
                        ParameterIn::Path,
                        true,
                        reference::<RunId>(),
                    ))
                    .parameter(parameter(
                        "receipt_id",
                        ParameterIn::Path,
                        true,
                        reference::<RunId>(),
                    ))
                    .response(
                        "200",
                        no_store(json::<patina_contracts::v1::PlanPublicationReceipt>(
                            "Workflow publication receipt.",
                        )),
                    ),
                &[("404", "Receipt not found.")],
            ),
        ),
        route(
            "/applications/{application_id}/executions/{root_id}/plans/{plan_id}/publication/preview",
            HttpMethod::Post,
            crate::plans::openapi::preview_operation(
                validate(operation("previewAdminPlanPublication", TAG))
                    .parameter(super::application_id())
                    .parameter(parameter(
                        "root_id",
                        ParameterIn::Path,
                        true,
                        reference::<RunId>(),
                    ))
                    .parameter(parameter(
                        "plan_id",
                        ParameterIn::Path,
                        true,
                        reference::<RunId>(),
                    )),
            ),
        ),
        route(
            "/applications/{application_id}/executions/{root_id}/plans",
            HttpMethod::Get,
            errors(
                crate::plans::openapi::list_parameters(
                    validate(operation("listAdminExecutionPlans", TAG))
                        .parameter(super::application_id())
                        .parameter(parameter(
                            "root_id",
                            ParameterIn::Path,
                            true,
                            reference::<RunId>(),
                        )),
                )
                .response(
                    "200",
                    no_store(json::<patina_contracts::v1::ExecutionPlans>(
                        "Plans in ascending ID order.",
                    )),
                ),
                &[("404", "Execution not found.")],
            ),
        ),
        route(
            "/applications/{application_id}/executions/{root_id}/plans/{plan_id}",
            HttpMethod::Get,
            errors(
                validate(operation("getAdminExecutionPlan", TAG))
                    .parameter(super::application_id())
                    .parameter(parameter(
                        "root_id",
                        ParameterIn::Path,
                        true,
                        reference::<RunId>(),
                    ))
                    .parameter(parameter(
                        "plan_id",
                        ParameterIn::Path,
                        true,
                        reference::<RunId>(),
                    ))
                    .response(
                        "200",
                        no_store(json::<patina_contracts::admin::AdminExecutionPlan>(
                            "Redacted revision history and current progress.",
                        )),
                    ),
                &[("404", "Plan not found.")],
            ),
        ),
        route(
            "/applications/{application_id}/executions/{root_id}/resume",
            HttpMethod::Post,
            errors(
                validate(operation("resumeAdminExecution", TAG))
                    .parameter(super::application_id())
                    .parameter(parameter(
                        "root_id",
                        ParameterIn::Path,
                        true,
                        reference::<RunId>(),
                    ))
                    .parameter(crate::openapi::operations::idempotency_key())
                    .request_body(Some(crate::openapi::operations::json_body::<
                        patina_contracts::v1::ResumeRunRequest,
                    >()))
                    .response(
                        "202",
                        no_store(json::<patina_contracts::v1::ResumeExecutionReceipt>(
                            "Root resumed.",
                        )),
                    )
                    .response(
                        "200",
                        no_store(json::<patina_contracts::v1::ResumeExecutionReceipt>(
                            "Replayed receipt or a partial grant.",
                        )),
                    ),
                &[
                    ("404", "Execution root not found."),
                    ("409", "Execution cannot resume or key reused."),
                    ("422", "Invalid delta."),
                ],
            ),
        ),
        list_operation(),
        route(
            "/runs/{run_id}",
            HttpMethod::Get,
            errors(
                validate(operation("getAdminRun", TAG))
                    .parameter(run_id())
                    .response("200", no_store(json::<AdminRunDetail>("Run details."))),
                &[NOT_FOUND],
            ),
        ),
        input_operation(HttpMethod::Get),
        input_operation(HttpMethod::Post),
        stream_operation(),
        route(
            "/runs/{run_id}/events/page",
            HttpMethod::Get,
            errors(
                validate(operation("listAdminRunEvents", TAG))
                    .parameter(run_id())
                    .parameter(cursor("after", ParameterIn::Query).description(Some(
                        "Return events after this sequence, in ascending order.",
                    )))
                    .parameter(limit())
                    .response(
                        "200",
                        no_store(json::<AdminRunEventPage>(
                            "Run events with full stored payloads.",
                        )),
                    ),
                &[NOT_FOUND, EVENTS_GONE],
            ),
        ),
        route(
            "/runs/{run_id}/resume",
            HttpMethod::Post,
            errors(
                validate(operation("resumeAdminRun", TAG))
                    .parameter(run_id())
                    .parameter(crate::openapi::operations::idempotency_key())
                    .request_body(Some(crate::openapi::operations::json_body::<
                        patina_contracts::v1::ResumeRunRequest,
                    >()))
                    .response(
                        "202",
                        no_store(json::<patina_contracts::v1::ResumeRunReceipt>(
                            "Run requeued.",
                        )),
                    )
                    .response(
                        "200",
                        no_store(json::<patina_contracts::v1::ResumeRunReceipt>(
                            "Replayed receipt or a grant that left the execution waiting on USD.",
                        )),
                    ),
                &[
                    NOT_FOUND,
                    ("409", "Run cannot resume or key reused."),
                    ("422", "Invalid USD or model call increase."),
                ],
            ),
        ),
        cancel_operation(),
    ]
}

fn input_operation(method: HttpMethod) -> Route {
    use patina_contracts::v1::{AnswerRunInputRequest, RunInputDetail, RunInputReceipt};

    let op = if method == HttpMethod::Get {
        validate(operation("getAdminRunInput", TAG))
            .summary(Some(
                "Read a run input and any recorded answer. Panel only.",
            ))
            .response(
                "200",
                json::<RunInputDetail>("Run input and any recorded answer."),
            )
    } else {
        errors(
            super::write::<AnswerRunInputRequest>("answerAdminRunInput", TAG)
                .summary(Some("Answer a run input. Repeating the same answer returns the original receipt. Panel only."))
                .response("200", json::<RunInputReceipt>("Stored answer receipt.")),
            &[("409", "The input is no longer open.")],
        )
    };
    super::uncached_route(
        "/runs/{run_id}/inputs/{input_id}",
        method,
        errors(
            op.parameter(run_id()).parameter(parameter(
                "input_id",
                ParameterIn::Path,
                true,
                super::formatted_string(KnownFormat::Uuid),
            )),
            &[("404", "The input was not found.")],
        ),
    )
}

fn cancel_operation() -> Route {
    route(
        "/runs/{run_id}/cancel",
        HttpMethod::Post,
        errors(
            validate(operation("cancelAdminRun", TAG))
                .parameter(run_id())
                .response("202", no_store(json::<AdminRun>("Cancellation requested."))),
            &[NOT_FOUND],
        ),
    )
}

fn stream_operation() -> Route {
    route(
        "/runs/{run_id}/events",
        HttpMethod::Get,
        errors(
            validate(operation("streamAdminRunEvents", TAG))
                .parameter(run_id())
                .parameter(cursor("after", ParameterIn::Query)
                    .description(Some("Resume after this sequence. Takes precedence over Last-Event-ID.")))
                .parameter(cursor("Last-Event-ID", ParameterIn::Header)
                    .description(Some("Resume after this sequence when after is absent.")))
                .response(
                    "200",
                    response("Run event stream with full stored payloads.")
                        .header("Cache-Control", HeaderBuilder::new()
                            .schema(Some(string().enum_values(Some(["no-store, no-transform"]))))
                            .build())
                        .content(
                            "text/event-stream",
                            sse(&AdminRunEvent::name(),
                                "Each SSE data field is an AdminRunEvent. The id is the sequence and the event field is the event type."),
                        ),
                ),
            &[NOT_FOUND, EVENTS_GONE, ("429", "Too many event streams are open.")],
        ),
    )
}

fn date_time() -> ObjectBuilder {
    string().format(Some(SchemaFormat::KnownFormat(KnownFormat::DateTime)))
}

fn limit() -> ParameterBuilder {
    parameter(
        "limit",
        ParameterIn::Query,
        false,
        integer()
            .minimum(Some(1))
            .maximum(Some(ADMIN_RUNS_PAGE_MAX))
            .default(Some(ADMIN_RUNS_PAGE_DEFAULT.into())),
    )
}

fn cursor(name: &str, location: ParameterIn) -> ParameterBuilder {
    parameter(
        name,
        location,
        false,
        integer().minimum(Some(0)).maximum(Some(999_999_999)),
    )
}

fn execution_tree_operation() -> Route {
    route(
        "/applications/{application_id}/executions/{root_id}",
        HttpMethod::Get,
        errors(
            validate(operation("getAdminExecutionTree", TAG))
                .parameter(super::application_id())
                .parameter(parameter(
                    "root_id",
                    ParameterIn::Path,
                    true,
                    reference::<RunId>(),
                ))
                .response(
                    "200",
                    no_store(json::<patina_contracts::v1::ExecutionTree>(
                        "Scoped execution evidence without payloads.",
                    )),
                ),
            &[("404", "The execution was not found.")],
        ),
    )
}
fn problems_operation() -> Route {
    route(
        "/problems",
        HttpMethod::Get,
        validate(operation("listAdminProblems", TAG))
            .parameter(parameter("applicationId", ParameterIn::Query, false, reference::<ApplicationId>()))
            .parameter(parameter("category", ParameterIn::Query, false, reference::<patina_contracts::v1::ProblemCategory>()))
            .parameter(parameter("createdFrom", ParameterIn::Query, false, date_time())
                .description(Some("Include reports at or after this time.")))
            .parameter(parameter("createdTo", ParameterIn::Query, false, date_time())
                .description(Some("Include reports before this time.")))
            .parameter(parameter("before", ParameterIn::Query, false, string())
                .description(Some("Opaque nextBefore cursor from the previous page with the same filters.")))
            .parameter(limit())
            .response("200", no_store(json::<ListAdminProblemsResponse>(
                "Retained reports grouped by application, profile, category and normalized message, most recently seen first.",
            ))),
    )
}

fn list_operation() -> Route {
    route(
            "/runs",
            HttpMethod::Get,
            validate(operation("listAdminRuns", TAG))
                .parameter(parameter("experimentVariantId", ParameterIn::Query, false, string()))
                .parameter(parameter(
                    "applicationId",
                    ParameterIn::Query,
                    false,
                    reference::<ApplicationId>(),
                ))
                .parameter(parameter(
                    "status",
                    ParameterIn::Query,
                    false,
                    reference::<RunStatus>(),
                ))
                .parameter(
                    parameter("before", ParameterIn::Query, false, reference::<RunId>())
                        .description(Some("Only runs with an ID less than this cursor. Requires newest sort.")),
                )
                .parameter(
                    parameter("after", ParameterIn::Query, false, reference::<RunId>())
                        .description(Some("Only runs with an ID greater than this cursor. Requires newest sort.")),
                )
                .parameter(parameter(
                    "sessionId",
                    ParameterIn::Query,
                    false,
                    reference::<SessionId>(),
                ))
                .parameter(parameter(
                    "profileId",
                    ParameterIn::Query,
                    false,
                    reference::<ProfileId>(),
                ))
                .parameter(parameter(
                    "model",
                    ParameterIn::Query,
                    false,
                    string().min_length(Some(1)),
                ))
                .parameter(
                    parameter("createdFrom", ParameterIn::Query, false, date_time())
                        .description(Some("Include runs created at or after this time.")),
                )
                .parameter(
                    parameter("createdTo", ParameterIn::Query, false, date_time())
                        .description(Some("Include runs created before this time.")),
                )
                .parameter(
                    parameter(
                        "sort",
                        ParameterIn::Query,
                        false,
                        string().enum_values(Some(["newest", "cost"])).default(Some("newest".into())),
                    )
                    .description(Some("Cost sorts by total model-call cost descending, with unknown costs last and ties by ID descending. It returns one page of up to 100 runs with nextBefore set to null.")),
                )
                .parameter(limit())
                .response(
                    "200",
                    no_store(json::<ListAdminRunsResponse>(
                        "Runs across applications in the requested order.",
                    )),
                ),
        )
}
