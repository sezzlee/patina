use super::{ExecutionPlan, ExecutionPlans, PlanRevision, PlanRevisions};
use crate::openapi::operations::{Route, errors, integer, json, parameter, reference, scoped};
use utoipa::openapi::path::{HttpMethod, OperationBuilder, ParameterIn, PathItem};

pub(crate) fn list_parameters(op: OperationBuilder) -> OperationBuilder {
    limit(op.parameter(parameter(
        "after",
        ParameterIn::Query,
        false,
        reference::<patina_contracts::RunId>(),
    )))
}

fn limit(op: OperationBuilder) -> OperationBuilder {
    op.parameter(parameter(
        "limit",
        ParameterIn::Query,
        false,
        integer()
            .minimum(Some(1))
            .maximum(Some(100))
            .default(Some(25.into())),
    ))
}

pub(crate) fn preview_operation(op: OperationBuilder) -> OperationBuilder {
    use crate::openapi::operations::{json_body, string};
    use patina_contracts::v1::{PlanPublicationPreview, PreviewPlanPublication};
    use utoipa::openapi::HeaderBuilder;

    let response = json::<PlanPublicationPreview>(
        "Generated slots or reviewed candidate. Only application previews can issue a token.",
    )
    .header(
        "Cache-Control",
        HeaderBuilder::new()
            .schema(Some(string().enum_values(Some(["no-store"]))))
            .build(),
    );
    errors(
        op.request_body(Some(json_body::<PreviewPlanPublication>()))
            .response("200", response),
        &[
            ("404", "Source or destination unavailable."),
            ("409", "Ineligible source or destination conflict."),
            ("413", "Request body too large."),
            ("422", "Unsupported source."),
        ],
    )
}

fn publish_operation(op: OperationBuilder) -> PathItem {
    use crate::openapi::operations::{idempotency_key, json_body};
    use patina_contracts::v1::{PlanPublicationResult, PublishPlan};
    PathItem::new(
        HttpMethod::Post,
        errors(
            op.parameter(idempotency_key())
                .request_body(Some(json_body::<PublishPlan>()))
                .response(
                    "200",
                    json::<PlanPublicationResult>("Published workflow version and receipt."),
                ),
            &[
                ("403", "Management forbidden."),
                ("404", "Source or destination unavailable."),
                ("409", "Publication conflict."),
                ("413", "Request body too large."),
                ("422", "Unsupported configuration."),
                ("503", "Worker fleet updating."),
            ],
        ),
    )
}

pub(crate) fn operations() -> Vec<Route> {
    let root = |name| {
        scoped(name).parameter(parameter(
            "root_id",
            ParameterIn::Path,
            true,
            reference::<patina_contracts::RunId>(),
        ))
    };
    let plan = |name| {
        root(name).parameter(parameter(
            "plan_id",
            ParameterIn::Path,
            true,
            reference::<patina_contracts::RunId>(),
        ))
    };
    let get = |op| {
        PathItem::new(
            HttpMethod::Get,
            errors(
                op,
                &[("404", "The execution, plan or revision was not found.")],
            ),
        )
    };
    vec![
        (
            "/v1/executions/{root_id}/plans/{plan_id}/publication",
            publish_operation(plan("publishPlan")),
        ),
        (
            "/v1/executions/{root_id}/plans/{plan_id}/publications/{receipt_id}",
            PathItem::new(
                HttpMethod::Get,
                errors(
                    plan("getPlanPublication")
                        .parameter(parameter(
                            "receipt_id",
                            ParameterIn::Path,
                            true,
                            reference::<patina_contracts::RunId>(),
                        ))
                        .response(
                            "200",
                            json::<super::PlanPublicationReceipt>("Workflow publication receipt."),
                        ),
                    &[("404", "Receipt not found.")],
                ),
            ),
        ),
        (
            "/v1/executions/{root_id}/plans/{plan_id}/publication/preview",
            PathItem::new(
                HttpMethod::Post,
                preview_operation(plan("previewPlanPublication")),
            ),
        ),
        (
            "/v1/executions/{root_id}/plans",
            get(list_parameters(root("listExecutionPlans")).response(
                "200",
                json::<ExecutionPlans>("Plans in ascending ID order."),
            )),
        ),
        (
            "/v1/executions/{root_id}/plans/{plan_id}",
            get(plan("getExecutionPlan").response(
                "200",
                json::<ExecutionPlan>("Active revision, attempts and capacity."),
            )),
        ),
        (
            "/v1/executions/{root_id}/plans/{plan_id}/revisions",
            get(limit(plan("listPlanRevisions").parameter(parameter(
                "after",
                ParameterIn::Query,
                false,
                integer().minimum(Some(0)),
            )))
            .response(
                "200",
                json::<PlanRevisions>("Revisions in ascending number order."),
            )),
        ),
        (
            "/v1/executions/{root_id}/plans/{plan_id}/revisions/{revision}",
            get(plan("getPlanRevision")
                .parameter(parameter(
                    "revision",
                    ParameterIn::Path,
                    true,
                    integer().minimum(Some(1)),
                ))
                .response(
                    "200",
                    json::<PlanRevision>("Immutable definition including authored task text."),
                )),
        ),
    ]
}
