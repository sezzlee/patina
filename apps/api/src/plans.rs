use crate::{
    NoStore,
    error::ApiError,
    extract::{ResourceId, Scope},
    no_store,
};
use axum::{
    Json,
    extract::{
        Path, Query, State,
        rejection::{PathRejection, QueryRejection},
    },
};
use patina_contracts::v1::{PlanPublicationReceipt, PlanPublicationResult};
use patina_contracts::{
    ApplicationId,
    admin::AdminExecutionPlan,
    v1::{ExecutionPlan, ExecutionPlans, PlanRevision, PlanRevisions},
};
use patina_store::{catalog::publication, evidence::Access, ledger::plans::reads};
use sqlx::PgPool;
use uuid::Uuid;

type Params<T> = Result<Path<T>, PathRejection>;
type Page = Result<Query<Pagination>, QueryRejection>;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Pagination {
    after: Option<String>,
    limit: Option<u8>,
}

impl Pagination {
    fn limit(&self) -> Result<u8, ApiError> {
        match self.limit.unwrap_or(25) {
            n @ 1..=100 => Ok(n),
            _ => Err(ApiError::validation("limit")),
        }
    }
}

fn found<T>(result: Option<T>) -> Result<NoStore<Json<T>>, ApiError> {
    result
        .map(|value| no_store(Json(value)))
        .ok_or_else(|| ApiError::not_found("The execution, plan or revision was not found."))
}

fn id(value: &str) -> Result<Uuid, ApiError> {
    Ok(ResourceId::parse(value)?.0)
}

async fn page(
    pool: &PgPool,
    access: Access<'_>,
    root: Uuid,
    p: Pagination,
) -> Result<NoStore<Json<ExecutionPlans>>, ApiError> {
    let after = p.after.as_deref().map(id).transpose()?;
    found(reads::list(pool, access, root, after, p.limit()?).await?)
}

pub(crate) async fn list(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(root): ResourceId,
    query: Page,
) -> Result<NoStore<Json<ExecutionPlans>>, ApiError> {
    page(&pool, Access::Actor(scope.as_store_scope()), root, query?.0).await
}

pub(crate) async fn detail(
    State(pool): State<PgPool>,
    scope: Scope,
    path: Params<(String, String)>,
) -> Result<NoStore<Json<ExecutionPlan>>, ApiError> {
    let Path((root, plan)) = path?;
    found(reads::detail(&pool, scope.as_store_scope(), id(&root)?, id(&plan)?).await?)
}

pub(crate) async fn revisions(
    State(pool): State<PgPool>,
    scope: Scope,
    path: Params<(String, String)>,
    query: Page,
) -> Result<NoStore<Json<PlanRevisions>>, ApiError> {
    let Path((root, plan)) = path?;
    let Query(p) = query?;
    let after = p
        .after
        .as_deref()
        .unwrap_or("0")
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 0)
        .ok_or_else(|| ApiError::validation("after"))?;
    found(
        reads::revisions(
            &pool,
            scope.as_store_scope(),
            id(&root)?,
            id(&plan)?,
            after,
            p.limit()?,
        )
        .await?,
    )
}

pub(crate) async fn revision(
    State(pool): State<PgPool>,
    scope: Scope,
    path: Params<(String, String, i64)>,
) -> Result<NoStore<Json<PlanRevision>>, ApiError> {
    let Path((root, plan, number)) = path?;
    if number < 1 {
        return Err(ApiError::validation("revision"));
    }
    found(
        reads::revision(
            &pool,
            scope.as_store_scope(),
            id(&root)?,
            id(&plan)?,
            number,
        )
        .await?,
    )
}

pub(crate) async fn admin_list(
    State(pool): State<PgPool>,
    path: Params<(String, String)>,
    query: Page,
) -> Result<NoStore<Json<ExecutionPlans>>, ApiError> {
    let Path((app, root)) = path?;
    page(
        &pool,
        Access::Operator(ApplicationId(id(&app)?)),
        id(&root)?,
        query?.0,
    )
    .await
}

pub(crate) async fn admin_detail(
    State(pool): State<PgPool>,
    path: Params<(String, String, String)>,
) -> Result<NoStore<Json<AdminExecutionPlan>>, ApiError> {
    let Path((app, root, plan)) = path?;
    found(reads::operator(&pool, ApplicationId(id(&app)?), id(&root)?, id(&plan)?).await?)
}

pub(crate) async fn publish(
    State(pool): State<PgPool>,
    scope: Scope,
    path: Params<(String, String)>,
    mut request: axum::extract::Request,
) -> Result<NoStore<Json<PlanPublicationResult>>, ApiError> {
    let Path((root, plan)) = path?;
    let key = crate::extract::idempotency_key(request.headers())?.to_owned();
    let body = crate::extract::decode(&mut request)?;
    Ok(no_store(Json(
        publication::publish(
            &pool,
            scope.as_store_scope(),
            id(&root)?,
            id(&plan)?,
            &key,
            body,
        )
        .await?,
    )))
}

pub(crate) async fn receipt(
    State(pool): State<PgPool>,
    scope: Scope,
    path: Params<(String, String, String)>,
) -> Result<NoStore<Json<PlanPublicationReceipt>>, ApiError> {
    let Path((root, plan, receipt)) = path?;
    Ok(no_store(Json(
        publication::receipt(
            &pool,
            Access::Actor(scope.as_store_scope()),
            id(&root)?,
            id(&plan)?,
            id(&receipt)?,
        )
        .await?,
    )))
}

pub(crate) async fn admin_receipt(
    State(pool): State<PgPool>,
    path: Params<(String, String, String, String)>,
) -> Result<NoStore<Json<PlanPublicationReceipt>>, ApiError> {
    let Path((app, root, plan, receipt)) = path?;
    Ok(no_store(Json(
        publication::receipt(
            &pool,
            Access::Operator(ApplicationId(id(&app)?)),
            id(&root)?,
            id(&plan)?,
            id(&receipt)?,
        )
        .await?,
    )))
}

pub(crate) async fn preview(
    State(pool): State<PgPool>,
    scope: Scope,
    path: Params<(String, String)>,
    mut request: axum::extract::Request,
) -> Result<NoStore<Json<patina_contracts::v1::PlanPublicationPreview>>, ApiError> {
    let Path((root, plan)) = path?;
    Ok(no_store(Json(
        patina_store::catalog::publication::preview(
            &pool,
            Access::Actor(scope.as_store_scope()),
            id(&root)?,
            id(&plan)?,
            crate::extract::decode(&mut request)?,
        )
        .await?,
    )))
}

pub(crate) async fn admin_preview(
    State(pool): State<PgPool>,
    path: Params<(String, String, String)>,
    request: axum::extract::Request,
) -> Result<NoStore<Json<patina_contracts::v1::PlanPublicationPreview>>, ApiError> {
    let Path((app, root, plan)) = path?;
    Ok(no_store(Json(
        patina_store::catalog::publication::preview(
            &pool,
            Access::Operator(ApplicationId(id(&app)?)),
            id(&root)?,
            id(&plan)?,
            crate::extract::decode(&mut crate::extract::parse_body(request).await?)?,
        )
        .await?,
    )))
}

#[cfg(feature = "openapi")]
pub(crate) mod openapi {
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
                                json::<super::PlanPublicationReceipt>(
                                    "Workflow publication receipt.",
                                ),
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
}
