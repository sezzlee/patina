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
pub(crate) mod openapi;
