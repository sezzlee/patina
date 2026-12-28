#[cfg(feature = "openapi")]
pub(crate) mod openapi;

use axum::{
    Extension, Json,
    extract::{Query, Request, State, rejection::QueryRejection},
    http::{HeaderMap, StatusCode},
};
use chrono::Utc;
use patina_contracts::{
    WorkflowId,
    v1::{
        ErrorCode, ListWorkflowEventsResponse, ListWorkflowInvocationsResponse,
        SubmitWorkflowRequest, Workflow, WorkflowPageQuery,
    },
};
use patina_store::workflows::{
    self, DeleteWorkflowOutcome, SubmitWorkflowOutcome, WorkflowStoreError,
};
use sqlx::PgPool;

use crate::{
    NoStore,
    error::ApiError,
    extract::{ResourceId, Scope, decode, idempotency_key},
    gateway_discovery::{self, GatewayDiscoveries},
    no_store,
};

impl From<WorkflowStoreError> for ApiError {
    fn from(error: WorkflowStoreError) -> Self {
        match error {
            WorkflowStoreError::Page(field) => Self::validation(&field.path),
            _ => Self::internal(),
        }
    }
}

fn missing() -> ApiError {
    ApiError::not_found("The workflow was not found.")
}

pub(crate) async fn submit(
    State(pool): State<PgPool>,
    scope: Scope,
    Extension(discoveries): Extension<GatewayDiscoveries>,
    mut request: Request,
) -> Result<(StatusCode, NoStore<Json<Workflow>>), ApiError> {
    let key = idempotency_key(request.headers())?.to_owned();
    let body: SubmitWorkflowRequest = decode(&mut request)?;
    let scope = scope.as_store_scope();
    let mut outcome = workflows::submit_workflow(&pool, scope, &key, &body, Utc::now()).await?;
    if let Some(grant) = &body.tool_gateway
        && let SubmitWorkflowOutcome::CatalogRequired(pending) = outcome
    {
        let listed = pending
            .list(&discoveries.user_catalogs, grant)
            .await
            .map_err(gateway_discovery::catalog_error)?;
        outcome =
            workflows::submit_listed(&pool, scope, &key, &body, Utc::now(), Some(&listed)).await?;
    }
    match outcome {
        SubmitWorkflowOutcome::Accepted(workflow) | SubmitWorkflowOutcome::Replayed(workflow) => {
            Ok((StatusCode::ACCEPTED, no_store(Json(workflow))))
        }
        SubmitWorkflowOutcome::IdempotencyConflict => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::IdempotencyConflict,
            "The key was already used for a different workflow request.",
        )),
        SubmitWorkflowOutcome::PolicyRefused(refusal) => Err(refusal.into()),
        SubmitWorkflowOutcome::Catalog(r) => {
            Err(patina_store::catalog::CatalogError::Refused(r).into())
        }
        SubmitWorkflowOutcome::PlanLimitExceeded(details) => Err(ApiError::plan_limit(details)),
        SubmitWorkflowOutcome::InvalidDeadline => Err(ApiError::validation("deadlineAt")),
        SubmitWorkflowOutcome::Invalid(field) => Err(ApiError::validation(&field.path)),
        SubmitWorkflowOutcome::GatewayUnavailable => Err(ApiError::unsupported(
            "The application has no tool gateway registered.",
        )),
        SubmitWorkflowOutcome::CatalogRefused(reason) => {
            Err(gateway_discovery::catalog_error(reason))
        }
        SubmitWorkflowOutcome::CatalogRequired(_) => Err(gateway_discovery::unavailable()),
        SubmitWorkflowOutcome::ContractMismatch(path) => Err(ApiError::unsupported(format!(
            "Gateway contract mismatch at {path}."
        ))),
        SubmitWorkflowOutcome::LedgerUnavailable => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Unavailable,
            "The workflow ledger is unavailable.",
        )),
        SubmitWorkflowOutcome::AuthorityExceeded => Err(ApiError::new(
            StatusCode::FORBIDDEN,
            ErrorCode::AuthorityExceeded,
            "The workflow exceeds the available authority.",
        )),
        SubmitWorkflowOutcome::DepthExceeded => Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::CallDepthExceeded,
            "The workflow exceeds the execution depth.",
        )),
        SubmitWorkflowOutcome::BudgetUnavailable => Err(ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::ApplicationBudgetExhausted,
            "The application has reached its monthly USD budget.",
        )),
    }
}

pub(crate) async fn by_key(
    State(pool): State<PgPool>,
    scope: Scope,
    headers: HeaderMap,
) -> Result<NoStore<Json<Workflow>>, ApiError> {
    let workflow = workflows::find_workflow_by_idempotency_key(
        &pool,
        scope.as_store_scope(),
        idempotency_key(&headers)?,
    )
    .await?;
    Ok(no_store(Json(workflow.ok_or_else(missing)?)))
}

pub(crate) async fn get(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
) -> Result<NoStore<Json<Workflow>>, ApiError> {
    let workflow = workflows::get_workflow(&pool, scope.as_store_scope(), WorkflowId(id)).await?;
    Ok(no_store(Json(workflow.ok_or_else(missing)?)))
}

pub(crate) async fn events(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
    query: Result<Query<WorkflowPageQuery>, QueryRejection>,
) -> Result<NoStore<Json<ListWorkflowEventsResponse>>, ApiError> {
    let Query(page) = query?;
    let result = workflows::list_workflow_events(
        &pool,
        scope.as_store_scope(),
        WorkflowId(id),
        page.after,
        page.limit,
    )
    .await?;
    Ok(no_store(Json(result.ok_or_else(missing)?)))
}

pub(crate) async fn invocations(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
    query: Result<Query<WorkflowPageQuery>, QueryRejection>,
) -> Result<NoStore<Json<ListWorkflowInvocationsResponse>>, ApiError> {
    let Query(page) = query?;
    let result = workflows::list_workflow_invocations(
        &pool,
        scope.as_store_scope(),
        WorkflowId(id),
        page.after,
        page.limit,
    )
    .await?;
    Ok(no_store(Json(result.ok_or_else(missing)?)))
}

pub(crate) async fn cancel(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
) -> Result<NoStore<Json<Workflow>>, ApiError> {
    let workflow =
        workflows::cancel_workflow(&pool, scope.as_store_scope(), WorkflowId(id)).await?;
    Ok(no_store(Json(workflow.ok_or_else(missing)?)))
}

pub(crate) async fn delete(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
) -> Result<StatusCode, ApiError> {
    match workflows::delete_workflow(&pool, scope.as_store_scope(), WorkflowId(id)).await? {
        DeleteWorkflowOutcome::Deleted => Ok(StatusCode::NO_CONTENT),
        DeleteWorkflowOutcome::Running => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "Cancel the running workflow before deleting it.",
        )),
        DeleteWorkflowOutcome::NotFound => Err(missing()),
    }
}
