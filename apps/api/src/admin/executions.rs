use axum::{Json, extract::State, response::IntoResponse};
use patina_contracts::ApplicationId;
use sqlx::PgPool;

use crate::plans::{admin_detail, admin_list, admin_preview, admin_receipt};
use crate::{error::ApiError, extract::ResourceId, no_store};

admin_routes! {
    () {
        post "/applications/{application_id}/executions/{root_id}/resume" => resume_execution;
        get "/applications/{application_id}/executions/{root_id}" => tree;
        post "/applications/{application_id}/executions/{root_id}/plans/{plan_id}/publication/preview" => admin_preview;
        get "/applications/{application_id}/executions/{root_id}/plans/{plan_id}/publications/{receipt_id}" => admin_receipt;
        get "/applications/{application_id}/executions/{root_id}/plans" => admin_list;
        get "/applications/{application_id}/executions/{root_id}/plans/{plan_id}" => admin_detail;
    }
}

async fn tree(
    State(pool): State<PgPool>,
    path: Result<axum::extract::Path<(String, String)>, axum::extract::rejection::PathRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let axum::extract::Path((app, root)) = path?;
    let access =
        patina_store::evidence::Access::Operator(ApplicationId(ResourceId::parse(&app)?.0));
    let trace = patina_store::evidence::tree(&pool, access, ResourceId::parse(&root)?.0)
        .await?
        .ok_or_else(|| ApiError::not_found("The execution was not found."))?;
    Ok(no_store(Json(trace)))
}

async fn resume_execution(
    State(pool): State<PgPool>,
    path: Result<axum::extract::Path<(String, String)>, axum::extract::rejection::PathRejection>,
    headers: axum::http::HeaderMap,
    body: Result<
        Json<patina_contracts::v1::ResumeRunRequest>,
        axum::extract::rejection::JsonRejection,
    >,
) -> Result<impl IntoResponse, ApiError> {
    let axum::extract::Path((app, root)) = path?;
    let application_id = ApplicationId(ResourceId::parse(&app)?.0);
    let id = ResourceId::parse(&root)?.0;
    let Json(body) = body?;
    let key = crate::extract::idempotency_key(&headers)?;
    let (tenant, actor) = patina_store::limit_waits::execution_owner(&pool, application_id, id)
        .await?
        .ok_or_else(|| ApiError::not_found("The execution was not found."))?;
    let scope = patina_store::sessions::ActorScope {
        application_id,
        tenant_id: &tenant,
        actor_id: &actor,
    };
    let result = patina_store::limit_waits::resume_execution(
        &pool,
        scope,
        id,
        key,
        body,
        patina_store::limit_waits::Authority::Operator,
    )
    .await?;
    crate::runs::execution_receipt(id, &result)
}
