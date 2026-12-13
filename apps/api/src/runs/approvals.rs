use axum::{
    extract::{Path, Request, State},
    http::StatusCode,
};
use patina_contracts::{
    RunId, WorkflowId,
    v1::{ApprovalDecision, DecideApprovalRequest, ErrorCode},
};
use patina_store::gateway::writes::{self, Decision};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    NoStore,
    error::ApiError,
    extract::{Scope, decode},
    no_store, resources,
};

pub(crate) async fn decide(
    State(pool): State<PgPool>,
    scope: Scope,
    Path(ids): Path<(String, String)>,
    request: Request,
) -> NoStore<Result<axum::Json<ApprovalDecision>, ApiError>> {
    answer(pool, scope, ids, request, false).await
}

pub(crate) async fn decide_workflow(
    State(pool): State<PgPool>,
    scope: Scope,
    Path(ids): Path<(String, String)>,
    request: Request,
) -> NoStore<Result<axum::Json<ApprovalDecision>, ApiError>> {
    answer(pool, scope, ids, request, true).await
}

async fn answer(
    pool: PgPool,
    scope: Scope,
    (owner, approval): (String, String),
    mut request: Request,
    workflow: bool,
) -> NoStore<Result<axum::Json<ApprovalDecision>, ApiError>> {
    no_store(
        async {
            let owner = parse_id(&owner)?;
            let approval = parse_id(&approval)?;
            let input: DecideApprovalRequest = decode(&mut request)?;
            let scope = scope.as_store_scope();
            let outcome = if workflow {
                writes::decide_workflow(&pool, scope, WorkflowId(owner), approval, input.decision)
                    .await?
            } else {
                writes::decide(&pool, scope, RunId(owner), approval, input.decision).await?
            };
            match outcome {
                Decision::Recorded(decision, at) => Ok(axum::Json(ApprovalDecision {
                    approval_id: approval,
                    decision,
                    decided_at: resources::timestamp(at),
                })),
                Decision::NotFound => Err(ApiError::not_found("The approval was not found.")),
                Decision::NotStanding => Err(ApiError::validation("decision")),
                Decision::Closed => Err(ApiError::new(
                    StatusCode::CONFLICT,
                    ErrorCode::Conflict,
                    "The approval was already answered, has expired, or its attempt was replaced.",
                )),
            }
        }
        .await,
    )
}

pub(super) fn parse_id(value: &str) -> Result<Uuid, ApiError> {
    let id: Uuid = value.parse().map_err(|_| ApiError::validation("request"))?;
    if value.len() != 36
        || (id.get_variant() != uuid::Variant::RFC4122 && !id.is_nil() && id != Uuid::max())
    {
        return Err(ApiError::validation("request"));
    }
    Ok(id)
}
