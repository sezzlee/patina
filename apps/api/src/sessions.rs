#[cfg(feature = "openapi")]
pub(super) mod openapi;

use axum::{
    Json,
    extract::{Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use patina_contracts::{
    SessionId,
    v1::{CreateSessionRequest, ErrorCode, PositiveInt, SessionDeletionReceipt, SessionResponse},
};
use patina_store::sessions::{
    CreateSessionOutcome, RequestSessionDeletionOutcome, create_session,
    find_session_deletion_receipt, request_session_deletion,
};
use sqlx::PgPool;

use crate::{
    error::ApiError,
    extract::{ResourceId, Scope, decode},
    no_store,
    resources::timestamp,
};

pub(crate) async fn create(
    State(pool): State<PgPool>,
    scope: Scope,
    mut request: Request,
) -> Result<(StatusCode, Json<SessionResponse>), ApiError> {
    let request: CreateSessionRequest = decode(&mut request)?;
    request.validate()?;
    // Revision zero cannot exist. It preserves grant lookup for out-of-range wire revisions.
    let revision = request
        .profile_revision
        .map(|revision| i32::try_from(PositiveInt::get(revision)).unwrap_or(0));
    let policy = request
        .policy
        .as_ref()
        .map(serde_json::to_value)
        .transpose()?;
    let session = match create_session(
        &pool,
        scope.as_store_scope(),
        &request.profile_id,
        revision,
        policy.as_ref(),
    )
    .await?
    {
        CreateSessionOutcome::Created(session) => session,
        CreateSessionOutcome::ProfileNotAllowed => {
            return Err(ApiError::forbidden(
                "The profile is not available to this application.",
            ));
        }
        CreateSessionOutcome::ProfileRevisionNotFound => {
            return Err(ApiError::not_found("The profile revision was not found."));
        }
        CreateSessionOutcome::PolicyRefused(refusal) => return Err(refusal.into()),
    };
    Ok((
        StatusCode::CREATED,
        Json(SessionResponse {
            id: session.id,
            profile_id: session.profile_id,
            profile_revision: session.profile_revision,
            tenant_id: session.tenant_id,
            actor_id: session.actor_id,
            created_at: timestamp(session.created_at),
        }),
    ))
}

pub(crate) async fn delete(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(session_id): ResourceId,
) -> Result<StatusCode, ApiError> {
    match request_session_deletion(&pool, scope.as_store_scope(), SessionId(session_id)).await? {
        // As in TS, an unknown or out-of-scope session also answers 204: deletion stays
        // idempotent and does not reveal whether the session exists.
        RequestSessionDeletionOutcome::Accepted | RequestSessionDeletionOutcome::NotFound => {
            Ok(StatusCode::NO_CONTENT)
        }
        RequestSessionDeletionOutcome::Busy => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::SessionBusy,
            "The session already has an active run.",
        )),
    }
}

pub(crate) async fn deletion_receipt(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(session_id): ResourceId,
) -> Result<Response, ApiError> {
    let session_id = SessionId(session_id);
    let state = find_session_deletion_receipt(&pool, scope.as_store_scope(), session_id)
        .await?
        .ok_or_else(|| ApiError::not_found("The deletion receipt was not found."))?;
    Ok(no_store(Json(SessionDeletionReceipt::Session { session_id, state })).into_response())
}
