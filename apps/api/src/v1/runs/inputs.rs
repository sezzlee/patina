use axum::{
    Json,
    extract::{Path, Request, State},
    http::StatusCode,
};
use patina_contracts::{
    RunId,
    v1::{AnswerRunInputRequest, ErrorCode, RunInputDetail, RunInputReceipt},
};
use patina_store::run_inputs::{self, Decided};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    NoStore,
    error::ApiError,
    extract::{Scope, decode},
    no_store,
};

pub(crate) async fn get(
    State(pool): State<PgPool>,
    scope: Scope,
    Path((run, input)): Path<(String, String)>,
) -> NoStore<Result<Json<RunInputDetail>, ApiError>> {
    no_store(
        async {
            let (run, input) = ids(&run, &input)?;
            run_inputs::application_detail(&pool, scope.as_store_scope(), run, input)
                .await?
                .map(Json)
                .ok_or_else(not_found)
        }
        .await,
    )
}

pub(crate) async fn decide(
    State(pool): State<PgPool>,
    scope: Scope,
    Path((run, input)): Path<(String, String)>,
    mut request: Request,
) -> NoStore<Result<Json<RunInputReceipt>, ApiError>> {
    no_store(
        async {
            let (run, input) = ids(&run, &input)?;
            let answer = decode::<AnswerRunInputRequest>(&mut request)?;
            answer_scoped(&pool, scope.as_store_scope(), run, input, &answer).await
        }
        .await,
    )
}

pub(crate) async fn get_scoped(
    pool: &PgPool,
    scope: patina_store::sessions::ActorScope<'_>,
    run: RunId,
    input: Uuid,
) -> Result<Json<RunInputDetail>, ApiError> {
    run_inputs::detail(pool, scope, run, input)
        .await?
        .map(Json)
        .ok_or_else(not_found)
}

pub(crate) async fn answer_scoped(
    pool: &PgPool,
    scope: patina_store::sessions::ActorScope<'_>,
    run: RunId,
    input: Uuid,
    answer: &AnswerRunInputRequest,
) -> Result<Json<RunInputReceipt>, ApiError> {
    match run_inputs::answer(pool, scope, run, input, answer).await? {
        Decided::Recorded(receipt) => Ok(Json(receipt)),
        Decided::NotFound => Err(not_found()),
        Decided::Invalid => Err(ApiError::validation(match answer {
            AnswerRunInputRequest::Answer { .. } => "value",
            _ => "content",
        })),
        Decided::Closed => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The input was already answered, has expired, or has closed.",
        )),
    }
}

pub(crate) fn not_found() -> ApiError {
    ApiError::not_found("The input was not found.")
}

pub(crate) fn ids(run: &str, input: &str) -> Result<(RunId, Uuid), ApiError> {
    Ok((RunId(parse_id(run)?), parse_id(input)?))
}

fn parse_id(value: &str) -> Result<Uuid, ApiError> {
    let id: Uuid = value.parse().map_err(|_| ApiError::validation("request"))?;
    if value.len() != 36
        || (id.get_variant() != uuid::Variant::RFC4122 && !id.is_nil() && id != Uuid::max())
    {
        return Err(ApiError::validation("request"));
    }
    Ok(id)
}
