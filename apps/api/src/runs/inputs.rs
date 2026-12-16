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
            let run = parse_id(&run)?;
            let input = parse_id(&input)?;
            let detail = run_inputs::detail(&pool, scope.as_store_scope(), RunId(run), input)
                .await?
                .ok_or_else(not_found)?;
            Ok(Json(detail))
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
            let run = parse_id(&run)?;
            let input = parse_id(&input)?;
            let answer = decode::<AnswerRunInputRequest>(&mut request)?;
            match run_inputs::answer(&pool, scope.as_store_scope(), RunId(run), input, &answer)
                .await?
            {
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
        .await,
    )
}

fn not_found() -> ApiError {
    ApiError::not_found("The input was not found.")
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
