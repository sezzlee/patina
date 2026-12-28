use axum::{
    Json,
    extract::{Request, State},
    http::StatusCode,
};
use patina_contracts::v1::{ErrorCode, ReportUsageRequest, UsageRecord};
use patina_store::usage::{ReportUsageOutcome, report_usage};
use sqlx::PgPool;

use crate::{
    error::ApiError,
    extract::{Application, decode, idempotency_key},
};

pub(crate) async fn record(
    State(pool): State<PgPool>,
    Application(application): Application,
    mut request: Request,
) -> Result<(StatusCode, Json<UsageRecord>), ApiError> {
    let body: ReportUsageRequest = decode(&mut request)?;
    body.validate()?;
    let key = idempotency_key(request.headers())?;
    let digest = body.digest()?;
    match report_usage(&pool, application, key, &body, digest).await? {
        ReportUsageOutcome::Created(record) => Ok((StatusCode::CREATED, Json(record))),
        ReportUsageOutcome::Replayed(record) => Ok((StatusCode::OK, Json(record))),
        ReportUsageOutcome::IdempotencyConflict => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::IdempotencyConflict,
            "The idempotency key was already used with a different request.",
        )),
        ReportUsageOutcome::NotFound => {
            Err(ApiError::not_found("The run or session was not found."))
        }
        ReportUsageOutcome::InvalidOccurredAt => Err(ApiError::validation("occurredAt")),
    }
}

#[cfg(feature = "openapi")]
pub(crate) fn openapi() -> crate::openapi::operations::Route {
    use crate::openapi::operations::{
        APPLICATION_KEY, base, errors, idempotency_key, json, json_body,
    };
    use utoipa::openapi::path::{HttpMethod, PathItem};

    (
        "/v1/usage",
        PathItem::new(
            HttpMethod::Post,
            errors(
                base("reportUsage", APPLICATION_KEY)
                    .parameter(idempotency_key())
                    .request_body(Some(json_body::<ReportUsageRequest>()))
                    .response("200", json::<UsageRecord>("Previously recorded usage."))
                    .response("201", json::<UsageRecord>("Usage recorded.")),
                &[
                    ("400", "The request or idempotency key is invalid."),
                    ("404", "The run or session was not found."),
                    ("409", "The idempotency key conflicts."),
                    ("413", "Request body too large."),
                ],
            ),
        ),
    )
}
