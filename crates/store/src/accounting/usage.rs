use patina_contracts::{
    ApplicationId,
    v1::{ReportUsageRequest, UsageRecord},
};
use sqlx::{PgPool, query, query_as, query_scalar, types::Json};

use crate::StoreError;

macro_rules! usage_record_json {
    () => {
        "jsonb_build_object(
            'id', u.id, 'service', u.service, 'quantity', u.quantity, 'unit', u.unit,
            'costUsd', trim_scale(u.cost_usd)::text, 'occurredAt', u.occurred_at,
            'createdAt', u.created_at, 'feature', u.feature, 'tags', u.tags,
            'runId', u.run_id, 'sessionId', u.session_id)"
    };
}
pub(crate) use usage_record_json;

pub enum ReportUsageOutcome {
    Created(UsageRecord),
    Replayed(UsageRecord),
    IdempotencyConflict,
    NotFound,
    InvalidOccurredAt,
}

pub async fn report_usage(
    pool: &PgPool,
    application: ApplicationId,
    key: &str,
    request: &ReportUsageRequest,
    digest: [u8; 32],
) -> Result<ReportUsageOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    query(
        "SELECT pg_advisory_xact_lock(hashtextextended('reported_usage/' || $1::text || '/' || $2, 0))",
    )
    .bind(application.0.to_string())
    .bind(key)
    .execute(&mut *tx)
    .await?;

    if let Some(session) = request.session_id
        && query_scalar::<_, bool>(
            "SELECT true FROM session WHERE (application_id, id) = ($1, $2)
             AND workflow_id IS NULL AND split_owner_node_id IS NULL AND deletion_requested_at IS NULL FOR SHARE",
        )
        .bind(application.0)
        .bind(session.0)
        .fetch_optional(&mut *tx)
        .await?
        .is_none()
    {
        return Ok(ReportUsageOutcome::NotFound);
    }
    if let Some(run) = request.run_id
        && query_scalar::<_, bool>(
            "SELECT true FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
             WHERE (r.application_id,r.id)=($1,$2) AND r.workflow_id IS NULL AND s.split_owner_node_id IS NULL FOR KEY SHARE OF r",
        )
        .bind(application.0)
        .bind(run.0)
        .fetch_optional(&mut *tx)
        .await?
        .is_none()
    {
        return Ok(ReportUsageOutcome::NotFound);
    }

    let existing: Option<(Vec<u8>, Json<UsageRecord>)> = query_as(concat!(
        "SELECT u.request_digest, ",
        usage_record_json!(),
        "
         FROM operator_reported_usage u WHERE u.application_id = $1 AND u.idempotency_key = $2"
    ))
    .bind(application.0)
    .bind(key)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some((existing_digest, Json(record))) = existing {
        tx.commit().await?;
        return Ok(if existing_digest == digest {
            ReportUsageOutcome::Replayed(record)
        } else {
            ReportUsageOutcome::IdempotencyConflict
        });
    }

    let created: Option<Option<Json<UsageRecord>>> = query_scalar(concat!(
        "WITH candidate AS (
            SELECT a.id, COALESCE($7::timestamptz, now()) AS occurred_at, a.run_retention_days
            FROM application a
            WHERE a.id = $1
         ), inserted AS (
            INSERT INTO operator_reported_usage (
                application_id, idempotency_key, request_digest, service, quantity, unit,
                occurred_at, cost_usd, feature, run_id, session_id, tags
            )
            SELECT id, $2, $3, $4, $5, $6, occurred_at, $8::text::numeric, $9, $10, $11, $12
            FROM candidate
            WHERE occurred_at BETWEEN now() - run_retention_days * interval '24 hours'
                                  AND now() + interval '24 hours'
            RETURNING *
         )
         SELECT (SELECT ",
        usage_record_json!(),
        " FROM inserted u) FROM candidate"
    ))
    .bind(application.0)
    .bind(key)
    .bind(digest.as_slice())
    .bind(request.service.as_str())
    .bind(request.quantity)
    .bind(request.unit.as_str())
    .bind(request.occurred_at)
    .bind(request.cost_usd.as_str())
    .bind(request.feature.as_deref())
    .bind(request.run_id.map(|id| id.0))
    .bind(request.session_id.map(|id| id.0))
    .bind(request.tags.as_ref().map(Json))
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;

    Ok(match created {
        Some(Some(Json(record))) => ReportUsageOutcome::Created(record),
        Some(None) => ReportUsageOutcome::InvalidOccurredAt,
        None => ReportUsageOutcome::NotFound,
    })
}
