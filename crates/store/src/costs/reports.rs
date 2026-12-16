use crate::usage::usage_record_json;
use patina_contracts::{
    RunId,
    admin::{CostProvider, CostReport, CostReportQuery, RunCostReport, TopCostRuns},
    v1::UsageSlug,
};
use sqlx::{
    PgPool, Postgres, postgres::PgArguments, query::QueryScalar, query_scalar, types::Json,
};

use crate::StoreError;

use super::subscription_fee_json;

macro_rules! call_status {
    () => {
        "CASE WHEN c.credential_kind = 'subscription' THEN 'subscription'
              WHEN c.price_revision_id IS NULL AND c.catalog_prices IS NULL THEN 'unknown_price'
              WHEN c.finished_at IS NULL AND EXISTS (
                SELECT 1 FROM attempt a JOIN run r ON (r.id, r.fence) = (a.run_id, a.fence)
                WHERE r.application_id = c.application_id AND a.id = c.attempt_id AND a.ended_at IS NULL
                  AND r.status = 'running' AND r.lease_expires_at > statement_timestamp()
              ) THEN 'awaiting_usage'
              WHEN c.cost_usd IS NULL THEN 'unknown_usage'
              ELSE 'priced' END"
    };
}

macro_rules! cost_totals {
    () => {
        "jsonb_build_object(
           'knownTokenCostUsd', trim_scale(COALESCE(sum(
               COALESCE(cost_usd, CASE WHEN status = 'unknown_usage' AND (finished_at IS NULL OR abandoned)
                                      THEN recovery_estimated_cost_usd END)), 0))::text,
           'operatorTokenCostUsd', trim_scale(sum(cost_usd) FILTER (WHERE price_revision_id IS NOT NULL))::text,
           'catalogTokenCostUsd', trim_scale(sum(cost_usd) FILTER (WHERE catalog_prices IS NOT NULL))::text,
           'modelCalls', count(*),
           'pricedCalls', count(*) FILTER (WHERE status = 'priced'),
           'subscriptionCalls', count(*) FILTER (WHERE status = 'subscription'),
           'unknownPriceCalls', count(*) FILTER (WHERE status = 'unknown_price'),
           'unknownUsageCalls', count(*) FILTER (WHERE status = 'unknown_usage'),
           'awaitingUsageCalls', count(*) FILTER (WHERE status = 'awaiting_usage'),
           'webSearchRequests', COALESCE(sum(web_search_requests), 0),
           'webSearchCostUsd', trim_scale(COALESCE(sum(web_search_cost_usd), 0))::text)"
    };
}

macro_rules! model_call_scope {
    () => {
        "c.started_at >= $1::date::timestamp AT TIME ZONE 'UTC'
         AND c.started_at < $2::date::timestamp AT TIME ZONE 'UTC'
         AND ($3::uuid IS NULL OR c.application_id = $3)
         AND ($4::text IS NULL OR c.tenant_id = $4)
         AND ($5::text IS NULL OR c.provider = $5)
         AND ($6::text IS NULL OR c.model = $6)
         AND ($7::uuid IS NULL OR c.credential_id = $7)
         AND ($8::text IS NULL OR c.feature = $8)
         AND $9::text IS NULL"
    };
}

fn bind_report_filter<'q, T>(
    query: QueryScalar<'q, Postgres, T, PgArguments>,
    filter: &'q CostReportQuery,
) -> QueryScalar<'q, Postgres, T, PgArguments> {
    query
        .bind(filter.from)
        .bind(filter.to)
        .bind(filter.application_id.map(|id| id.0))
        .bind(filter.tenant_id.as_deref())
        .bind(filter.provider.map(CostProvider::as_str))
        .bind(filter.model.as_deref())
        .bind(filter.credential_id)
        .bind(filter.feature.as_deref())
        .bind(filter.service.as_ref().map(UsageSlug::as_str))
}

pub async fn cost_report(
    pool: &PgPool,
    filter: &CostReportQuery,
) -> Result<CostReport, StoreError> {
    let query = query_scalar(concat!(
        "WITH calls AS MATERIALIZED (
           SELECT c.*, ", call_status!(), " AS status,
                  date_trunc($10, c.started_at AT TIME ZONE 'UTC')::date AS period_start
           FROM operator_model_call c
           WHERE ", model_call_scope!(), "
         ), groups AS (
           SELECT period_start, application_id, tenant_id, provider, model, credential_kind,
                  credential_id, credential_name, feature, ", cost_totals!(), " AS totals
           FROM calls GROUP BY period_start, application_id, tenant_id, provider, model,
                               credential_kind, credential_id, credential_name, feature
         ), reported_usage_groups AS (
           SELECT date_trunc($10, u.occurred_at AT TIME ZONE 'UTC')::date AS period_start,
                  u.application_id, u.feature, u.service, sum(u.cost_usd) AS cost_usd
           FROM operator_reported_usage u
           WHERE u.occurred_at >= $1::date::timestamp AT TIME ZONE 'UTC'
             AND u.occurred_at < $2::date::timestamp AT TIME ZONE 'UTC'
             AND ($3 IS NULL OR u.application_id = $3)
             AND ($8 IS NULL OR u.feature = $8)
             AND ($9 IS NULL OR u.service = $9)
             AND $4 IS NULL AND $5 IS NULL AND $6 IS NULL AND $7 IS NULL
           GROUP BY period_start, u.application_id, u.feature, u.service
         ), months AS (
           SELECT series.month_start::date AS month FROM generate_series(
             date_trunc('month', $1::date::timestamp),
             date_trunc('month', ($2::date - 1)::timestamp), interval '1 month'
           ) AS series(month_start)
           WHERE $3 IS NULL AND $4 IS NULL AND $6 IS NULL
             AND $8 IS NULL AND $9 IS NULL
             AND series.month_start::date >= $1 AND series.month_start::date < $2
         ), fees AS (
           SELECT m.month, f.*
           FROM months m
           CROSS JOIN LATERAL (
             SELECT DISTINCT ON (f.account_id) f.*
             FROM operator_subscription_fee f
             WHERE f.effective_month <= m.month AND ($7 IS NULL OR f.account_id = $7)
             ORDER BY f.account_id, f.effective_month DESC
           ) f
           WHERE $5 IS NULL OR f.provider = $5
         )
         SELECT jsonb_build_object(
           'groups', COALESCE((SELECT jsonb_agg(jsonb_build_object(
               'periodStart', period_start, 'applicationId', application_id, 'tenantId', tenant_id,
               'provider', provider, 'model', model, 'credentialKind', credential_kind,
               'credentialId', credential_id, 'credentialName', credential_name, 'feature', feature, 'totals', totals)
             ORDER BY period_start, application_id, tenant_id, provider, model, credential_kind,
                      credential_id, credential_name, feature) FROM groups), '[]'::jsonb),
           'totals', (SELECT ", cost_totals!(), " FROM calls),
           'subscriptionFees', COALESCE((SELECT jsonb_agg(jsonb_build_object(
               'month', f.month, 'revision', ", subscription_fee_json!(), ")
               ORDER BY f.month, f.account_id) FROM fees f), '[]'::jsonb),
           'subscriptionFeeTotalUsd', (SELECT trim_scale(COALESCE(sum(monthly_fee_usd), 0))::text FROM fees),
           'reportedUsageGroups', COALESCE((SELECT jsonb_agg(jsonb_build_object(
               'periodStart', period_start, 'applicationId', application_id, 'feature', feature,
               'service', service, 'costUsd', trim_scale(cost_usd)::text)
               ORDER BY period_start, application_id, feature, service) FROM reported_usage_groups), '[]'::jsonb),
           'reportedUsageTotalUsd', (SELECT trim_scale(COALESCE(sum(cost_usd), 0))::text FROM reported_usage_groups))"
    ));
    let result: Json<CostReport> = bind_report_filter(query, filter)
        .bind(filter.period.as_str())
        .fetch_one(pool)
        .await?;
    Ok(result.0)
}

pub async fn top_cost_runs(
    pool: &PgPool,
    filter: &CostReportQuery,
) -> Result<TopCostRuns, StoreError> {
    let query = query_scalar(concat!(
        "WITH calls AS (
           SELECT c.application_id, c.run_id, c.id, c.model, c.provider,
                  COALESCE(c.cost_usd, CASE WHEN (",
        call_status!(),
        ") = 'unknown_usage'
                      AND (c.finished_at IS NULL OR c.abandoned) THEN c.recovery_estimated_cost_usd END) AS cost_usd
           FROM operator_model_call c
           WHERE ",
        model_call_scope!(),
        "
         ), costs AS (
           SELECT DISTINCT ON (application_id, run_id) application_id, run_id, model, provider,
                  sum(cost_usd) OVER (PARTITION BY application_id, run_id) AS total_cost_usd
           FROM calls WHERE cost_usd > 0
           ORDER BY application_id, run_id, cost_usd DESC, id DESC
         ), top_runs AS (
           SELECT costs.*, r.created_at, r.status
           FROM costs
           JOIN run r ON (r.application_id, r.id) = (costs.application_id, costs.run_id)
           ORDER BY costs.total_cost_usd DESC, costs.run_id DESC
           LIMIT 10
         )
         SELECT jsonb_build_object('runs', COALESCE(jsonb_agg(jsonb_build_object(
           'id', t.run_id, 'applicationId', t.application_id, 'createdAt', t.created_at,
           'status', t.status, 'model', t.model, 'provider', t.provider,
           'costUsd', trim_scale(t.total_cost_usd)::text)
           ORDER BY t.total_cost_usd DESC, t.run_id DESC), '[]'::jsonb))
         FROM top_runs t"
    ));
    let result: Json<TopCostRuns> = bind_report_filter(query, filter).fetch_one(pool).await?;
    Ok(result.0)
}

pub async fn run_cost_report(
    pool: &PgPool,
    run_id: RunId,
) -> Result<Option<RunCostReport>, StoreError> {
    let result: Option<Json<RunCostReport>> = query_scalar(concat!(
        "WITH calls AS MATERIALIZED (
           SELECT c.*, ", call_status!(), " AS status FROM operator_model_call c WHERE c.run_id = $1
         ), reported AS (
           SELECT u.* FROM operator_reported_usage u WHERE u.run_id = $1
         )
         SELECT jsonb_build_object(
           'runId', $1::uuid,
           'calls', COALESCE((SELECT jsonb_agg(jsonb_build_object(
               'id', id, 'attemptId', attempt_id, 'startedAt', started_at, 'finishedAt', finished_at,
               'provider', provider, 'model', model, 'credentialKind', credential_kind,
               'credentialId', credential_id, 'credentialName', credential_name, 'status', status,
               'priceSource', CASE WHEN price_revision_id IS NOT NULL THEN 'operator'
                                   WHEN catalog_prices IS NOT NULL THEN 'catalog' END,
               'priceRevisionId', price_revision_id, 'costUsd', trim_scale(
                   COALESCE(cost_usd, CASE WHEN status = 'unknown_usage' AND (finished_at IS NULL OR abandoned)
                                          THEN recovery_estimated_cost_usd END))::text,
               'usage', jsonb_build_object('inputTokens', input_tokens, 'cacheReadTokens', cache_read_tokens,
                 'cacheWriteTokens', cache_write_tokens, 'outputTokens', output_tokens,
                 'reasoningTokens', reasoning_tokens),
               'webSearchRequests', web_search_requests,
               'webSearchCostUsd', trim_scale(web_search_cost_usd)::text) ORDER BY started_at, id) FROM calls), '[]'::jsonb),
           'totals', (SELECT ", cost_totals!(), " FROM calls),
           'reportedUsage', COALESCE((SELECT jsonb_agg(", usage_record_json!(), "
               ORDER BY u.occurred_at, u.id) FROM reported u), '[]'::jsonb))
         WHERE EXISTS (SELECT 1 FROM calls) OR EXISTS (SELECT 1 FROM reported)
            OR EXISTS (SELECT 1 FROM run WHERE id = $1)"
    ))
    .bind(run_id.0)
    .fetch_optional(pool)
    .await?;
    Ok(result.map(|result| result.0))
}
