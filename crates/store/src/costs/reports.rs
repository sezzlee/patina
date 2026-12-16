use std::collections::HashMap;

use crate::usage::usage_record_json;
use patina_contracts::{
    RunId,
    admin::{CostBudgets, CostProvider, CostReport, CostReportQuery, RunCostReport, TopCostRuns},
    v1::UsageSlug,
};
use sqlx::{
    PgPool, Postgres, postgres::PgArguments, query::QueryScalar, query_scalar, types::Json,
};

use crate::StoreError;

use super::{catalog, subscription_fee_json};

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

// Keep the same missing-usage checks and tier ordering as FINISH_MODEL_CALL_SQL.
// Catalog prices include reasoning in output. Subscription searches have no token price.
macro_rules! subscription_estimate {
    ($prices:literal) => {
        concat!("CASE WHEN c.credential_kind = 'subscription'
                       AND c.input_tokens IS NOT NULL AND c.output_tokens IS NOT NULL
                       AND (c.reasoning_tokens IS NULL OR c.reasoning_tokens <= c.output_tokens)
                       AND c.input_tokens::numeric >= COALESCE(c.cache_read_tokens, 0)::numeric + COALESCE(c.cache_write_tokens, 0)
                  THEN (
                    SELECT CASE
                      WHEN (c.cache_read_tokens IS NOT NULL OR c.input_tokens = 0 OR p.cache_read = p.uncached_input)
                       AND (c.cache_write_tokens IS NOT NULL OR c.input_tokens = 0 OR p.cache_write = p.uncached_input
                            OR (c.provider = 'openai' AND p.cache_write = 0))
                      THEN (
                        (c.input_tokens::numeric - COALESCE(c.cache_read_tokens, 0) - COALESCE(c.cache_write_tokens, 0)) * p.uncached_input
                        + COALESCE(c.cache_read_tokens, 0) * p.cache_read
                        + COALESCE(c.cache_write_tokens, 0) * p.cache_write
                        + c.output_tokens * p.output
                      ) * 0.000001::numeric END
                    FROM jsonb_to_recordset(", $prices, "::jsonb -> (c.provider || ':' || c.model)) AS p(
                        above_input_tokens numeric, uncached_input numeric, cache_read numeric,
                        cache_write numeric, output numeric)
                    WHERE p.above_input_tokens IS NULL OR c.input_tokens > p.above_input_tokens
                    ORDER BY p.above_input_tokens DESC NULLS LAST LIMIT 1
                  ) END AS subscription_estimate_usd")
    };
}

fn subscription_prices(models: Vec<(String, String)>) -> Json<HashMap<String, Vec<catalog::Rate>>> {
    let mut prices = HashMap::with_capacity(models.len());
    for (provider, model) in models {
        if let Some(tiers) = catalog::fallback_prices(&model).remove(provider.as_str()) {
            prices.insert(format!("{provider}:{model}"), tiers);
        }
    }
    Json(prices)
}

macro_rules! known_cost {
    () => {
        "COALESCE(cost_usd, CASE WHEN status = 'unknown_usage' AND (finished_at IS NULL OR abandoned)
                                 THEN recovery_estimated_cost_usd END)"
    };
}

macro_rules! cost_totals {
    () => {
        concat!("jsonb_build_object(
           'runs', count(DISTINCT run_id),
           'subscriptionRuns', count(DISTINCT run_id) FILTER (WHERE status = 'subscription'),
           'subscriptionEstimateUsd', trim_scale(COALESCE(sum(subscription_estimate_usd), 0))::text,
           'subscriptionUnpricedCalls', count(*) FILTER (WHERE status = 'subscription' AND subscription_estimate_usd IS NULL),
           'inputTokens', COALESCE(sum(input_tokens), 0),
           'outputTokens', COALESCE(sum(output_tokens), 0),
           'cacheReadTokens', COALESCE(sum(cache_read_tokens), 0),
           'knownTokenCostUsd', trim_scale(COALESCE(sum(", known_cost!(), "), 0))::text,
           'operatorTokenCostUsd', trim_scale(sum(cost_usd) FILTER (WHERE price_revision_id IS NOT NULL))::text,
           'catalogTokenCostUsd', trim_scale(sum(cost_usd) FILTER (WHERE has_catalog_prices))::text,
           'modelCalls', count(*),
           'pricedCalls', count(*) FILTER (WHERE status = 'priced'),
           'subscriptionCalls', count(*) FILTER (WHERE status = 'subscription'),
           'unknownPriceCalls', count(*) FILTER (WHERE status = 'unknown_price'),
           'unknownUsageCalls', count(*) FILTER (WHERE status = 'unknown_usage'),
           'awaitingUsageCalls', count(*) FILTER (WHERE status = 'awaiting_usage'),
           'webSearchRequests', COALESCE(sum(web_search_requests), 0),
           'webSearchCostUsd', trim_scale(COALESCE(sum(web_search_cost_usd), 0))::text)")
    };
}

// A run can span multiple dates, connections and models. Count it once per dimension.
macro_rules! run_counts {
    ($key:literal) => {
        concat!(
            "(SELECT COALESCE(jsonb_object_agg(key, runs), '{}') FROM (
            SELECT ",
            $key,
            " AS key, count(DISTINCT run_id) AS runs FROM calls GROUP BY 1
        ) counts)"
        )
    };
}

macro_rules! calls_with_profile {
    () => {
        " FROM operator_model_call c
          LEFT JOIN run r ON (r.application_id, r.id) = (c.application_id, c.run_id)
          LEFT JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id) "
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
         AND $9::text IS NULL AND ($10::text IS NULL OR s.profile_id = $10)"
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
        .bind(filter.profile_id.as_ref().map(|id| id.0.as_str()))
}

pub async fn cost_report(
    pool: &PgPool,
    filter: &CostReportQuery,
) -> Result<CostReport, StoreError> {
    // Keep the model lookup and call totals on the same snapshot as new calls arrive.
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await?;
    let models = bind_report_filter(
        query_scalar(concat!(
            "SELECT DISTINCT (c.provider, c.model)",
            calls_with_profile!(),
            "WHERE c.credential_kind = 'subscription' AND ",
            model_call_scope!()
        )),
        filter,
    )
    .fetch_all(&mut *tx)
    .await?;
    let query = query_scalar(concat!(
        "WITH calls AS MATERIALIZED (
           SELECT c.application_id, s.profile_id, c.tenant_id, c.provider, c.model, c.credential_kind,
                  c.credential_id, c.credential_name, c.feature, c.run_id, c.finished_at, c.abandoned,
                  c.input_tokens, c.output_tokens, c.cache_read_tokens, c.cost_usd, c.recovery_estimated_cost_usd,
                  c.price_revision_id, c.catalog_prices IS NOT NULL AS has_catalog_prices,
                  c.web_search_requests, c.web_search_cost_usd, ", call_status!(), " AS status, ", subscription_estimate!("$12"), ",
                  date_trunc($11, c.started_at AT TIME ZONE 'UTC')::date AS period_start",
           calls_with_profile!(), "WHERE ", model_call_scope!(), "
         ), groups AS (
           SELECT period_start, application_id, profile_id, tenant_id, provider, model, credential_kind,
                  credential_id, credential_name, feature, ", cost_totals!(), " AS totals
           FROM calls GROUP BY period_start, application_id, profile_id, tenant_id, provider, model,
                               credential_kind, credential_id, credential_name, feature
         ), reported_usage_groups AS (
           SELECT date_trunc($11, u.occurred_at AT TIME ZONE 'UTC')::date AS period_start,
                  u.application_id, u.feature, u.service, sum(u.cost_usd) AS cost_usd
           FROM operator_reported_usage u
           WHERE u.occurred_at >= $1::date::timestamp AT TIME ZONE 'UTC'
             AND u.occurred_at < $2::date::timestamp AT TIME ZONE 'UTC'
             AND ($3 IS NULL OR u.application_id = $3)
             AND ($8 IS NULL OR u.feature = $8)
             AND ($9 IS NULL OR u.service = $9)
             AND $4 IS NULL AND $5 IS NULL AND $6 IS NULL AND $7 IS NULL AND $10 IS NULL
           GROUP BY period_start, u.application_id, u.feature, u.service
         ), months AS (
           SELECT series.month_start::date AS month FROM generate_series(
             date_trunc('month', $1::date::timestamp),
             date_trunc('month', ($2::date - 1)::timestamp), interval '1 month'
           ) AS series(month_start)
           WHERE $3 IS NULL AND $4 IS NULL AND $6 IS NULL
             AND $8 IS NULL AND $9 IS NULL AND $10 IS NULL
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
           'runCounts', jsonb_build_object(
               'apiKeyRuns', (SELECT count(DISTINCT run_id) FROM calls WHERE credential_kind = 'api_key'),
               'application', ", run_counts!("application_id"), ",
               'profile', ", run_counts!("COALESCE(profile_id, '')"), ",
               'model', ", run_counts!("provider || '/' || model"), ",
               'credential', ", run_counts!("COALESCE(credential_id::text, credential_name, '')"), ",
               'provider', ", run_counts!("provider"), ",
               'feature', ", run_counts!("COALESCE(feature, '')"), ",
               'tenant', ", run_counts!("application_id::text || '/' || tenant_id"), "),
           'groups', COALESCE((SELECT jsonb_agg(jsonb_build_object(
               'periodStart', period_start, 'applicationId', application_id, 'profileId', profile_id, 'tenantId', tenant_id,
               'provider', provider, 'model', model, 'credentialKind', credential_kind,
               'credentialId', credential_id, 'credentialName', credential_name, 'feature', feature, 'totals', totals)
             ORDER BY period_start, application_id, profile_id, tenant_id, provider, model, credential_kind,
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
        .bind(subscription_prices(models))
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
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
           ", calls_with_profile!(), "WHERE ",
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
    // Keep the model lookup and call totals on the same snapshot as new calls arrive.
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await?;
    let models = query_scalar(
        "SELECT DISTINCT (provider, model) FROM operator_model_call
         WHERE run_id = $1 AND credential_kind = 'subscription'",
    )
    .bind(run_id.0)
    .fetch_all(&mut *tx)
    .await?;
    let result: Option<Json<RunCostReport>> = query_scalar(concat!(
        "WITH calls AS MATERIALIZED (
           SELECT c.*, c.catalog_prices IS NOT NULL AS has_catalog_prices, ", call_status!(), " AS status, ", subscription_estimate!("$2"), " FROM operator_model_call c WHERE c.run_id = $1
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
                                   WHEN has_catalog_prices THEN 'catalog' END,
               'priceRevisionId', price_revision_id, 'costUsd', trim_scale(
                   ", known_cost!(), ")::text,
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
    .bind(subscription_prices(models))
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(result.map(|result| result.0))
}

pub async fn cost_budgets(pool: &PgPool) -> Result<CostBudgets, StoreError> {
    let result: Json<CostBudgets> = query_scalar(concat!(
        "WITH period AS (
           SELECT date_trunc('month', now(), 'UTC') AS start_at, now() AS end_at
         ), budgeted AS (
           SELECT a.id, a.name, a.monthly_budget_usd,
              COALESCE((SELECT sum(", known_cost!(), ") FROM (
                  SELECT c.*, ", call_status!(), " AS status
                  FROM operator_model_call c
                  WHERE c.application_id = a.id AND c.credential_kind = 'api_key'
                    AND c.started_at BETWEEN p.start_at AND p.end_at
              ) calls), 0)
              + COALESCE((SELECT sum(u.cost_usd) FROM operator_reported_usage u
                  WHERE u.application_id = a.id AND u.occurred_at BETWEEN p.start_at AND p.end_at), 0) AS spent
           FROM application a CROSS JOIN period p WHERE a.monthly_budget_usd IS NOT NULL
         )
         SELECT jsonb_build_object(
           'month', (start_at AT TIME ZONE 'UTC')::date,
           'budgets', (SELECT COALESCE(jsonb_agg(jsonb_build_object(
             'applicationId', id, 'applicationName', name,
             'monthlyBudgetUsd', monthly_budget_usd::text, 'spentUsd', trim_scale(spent)::text)
             ORDER BY name), '[]') FROM budgeted)
         ) FROM period"
    )).fetch_one(pool).await?;
    Ok(result.0)
}
