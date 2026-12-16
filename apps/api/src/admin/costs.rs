use axum::{
    Json,
    extract::{Query, Request, State, rejection::QueryRejection},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
};
use chrono::Datelike;
use patina_contracts::{
    RunId,
    admin::{
        CostBudgets, CostProvider, CostReport, CostReportQuery, CreateModelPriceRevision,
        CreateSubscriptionFeeRevision, ModelPriceList, ModelPriceRevision, RunCostReport,
        SubscriptionFeeList, SubscriptionFeeRevision, TopCostRuns, valid_cost_model, valid_name,
    },
    v1::ErrorCode,
};
use patina_store::costs::{self, SubscriptionFeeWrite};
use serde::Deserialize;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{error::ApiError, extract::ResourceId, no_store};

use super::routing::read_body;

admin_routes! {
    () {
        get "/costs/prices" => list_prices;
        post "/costs/prices" => create_price;
        get "/costs/subscription-fees" => list_fees;
        post "/costs/subscription-fees" => create_fee;
        get "/costs/budgets" => budgets;
        get "/costs/report" => report;
        get "/costs/top-runs" => top_runs;
        get "/costs/runs/{run_id}" => run_report;
    }
}

pub(super) async fn prevent_caching(request: Request, next: Next) -> Response {
    let path = request.uri().path();
    let uncached = path.starts_with("/costs/") || path == "/models";
    let response = next.run(request).await;
    if uncached {
        no_store(response).into_response()
    } else {
        response
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PricesQuery {
    provider: Option<CostProvider>,
    model: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FeesQuery {
    account_id: Option<Uuid>,
}

fn query_value<T>(query: Result<Query<T>, QueryRejection>) -> Result<T, ApiError> {
    query
        .map(|Query(value)| value)
        .map_err(|_| ApiError::validation("request"))
}

fn validate_model(model: Option<&str>) -> Result<(), ApiError> {
    if model.is_none_or(valid_cost_model) {
        Ok(())
    } else {
        Err(ApiError::validation("model"))
    }
}

async fn list_prices(
    State(pool): State<PgPool>,
    query: Result<Query<PricesQuery>, QueryRejection>,
) -> Result<Json<ModelPriceList>, ApiError> {
    let query = query_value(query)?;
    validate_model(query.model.as_deref())?;
    let revisions = costs::list_model_price_revisions(
        &pool,
        query.provider.map(CostProvider::as_str),
        query.model.as_deref(),
    )
    .await?;
    Ok(Json(ModelPriceList { revisions }))
}

async fn create_price(
    State(pool): State<PgPool>,
    request: Request,
) -> Result<(StatusCode, Json<ModelPriceRevision>), ApiError> {
    let input: CreateModelPriceRevision = read_body(request).await?;
    validate_model(Some(&input.model))?;
    if !(1..=9999).contains(&input.effective_from.year()) {
        return Err(ApiError::validation("effectiveFrom"));
    }
    let revision = costs::create_model_price_revision(&pool, &input)
        .await?
        .ok_or_else(|| conflict("A price revision already starts at that time."))?;
    Ok((StatusCode::CREATED, Json(revision)))
}

async fn list_fees(
    State(pool): State<PgPool>,
    query: Result<Query<FeesQuery>, QueryRejection>,
) -> Result<Json<SubscriptionFeeList>, ApiError> {
    let query = query_value(query)?;
    let revisions = costs::list_subscription_fee_revisions(&pool, query.account_id).await?;
    Ok(Json(SubscriptionFeeList { revisions }))
}

async fn create_fee(
    State(pool): State<PgPool>,
    request: Request,
) -> Result<(StatusCode, Json<SubscriptionFeeRevision>), ApiError> {
    let input: CreateSubscriptionFeeRevision = read_body(request).await?;
    if input.effective_month.day() != 1 || !(1..=9999).contains(&input.effective_month.year()) {
        return Err(ApiError::validation("effectiveMonth"));
    }
    match costs::create_subscription_fee_revision(&pool, &input).await? {
        SubscriptionFeeWrite::Created(revision) => Ok((StatusCode::CREATED, Json(revision))),
        SubscriptionFeeWrite::Conflict => Err(conflict(
            "A subscription fee revision already starts that month.",
        )),
        SubscriptionFeeWrite::AccountNotFound => Err(ApiError::not_found(
            "The subscription account was not found.",
        )),
    }
}

async fn budgets(State(pool): State<PgPool>) -> Result<Json<CostBudgets>, ApiError> {
    Ok(Json(costs::cost_budgets(&pool).await?))
}

async fn report(
    State(pool): State<PgPool>,
    query: Result<Query<CostReportQuery>, QueryRejection>,
) -> Result<Json<CostReport>, ApiError> {
    let query = report_query(query)?;
    Ok(Json(costs::cost_report(&pool, &query).await?))
}

async fn top_runs(
    State(pool): State<PgPool>,
    query: Result<Query<CostReportQuery>, QueryRejection>,
) -> Result<Json<TopCostRuns>, ApiError> {
    let query = report_query(query)?;
    Ok(Json(costs::top_cost_runs(&pool, &query).await?))
}

fn report_query(
    query: Result<Query<CostReportQuery>, QueryRejection>,
) -> Result<CostReportQuery, ApiError> {
    let query = query_value(query)?;
    validate_model(query.model.as_deref())?;
    if query
        .profile_id
        .as_ref()
        .is_some_and(|id| !valid_name(&id.0))
    {
        return Err(ApiError::validation("profileId"));
    }
    if !(1..=9999).contains(&query.from.year())
        || !(1..=9999).contains(&query.to.year())
        || query.from >= query.to
    {
        return Err(ApiError::validation("dateRange"));
    }
    if query
        .feature
        .as_deref()
        .is_some_and(|feature| !patina_contracts::v1::valid_run_feature(feature))
    {
        return Err(ApiError::validation("feature"));
    }
    Ok(query)
}

async fn run_report(
    State(pool): State<PgPool>,
    ResourceId(run_id): ResourceId,
) -> Result<Json<RunCostReport>, ApiError> {
    costs::run_cost_report(&pool, RunId(run_id))
        .await?
        .map(Json)
        .ok_or_else(|| ApiError::not_found("The run was not found."))
}

fn conflict(message: &'static str) -> ApiError {
    ApiError::new(StatusCode::CONFLICT, ErrorCode::Conflict, message)
}
