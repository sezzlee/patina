use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use uuid::Uuid;

use crate::{
    ApplicationId, AttemptId, ProfileId, RunId, RunStatus,
    v1::{UsageRecord, UsageSlug},
};

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum CostProvider {
    OpenAi,
    Anthropic,
    Gemini,
    #[serde(rename = "openai_compatible")]
    OpenAiCompatible,
}

impl CostProvider {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
            Self::OpenAiCompatible => "openai_compatible",
        }
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(pattern = "^[0-9]{1,9}(\\.[0-9]{1,9})?$"))]
#[serde(transparent)]
pub struct UsdAmount(#[serde(deserialize_with = "usd_amount")] String);

impl UsdAmount {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn usd_amount<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let amount = String::deserialize(d)?;
    let (whole, fraction) = amount
        .split_once('.')
        .map_or((amount.as_str(), None), |(whole, fraction)| {
            (whole, Some(fraction))
        });
    if (1..=9).contains(&whole.len())
        && whole.bytes().all(|byte| byte.is_ascii_digit())
        && fraction.is_none_or(|fraction| {
            (1..=9).contains(&fraction.len()) && fraction.bytes().all(|byte| byte.is_ascii_digit())
        })
    {
        Ok(amount)
    } else {
        Err(D::Error::custom(
            "expected a nonnegative decimal string with up to nine digits on each side of the decimal point",
        ))
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelTokenPrices {
    pub uncached_input: UsdAmount,
    pub cache_read: UsdAmount,
    pub cache_write: UsdAmount,
    pub output: UsdAmount,
    /// Omit or pass null when reasoning tokens are priced as output tokens.
    pub reasoning: Option<UsdAmount>,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateModelPriceRevision {
    pub provider: CostProvider,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[!-~]{1,200}$"))]
    pub model: String,
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = String, format = DateTime)
    )]
    pub effective_from: DateTime<Utc>,
    pub usd_per_million: ModelTokenPrices,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ModelPriceRevision {
    pub id: Uuid,
    pub provider: CostProvider,
    pub model: String,
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = String, format = DateTime)
    )]
    pub effective_from: DateTime<Utc>,
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = String, format = DateTime)
    )]
    pub created_at: DateTime<Utc>,
    #[cfg_attr(feature = "openapi", schema(schema_with = response_prices))]
    pub usd_per_million: ModelTokenPrices,
}

#[cfg(feature = "openapi")]
fn response_prices() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
    use utoipa::openapi::{RefOr, Schema};

    let mut schema = super::openapi::response::<ModelTokenPrices>();
    if let RefOr::T(Schema::Object(prices)) = &mut schema {
        prices.required.push("reasoning".into());
    }
    schema
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ModelPriceList {
    pub revisions: Vec<ModelPriceRevision>,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateSubscriptionFeeRevision {
    pub account_id: Uuid,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = Date))]
    /// The first day of the UTC calendar month.
    pub effective_month: NaiveDate,
    pub monthly_fee_usd: UsdAmount,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionFeeRevision {
    pub id: Uuid,
    pub account_id: Uuid,
    pub account_name: String,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = Date))]
    pub effective_month: NaiveDate,
    pub monthly_fee_usd: UsdAmount,
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = String, format = DateTime)
    )]
    pub created_at: DateTime<Utc>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SubscriptionFeeList {
    pub revisions: Vec<SubscriptionFeeRevision>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CostPeriod {
    Day,
    Month,
}

impl CostPeriod {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Day => "day",
            Self::Month => "month",
        }
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CostReportQuery {
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, pattern = "^[a-z0-9._-]{1,64}$")
    )]
    pub feature: Option<String>,
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub service: Option<UsageSlug>,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = Date))]
    pub from: NaiveDate,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = Date))]
    pub to: NaiveDate,
    pub period: CostPeriod,
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub application_id: Option<ApplicationId>,
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub profile_id: Option<ProfileId>,
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub tenant_id: Option<String>,
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub provider: Option<CostProvider>,
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, pattern = "^[!-~]{1,200}$")
    )]
    pub model: Option<String>,
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub credential_id: Option<Uuid>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CostCredentialKind {
    ApiKey,
    Subscription,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ModelCostStatus {
    Priced,
    Subscription,
    UnknownPrice,
    UnknownUsage,
    AwaitingUsage,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ModelPriceSource {
    Operator,
    Catalog,
}

#[derive(Default, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ModelCallUsage {
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub input_tokens: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub cache_read_tokens: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub cache_write_tokens: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub output_tokens: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub reasoning_tokens: Option<i64>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ModelCallCost {
    pub id: Uuid,
    pub attempt_id: AttemptId,
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = String, format = DateTime)
    )]
    pub started_at: DateTime<Utc>,
    #[cfg_attr(
        feature = "openapi",
        schema(required = true, value_type = Option<String>, format = DateTime)
    )]
    pub finished_at: Option<DateTime<Utc>>,
    pub provider: CostProvider,
    pub model: String,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub credential_id: Option<Uuid>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub credential_name: Option<String>,
    pub credential_kind: CostCredentialKind,
    pub status: ModelCostStatus,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub price_source: Option<ModelPriceSource>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub price_revision_id: Option<Uuid>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    /// A decimal USD amount, or null when there is no per-call price.
    pub cost_usd: Option<String>,
    pub usage: ModelCallUsage,
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub web_search_requests: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    /// The provider's search fee in decimal USD, already included in `costUsd`.
    pub web_search_cost_usd: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CacheShare {
    pub read_tokens: i64,
    pub input_tokens: i64,
    pub measured_calls: i64,
    pub eligible_calls: i64,
    /// Fraction of measured input read from cache. Null without a valid measurement.
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0, maximum = 1))]
    pub share: Option<f64>,
}

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CacheWarningStatus {
    Pending,
    Insufficient,
    Ok,
    Low,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CacheWarning {
    #[serde(flatten)]
    pub cache: CacheShare,
    /// Pending until the run and its calls close. Low requires at least five measured calls and a share below 50%.
    pub status: CacheWarningStatus,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LowCacheRun {
    pub run_id: RunId,
    pub application_id: ApplicationId,
    pub cache_warning: CacheWarning,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CostTotals {
    pub runs: i64,
    pub subscription_runs: i64,
    /// Estimate at current API catalog list prices for subscription tokens. Never spent.
    pub subscription_estimate_usd: String,
    pub subscription_unpriced_calls: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cache_read_tokens: i64,
    /// Matching calls except the first physical call of each run, even if it fell outside the filter.
    pub after_first_cache: CacheShare,
    pub known_token_cost_usd: String,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub operator_token_cost_usd: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub catalog_token_cost_usd: Option<String>,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub model_calls: i64,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub priced_calls: i64,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub subscription_calls: i64,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub unknown_price_calls: i64,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub unknown_usage_calls: i64,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub awaiting_usage_calls: i64,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub web_search_requests: i64,
    /// Provider search fees in decimal USD, already included in `knownTokenCostUsd`.
    pub web_search_cost_usd: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CostGroup {
    /// Null when the run or its session is no longer retained.
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub profile_id: Option<ProfileId>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub feature: Option<String>,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = Date))]
    pub period_start: NaiveDate,
    pub application_id: ApplicationId,
    pub tenant_id: String,
    pub provider: CostProvider,
    pub model: String,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub credential_id: Option<Uuid>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub credential_name: Option<String>,
    pub credential_kind: CostCredentialKind,
    pub totals: CostTotals,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionFeeCharge {
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = Date))]
    pub month: NaiveDate,
    pub revision: SubscriptionFeeRevision,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CostReport {
    /// Retained runs with a matching call and low cache share across the entire run.
    pub low_cache_run_count: i64,
    /// Up to ten of these runs, most recently finished first.
    #[cfg_attr(feature = "openapi", schema(max_items = 10))]
    pub low_cache_runs: Vec<LowCacheRun>,
    /// Distinct across periods and models. Group counts cannot be added across days.
    pub run_counts: CostRunCounts,
    pub groups: Vec<CostGroup>,
    pub totals: CostTotals,
    pub subscription_fees: Vec<SubscriptionFeeCharge>,
    pub subscription_fee_total_usd: String,
    pub reported_usage_groups: Vec<ReportedUsageGroup>,
    pub reported_usage_total_usd: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct TopCostRuns {
    pub runs: Vec<TopCostRun>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct TopCostRun {
    pub id: RunId,
    pub application_id: ApplicationId,
    pub model: String,
    pub provider: CostProvider,
    pub cost_usd: String,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    pub created_at: DateTime<Utc>,
    pub status: RunStatus,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ReportedUsageGroup {
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = Date))]
    pub period_start: NaiveDate,
    pub application_id: ApplicationId,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub feature: Option<String>,
    pub service: UsageSlug,
    pub cost_usd: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunCostReport {
    /// All physical calls in the run, including the first.
    pub cache_warning: CacheWarning,
    pub run_id: RunId,
    pub calls: Vec<ModelCallCost>,
    pub totals: CostTotals,
    pub reported_usage: Vec<UsageRecord>,
}

#[must_use]
pub fn valid_cost_model(model: &str) -> bool {
    crate::v1::visible_ascii(model, 1, 200)
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CostRunCounts {
    pub api_key_runs: i64,
    pub application: BTreeMap<String, i64>,
    pub profile: BTreeMap<String, i64>,
    /// Keys are provider/model.
    pub model: BTreeMap<String, i64>,
    pub credential: BTreeMap<String, i64>,
    pub provider: BTreeMap<String, i64>,
    pub feature: BTreeMap<String, i64>,
    /// Keys are applicationId/tenantId.
    pub tenant: BTreeMap<String, i64>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CostBudgets {
    /// First day of the current UTC month.
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = Date))]
    pub month: NaiveDate,
    pub budgets: Vec<ApplicationBudget>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ApplicationBudget {
    pub application_id: ApplicationId,
    pub application_name: String,
    pub monthly_budget_usd: UsdAmount,
    /// Known model costs and reported usage this month, excluding subscription fees.
    pub spent_usd: String,
}
