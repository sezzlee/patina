use std::collections::HashMap;

use oi_kit_provider_types::canonical::Modality;
use patina_contracts::admin::{
    AdminModel, AdminModelPricing, CatalogMatch, CostProvider, ModelPriceSource, SubscriptionModel,
    SubscriptionProvider,
};
use sqlx::{PgPool, query_as, types::Json};

use crate::{
    StoreError,
    costs::{catalog, effective_model_price},
};

pub(super) fn key_provider(provider: &str) -> Option<CostProvider> {
    catalog::PROVIDERS
        .into_iter()
        .find(|candidate| candidate.as_str() == provider)
}

pub(super) fn subscription_provider(provider: SubscriptionProvider) -> CostProvider {
    match provider {
        SubscriptionProvider::Chatgpt => CostProvider::OpenAi,
        SubscriptionProvider::Claude => CostProvider::Anthropic,
        SubscriptionProvider::Antigravity => CostProvider::Gemini,
    }
}

pub(super) fn model_provider(provider: CostProvider, model: &str) -> CostProvider {
    if matches!(provider, CostProvider::Gemini) && model.starts_with("claude-") {
        return CostProvider::Anthropic;
    }
    provider
}

pub async fn list(pool: &PgPool, reference: &str) -> Result<Option<Vec<AdminModel>>, StoreError> {
    let (provider, models): (Option<CostProvider>, Option<Json<Vec<SubscriptionModel>>>) =
        if let Some(name) = reference.strip_prefix("apikey:") {
            let row: Option<(String, Json<Vec<SubscriptionModel>>)> =
                query_as("SELECT provider, models FROM provider_key WHERE name = $1")
                    .bind(name)
                    .fetch_optional(pool)
                    .await?;
            match row {
                Some((provider, models)) => (key_provider(&provider), Some(models)),
                None => return Ok(None),
            }
        } else if let Some((provider, name)) = SubscriptionProvider::parse_credential_ref(reference)
        {
            let row: Option<(Json<Vec<SubscriptionModel>>,)> = query_as(
                "SELECT models FROM subscription_account WHERE provider = $1 AND name = $2",
            )
            .bind(provider.as_str())
            .bind(name)
            .fetch_optional(pool)
            .await?;
            (
                Some(subscription_provider(provider)),
                row.map(|(models,)| models),
            )
        } else {
            return Ok(None);
        };
    let Some(Json(models)) = models else {
        return Ok(None);
    };
    let prices = match provider {
        Some(provider) if !models.is_empty() => operator_prices(pool, provider, &models).await?,
        _ => HashMap::new(),
    };
    Ok(Some(
        models
            .into_iter()
            .map(|model| {
                let pricing = prices.get(&model.id).cloned();
                let provider = provider.map(|provider| model_provider(provider, &model.id));
                join_catalog(provider, model, pricing)
            })
            .collect(),
    ))
}

async fn operator_prices(
    pool: &PgPool,
    provider: CostProvider,
    models: &[SubscriptionModel],
) -> Result<HashMap<String, AdminModelPricing>, StoreError> {
    let ids: Vec<&str> = models.iter().map(|model| model.id.as_str()).collect();
    let providers: Vec<&str> = ids
        .iter()
        .map(|id| model_provider(provider, id).as_str())
        .collect();
    let prices: Vec<(String, f64, f64, f64)> = query_as(concat!(
        "SELECT model.id, price.uncached_input, price.output, price.cache_read
         FROM unnest($1::text[], $2::text[]) AS model(provider, id)
         CROSS JOIN LATERAL (
           SELECT p.uncached_input::float8, p.output::float8, p.cache_read::float8",
        effective_model_price!("model.provider", "model.id", "statement_timestamp()"),
        ") AS price",
    ))
    .bind(providers)
    .bind(ids)
    .fetch_all(pool)
    .await?;
    Ok(prices
        .into_iter()
        .map(|(id, input, output, cache_read)| {
            (
                id,
                AdminModelPricing {
                    input_per_m_tok: input,
                    output_per_m_tok: output,
                    cached_input_per_m_tok: Some(cache_read),
                    source: ModelPriceSource::Operator,
                },
            )
        })
        .collect())
}

fn join_catalog(
    provider: Option<CostProvider>,
    stored: SubscriptionModel,
    operator_price: Option<AdminModelPricing>,
) -> AdminModel {
    let id = stored.id;
    let (model, catalog_match) = provider
        .and_then(|provider| catalog::lookup(provider, &id))
        .map_or((None, CatalogMatch::None), |(model, matched)| {
            (Some(model), matched)
        });
    AdminModel {
        id,
        display_name: model
            .filter(|entry| !entry.name.is_empty())
            .map(|entry| entry.name.clone()),
        context_window: model
            .map(|entry| entry.limit.context)
            .filter(|&limit| limit > 0),
        max_output_tokens: model
            .and_then(|entry| entry.limit.output)
            .filter(|&limit| limit > 0),
        reasoning_efforts: Some(catalog::known_efforts(&stored.efforts))
            .filter(|efforts| !efforts.is_empty())
            .or_else(|| model.and_then(catalog::reasoning_efforts)),
        image_input: model
            .filter(|entry| !entry.modalities.input.is_empty())
            .map(|entry| entry.modalities.input.contains(&Modality::Image)),
        pricing: operator_price
            .or_else(|| model.and_then(|entry| catalog::base_pricing(&entry.cost))),
        catalog_match,
    }
}
