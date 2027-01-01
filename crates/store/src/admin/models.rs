use std::collections::HashMap;

use patina_contracts::admin::{
    AdminModelPricing, CostProvider, ListAdminModelsResponse, ModelPriceSource, ModelWarning,
    SubscriptionModel,
};
use sqlx::{PgPool, query_as};

pub use crate::access::models::{PinnedModel, bundled_context};
use crate::access::models::{discovery, model_provider, provider_for, resolve};
use crate::{
    StoreError,
    accounting::costs::{catalog, effective_model_price},
};

pub async fn list(
    pool: &PgPool,
    reference: &str,
    selected: Option<&str>,
) -> Result<Option<ListAdminModelsResponse>, StoreError> {
    let Some(row) = discovery(&mut *pool.acquire().await?, reference).await? else {
        return Ok(None);
    };
    let provider = provider_for(reference, Some(&row));
    let ids: Vec<_> = row
        .models
        .iter()
        .map(|model| model.id.as_str())
        .chain(selected.filter(|id| !row.models.iter().any(|m| m.id == *id)))
        .collect();
    let prices = match provider {
        Some(provider) if !ids.is_empty() => operator_prices(pool, provider, &ids).await?,
        _ => HashMap::new(),
    };
    let describe = |id: &str, stored: Option<&SubscriptionModel>| {
        let provider = provider.map(|provider| model_provider(provider, id));
        let mut info = resolve(
            reference,
            provider,
            id,
            stored,
            row.operator_context_window(id),
        );
        let pricing = prices.get(id).cloned().or_else(|| {
            let (entry, _) = catalog::lookup(provider?, id)?;
            catalog::base_pricing(&entry.cost)
        });
        let warnings = info.warnings.get_or_insert_default();
        if stored.is_none() && !row.models.is_empty() {
            warnings.push(ModelWarning::ModelNotListed);
        }
        if reference.starts_with("apikey:") && pricing.is_none() {
            warnings.push(ModelWarning::PriceMissing);
        }
        if warnings.is_empty() {
            info.warnings = None;
        }
        info.pricing = pricing;
        info
    };
    Ok(Some(ListAdminModelsResponse {
        models_refreshed_at: row
            .models_refreshed_at
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
        resolved_model: selected
            .map(|id| describe(id, row.models.iter().find(|model| model.id == id))),
        models: row
            .models
            .iter()
            .map(|model| describe(&model.id, Some(model)))
            .collect(),
    }))
}

async fn operator_prices(
    pool: &PgPool,
    provider: CostProvider,
    ids: &[&str],
) -> Result<HashMap<String, AdminModelPricing>, StoreError> {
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
