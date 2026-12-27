use std::collections::HashMap;

use chrono::{DateTime, Utc};
use oi_kit_provider_types::{
    canonical::{CanonicalModel, Modality, ThinkingMode},
    model::DEFAULT_CONTEXT_LIMIT,
};
use patina_contracts::admin::{
    AdminModel, AdminModelPricing, CatalogMatch, CostProvider, ListAdminModelsResponse,
    ModelCapabilities, ModelContextSource, ModelPriceSource, ModelThinkingMode, ModelWarning,
    SubscriptionModel, SubscriptionProvider,
};
use patina_contracts::v1::ReasoningEffort;
use serde::Deserialize;
use sqlx::{PgConnection, PgPool, query_as, types::Json};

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

pub(crate) fn complete(value: &serde_json::Value) -> bool {
    Vec::<SubscriptionModel>::deserialize(value).is_ok_and(|models| {
        let mut ids = std::collections::HashSet::new();
        !models.is_empty()
            && models
                .iter()
                .all(|model| !model.id.trim().is_empty() && ids.insert(&model.id))
    })
}

#[derive(sqlx::FromRow)]
pub(super) struct Discovery {
    provider: String,
    pub models: Json<Vec<SubscriptionModel>>,
    models_refreshed_at: Option<DateTime<Utc>>,
    pub verified_key: bool,
}

pub(super) async fn discovery(
    connection: &mut PgConnection,
    reference: &str,
) -> Result<Option<Discovery>, StoreError> {
    if let Some(name) = reference.strip_prefix("apikey:") {
        Ok(query_as(
            "SELECT provider, models, models_refreshed_at, verified_at IS NOT NULL AS verified_key
                     FROM provider_key WHERE name = $1 FOR SHARE",
        )
        .bind(name)
        .fetch_optional(connection)
        .await?)
    } else if let Some((provider, name)) = SubscriptionProvider::parse_credential_ref(reference) {
        Ok(query_as(
            "SELECT provider, models, models_refreshed_at, false AS verified_key
                     FROM subscription_account WHERE provider = $1 AND name = $2 FOR SHARE",
        )
        .bind(provider.as_str())
        .bind(name)
        .fetch_optional(connection)
        .await?)
    } else {
        Ok(None)
    }
}

pub(super) fn provider_for(reference: &str, discovery: Option<&Discovery>) -> Option<CostProvider> {
    SubscriptionProvider::parse_credential_ref(reference)
        .map(|(provider, _)| subscription_provider(provider))
        .or_else(|| key_provider(&discovery?.provider))
}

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
        let mut info = resolve(provider, id, stored);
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

fn bundled(
    provider: Option<CostProvider>,
    id: &str,
) -> Option<(&'static CanonicalModel, CatalogMatch)> {
    if let Some(provider) = provider {
        return catalog::lookup(provider, id);
    }
    let mut entries = catalog::PROVIDERS
        .into_iter()
        .filter_map(|provider| catalog::lookup(provider, id));
    let entry = entries.next()?;
    entries.next().is_none().then_some(entry)
}

pub(super) fn resolve(
    provider: Option<CostProvider>,
    id: &str,
    stored: Option<&SubscriptionModel>,
) -> AdminModel {
    use ModelContextSource::{Catalog, Estimate, Provider};
    let (model, catalog_match) = bundled(provider, id)
        .map_or((None, CatalogMatch::None), |(entry, matched)| {
            (Some(entry), matched)
        });
    let empty = ModelCapabilities::default();
    let live = stored
        .and_then(|model| model.capabilities.as_ref())
        .unwrap_or(&empty);
    let fallback = model.map(|entry| entry.limit.context).filter(|&n| n > 0);
    let (context_window, source) = if live.input_token_limit.is_some() {
        (None, Provider)
    } else if let Some(window) = live.context_window {
        (Some(window), Provider)
    } else {
        let window = fallback.unwrap_or(DEFAULT_CONTEXT_LIMIT);
        let source = if fallback.is_none() {
            Estimate
        } else {
            Catalog
        };
        match live.max_context_window {
            Some(max) if max < window => (Some(max), Provider),
            _ => (Some(window), source),
        }
    };
    let reported = live.reasoning_efforts.clone().or_else(|| {
        let efforts = catalog::known_efforts(&stored?.efforts);
        (!efforts.is_empty()).then_some(efforts)
    });
    let thinking_supported = live
        .thinking_supported
        .or_else(|| {
            reported
                .as_ref()
                .filter(|levels| !levels.is_empty())
                .map(|levels| levels.iter().any(|level| *level != ReasoningEffort::None))
        })
        .or_else(|| model.and_then(|entry| entry.reasoning));
    let thinking_mode = if thinking_supported == Some(false) {
        Some(ModelThinkingMode::Disabled)
    } else {
        live.thinking_mode.or_else(|| {
            Some(match model?.thinking_mode? {
                ThinkingMode::Enabled => ModelThinkingMode::Budget,
                ThinkingMode::Adaptive => ModelThinkingMode::Adaptive,
                ThinkingMode::AlwaysOnAdaptive => ModelThinkingMode::AlwaysOnAdaptive,
            })
        })
    };
    let mut reasoning_efforts = reported.or_else(|| {
        let entry = model?;
        if live.thinking_supported == Some(true) && entry.reasoning == Some(false) {
            return None;
        }
        catalog::reasoning_efforts(entry)
    });
    if thinking_supported == Some(false) {
        reasoning_efforts
            .get_or_insert_default()
            .retain(|level| *level == ReasoningEffort::None);
    } else if thinking_mode == Some(ModelThinkingMode::AlwaysOnAdaptive)
        && let Some(levels) = &mut reasoning_efforts
    {
        levels.retain(|level| *level != ReasoningEffort::None);
    }
    let mut warnings = Vec::new();
    if source == Estimate {
        warnings.push(ModelWarning::ContextUnknown);
    }
    if thinking_supported.is_none() {
        warnings.push(ModelWarning::ThinkingUnknown);
    }
    AdminModel {
        id: id.to_owned(),
        display_name: model
            .filter(|entry| !entry.name.is_empty())
            .map(|entry| entry.name.clone()),
        context_window,
        input_token_limit: live.input_token_limit,
        context_source: Some(source),
        max_output_tokens: live.max_output_tokens.or_else(|| {
            model
                .and_then(|entry| entry.limit.output)
                .filter(|&limit| limit > 0)
        }),
        thinking_supported,
        thinking_mode,
        reasoning_efforts,
        warnings: Some(warnings),
        image_input: model
            .filter(|entry| !entry.modalities.input.is_empty())
            .map(|entry| entry.modalities.input.contains(&Modality::Image)),
        pricing: None,
        catalog_match,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn codex_default_precedes_maximum_and_maximum_only_bounds_the_bundle() {
        for (caps, window, source) in [
            (
                json!({"contextWindow":272_000, "maxContextWindow":872_000}),
                272_000,
                ModelContextSource::Provider,
            ),
            (
                json!({"maxContextWindow":872_000}),
                872_000,
                ModelContextSource::Provider,
            ),
            (
                json!({"maxContextWindow":2_000_000}),
                1_050_000,
                ModelContextSource::Catalog,
            ),
        ] {
            let stored = serde_json::from_value(
                json!({"id":"gpt-5.4", "displayName":null, "efforts":[], "capabilities":caps}),
            )
            .unwrap();
            let info = resolve(Some(CostProvider::OpenAi), "gpt-5.4", Some(&stored));
            assert_eq!(info.context_window, Some(window));
            assert_eq!(info.context_source, Some(source));
            assert_eq!(info.max_output_tokens, Some(128_000));
            assert!(info.pricing.is_none());
        }
    }

    #[test]
    fn explicit_restrictions_override_bundled_thinking_and_unknown_levels_stay_unknown() {
        let stored = serde_json::from_value(
            json!({"id":"claude-sonnet-4-6", "displayName":null, "efforts":["none"],
            "capabilities":{"thinkingSupported":false,"maxOutputTokens":2048}}),
        )
        .unwrap();
        let info = resolve(
            Some(CostProvider::Anthropic),
            "claude-sonnet-4-6",
            Some(&stored),
        );
        assert_eq!(info.thinking_mode, Some(ModelThinkingMode::Disabled));
        assert_eq!(info.reasoning_efforts, Some(vec![ReasoningEffort::None]));
        assert_eq!(info.context_window, Some(1_000_000));
        let bundled = resolve(Some(CostProvider::Anthropic), "claude-sonnet-4-6", None);
        assert!(
            bundled
                .reasoning_efforts
                .unwrap()
                .contains(&ReasoningEffort::Xhigh)
        );
        assert_eq!(info.max_output_tokens, Some(2048));
        let gemini =
            serde_json::from_value(json!({"id":"gemini-future","displayName":null,"efforts":[],
            "capabilities":{"thinkingSupported":true,"inputTokenLimit":400_000}}))
            .unwrap();
        let info = resolve(Some(CostProvider::Gemini), "gemini-future", Some(&gemini));
        assert_eq!(info.input_token_limit, Some(400_000));
        assert_eq!(info.context_window, None);
        assert_eq!(info.reasoning_efforts, None);
        assert_eq!(info.thinking_supported, Some(true));
    }
}
