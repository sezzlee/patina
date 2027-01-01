use std::collections::HashMap;

use chrono::{DateTime, Utc};
use oi_kit_provider_types::{
    canonical::{CanonicalModel, Modality, ThinkingMode, maybe_get_canonical_model},
    model::DEFAULT_CONTEXT_LIMIT,
};
use patina_contracts::admin::{
    AdminModel, CatalogMatch, CostProvider, MAX_CONTEXT_WINDOW_TOKENS, ModelCapabilities,
    ModelContextSource, ModelThinkingMode, ModelWarning, ProviderKeyProvider, SubscriptionModel,
    SubscriptionProvider,
};
use patina_contracts::v1::ReasoningEffort;
use serde::Deserialize;
use sqlx::{PgConnection, query_as, types::Json};

use crate::{StoreError, accounting::costs::catalog};

fn key_provider(provider: &str) -> Option<CostProvider> {
    match ProviderKeyProvider::from_storage(provider)? {
        ProviderKeyProvider::OpenAi => Some(CostProvider::OpenAi),
        ProviderKeyProvider::Anthropic => Some(CostProvider::Anthropic),
        ProviderKeyProvider::Gemini => Some(CostProvider::Gemini),
        ProviderKeyProvider::OpenAiCompatible => Some(CostProvider::OpenAiCompatible),
    }
}

pub(crate) fn merge_reported_windows(
    provider: &str,
    previous: &serde_json::Value,
    incoming: serde_json::Value,
) -> serde_json::Value {
    if provider != ProviderKeyProvider::OpenAiCompatible.as_str() {
        return incoming;
    }
    let Ok(previous) = Vec::<SubscriptionModel>::deserialize(previous) else {
        return incoming;
    };
    let windows: HashMap<String, usize> = previous
        .into_iter()
        .filter_map(|model| {
            let window = model.capabilities?.context_window?;
            Some((model.id, window))
        })
        .collect();
    if windows.is_empty() {
        return incoming;
    }
    let Ok(mut next) = Vec::<SubscriptionModel>::deserialize(&incoming) else {
        return incoming;
    };
    let mut changed = false;
    for model in &mut next {
        let has_window = model
            .capabilities
            .as_ref()
            .is_some_and(|caps| caps.context_window.is_some());
        if !has_window && let Some(&window) = windows.get(&model.id) {
            model
                .capabilities
                .get_or_insert_with(ModelCapabilities::default)
                .context_window = Some(window);
            changed = true;
        }
    }
    if changed {
        serde_json::to_value(next).unwrap_or(incoming)
    } else {
        incoming
    }
}

fn subscription_provider(provider: SubscriptionProvider) -> CostProvider {
    match provider {
        SubscriptionProvider::Chatgpt => CostProvider::OpenAi,
        SubscriptionProvider::Claude => CostProvider::Anthropic,
        SubscriptionProvider::Antigravity => CostProvider::Gemini,
    }
}

pub(crate) fn model_provider(provider: CostProvider, model: &str) -> CostProvider {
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
pub(crate) struct Discovery {
    provider: String,
    pub models: Json<Vec<SubscriptionModel>>,
    pub context_windows: serde_json::Value,
    pub(crate) models_refreshed_at: Option<DateTime<Utc>>,
    pub verified_key: bool,
}

impl Discovery {
    pub(crate) fn operator_context_window(&self, model: &str) -> Option<usize> {
        self.context_windows
            .get(model)?
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| (1..=MAX_CONTEXT_WINDOW_TOKENS).contains(n))
    }
}

pub(crate) async fn discovery(
    connection: &mut PgConnection,
    reference: &str,
) -> Result<Option<Discovery>, StoreError> {
    if let Some(name) = reference.strip_prefix("apikey:") {
        Ok(query_as(
            "SELECT provider, models, context_windows, models_refreshed_at,
                    verified_at IS NOT NULL AS verified_key
             FROM provider_key WHERE name = $1",
        )
        .bind(name)
        .fetch_optional(connection)
        .await?)
    } else if let Some((provider, name)) = SubscriptionProvider::parse_credential_ref(reference) {
        Ok(query_as(
            "SELECT provider, models, '{}'::jsonb AS context_windows, models_refreshed_at,
                    false AS verified_key
             FROM subscription_account WHERE provider = $1 AND name = $2",
        )
        .bind(provider.as_str())
        .bind(name)
        .fetch_optional(connection)
        .await?)
    } else {
        Ok(None)
    }
}

pub(crate) fn provider_for(reference: &str, discovery: Option<&Discovery>) -> Option<CostProvider> {
    SubscriptionProvider::parse_credential_ref(reference)
        .map(|(provider, _)| subscription_provider(provider))
        .or_else(|| key_provider(&discovery?.provider))
}

#[derive(Clone, Debug, Default, serde::Serialize, Deserialize)]
pub struct PinnedModel {
    #[serde(flatten)]
    pub capabilities: ModelCapabilities,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub google_thinking: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub variants: Vec<String>,
}

impl PinnedModel {
    #[must_use]
    pub fn output_limit(&self, requested: i32) -> i32 {
        self.capabilities
            .max_output_tokens
            .and_then(|n| i32::try_from(n).ok())
            .map_or(requested, |max| requested.min(max))
    }
}

pub(crate) fn unsupported_effort(
    mode: Option<ModelThinkingMode>,
    levels: Option<&[ReasoningEffort]>,
    effort: &str,
) -> bool {
    (mode == Some(ModelThinkingMode::AlwaysOnAdaptive) && effort == "none")
        || levels.is_some_and(|levels| !levels.iter().any(|level| level.as_str() == effort))
}

pub(crate) async fn snapshot(
    connection: &mut PgConnection,
    reference: Option<&str>,
    settings: &serde_json::Value,
    allowed: &[String],
) -> Result<Json<HashMap<String, PinnedModel>>, StoreError> {
    let reference = reference.unwrap_or_default();
    let row = discovery(connection, reference).await?;
    let provider = provider_for(reference, row.as_ref());
    let mut models = HashMap::new();
    for id in crate::access::profiles::effective_model(settings, None)
        .into_iter()
        .chain(allowed.iter().map(String::as_str))
    {
        let stored = row
            .as_ref()
            .and_then(|row| row.models.iter().find(|m| m.id == id));
        let operator_window = row.as_ref().and_then(|row| row.operator_context_window(id));
        let provider = provider.map(|p| model_provider(p, id));
        let resolved = resolve(reference, provider, id, stored, operator_window);
        let google_thinking = stored
            .filter(|_| matches!(provider, Some(CostProvider::Gemini)))
            .and_then(|m| m.capabilities.as_ref()?.thinking_supported);
        let variants = stored
            .filter(|_| reference.starts_with("antigravity:"))
            .map(|m| m.efforts.clone())
            .unwrap_or_default();
        models.insert(
            resolved.id,
            PinnedModel {
                capabilities: ModelCapabilities {
                    context_window: resolved.context_window,
                    input_token_limit: resolved.input_token_limit,
                    max_output_tokens: resolved.max_output_tokens,
                    thinking_supported: resolved.thinking_supported,
                    thinking_mode: resolved.thinking_mode,
                    reasoning_efforts: resolved.reasoning_efforts,
                    ..Default::default()
                },
                google_thinking,
                variants,
            },
        );
    }
    Ok(Json(models))
}

fn bundled(
    provider: Option<CostProvider>,
    id: &str,
) -> Option<(&'static CanonicalModel, CatalogMatch)> {
    if let Some(provider) = provider {
        if matches!(provider, CostProvider::OpenAiCompatible) {
            return None;
        }
        return catalog::lookup(provider, id);
    }
    let mut entries = catalog::PROVIDERS
        .into_iter()
        .filter_map(|provider| catalog::lookup(provider, id));
    let entry = entries.next()?;
    entries.next().is_none().then_some(entry)
}

/// The Claude and Antigravity subscriptions are not catalog providers, and Antigravity appends
/// a tier (`-high`, `-tiered-xhigh`) to the catalog's model name.
#[must_use]
pub fn bundled_context(provider: &str, model: &str) -> Option<usize> {
    if provider == ProviderKeyProvider::OpenAiCompatible.as_str() {
        return None;
    }
    let catalog = match provider {
        "claude" => "anthropic",
        "antigravity" if model.starts_with("claude-") => "anthropic",
        "antigravity" | "gemini" => "google",
        provider => provider,
    };
    let mut name = model;
    loop {
        if let Some(canonical) = maybe_get_canonical_model(catalog, name) {
            return Some(canonical.limit.context).filter(|&limit| limit > 0);
        }
        match name.rsplit_once('-') {
            Some((base, _)) if provider == "antigravity" && base.contains('-') => name = base,
            _ => return None,
        }
    }
}

fn resolve_context(
    reference: &str,
    provider: Option<CostProvider>,
    id: &str,
    model: Option<&CanonicalModel>,
    live: &ModelCapabilities,
    operator_context_window: Option<usize>,
) -> (Option<usize>, Option<ModelContextSource>) {
    use ModelContextSource::{Catalog, Estimate, Operator, Provider};
    if matches!(provider, Some(CostProvider::OpenAiCompatible)) {
        return if let Some(window) = live.context_window {
            (Some(window), Some(Provider))
        } else if let Some(window) = operator_context_window {
            (Some(window), Some(Operator))
        } else {
            (None, None)
        };
    }
    let fallback = model
        .map(|entry| entry.limit.context)
        .filter(|&n| n > 0)
        .or_else(|| {
            let provider = if reference.starts_with("antigravity:") {
                "antigravity"
            } else {
                provider?.as_str()
            };
            bundled_context(provider, id)
        });
    if live.input_token_limit.is_some() {
        (None, Some(Provider))
    } else if let Some(window) = live.context_window {
        (Some(window), Some(Provider))
    } else {
        let window = fallback.unwrap_or(DEFAULT_CONTEXT_LIMIT);
        let source = if fallback.is_none() {
            Estimate
        } else {
            Catalog
        };
        match live.max_context_window {
            Some(max) if max < window => (Some(max), Some(Provider)),
            _ => (Some(window), Some(source)),
        }
    }
}

pub(crate) fn resolve(
    reference: &str,
    provider: Option<CostProvider>,
    id: &str,
    stored: Option<&SubscriptionModel>,
    operator_context_window: Option<usize>,
) -> AdminModel {
    let (model, catalog_match) = bundled(provider, id)
        .map_or((None, CatalogMatch::None), |(entry, matched)| {
            (Some(entry), matched)
        });
    let empty = ModelCapabilities::default();
    let live = stored
        .and_then(|model| model.capabilities.as_ref())
        .unwrap_or(&empty);
    let (context_window, source) = resolve_context(
        reference,
        provider,
        id,
        model,
        live,
        operator_context_window,
    );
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
    if source.is_none() || source == Some(ModelContextSource::Estimate) {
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
        context_source: source,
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
mod tests;
