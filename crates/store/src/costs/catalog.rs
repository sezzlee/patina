use std::{borrow::Cow, collections::HashMap, sync::LazyLock};

use oi_kit_provider_types::canonical::{CanonicalModel, CanonicalModelRegistry, Pricing};
use patina_contracts::{
    admin::{AdminModelPricing, CatalogMatch, CostProvider, ModelPriceSource},
    v1::ReasoningEffort,
};
use serde::{Deserialize, Serialize};

const MODELS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../vendor/oi-kit-provider-types/src/canonical/data/canonical_models.json",
));
const ALIASES: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../vendor/oi-kit-provider-types/src/canonical/data/canonical_mapping_report.json",
));

#[derive(Deserialize)]
struct Alias {
    provider_model: String,
    canonical_model: String,
}

#[derive(Deserialize)]
struct MappingReport {
    all_mappings: HashMap<String, Vec<Alias>>,
}

static CATALOG: LazyLock<Option<(CanonicalModelRegistry, MappingReport)>> = LazyLock::new(|| {
    Some((
        CanonicalModelRegistry::from_json(MODELS).ok()?,
        serde_json::from_str(ALIASES).ok()?,
    ))
});

#[derive(Serialize)]
pub(super) struct Rate {
    above_input_tokens: Option<u64>,
    uncached_input: f64,
    cache_read: f64,
    cache_write: f64,
    output: f64,
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct WebSearchRate {
    pub(super) usd_per_thousand: u32,
    pub(super) per_prompt: bool,
}

const OPENAI_WEB_SEARCH_RATE: WebSearchRate = WebSearchRate {
    usd_per_thousand: 10,
    per_prompt: false,
};
const ANTHROPIC_WEB_SEARCH_RATE: WebSearchRate = WebSearchRate {
    usd_per_thousand: 10,
    per_prompt: false,
};
const GEMINI_3_PLUS_WEB_SEARCH_RATE: WebSearchRate = WebSearchRate {
    usd_per_thousand: 14,
    per_prompt: false,
};
const GEMINI_2_5_WEB_SEARCH_RATE: WebSearchRate = WebSearchRate {
    usd_per_thousand: 35,
    per_prompt: true,
};

pub(super) fn web_search_rates() -> HashMap<&'static str, WebSearchRate> {
    HashMap::from([
        ("openai", OPENAI_WEB_SEARCH_RATE),
        ("anthropic", ANTHROPIC_WEB_SEARCH_RATE),
        ("gemini_3_plus", GEMINI_3_PLUS_WEB_SEARCH_RATE),
        ("gemini_2_5", GEMINI_2_5_WEB_SEARCH_RATE),
    ])
}

pub(crate) const PROVIDERS: [CostProvider; 3] = [
    CostProvider::OpenAi,
    CostProvider::Anthropic,
    CostProvider::Gemini,
];

pub(super) fn fallback_prices(model: &str) -> HashMap<&'static str, Vec<Rate>> {
    PROVIDERS
        .into_iter()
        .filter_map(|provider| {
            let (entry, _) = lookup(provider, model)?;
            let mut prices = rates(&entry.cost)?;
            if matches!(provider, CostProvider::Anthropic) {
                // The worker requests one-hour writes. The catalog's write
                // price is for five minutes, even on long-context tiers.
                for tier in &mut prices {
                    tier.cache_write = 2.0 * tier.uncached_input;
                }
            }
            Some((provider.as_str(), prices))
        })
        .collect()
}

pub(crate) fn lookup(
    provider: CostProvider,
    model: &str,
) -> Option<(&'static CanonicalModel, CatalogMatch)> {
    let provider = match provider {
        CostProvider::Gemini => "google",
        provider => provider.as_str(),
    };
    let (registry, report) = CATALOG.as_ref()?;
    let alias = report
        .all_mappings
        .get(provider)
        .into_iter()
        .flatten()
        .find(|entry| entry.provider_model == model);
    let key = match alias {
        Some(alias) => {
            let (owner, key) = alias.canonical_model.split_once('/')?;
            if owner != provider {
                return None;
            }
            Cow::Borrowed(key)
        }
        None => match claude_dotted_version(model) {
            Some(dotted) if provider == "anthropic" && registry.get(provider, model).is_none() => {
                Cow::Owned(dotted)
            }
            _ => Cow::Borrowed(model),
        },
    };
    let catalog_match = if key == model {
        CatalogMatch::Exact
    } else {
        CatalogMatch::Mapped
    };
    Some((registry.get(provider, &key)?, catalog_match))
}

// Anthropic ids write `claude-opus-5-5`; the catalog keys `claude-opus-5.5`. Dated
// snapshots stay unmatched so an unlisted snapshot is never priced.
fn claude_dotted_version(model: &str) -> Option<String> {
    let bytes = model.as_bytes();
    let dash = (0..bytes.len().saturating_sub(3)).find(|&i| {
        matches!(bytes[i..i + 4], [b'-', major, b'-', minor] if major.is_ascii_digit() && minor.is_ascii_digit())
            && matches!(bytes.get(i + 4), None | Some(b'-'))
    })? + 2;
    model
        .starts_with("claude-")
        .then(|| format!("{}.{}", &model[..dash], &model[dash + 1..]))
}

pub(crate) fn reasoning_efforts(model: &CanonicalModel) -> Option<Vec<ReasoningEffort>> {
    if let Some(efforts) = &model.reasoning_efforts {
        let mut known = known_efforts(efforts);
        if model.id.starts_with("anthropic/") {
            known.retain(|level| *level != ReasoningEffort::Xhigh);
            if efforts.iter().any(|level| level == "max") {
                known.push(ReasoningEffort::Xhigh);
            }
        }
        return Some(known);
    }
    (model.reasoning == Some(false)).then(Vec::new)
}

pub(crate) fn known_efforts(efforts: &[String]) -> Vec<ReasoningEffort> {
    use ReasoningEffort::{High, Low, Medium, Minimal, None, Xhigh};
    efforts
        .iter()
        .filter_map(|effort| {
            [None, Minimal, Low, Medium, High, Xhigh]
                .into_iter()
                .find(|known| known.as_str() == effort)
        })
        .collect()
}

pub(crate) fn base_pricing(price: &Pricing) -> Option<AdminModelPricing> {
    let base = rates(price)?.into_iter().next()?;
    Some(AdminModelPricing {
        input_per_m_tok: base.uncached_input,
        output_per_m_tok: base.output,
        cached_input_per_m_tok: price.cache_read,
        source: ModelPriceSource::Catalog,
    })
}

fn rates(price: &Pricing) -> Option<Vec<Rate>> {
    if price.has_no_usable_rate() {
        return None;
    }
    let make_rate = |threshold,
                     input: Option<f64>,
                     output: Option<f64>,
                     cache_read: Option<f64>,
                     cache_write: Option<f64>| {
        let uncached_input = input.or(price.input)?;
        let output = output.or(price.output)?;
        let cache_read = cache_read.or(price.cache_read).unwrap_or(uncached_input);
        let cache_write = cache_write.or(price.cache_write).unwrap_or(uncached_input);
        [uncached_input, output, cache_read, cache_write]
            .into_iter()
            .all(|rate| f64::is_finite(rate) && rate >= 0.0)
            .then_some(Rate {
                above_input_tokens: threshold,
                uncached_input,
                output,
                cache_read,
                cache_write,
            })
    };
    let base = make_rate(None, None, None, None, None)?;
    std::iter::once(Some(base))
        .chain(price.tiers.iter().map(|tier| {
            make_rate(
                Some(tier.above_input_tokens),
                tier.input,
                tier.output,
                tier.cache_read,
                tier.cache_write,
            )
        }))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_cost_exact_ids_and_listed_aliases() {
        assert!(fallback_prices("gpt-4o").contains_key("openai"));
        assert!(fallback_prices("gpt-4o-2024-08-06").contains_key("openai"));
        assert!(fallback_prices("claude-sonnet-4-5-20250929").contains_key("anthropic"));
        assert!(fallback_prices("gemini-2.5-pro").contains_key("gemini"));
        assert!(fallback_prices("gpt-4o-2099-01-01").is_empty());
        assert!(fallback_prices("gpt-4o:free").is_empty());
        assert!(fallback_prices("unknown-model").is_empty());
    }

    #[test]
    fn catalog_cost_pins_base_and_long_context_rates() {
        let serialized = serde_json::to_value(fallback_prices("gpt-5.4")).unwrap();
        assert_eq!(
            serialized["openai"],
            serde_json::json!([
                {"above_input_tokens": null, "uncached_input": 2.5, "cache_read": 0.25, "cache_write": 2.5, "output": 15.0},
                {"above_input_tokens": 272_000, "uncached_input": 5.0, "cache_read": 0.5, "cache_write": 5.0, "output": 22.5}
            ])
        );
    }

    #[test]
    fn catalog_cost_maps_dashed_claude_versions() {
        let (opus, matched) = lookup(CostProvider::Anthropic, "claude-opus-5-5").unwrap();
        assert_eq!(opus.id, "anthropic/claude-opus-5.5");
        assert!(matches!(matched, CatalogMatch::Mapped));
        assert!(matches!(
            lookup(CostProvider::Anthropic, "claude-opus-5.5"),
            Some((_, CatalogMatch::Exact))
        ));
        assert_eq!(
            serde_json::to_value(fallback_prices("claude-sonnet-5-5")).unwrap(),
            serde_json::to_value(fallback_prices("claude-sonnet-5.5")).unwrap(),
        );
        assert!(fallback_prices("claude-opus-5-5-20990101").is_empty());
        assert!(fallback_prices("claude-opus-9-9").is_empty());
        assert!(lookup(CostProvider::OpenAi, "claude-opus-5-5").is_none());
    }
}
