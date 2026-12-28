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
