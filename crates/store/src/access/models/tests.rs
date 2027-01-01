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
        let info = resolve(
            "apikey:main",
            Some(CostProvider::OpenAi),
            "gpt-5.4",
            Some(&stored),
            None,
        );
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
        "apikey:main",
        Some(CostProvider::Anthropic),
        "claude-sonnet-4-6",
        Some(&stored),
        None,
    );
    assert_eq!(info.thinking_mode, Some(ModelThinkingMode::Disabled));
    assert_eq!(info.reasoning_efforts, Some(vec![ReasoningEffort::None]));
    assert_eq!(info.context_window, Some(1_000_000));
    let bundled = resolve(
        "apikey:main",
        Some(CostProvider::Anthropic),
        "claude-sonnet-4-6",
        None,
        None,
    );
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
    let info = resolve(
        "apikey:main",
        Some(CostProvider::Gemini),
        "gemini-future",
        Some(&gemini),
        None,
    );
    assert_eq!(info.input_token_limit, Some(400_000));
    assert_eq!(info.context_window, None);
    assert_eq!(info.reasoning_efforts, None);
    assert_eq!(info.thinking_supported, Some(true));
}

#[test]
fn tiered_and_dated_ids_keep_their_bundled_context() {
    for (reference, provider, id) in [
        (
            "antigravity:main",
            CostProvider::Gemini,
            "gemini-4-hydrogen-tiered-xhigh",
        ),
        (
            "apikey:main",
            CostProvider::Anthropic,
            "claude-opus-4-6-20260205",
        ),
    ] {
        let info = resolve(reference, Some(provider), id, None, None);
        assert_eq!(
            info.context_source,
            Some(ModelContextSource::Catalog),
            "{id}"
        );
        assert!(info.context_window.unwrap() > DEFAULT_CONTEXT_LIMIT, "{id}");
    }
    let info = resolve(
        "apikey:main",
        Some(CostProvider::OpenAi),
        "gpt-9-high",
        None,
        None,
    );
    assert_eq!(info.context_source, Some(ModelContextSource::Estimate));
}

#[test]
fn openai_compatible_uses_no_catalog_data_and_follows_window_precedence() {
    assert!(bundled_context("openai_compatible", "gpt-4o").is_none());
    assert!(catalog::lookup(CostProvider::OpenAiCompatible, "gpt-4o").is_none());

    let trained_only: SubscriptionModel = serde_json::from_value(
        json!({"id":"gpt-4o","displayName":null,"efforts":[],"capabilities":{"maxContextWindow":1_048_576}}),
    )
    .unwrap();
    let unknown = resolve(
        "apikey:local",
        Some(CostProvider::OpenAiCompatible),
        "gpt-4o",
        Some(&trained_only),
        None,
    );
    assert_eq!(unknown.context_window, None);
    assert_eq!(unknown.context_source, None);
    assert_eq!(unknown.max_output_tokens, None);
    assert_eq!(unknown.display_name, None);
    assert_eq!(unknown.thinking_supported, None);
    assert_eq!(unknown.thinking_mode, None);
    assert_eq!(unknown.reasoning_efforts, None);
    assert_eq!(unknown.image_input, None);
    assert_eq!(unknown.pricing.as_ref().map(|p| p.input_per_m_tok), None);
    assert!(matches!(unknown.catalog_match, CatalogMatch::None));
    assert!(
        unknown
            .warnings
            .as_deref()
            .unwrap()
            .contains(&ModelWarning::ContextUnknown)
    );

    let operator = resolve(
        "apikey:local",
        Some(CostProvider::OpenAiCompatible),
        "gpt-4o",
        Some(&trained_only),
        Some(65_536),
    );
    assert_eq!(operator.context_window, Some(65_536));
    assert_eq!(operator.context_source, Some(ModelContextSource::Operator));
    assert!(
        !operator
            .warnings
            .as_deref()
            .unwrap()
            .contains(&ModelWarning::ContextUnknown)
    );

    let reported_model: SubscriptionModel = serde_json::from_value(
        json!({"id":"gpt-4o","displayName":null,"efforts":[],"capabilities":{"contextWindow":131_072}}),
    )
    .unwrap();
    let reported = resolve(
        "apikey:local",
        Some(CostProvider::OpenAiCompatible),
        "gpt-4o",
        Some(&reported_model),
        Some(65_536),
    );
    assert_eq!(reported.context_window, Some(131_072));
    assert_eq!(reported.context_source, Some(ModelContextSource::Provider));
    assert!(
        !reported
            .warnings
            .as_deref()
            .unwrap()
            .contains(&ModelWarning::ContextUnknown)
    );
}
