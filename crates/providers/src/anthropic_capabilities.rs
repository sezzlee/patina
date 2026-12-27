use patina_contracts::{
    admin::{ModelCapabilities, ModelThinkingMode},
    v1::ReasoningEffort,
};
use serde_json::Value;

use crate::key_check::token_limit;

pub(crate) fn anthropic(model: &Value) -> ModelCapabilities {
    use ModelThinkingMode::{Adaptive, AlwaysOnAdaptive, Budget, Disabled};
    use ReasoningEffort::{High, Low, Medium, Xhigh};
    let thinking = &model["capabilities"]["thinking"];
    let types = &thinking["types"];
    let disabled = types["disabled"]["supported"].as_bool();
    let adaptive = types["adaptive"]["supported"].as_bool();
    let enabled = types["enabled"]["supported"].as_bool();
    let supported = thinking["supported"].as_bool();
    let mode = match (supported, adaptive, disabled) {
        (Some(false), _, _) => Some(Disabled),
        (_, Some(true), Some(true)) => Some(Adaptive),
        // Anthropic lists `disabled` for every model whose thinking can be turned off.
        (_, Some(true), Some(false) | None) => Some(AlwaysOnAdaptive),
        _ if enabled == Some(true) => Some(Budget),
        _ => None,
    };
    let effort = &model["capabilities"]["effort"];
    let mut levels = Vec::new();
    if disabled == Some(true) {
        levels.push(ReasoningEffort::None);
    }
    // Patina sends xhigh as Anthropic max, never as Anthropic xhigh.
    let mut reported = false;
    for (key, level) in [
        ("low", Low),
        ("medium", Medium),
        ("high", High),
        ("max", Xhigh),
    ] {
        if let Some(accepted) = effort[key]["supported"].as_bool() {
            reported = true;
            if accepted {
                levels.push(level);
            }
        }
    }
    let reasoning_efforts = if supported == Some(false) {
        Some(vec![ReasoningEffort::None])
    } else {
        // Without effort levels Patina's levels become thinking budgets, which the list does not
        // describe, so they stay unknown instead of unsupported.
        (reported && effort["supported"] != false).then_some(levels)
    };
    ModelCapabilities {
        context_window: token_limit(&model["max_input_tokens"], 16_000_000),
        max_output_tokens: token_limit(&model["max_tokens"], 2_000_000),
        thinking_supported: supported
            .or_else(|| (adaptive == Some(true) || enabled == Some(true)).then_some(true)),
        thinking_mode: mode,
        reasoning_efforts,
        ..ModelCapabilities::default()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn efforts(capabilities: &serde_json::Value) -> Vec<String> {
        anthropic(&json!({"capabilities": capabilities})).effort_names()
    }

    #[test]
    fn effort_levels_follow_what_the_model_reports_with_max_sent_as_xhigh() {
        let reported = json!({
            "effort": {
                "supported": true,
                "low": {"supported": true},
                "medium": {"supported": true},
                "high": {"supported": true},
                "xhigh": {"supported": true},
                "max": {"supported": false},
            },
            "thinking": {
                "supported": true,
                "types": {"adaptive": {"supported": true}, "disabled": {"supported": true}},
            },
        });

        assert_eq!(efforts(&reported), ["none", "low", "medium", "high"]);

        let mut with_max = reported;
        with_max["effort"]["max"] = json!({"supported": true});
        assert_eq!(
            efforts(&with_max),
            ["none", "low", "medium", "high", "xhigh"]
        );
    }

    #[test]
    fn a_model_that_always_thinks_does_not_offer_none() {
        let reported = json!({
            "effort": {"supported": true, "low": {"supported": true}, "max": null},
            "thinking": {
                "supported": true,
                "types": {"adaptive": {"supported": true}, "disabled": {"supported": false}},
            },
        });

        assert_eq!(efforts(&reported), ["low"]);
        assert_eq!(
            anthropic(&json!({"capabilities": reported})).thinking_mode,
            Some(ModelThinkingMode::AlwaysOnAdaptive)
        );
    }

    #[test]
    fn a_model_without_thinking_takes_only_none() {
        let reported = json!({
            "effort": {"supported": false},
            "thinking": {"supported": false},
        });

        assert_eq!(efforts(&reported), ["none"]);
    }

    #[test]
    fn missing_or_budget_only_efforts_are_unknown() {
        assert!(efforts(&json!({})).is_empty());
        assert!(efforts(&json!({"effort": {"supported": true}})).is_empty());
        let budget_only = json!({
            "effort": {"supported": false, "low": {"supported": false}},
            "thinking": {"supported": true, "types": {
                "enabled": {"supported": true}, "disabled": {"supported": true}
            }},
        });
        let caps = anthropic(&json!({"capabilities": budget_only}));
        assert_eq!(caps.thinking_mode, Some(ModelThinkingMode::Budget));
        assert_eq!(caps.reasoning_efforts, None);
    }
}
