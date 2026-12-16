use serde::Deserialize;

/// The `capabilities` object of an Anthropic `GET /v1/models` entry, reduced to what decides which
/// reasoning efforts a model takes.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct ModelCapabilities {
    effort: Option<EffortCapability>,
    thinking: Option<ThinkingCapability>,
}

#[derive(Debug, Default, Deserialize)]
struct EffortCapability {
    #[serde(default)]
    supported: bool,
    low: Option<Support>,
    medium: Option<Support>,
    high: Option<Support>,
    max: Option<Support>,
}

#[derive(Debug, Default, Deserialize)]
struct ThinkingCapability {
    #[serde(default)]
    supported: bool,
    types: Option<ThinkingTypes>,
}

#[derive(Debug, Default, Deserialize)]
struct ThinkingTypes {
    disabled: Option<Support>,
}

#[derive(Debug, Default, Deserialize)]
struct Support {
    #[serde(default)]
    supported: bool,
}

fn supports(capability: Option<&Support>) -> bool {
    capability.is_some_and(|support| support.supported)
}

impl ModelCapabilities {
    /// One model with an unexpected `capabilities` shape must not fail the whole list, so a
    /// shape that does not parse is the same as none.
    pub(crate) fn efforts_of(capabilities: Option<serde_json::Value>) -> Vec<String> {
        capabilities
            .and_then(|value| serde_json::from_value::<Self>(value).ok())
            .map(|capabilities| capabilities.efforts())
            .unwrap_or_default()
    }

    /// Patina's effort names this model accepts, or an empty list when Anthropic says too little
    /// to decide (the caller then falls back to the bundled catalog).
    ///
    /// Patina sends `xhigh` as Anthropic's `max` (`ThinkingEffort::Max`), so `xhigh` needs
    /// `effort.max`; Anthropic's own `xhigh` level has no Patina name that reaches it. `minimal`
    /// is sent as `low` and is not listed separately. `none` means thinking can be turned off.
    /// Models with effort levels off are not listed: their thinking budgets are not described per
    /// model.
    pub(crate) fn efforts(&self) -> Vec<String> {
        let Some(thinking) = &self.thinking else {
            return Vec::new();
        };
        if !thinking.supported {
            return vec!["none".to_owned()];
        }
        let Some(effort) = self.effort.as_ref().filter(|effort| effort.supported) else {
            return Vec::new();
        };
        let can_disable = thinking
            .types
            .as_ref()
            .is_some_and(|types| supports(types.disabled.as_ref()));
        [
            ("none", can_disable),
            ("low", supports(effort.low.as_ref())),
            ("medium", supports(effort.medium.as_ref())),
            ("high", supports(effort.high.as_ref())),
            ("xhigh", supports(effort.max.as_ref())),
        ]
        .into_iter()
        .filter(|&(_, accepted)| accepted)
        .map(|(name, _)| name.to_owned())
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn efforts(capabilities: &serde_json::Value) -> Vec<String> {
        serde_json::from_value::<ModelCapabilities>(capabilities.clone())
            .unwrap()
            .efforts()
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
    fn missing_or_budget_only_capabilities_decide_nothing() {
        assert!(efforts(&json!({})).is_empty());
        assert!(efforts(&json!({"effort": {"supported": true}})).is_empty());
        let budget_only = json!({
            "effort": {"supported": false},
            "thinking": {"supported": true, "types": {"enabled": {"supported": true}}},
        });
        assert!(efforts(&budget_only).is_empty());
    }
}
