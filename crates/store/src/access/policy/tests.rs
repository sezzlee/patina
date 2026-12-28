use serde_json::json;

use crate::{
    StoreError,
    execution::{ADAPTER, EffectiveSearchMode, EffectiveWebSearch},
};

use super::{
    Envelope, EnvelopeViolation, Network, PolicyRefusal, effective_web_search, refuse_policy,
};

fn envelope(max_web_search: &str) -> Envelope {
    Envelope {
        max_native_tools: "full".into(),
        max_web_search: max_web_search.into(),
        max_gateway_tool_timeout_seconds: 3600,
        allow_subscription: false,
        allow_approval_forwarding: false,
        gateway_owns_writes: false,
        box_network_hosts: Vec::new(),
        box_network_package_sources: false,
    }
}

#[test]
fn box_network_refuses_model_provider_hosts() {
    for (host, allowed) in [
        ("api.openai.com", false),
        ("edge.api.openai.com", false),
        ("api.anthropic.com", false),
        ("generativelanguage.googleapis.com", false),
        ("chatgpt.com", false),
        ("auth.openai.com", false),
        ("notapi.openai.com", true),
        ("example.com", true),
    ] {
        let network: Network =
            serde_json::from_value(serde_json::json!({"allow": [host]})).unwrap();
        assert_eq!(network.valid(), allowed, "{host}");
    }
}

#[test]
fn effective_web_search_defaults_live_capped_by_envelope() {
    let empty_settings = json!({});
    assert_eq!(
        effective_web_search(&empty_settings, None, "live"),
        EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Live,
            domains: Vec::new(),
        }
    );
    assert_eq!(
        effective_web_search(&empty_settings, None, "cached"),
        EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Cached,
            domains: Vec::new(),
        }
    );
    assert_eq!(
        effective_web_search(&empty_settings, None, "off"),
        EffectiveWebSearch::Off
    );

    let profile_live = json!({
        "toolPolicy": {
            "gateway": {"mode": "all"},
            "webSearch": {"mode": "live", "domains": ["docs.example.com"]}
        }
    });
    assert_eq!(
        effective_web_search(&profile_live, None, "live"),
        EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Live,
            domains: vec!["docs.example.com".into()],
        }
    );
    assert_eq!(
        effective_web_search(&profile_live, None, "cached"),
        EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Cached,
            domains: vec!["docs.example.com".into()],
        }
    );
    assert_eq!(
        effective_web_search(&profile_live, None, "off"),
        EffectiveWebSearch::Off
    );

    let policy_without_search = json!({
        "version": 1,
        "tools": {"native": "none", "gateway": {"mode": "all"}}
    });
    assert_eq!(
        effective_web_search(&profile_live, Some(&policy_without_search), "cached"),
        EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Cached,
            domains: vec!["docs.example.com".into()],
        }
    );

    let explicit_cached = json!({
        "version": 1,
        "tools": {
            "native": "none",
            "gateway": {"mode": "all"},
            "webSearch": {"mode": "cached", "domains": ["override.example.com"]}
        }
    });
    assert_eq!(
        effective_web_search(&profile_live, Some(&explicit_cached), "live"),
        EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Cached,
            domains: vec!["override.example.com".into()],
        }
    );
    assert_eq!(
        effective_web_search(&profile_live, Some(&explicit_cached), "off"),
        EffectiveWebSearch::Off
    );
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one table of policy, profile and envelope combinations"
)]
fn explicit_off_disables_and_explicit_live_exceeding_envelope_refused() {
    let profile_live = json!({
        "toolPolicy": {
            "gateway": {"mode": "all"},
            "webSearch": {"mode": "live", "domains": ["example.com"]}
        }
    });
    let explicit_off = json!({
        "version": 1,
        "tools": {
            "native": "none",
            "gateway": {"mode": "all"},
            "webSearch": {"mode": "off"}
        }
    });
    assert_eq!(
        effective_web_search(&profile_live, Some(&explicit_off), "live"),
        EffectiveWebSearch::Off
    );

    let explicit_live = json!({
        "version": 1,
        "tools": {
            "native": "none",
            "gateway": {"mode": "all"},
            "webSearch": {"mode": "live", "domains": ["example.com"]}
        }
    });
    let explicit_cached = json!({
        "version": 1,
        "tools": {
            "native": "none",
            "gateway": {"mode": "all"},
            "webSearch": {"mode": "cached"}
        }
    });
    let omitted_search = json!({
        "version": 1,
        "tools": {"native": "none", "gateway": {"mode": "all"}}
    });

    for settings in [json!({}), json!({"sandboxMode":"always"})] {
        assert_eq!(
            refuse_policy(
                &envelope("live"),
                ADAPTER,
                None,
                &settings,
                Some(&explicit_live)
            )
            .unwrap(),
            None
        );
        assert_eq!(
            refuse_policy(
                &envelope("off"),
                ADAPTER,
                None,
                &settings,
                Some(&explicit_off)
            )
            .unwrap(),
            None
        );
        assert_eq!(
            refuse_policy(
                &envelope("off"),
                ADAPTER,
                None,
                &settings,
                Some(&omitted_search)
            )
            .unwrap(),
            None
        );
        assert_eq!(
            refuse_policy(&envelope("off"), ADAPTER, None, &settings, None).unwrap(),
            None
        );
        for max in ["off", "cached"] {
            assert_eq!(
                refuse_policy(
                    &envelope(max),
                    ADAPTER,
                    None,
                    &settings,
                    Some(&explicit_live)
                )
                .unwrap(),
                Some(PolicyRefusal::PolicyOutsideEnvelope {
                    violations: vec![EnvelopeViolation::WebSearch],
                })
            );
        }
        assert_eq!(
            refuse_policy(
                &envelope("off"),
                ADAPTER,
                None,
                &settings,
                Some(&explicit_cached)
            )
            .unwrap(),
            Some(PolicyRefusal::PolicyOutsideEnvelope {
                violations: vec![EnvelopeViolation::WebSearch],
            })
        );
    }

    let off_with_domains = json!({
        "version": 1,
        "tools": {
            "native": "none",
            "gateway": {"mode": "all"},
            "webSearch": {"mode": "off", "domains": ["example.com"]}
        }
    });
    assert!(matches!(
        refuse_policy(
            &envelope("live"),
            ADAPTER,
            None,
            &json!({}),
            Some(&off_with_domains)
        ),
        Err(StoreError::InvalidPolicy)
    ));
}
