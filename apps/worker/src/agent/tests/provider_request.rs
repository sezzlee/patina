use oi_kit_provider_types::formats::openai_responses::create_responses_request;
use patina_store::execution::{BoxToolAccess, RunFence};

use super::*;

#[test]
fn response_size_failure_identifies_output_exhaustion() {
    let mut text = String::new();
    let Err(RunError::Failed(failure)) =
        append_response_text(&mut text, &"x".repeat(MAX_TEXT_BYTES + 1))
    else {
        panic!("expected a size failure");
    };
    assert_eq!(json!(failure)["reason"], "output_limit");
}

pub(in crate::agent) fn schema_run(model: &str, effort: &str) -> ClaimedRun {
    let id = uuid::Uuid::nil();
    ClaimedRun {
        planning: None,
        child_agents: vec![],
        split_owner_node_id: None,
        effective_deadline: None,
        harness: patina_contracts::admin::HarnessSettings::default(),
        reporting: true,
        team_root_id: None,
        workflow_id: None,
        reasoning_effort: Some(effort.into()),
        gateway_requested: false,
        external_servers: 0,
        fence: RunFence {
            application_id: id.into(),
            run_id: id.into(),
            fence: 1,
        },
        session_id: id.into(),
        input: json!({"kind": "text", "text": "Classify"}),
        context: None,
        instructions: None,
        output_schema: Some(json!({
            "type": "object",
            "properties": {"label": {"type": "string"}},
            "required": ["label"],
            "additionalProperties": false
        })),
        deadline_ms: Some(60_000),
        resumed: false,
        access: patina_store::execution::ClaimAccess::Execute,
        pinned: None,
        max_output_tokens: 4096,
        model: None,
        settings: json!({"model": model, "allowedReasoningEfforts": [effort]}),
        effective_sandbox: patina_contracts::admin::SandboxMode::Off,
        box_tools: BoxToolAccess::None,
        web_search: EffectiveWebSearch::Off,
        credential_ref: None,
        image_input: false,
    }
}

#[test]
fn cache_identity_is_stable_and_scoped_to_application_and_session() {
    let mut run = schema_run("gpt-5.2", "medium");
    run.output_schema = None;
    let key = |run: &ClaimedRun, provider| {
        let (config, _) = model_config(run, provider, false, true).ok().unwrap();
        let body =
            create_responses_request(&config, "", &[Message::user().with_text("hello")], &[])
                .unwrap();
        body["prompt_cache_key"].as_str().unwrap().to_owned()
    };
    let first = key(&run, "openai");
    assert_eq!(first.len(), 64);
    assert!(!first.contains(&run.session_id.0.simple().to_string()));
    run.fence.run_id = uuid::Uuid::now_v7().into();
    for provider in ["openai", "chatgpt_codex", "antigravity"] {
        assert_eq!(first, key(&run, provider));
    }
    run.session_id = uuid::Uuid::now_v7().into();
    let next = key(&run, "openai");
    assert_ne!(first, next);
    run.fence.application_id = uuid::Uuid::now_v7().into();
    assert_ne!(next, key(&run, "openai"));
}

#[test]
fn provider_request_bytes_match_for_bundled_models() {
    use patina_contracts::admin::{ModelCapabilities, ModelThinkingMode};
    use patina_store::admin::models::PinnedModel;
    for (provider, model, catalog) in [
        ("anthropic", "claude-sonnet-4-6", "anthropic"),
        ("claude", "claude-sonnet-4-6", "anthropic"),
        ("google", "gemini-2.5-flash", "google"),
        ("antigravity", "gemini-4-neon", "google"),
        ("openai", "gpt-5.2", "openai"),
        ("chatgpt_codex", "gpt-5.2", "openai"),
    ] {
        let mut run = schema_run(model, "medium");
        run.output_schema = None;
        let messages = [Message::user().with_text("Classify")];
        let bytes = |run: &ClaimedRun| {
            let (config, _) = model_config(run, provider, false, true).ok().unwrap();
            let body = match catalog {
                "anthropic" => anthropic::create_request(
                    catalog,
                    &config,
                    "system",
                    &messages,
                    &[],
                    anthropic::AnthropicFormatOptions::default(),
                ),
                "google" => google::create_request(&config, "system", &messages, &[]),
                _ => create_responses_request(&config, "system", &messages, &[]),
            }
            .unwrap();
            serde_json::to_vec(&body).unwrap()
        };
        let original = bytes(&run);
        let entry =
            oi_kit_provider_types::canonical::maybe_get_canonical_model(catalog, model).unwrap();
        run.pinned = Some(PinnedModel {
            capabilities: ModelCapabilities {
                context_window: Some(entry.limit.context),
                max_output_tokens: entry.limit.output,
                thinking_supported: entry.reasoning,
                thinking_mode: (catalog == "anthropic").then_some(ModelThinkingMode::Adaptive),
                ..Default::default()
            },
            google_thinking: (catalog == "google").then_some(true),
            ..Default::default()
        });
        assert_eq!(original, bytes(&run), "{provider}");
    }
}

#[test]
fn provider_request_uses_pinned_limits_and_thinking_without_a_catalog_entry() {
    use patina_contracts::admin::{ModelCapabilities, ModelThinkingMode};
    use patina_store::admin::models::PinnedModel;
    let mut run = schema_run("claude-unlisted", "xhigh");
    run.output_schema = None;
    run.pinned = Some(PinnedModel {
        capabilities: ModelCapabilities {
            context_window: Some(512_000),
            max_output_tokens: Some(3000),
            thinking_supported: Some(true),
            thinking_mode: Some(ModelThinkingMode::Adaptive),
            ..Default::default()
        },
        ..Default::default()
    });
    let messages = [Message::user().with_text("Hi")];
    let (config, _) = model_config(&run, "claude", false, true).ok().unwrap();
    assert_eq!(
        context::Budget::for_run(&run, "claude", &config)
            .ok()
            .unwrap()
            .input,
        506_952
    );
    let body = anthropic::create_request(
        "anthropic",
        &config,
        "",
        &messages,
        &[],
        anthropic::AnthropicFormatOptions::default(),
    )
    .unwrap();
    assert_eq!(body["thinking"]["type"], "adaptive");
    assert_eq!(body["output_config"]["effort"], "max");
    assert_eq!(body["max_tokens"], 3000);
    assert!(!body.to_string().contains("thinking_override"));

    run.settings["model"] = json!("gemini-9-unlisted");
    run.reasoning_effort = Some("high".into());
    run.settings["allowedReasoningEfforts"] = json!(["high"]);
    run.pinned = Some(PinnedModel {
        capabilities: ModelCapabilities {
            input_token_limit: Some(512_000),
            max_output_tokens: Some(3000),
            ..Default::default()
        },
        google_thinking: Some(true),
        ..Default::default()
    });
    let (config, _) = model_config(&run, "google", false, true).ok().unwrap();
    assert_eq!(
        context::Budget::for_run(&run, "google", &config)
            .ok()
            .unwrap()
            .input,
        509_952
    );
    let body = google::create_request(&config, "", &messages, &[]).unwrap();
    assert_eq!(body["generationConfig"]["maxOutputTokens"], 3000);
    assert_eq!(
        body["generationConfig"]["thinkingConfig"]["thinkingLevel"],
        "high"
    );
    run.pinned.as_mut().unwrap().google_thinking = Some(false);
    let (config, _) = model_config(&run, "google", false, true).ok().unwrap();
    let body = google::create_request(&config, "", &messages, &[]).unwrap();
    assert!(body["generationConfig"].get("thinkingConfig").is_none());

    run.settings["model"] = json!("gpt-5.4");
    run.pinned = Some(PinnedModel {
        capabilities: ModelCapabilities {
            context_window: Some(272_000),
            max_output_tokens: Some(3000),
            ..Default::default()
        },
        ..Default::default()
    });
    let (config, _) = model_config(&run, "chatgpt_codex", false, true)
        .ok()
        .unwrap();
    assert_eq!(config.max_tokens, Some(4096));
    assert_eq!(
        context::Budget::for_run(&run, "chatgpt_codex", &config)
            .ok()
            .unwrap()
            .input,
        265_856
    );
}

#[test]
fn provider_request_anthropic_preserves_effort_and_schema() {
    let mut run = schema_run("claude-sonnet-4-6", "medium");
    run.web_search = EffectiveWebSearch::Enabled {
        mode: EffectiveSearchMode::Live,
        domains: Vec::new(),
    };
    let messages = [Message::user().with_text("Classify")];
    for provider in ["anthropic", "claude"] {
        let (config, validator) = model_config(&run, provider, false, true).ok().unwrap();
        let body = anthropic::create_request(
            "anthropic",
            &config,
            "",
            &messages,
            &[],
            anthropic::AnthropicFormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            body["messages"][0]["content"][0]["cache_control"]["ttl"],
            "1h"
        );
        assert_eq!(body["thinking"]["type"], "adaptive");
        assert!(body.get("tools").is_none());
        assert_eq!(
            body["output_config"],
            json!({
                "effort": "medium",
                "format": {"type": "json_schema", "schema": run.output_schema}
            })
        );
        assert!(!validator.unwrap().is_valid(&json!({"label": 1})));
    }
}

#[test]
fn provider_request_gemini_sends_schema_with_thinking_disabled() {
    let mut run = schema_run("gemini-2.5-flash", "none");
    run.web_search = EffectiveWebSearch::Enabled {
        mode: EffectiveSearchMode::Live,
        domains: Vec::new(),
    };
    let (config, _) = model_config(&run, "google", false, true).ok().unwrap();
    let messages = [Message::user().with_text("Classify")];
    let body = google::create_request(&config, "", &messages, &[]).unwrap();
    assert!(body.get("tools").is_none());
    assert_eq!(
        body["generationConfig"],
        json!({
            "maxOutputTokens": 4096,
            "responseMimeType": "application/json",
            "responseJsonSchema": run.output_schema,
            "thinkingConfig": {"thinkingBudget": 0}
        })
    );
}

#[test]
fn provider_request_gemini_uses_the_requested_budget() {
    let mut run = schema_run("gemini-2.5-flash", "high");
    run.reasoning_effort = None;
    run.settings["effort"] = json!("high");
    let (config, _) = model_config(&run, "google", false, true).ok().unwrap();
    let messages = [Message::user().with_text("Classify")];
    let body = google::create_request(&config, "", &messages, &[]).unwrap();
    assert_eq!(
        body["generationConfig"]["thinkingConfig"],
        json!({
            "thinkingBudget": 16384,
            "includeThoughts": true
        })
    );
}

#[test]
fn provider_request_openai_preserves_schema_and_effort() {
    let run = schema_run("gpt-5.2", "medium");
    let (config, _) = model_config(&run, "openai", false, true).ok().unwrap();
    let messages = [Message::user().with_text("Classify")];
    let body = create_responses_request(&config, "", &messages, &[]).unwrap();
    assert_eq!(body["reasoning"]["effort"], "medium");
    assert_eq!(
        body["text"]["format"],
        json!({
            "type": "json_schema",
            "name": "router_output",
            "strict": true,
            "schema": run.output_schema
        })
    );
}

#[test]
fn provider_request_rejects_models_without_native_schema_support() {
    for (provider, model) in [
        ("anthropic", "claude-sonnet-4-20250514"),
        ("google", "gemini-3-pro-image-preview"),
        ("antigravity", "claude-sonnet-4-6"),
    ] {
        let run = schema_run(model, "none");
        assert!(matches!(
            model_config(&run, provider, false, true),
            Err(RunError::Failed(RunFailure {
                code: FailureCode::UnsupportedCapability,
                ..
            }))
        ));
    }
}

#[test]
fn provider_request_rejects_schema_with_function_tools_where_unsupported() {
    let skills = crate::skills::SkillTools::catalog().unwrap();
    let catalog = Catalog::new(skills.into_definitions().chain([
        patina_tools::problem::definition().unwrap(),
        crate::agent::resources::definition().unwrap(),
    ]))
    .unwrap()
    .with_discovery(true)
    .unwrap();
    for (provider, model) in [
        ("google", "gemini-2.5-flash"),
        (
            patina_providers::OPENAI_COMPATIBLE_PROVIDER_NAME,
            "local-model",
        ),
    ] {
        let mut run = schema_run(model, "none");
        for (skills, gateway, external) in [
            (false, false, 0),
            (true, false, 0),
            (false, true, 0),
            (false, false, 1),
        ] {
            run.gateway_requested = gateway;
            run.external_servers = external;
            let tools = provider_tools(&run, provider, &catalog, skills);
            let result = model_config(&run, provider, !tools.is_empty(), true);
            if skills || gateway || external > 0 {
                assert!(
                    matches!(
                        result,
                        Err(RunError::Failed(RunFailure {
                            code: FailureCode::UnsupportedCapability,
                            ..
                        }))
                    ),
                    "{provider}: expected schema+tools rejection for ({skills}, {gateway}, {external})"
                );
            } else {
                assert!(
                    tools.is_empty() && result.is_ok(),
                    "{provider}: expected automatic tools omitted and schema-only accepted"
                );
            }
        }
    }
}

#[test]
fn provider_request_openai_compatible_keeps_opaque_model_name_and_sets_context_limit() {
    use patina_contracts::admin::ModelCapabilities;
    use patina_store::admin::models::PinnedModel;

    let mut run = schema_run("o3-high", "none");
    run.output_schema = None;
    run.reasoning_effort = None;
    run.settings = json!({"model": "o3-high"});
    run.pinned = Some(PinnedModel {
        capabilities: ModelCapabilities {
            context_window: Some(32_768),
            ..Default::default()
        },
        ..Default::default()
    });

    let (compatible, _) = model_config(
        &run,
        patina_providers::OPENAI_COMPATIBLE_PROVIDER_NAME,
        false,
        true,
    )
    .ok()
    .unwrap();
    assert_eq!(compatible.model_name, "o3-high");
    assert_eq!(compatible.context_limit, Some(32_768));
    let params = compatible.request_params.as_ref().unwrap();
    assert!(!params.contains_key("thinking_effort"));
    assert!(!params.contains_key("reasoning_effort"));

    let (openai, _) = model_config(&run, "openai", false, true).ok().unwrap();
    assert_eq!(openai.model_name, "o3");
    assert_eq!(openai.context_limit, None);
    assert_eq!(
        openai
            .request_params
            .as_ref()
            .and_then(|p| p.get("thinking_effort")),
        Some(&json!("high"))
    );
}
