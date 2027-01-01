use std::collections::HashMap;

use oi_kit_provider_types::{
    conversation::{
        escape_run_context_tags,
        message::{Message, MessageContentBlock},
    },
    formats::{anthropic, google},
    model::{ModelConfig, WebSearchMode, WebSearchParam},
    thinking::ThinkingEffort,
};
use patina_contracts::v1::FailureCode;
use patina_providers::OPENAI_COMPATIBLE_PROVIDER_NAME;
use patina_store::{
    execution::{ClaimedRun, EffectiveSearchMode, EffectiveWebSearch, MIN_OUTPUT_TOKENS},
    run_messages,
};
use patina_tools::Catalog;
use rmcp::model::{ImageContent, MetaObject, Tool};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{RunError, discovery, failure, resources};

#[derive(Deserialize)]
pub(super) struct Input<'a> {
    text: &'a str,
    images: Option<Vec<Image<'a>>>,
}

impl Input<'_> {
    pub(super) fn user_message(value: &Value, provider: &str) -> Result<Message, RunError> {
        let input = Input::deserialize(value).map_err(|_| {
            RunError::Failed(failure(
                FailureCode::Internal,
                "The stored run input is invalid.",
            ))
        })?;
        let mut message = Message::user().with_text(escape_run_context_tags(input.text));
        for image in input.images.unwrap_or_default() {
            let (mut image, url, detail) = match image {
                Image::Inline {
                    data,
                    media_type,
                    detail,
                } => (ImageContent::new(data, media_type), None, detail),
                Image::Url { url, detail } => {
                    if !supports_image_urls(provider) {
                        return Err(RunError::Failed(failure(
                            FailureCode::ImageUrlUnsupported,
                            "The model provider does not accept image URLs.",
                        )));
                    }
                    (ImageContent::new("", ""), Some(url), detail)
                }
            };
            if url.is_some() || detail.is_some() {
                let mut meta = serde_json::Map::new();
                if let Some(url) = url {
                    meta.insert("patinaImageUrl".into(), json!(url));
                }
                if let Some(detail) = detail {
                    meta.insert("patinaImageDetail".into(), json!(detail));
                }
                image.meta = Some(MetaObject(meta));
            }
            message = message.with_content(MessageContentBlock::Image(image));
        }
        Ok(message)
    }
}

#[derive(Deserialize)]
#[serde(untagged, rename_all_fields = "camelCase")]
enum Image<'a> {
    Inline {
        data: &'a str,
        media_type: &'a str,
        detail: Option<patina_contracts::v1::ImageDetail>,
    },
    Url {
        url: &'a str,
        detail: Option<patina_contracts::v1::ImageDetail>,
    },
}

pub(super) fn supports_image_urls(provider: &str) -> bool {
    matches!(provider, "openai" | "chatgpt_codex")
}

pub(super) fn provider_instructions(run: &ClaimedRun) -> String {
    // The provider port has one instruction channel, so preserve both instruction texts in order.
    ["system", "developer"]
        .into_iter()
        .filter_map(|role| run.instructions.as_ref()?.get(role)?.as_str())
        .collect::<Vec<_>>()
        .join("\n\n")
}

pub(super) fn provider_tools(
    run: &ClaimedRun,
    provider: &str,
    catalog: &Catalog,
    has_skills: bool,
) -> Vec<Tool> {
    use patina_tools::mcp::discovery::{CALL, SEARCH};

    let mut provider_tools = catalog.provider_tools();
    if run.output_schema.is_some()
        && cannot_combine_schema_and_tools(
            provider,
            patina_store::profiles::effective_model(&run.settings, run.model.as_deref()),
        )
    {
        // Omit automatic declarations where schema and function tools cannot be combined,
        // retaining the rejection for requested tools.
        let explicit_discovery =
            run.gateway_requested || run.external_servers > 0 || discovery::has_workflows(catalog);
        provider_tools.retain(|tool| match tool.name.as_ref() {
            crate::gateway::platform::MODEL_TOOL_NAME
            | patina_tools::problem::NAME
            | resources::NAME => false,
            crate::skills::TOOL_NAME => has_skills,
            SEARCH | CALL => explicit_discovery,
            _ => true,
        });
    }
    provider_tools
}

pub(super) fn cache_config(config: ModelConfig, run: &ClaimedRun, provider: &str) -> ModelConfig {
    use sha2::{Digest, Sha256};
    match provider {
        "anthropic" | "claude" => config.with_cache_ttl("1h"),
        "openai" | "chatgpt_codex" | "antigravity" => {
            // Fixed-width UUID bytes keep the tenant and session boundaries unambiguous.
            let digest = Sha256::new()
                .chain_update(run.fence.application_id.0.as_bytes())
                .chain_update(run.session_id.0.as_bytes())
                .finalize();
            let mut key = String::with_capacity(64);
            for byte in digest {
                use std::fmt::Write as _;
                let _ = write!(key, "{byte:02x}");
            }
            config.with_merged_request_params(HashMap::from([(
                "prompt_cache_key".into(),
                json!(key),
            )]))
        }
        _ => config,
    }
}

pub(super) fn requested_effort(run: &ClaimedRun) -> Option<&str> {
    run.reasoning_effort
        .as_deref()
        .or_else(|| run.settings.get("effort").and_then(Value::as_str))
}

pub(super) fn base_model(
    run: &ClaimedRun,
    provider: &str,
    model: &str,
) -> Result<ModelConfig, RunError> {
    use oi_kit_provider_types::{canonical::ThinkingMode, model::ThinkingOverride};
    use patina_contracts::admin::ModelThinkingMode;

    let mut config = if provider == OPENAI_COMPATIBLE_PROVIDER_NAME {
        // ModelConfig::new strips OpenAI-style effort suffixes and injects thinking_effort.
        let mut config = ModelConfig::new("");
        model.clone_into(&mut config.model_name);
        config
    } else {
        ModelConfig::new(model)
    }
    .with_default_max_tokens(Some(run.max_output_tokens));
    let Some(pinned) = &run.pinned else {
        return Ok(config);
    };
    let caps = &pinned.capabilities;
    if provider == OPENAI_COMPATIBLE_PROVIDER_NAME {
        config.context_limit = caps.context_window;
    }
    if provider != "chatgpt_codex" {
        config.max_tokens = Some(pinned.output_limit(run.max_output_tokens));
    }
    if provider == "antigravity" && !pinned.variants.is_empty() {
        config.model_name = patina_providers::antigravity::resolve_variant(
            model,
            &pinned.variants,
            requested_effort(run),
        )
        .map_err(|_| {
            RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The model does not offer this reasoningEffort.",
            ))
        })?;
    }
    let thinking = if matches!(provider, "anthropic" | "claude") {
        caps.thinking_supported.map(|supported| ThinkingOverride {
            supported,
            mode: match caps.thinking_mode {
                Some(ModelThinkingMode::Adaptive) => Some(ThinkingMode::Adaptive),
                Some(ModelThinkingMode::AlwaysOnAdaptive) => Some(ThinkingMode::AlwaysOnAdaptive),
                Some(ModelThinkingMode::Budget) => Some(ThinkingMode::Enabled),
                _ => None,
            },
        })
    } else if is_gemini_provider(provider) {
        pinned.google_thinking.map(|supported| ThinkingOverride {
            supported,
            mode: None,
        })
    } else {
        None
    };
    if let Some(thinking) = thinking {
        config = config.with_thinking_override(thinking);
    }
    Ok(config)
}

pub(super) fn model_config(
    run: &ClaimedRun,
    provider: &str,
    has_function_tools: bool,
    codex_filters: bool,
) -> Result<(ModelConfig, Option<jsonschema::Validator>), RunError> {
    let model = patina_store::profiles::effective_model(&run.settings, run.model.as_deref())
        .filter(|model| !model.is_empty())
        .ok_or_else(|| {
            RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The profile has no configured model.",
            ))
        })?;
    let config = base_model(run, provider, model)?;
    if config.max_output_tokens() < MIN_OUTPUT_TOKENS {
        return Err(RunError::Failed(failure(
            FailureCode::UnsupportedCapability,
            "The profile cannot enforce maxOutputTokens.",
        )));
    }
    if !patina_store::profiles::allows_reasoning_effort(
        &run.settings,
        Some(model),
        run.reasoning_effort.as_deref(),
    ) {
        return Err(RunError::Failed(failure(
            FailureCode::UnsupportedCapability,
            "The profile revision does not allow this reasoningEffort.",
        )));
    }
    let mut params = HashMap::from([
        ("store".to_owned(), json!(false)),
        ("truncation".to_owned(), json!("disabled")),
        ("service_tier".to_owned(), json!("default")),
    ]);
    let effort = requested_effort(run);
    let uses_native_thinking =
        matches!(provider, "anthropic" | "claude") || is_gemini_provider(provider);
    if let Some(effort) = effort.filter(|_| !uses_native_thinking) {
        params.insert("reasoning_effort".to_owned(), json!(effort));
    }
    let validator = if let Some(schema) = &run.output_schema {
        let supports_schema = match provider {
            "anthropic" | "claude" => anthropic::supports_json_response_schema(model),
            _ if is_gemini_provider(provider) => google::supports_json_response_schema(model),
            _ => true,
        };
        if !supports_schema {
            return Err(RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The model does not support outputSchema.",
            )));
        }
        if has_function_tools && cannot_combine_schema_and_tools(provider, Some(model)) {
            return Err(RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The model cannot combine outputSchema with tools.",
            )));
        }
        params.insert(
            "response_format".to_owned(),
            json!({
                "type": "json_schema",
                "json_schema": { "name": "router_output", "strict": true, "schema": schema }
            }),
        );
        Some(jsonschema::validator_for(schema).map_err(|_| {
            RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The output schema is not supported.",
            ))
        })?)
    } else {
        None
    };
    let mut config = config.with_merged_request_params(params);
    if uses_native_thinking {
        let effort = match effort {
            Some("minimal") => Some(ThinkingEffort::Low),
            Some(effort) => effort.parse().ok(),
            None => None,
        };
        if let Some(effort) = effort {
            config = config.with_thinking_effort(effort);
        }
    }
    // Apply formatter restrictions before the same config reaches provider dispatch.
    let schema_excludes_search = run.output_schema.is_some()
        && (matches!(provider, "anthropic" | "claude")
            || (is_gemini_provider(provider) && is_gemini_25_or_older(model)));
    let filters_unavailable = provider == "chatgpt_codex"
        && !codex_filters
        && matches!(&run.web_search, EffectiveWebSearch::Enabled { domains, .. } if !domains.is_empty());
    if !schema_excludes_search
        && !filters_unavailable
        && let Some(web_search) =
            native_web_search_param(&run.web_search, provider, model, has_function_tools)
    {
        config = config.with_web_search(web_search);
    }
    // The session's profile revision decided which images were accepted, so it decides what the formatter sends.
    config.supports_vision = Some(run.image_input);
    Ok((cache_config(config, run, provider), validator))
}

pub(super) fn native_web_search_param(
    web_search: &EffectiveWebSearch,
    provider: &str,
    model: &str,
    has_function_tools: bool,
) -> Option<WebSearchParam> {
    if provider == OPENAI_COMPATIBLE_PROVIDER_NAME {
        return None;
    }
    let EffectiveWebSearch::Enabled { mode, domains } = web_search else {
        return None;
    };
    // `cached` means no live fetch. Only the OpenAI search tool has such a mode; the
    // others would turn it into a live search and breach the application's cap.
    if *mode == EffectiveSearchMode::Cached && !matches!(provider, "openai" | "chatgpt_codex") {
        return None;
    }
    if is_gemini_provider(provider)
        && (!domains.is_empty() || (has_function_tools && is_gemini_25_or_older(model)))
    {
        return None;
    }
    let mode = match mode {
        EffectiveSearchMode::Cached => WebSearchMode::Cached,
        EffectiveSearchMode::Live => WebSearchMode::Live,
    };
    Some(WebSearchParam {
        mode,
        allowed_domains: domains.clone(),
        // One paid search per response, even when metering changes mid-session.
        max_uses: (provider == "anthropic").then_some(1),
    })
}

fn cannot_combine_schema_and_tools(provider: &str, model: Option<&str>) -> bool {
    provider == OPENAI_COMPATIBLE_PROVIDER_NAME
        || (is_gemini_provider(provider) && model.is_some_and(is_gemini_25_or_older))
}

pub(super) fn is_gemini_provider(provider: &str) -> bool {
    matches!(provider, "google" | "gemini" | "antigravity")
}

pub(super) fn is_gemini_25_or_older(model: &str) -> bool {
    let lower = model.to_ascii_lowercase();
    let name = lower.rsplit('/').next().unwrap_or(&lower);
    let Some(rest) = name.strip_prefix("gemini-") else {
        return false;
    };
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    !digits.parse::<u32>().is_ok_and(|major| major >= 3)
}

pub(super) fn instruction_suffix(
    notes: &[Message],
    batch: &[run_messages::PendingMessage],
) -> Vec<Message> {
    notes
        .iter()
        .cloned()
        .chain(batch.iter().map(|row| {
            let mut message = Message::user().with_content(MessageContentBlock::text(&row.body));
            if row.from_agent {
                message.metadata.user_visible = false;
            }
            message
        }))
        .collect()
}
