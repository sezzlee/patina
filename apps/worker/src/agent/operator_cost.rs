use std::collections::HashMap;

use oi_kit_provider_types::conversation::token_usage::ProviderUsage;
use oi_kit_provider_types::errors::ProviderError;
use oi_kit_provider_types::model::ModelConfig;
use patina_contracts::admin::ModelCallUsage;
use patina_store::costs::WebSearchUsage;
use serde_json::json;
use serde_json::{Map, Value};

// Never persist arbitrary strings from a provider in diagnostics.
pub(super) fn reasons(report: Option<&ProviderUsage>) -> Option<Vec<String>> {
    Some(
        report?
            .finish_reasons
            .as_ref()?
            .iter()
            .map(|reason| match reason.as_str() {
                "stop"
                | "STOP"
                | "end_turn"
                | "pause_turn"
                | "tool_use"
                | "tool_calls"
                | "length"
                | "max_tokens"
                | "MAX_TOKENS"
                | "max_output_tokens"
                | "stop_sequence"
                | "content_filter"
                | "cancelled"
                | "incomplete"
                | "SAFETY"
                | "RECITATION"
                | "refusal"
                | "completed"
                | "MALFORMED_FUNCTION_CALL" => reason.clone(),
                _ => "other".into(),
            })
            .collect(),
    )
}

pub(super) fn usage(report: Option<&ProviderUsage>) -> (ModelCallUsage, WebSearchUsage) {
    let Some(report) = report else {
        return (ModelCallUsage::default(), WebSearchUsage::default());
    };
    let usage = report.usage;
    let additional = report.additional_data.as_ref();
    let tokens = ModelCallUsage {
        input_tokens: usage.input_tokens,
        cache_read_tokens: usage.cache_read_input_tokens,
        cache_write_tokens: usage.cache_write_input_tokens,
        output_tokens: usage.output_tokens,
        reasoning_tokens: additional_i64(additional, "reasoning_tokens"),
    };
    let web_search = WebSearchUsage {
        requests: additional_i64(additional, "web_search_requests").filter(|count| *count >= 0),
        grounded_prompts: additional_i64(additional, "grounding_prompt")
            .filter(|count| *count >= 0),
    };
    (tokens, web_search)
}

pub(crate) fn rejected_before_generation(error: &ProviderError) -> bool {
    match error {
        ProviderError::NotConfigured
        | ProviderError::Authentication(_)
        | ProviderError::ContextLengthExceeded(_)
        | ProviderError::RateLimitExceeded { .. }
        | ProviderError::CreditsExhausted { .. } => true,
        ProviderError::Http { status, .. } => {
            matches!(status.as_u16(), 400..=405 | 413 | 415 | 422 | 429)
        }
        _ => false,
    }
}

pub(super) fn metered_search(mut config: ModelConfig, provider: &str) -> (ModelConfig, i64) {
    if config.web_search().is_none() {
        return (config, 0);
    }
    let price = match provider {
        "openai" => {
            config = config.with_merged_request_params(HashMap::from([(
                "max_tool_calls".to_owned(),
                json!(1),
            )]));
            10_000
        }
        "anthropic" => 10_000,
        "google" | "gemini" if super::is_gemini_25_or_older(&config.model_name) => 35_000,
        "google" | "gemini" => {
            // Gemini 3+ does not expose a bound on paid searches per response.
            if let Some(params) = &mut config.request_params {
                params.remove("web_search");
            }
            0
        }
        _ => 0,
    };
    (config, price)
}

fn additional_i64(additional: Option<&Map<String, Value>>, key: &str) -> Option<i64> {
    additional?.get(key)?.as_i64()
}

#[cfg(test)]
mod tests {
    use super::*;
    use oi_kit_provider_types::conversation::token_usage::Usage;
    use serde_json::json;

    #[test]
    fn cache_usage_preserves_provider_input_totals_and_unknown_reads() {
        use oi_kit_provider_types::formats::{anthropic, google, openai_responses};

        let responses = serde_json::from_value(json!({
            "id":"resp_1","object":"response","status":"completed","model":"fixture","output":[],
            "usage":{"input_tokens":100,"output_tokens":10,"total_tokens":110,
                     "input_tokens_details":{"cached_tokens":80}}
        }))
        .unwrap();
        for (tokens, read, write) in [
            (
                anthropic::get_usage(&json!({"usage":{"input_tokens":15,
                "cache_read_input_tokens":80,"cache_creation_input_tokens":5}}))
                .unwrap(),
                Some(80),
                Some(5),
            ),
            (
                openai_responses::get_responses_usage(&responses),
                Some(80),
                None,
            ),
            (
                google::get_usage(&json!({"usageMetadata":{"promptTokenCount":100,
                "cachedContentTokenCount":80}}))
                .unwrap(),
                Some(80),
                None,
            ),
            (
                google::get_usage(&json!({"usageMetadata":{"promptTokenCount":100,
                "cachedContentTokenCount":0}}))
                .unwrap(),
                Some(0),
                None,
            ),
            (
                google::get_usage(&json!({"usageMetadata":{"promptTokenCount":100}})).unwrap(),
                None,
                None,
            ),
        ] {
            let recorded = usage(Some(&ProviderUsage::new("fixture".into(), tokens))).0;
            assert_eq!(recorded.input_tokens, Some(100));
            assert_eq!(recorded.cache_read_tokens, read);
            assert_eq!(recorded.cache_write_tokens, write);
        }
    }

    #[test]
    fn operator_costs_reads_optional_reasoning_metadata() {
        let mut report = ProviderUsage::new("model".into(), Usage::new(Some(10), Some(5), None));
        assert_eq!(usage(Some(&report)).0.reasoning_tokens, None);
        report.additional_data = Some(Map::from_iter([("reasoning_tokens".into(), json!(2))]));
        assert_eq!(usage(Some(&report)).0.reasoning_tokens, Some(2));
    }

    #[test]
    fn records_web_search_request_count_from_additional_data() {
        let mut report = ProviderUsage::new("model".into(), Usage::new(Some(10), Some(5), None));
        assert_eq!(usage(Some(&report)).1, WebSearchUsage::default());

        report.additional_data = Some(Map::from_iter([
            ("web_search_requests".into(), json!(3)),
            ("grounding_prompt".into(), json!(1)),
        ]));
        assert_eq!(
            usage(Some(&report)).1,
            WebSearchUsage {
                requests: Some(3),
                grounded_prompts: Some(1),
            }
        );

        report.additional_data = Some(Map::from_iter([
            ("web_search_requests".into(), json!(-1)),
            ("grounding_prompt".into(), json!(-2)),
        ]));
        assert_eq!(usage(Some(&report)).1, WebSearchUsage::default());
    }
}
