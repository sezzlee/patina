use std::{borrow::Cow, net::IpAddr};

use oi_kit_provider_types::{
    conversation::{
        delimited_run_context,
        message::{Message, MessageContentBlock},
        token_usage::ProviderUsage,
    },
    errors::ProviderError,
    formats::openai_responses::create_responses_request_for_model,
    model::ModelConfig,
};
use rmcp::model::{Role, Tool};
use serde_json::Value;
use url::{Host, Url};

use crate::api_key::BuildError;

pub(crate) mod address;
#[cfg(test)]
mod tests;

pub const OPENAI_COMPATIBLE_PROVIDER_NAME: &str = "openai_compatible";

pub fn normalize_openai_compatible_base_url(raw: &str) -> Result<String, BuildError> {
    Ok(CompatibleBaseUrl::parse(raw)?.as_str().to_owned())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CompatibleBaseUrl {
    url: Url,
    scheme: address::Scheme,
}

impl CompatibleBaseUrl {
    pub(crate) fn parse(raw: &str) -> Result<Self, BuildError> {
        if raw.bytes().any(|byte| byte.is_ascii_control()) {
            return Err(BuildError::InvalidBaseUrl);
        }
        let mut url = Url::parse(raw).map_err(|_| BuildError::InvalidBaseUrl)?;
        let scheme = match url.scheme() {
            "http" => address::Scheme::Http,
            "https" => address::Scheme::Https,
            _ => return Err(BuildError::InvalidBaseUrl),
        };
        let Some(host) = url.host() else {
            return Err(BuildError::InvalidBaseUrl);
        };
        if url.cannot_be_a_base()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(BuildError::InvalidBaseUrl);
        }
        match host {
            Host::Ipv4(ip) if !address::is_allowed(scheme, IpAddr::V4(ip)) => {
                return Err(BuildError::InvalidBaseUrl);
            }
            Host::Ipv6(ip) if !address::is_allowed(scheme, IpAddr::V6(ip)) => {
                return Err(BuildError::InvalidBaseUrl);
            }
            Host::Ipv4(_) | Host::Ipv6(_) | Host::Domain(_) => {}
        }
        let trimmed = url.path().trim_end_matches('/').to_owned();
        url.set_path(&trimmed);
        Ok(Self { url, scheme })
    }

    pub(crate) fn as_str(&self) -> &str {
        self.url.as_str()
    }

    pub(crate) const fn scheme(&self) -> address::Scheme {
        self.scheme
    }

    pub(crate) fn endpoint(&self, segment: &str) -> Url {
        let mut url = self.url.clone();
        let trimmed = url.path().trim_end_matches('/');
        url.set_path(&format!("{trimmed}/{segment}"));
        url
    }
}

pub(crate) fn build_request(
    config: &ModelConfig,
    system: &str,
    messages: &[Message],
    tools: &[Tool],
) -> Result<Value, ProviderError> {
    let mut request_config = config.clone();
    if let Some(params) = &mut request_config.request_params {
        params.remove("patina_single_attempt");
        params.remove("web_search");
    }
    // Keep OpenAI-only encrypted reasoning inclusion off; explicit `reasoning_effort` still reaches the wire.
    request_config.reasoning = Some(false);
    let messages = rewrite_run_context(messages);
    let mut payload = create_responses_request_for_model(
        &request_config,
        &config.model_name,
        &config.model_name,
        system,
        &messages,
        tools,
    )?;
    payload["stream"] = Value::Bool(true);
    Ok(payload)
}

// The server reports a cut answer as completed without `response.incomplete`.
pub(crate) fn mark_cut_answer(
    message: &mut Option<Message>,
    usage: &mut Option<ProviderUsage>,
    max_output_tokens: Option<i64>,
    context_limit: Option<usize>,
) {
    let Some(report) = usage.as_mut() else {
        return;
    };
    let hit_output_limit = max_output_tokens.is_some_and(|limit| {
        limit > 0
            && report
                .usage
                .output_tokens
                .is_some_and(|tokens| tokens >= limit)
    });
    let total_tokens = report.usage.total_tokens.or_else(|| {
        report
            .usage
            .input_tokens
            .zip(report.usage.output_tokens)
            .and_then(|(input, output)| input.checked_add(output))
    });
    let hit_context_limit = context_limit
        .and_then(|limit| i64::try_from(limit).ok())
        .is_some_and(|limit| limit > 0 && total_tokens.is_some_and(|tokens| tokens >= limit));
    if !hit_output_limit && !hit_context_limit {
        return;
    }
    if let Some(message) = message.as_mut() {
        message.metadata.output_token_limit_reached = true;
    }
    let reasons = report.finish_reasons.get_or_insert_with(Vec::new);
    let mut replaced = false;
    for reason in reasons.iter_mut() {
        if reason == "completed" {
            "max_output_tokens".clone_into(reason);
            replaced = true;
        }
    }
    if !replaced && !reasons.iter().any(|reason| reason == "max_output_tokens") {
        reasons.push("max_output_tokens".to_owned());
    }
}

fn rewrite_run_context(messages: &[Message]) -> Cow<'_, [Message]> {
    if !messages
        .iter()
        .any(|message| message.role == Role::User && message.metadata.run_context)
    {
        return Cow::Borrowed(messages);
    }
    Cow::Owned(
        messages
            .iter()
            .map(|message| {
                if message.role != Role::User || !message.metadata.run_context {
                    return message.clone();
                }
                let mut rewritten = message.clone();
                rewritten.metadata.run_context = false;
                for block in &mut rewritten.content {
                    if let MessageContentBlock::Text(text) = block
                        && !text.text.is_empty()
                    {
                        text.text = delimited_run_context(&text.text);
                    }
                }
                rewritten
            })
            .collect(),
    )
}
