//! Checks a self-hosted Responses API server by hand.
//!
//! ```sh
//! COMPATIBLE_BASE_URL=http://127.0.0.1:8080/v1 COMPATIBLE_API_KEY=... \
//!   cargo run -p patina-providers --example openai-compatible -- models
//! COMPATIBLE_BASE_URL=http://127.0.0.1:8080/v1 COMPATIBLE_API_KEY=... \
//!   cargo run -p patina-providers --example openai-compatible -- <model>
//! ```

use std::error::Error;

use futures_util::StreamExt as _;
use oi_kit_provider_types::{
    conversation::message::{InferenceMetadata, Message, MessageContentBlock, MessageMetadata},
    model::ModelConfig,
};
use oi_kit_providers::base::Provider;
use patina_contracts::admin::{ProviderKeyProvider, ProviderKeySecret};
use patina_providers::{
    ApiKey, OpenAiRunProvider,
    key_check::{ProviderKeyVerifier, Verification},
};
use rmcp::model::{CallToolResult, ContentBlock, Tool};
use url::Url;

type AnyError = Box<dyn Error + Send + Sync>;

const USAGE: &str = "usage: openai-compatible models\n       openai-compatible <model>";
const SYSTEM_PROMPT: &str = "You are a helpful assistant. Use the provided tools when needed.";
const BUILD_NUMBER: &str = "4291";

#[tokio::main]
async fn main() -> Result<(), AnyError> {
    let base_url =
        std::env::var("COMPATIBLE_BASE_URL").map_err(|_| "COMPATIBLE_BASE_URL is not set")?;
    let raw_key =
        std::env::var("COMPATIBLE_API_KEY").map_err(|_| "COMPATIBLE_API_KEY is not set")?;
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["models"] => list_models(&base_url, raw_key).await,
        [model] => run_tool_loop(&base_url, ApiKey::new(raw_key), model).await,
        _ => Err(USAGE.into()),
    }
}

async fn list_models(base_url: &str, raw_key: String) -> Result<(), AnyError> {
    let secret: ProviderKeySecret = serde_json::from_value(serde_json::Value::String(raw_key))
        .map_err(|_| "COMPATIBLE_API_KEY must be 20 to 512 visible ASCII characters")?;
    let verifier = ProviderKeyVerifier::new(Url::parse("https://api.openai.com/v1")?)?;
    match verifier
        .verify(
            ProviderKeyProvider::OpenAiCompatible,
            Some(base_url),
            &secret,
        )
        .await
    {
        Verification::Valid(models) => {
            for model in models {
                let window = match model.capabilities {
                    Some(caps) => match (caps.context_window, caps.max_context_window) {
                        (Some(served), _) => served.to_string(),
                        (None, Some(max)) => format!("unknown (at most {max})"),
                        (None, None) => "unknown".to_owned(),
                    },
                    None => "unknown".to_owned(),
                };
                println!("{}\tcontext_window={window}", model.id);
            }
            Ok(())
        }
        Verification::Rejected => Err("server rejected the API key".into()),
        Verification::AddressNotAllowed => Err("server address is not allowed".into()),
        Verification::Unavailable => Err("model list unavailable".into()),
    }
}

async fn run_tool_loop(base_url: &str, api_key: ApiKey, model: &str) -> Result<(), AnyError> {
    let provider = OpenAiRunProvider::openai_compatible(base_url, api_key)?;
    let mut config = ModelConfig::new(model);
    // ModelConfig::new strips OpenAI-like `-high` suffixes; keep the exact configured model id.
    config.model_name = model.to_owned();
    let tool = Tool::new(
        "get_build_number",
        "Returns the current build number for a named service.",
        rmcp::object!({
            "type": "object",
            "properties": {
                "service": {
                    "type": "string",
                    "description": "Service name"
                }
            },
            "required": ["service"]
        }),
    );

    let mut messages = vec![
        Message::user().with_text(
            "What is the current build number for the active service in the application context? Call get_build_number first.",
        ),
        Message::user()
            .with_text("Active service: patina-canary")
            .with_metadata(MessageMetadata::agent_only().with_run_context()),
    ];

    let step1 = collect_turn(&provider, &config, &messages, std::slice::from_ref(&tool)).await?;
    let tool_ids: Vec<String> = step1
        .content
        .iter()
        .filter_map(|block| match block {
            MessageContentBlock::ToolRequest(request) => Some(request.id.clone()),
            _ => None,
        })
        .collect();
    let tool_call_arrived = !tool_ids.is_empty();
    println!("tool_call_arrived: {tool_call_arrived}");
    if !tool_call_arrived {
        return Err("step 1 did not return a tool call".into());
    }

    let reasoning_received = step1
        .metadata
        .responses_output
        .as_ref()
        .is_some_and(|items| items.iter().any(|item| item["type"] == "reasoning"));
    println!("reasoning_received: {reasoning_received}");

    let mut tool_results = Message::user();
    for id in tool_ids {
        tool_results = tool_results.with_content(MessageContentBlock::tool_response(
            id,
            Ok(CallToolResult::success(vec![ContentBlock::text(
                BUILD_NUMBER,
            )])),
        ));
    }
    messages.push(step1);
    messages.push(tool_results);

    let step2 = collect_turn(&provider, &config, &messages, &[tool]).await?;
    let answer = step2.as_concat_text();
    if !answer.contains(BUILD_NUMBER) {
        return Err(format!("step 2 answer did not include {BUILD_NUMBER}: {answer}").into());
    }
    println!("answer: {answer}");
    Ok(())
}

async fn collect_turn(
    provider: &OpenAiRunProvider,
    config: &ModelConfig,
    messages: &[Message],
    tools: &[Tool],
) -> Result<Message, AnyError> {
    let mut stream = provider
        .stream(config, SYSTEM_PROMPT, messages, tools)
        .await?;
    let mut assistant = Message::assistant();
    while let Some(item) = stream.next().await {
        let (Some(message), _) = item? else {
            continue;
        };
        append_stream_message(&mut assistant, message);
    }
    assistant
        .metadata
        .inference
        .get_or_insert_with(|| InferenceMetadata {
            provider: provider.get_name().to_owned(),
            requested_model: config.model_name.clone(),
            resolved_model: None,
            provider_session_id: None,
        });
    Ok(assistant)
}

fn append_stream_message(assistant: &mut Message, message: Message) {
    let metadata = &mut assistant.metadata;
    let incoming = message.metadata;
    metadata.output_token_limit_reached |= incoming.output_token_limit_reached;
    metadata.inference = incoming.inference.or(metadata.inference.take());
    assistant.id = message.id.or(assistant.id.take());
    let finalized = incoming.responses_finalized;
    if finalized.is_some() {
        assistant.content.clear();
    }
    let preserve_boundaries = finalized.is_some() || incoming.responses_output.is_some();
    if incoming.responses_output.is_some() {
        metadata.responses_output = incoming.responses_output;
    }
    for block in finalized.unwrap_or(message.content) {
        if !preserve_boundaries
            && let MessageContentBlock::Text(text) = &block
            && let Some(MessageContentBlock::Text(previous)) = assistant.content.last_mut()
            && text.meta.is_none()
            && text.annotations.is_none()
            && previous.meta.is_none()
            && previous.annotations.is_none()
        {
            previous.text.push_str(&text.text);
            continue;
        }
        assistant.content.push(block);
    }
}
