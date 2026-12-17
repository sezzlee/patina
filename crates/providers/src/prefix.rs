//! Observe serialized provider sections without changing the request, sharing
//! mutable provider state, or carrying telemetry through `ModelConfig`.
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::cell::RefCell;

pub struct Prefix {
    pub sha256: [u8; 32],
    pub bytes: i64,
    pub prior_length_sha256: Option<[u8; 32]>,
    pub tools_sha256: [u8; 32],
    pub settings_sha256: [u8; 32],
    pub transport_retries: Vec<&'static str>,
}

tokio::task_local! {
    static LAST: (Option<i64>, RefCell<Option<Prefix>>);
}

/// Scope one authorized provider request, including any adapter fallback.
pub async fn observe<T>(
    previous_bytes: Option<i64>,
    request: impl Future<Output = T>,
) -> (T, Option<Prefix>) {
    LAST.scope((previous_bytes, RefCell::new(None)), async {
        let result = request.await;
        (result, LAST.with(|(_, slot)| slot.take()))
    })
    .await
}

/// Called after adapter-specific rewrites and before sending the JSON body.
pub fn record(body: &Value) {
    let _ = LAST.try_with(|(previous, slot)| {
        let mut measured = measure(body.get("request").unwrap_or(body), *previous);
        if let (Some(prior), Some(next)) = (slot.take(), &mut measured) {
            next.transport_retries = prior.transport_retries;
        }
        slot.replace(measured);
    });
}

pub(crate) fn retry(code: &'static str) {
    let _ = LAST.try_with(|(_, slot)| {
        if let Some(prefix) = slot.borrow_mut().as_mut() {
            prefix.transport_retries.push(code);
        }
    });
}

fn section(body: &Value, names: &[&str]) -> Option<[u8; 32]> {
    let mut hash = Sha256::new();
    for key in names {
        if let Some(value) = body.get(*key) {
            hash.update(key.as_bytes());
            hash.update(serde_json::to_vec(value).ok()?);
        }
    }
    Some(hash.finalize().into())
}

fn measure(body: &Value, previous_bytes: Option<i64>) -> Option<Prefix> {
    let mut prior_length_sha256 = None;
    let mut hash = Sha256::new();
    let mut bytes = 0_i64;
    let mut breakpoint = None;
    let mut add = |value: &Value| -> Option<()> {
        let encoded = serde_json::to_vec(value).ok()?;
        let end = bytes + i64::try_from(encoded.len()).ok()?;
        if let Some(n) = previous_bytes.filter(|n| bytes < *n && *n <= end) {
            let mut prefix = hash.clone();
            prefix.update(&encoded[..usize::try_from(n - bytes).ok()?]);
            prior_length_sha256 = Some(prefix.finalize().into());
        }
        hash.update(&encoded);
        bytes = end;
        if value.get("cache_control").is_some() {
            breakpoint = Some((hash.clone(), bytes));
        }
        Some(())
    };
    for key in [
        "tools",
        "system",
        "systemInstruction",
        "system_instruction",
        "instructions",
        "thinking",
        "reasoning",
        "output_config",
        "text",
        "tool_choice",
        "toolConfig",
    ] {
        if let Some(value) = body.get(key) {
            if let Some(items) = value.as_array() {
                for item in items {
                    add(item)?;
                }
            } else {
                add(value)?;
            }
        }
    }
    for key in ["messages", "input", "contents"] {
        if let Some(items) = body.get(key).and_then(Value::as_array) {
            for item in items {
                if key == "messages"
                    && let Some(blocks) = item["content"].as_array()
                {
                    add(&item["role"])?;
                    for block in blocks {
                        add(block)?;
                    }
                } else {
                    add(item)?;
                }
            }
        }
    }
    // Implicit caches and top-level automatic markers cover the available
    // prompt. An explicit block marker excludes everything after that block.
    let (digest, bytes) = if body.get("cache_control").is_some() {
        (hash, bytes)
    } else {
        breakpoint.unwrap_or((hash, bytes))
    };
    let tools_sha256 = section(body, &["tools"])?;
    let settings_sha256 = section(
        body,
        &[
            "thinking",
            "reasoning",
            "output_config",
            "text",
            "tool_choice",
            "toolConfig",
            "temperature",
            "top_p",
            "max_tokens",
            "max_output_tokens",
            "generationConfig",
            "generation_config",
            "response_format",
        ],
    )?;
    (bytes > 0).then(|| Prefix {
        tools_sha256,
        settings_sha256,
        prior_length_sha256,
        transport_retries: Vec::new(),
        sha256: digest.finalize().into(),
        bytes,
    })
}
