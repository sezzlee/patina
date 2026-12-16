//! Observe serialized provider sections without changing the request, sharing
//! mutable provider state, or carrying telemetry through `ModelConfig`.
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::cell::RefCell;

pub struct Prefix {
    pub sha256: [u8; 32],
    pub bytes: i64,
}

tokio::task_local! {
    static LAST: RefCell<Option<Prefix>>;
}

/// Scope one authorized provider request, including any adapter fallback.
pub async fn observe<T>(request: impl Future<Output = T>) -> (T, Option<Prefix>) {
    LAST.scope(RefCell::new(None), async {
        let result = request.await;
        (result, LAST.with(RefCell::take))
    })
    .await
}

/// Called after adapter-specific rewrites and before sending the JSON body.
pub fn record(body: &Value) {
    let _ = LAST.try_with(|slot| {
        slot.replace(measure(body.get("request").unwrap_or(body)));
    });
}

fn measure(body: &Value) -> Option<Prefix> {
    let mut hash = Sha256::new();
    let mut bytes = 0_i64;
    let mut breakpoint = None;
    let mut add = |value: &Value| -> Option<()> {
        let encoded = serde_json::to_vec(value).ok()?;
        hash.update(&encoded);
        bytes += i64::try_from(encoded.len()).ok()?;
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
    (bytes > 0).then(|| Prefix {
        sha256: digest.finalize().into(),
        bytes,
    })
}
