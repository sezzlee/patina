// Adapted from opencode-anthropic-auth src/cch.ts, src/constants.ts and src/transform.ts
// at 93cdd23b95f84a1d495744c2e6cc4058b5a86381 (MIT).

use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

// Anthropic refuses models newer than the reported Claude Code release, so this must not
// fall behind the published `@anthropic-ai/claude-code` version.
const CLAUDE_CODE_VERSION: &str = "2.1.284";
pub(super) const USER_AGENT: &str = concat!("claude-cli/", "2.1.284", " (external, cli)");
pub(super) const BETAS: &str = "oauth-2025-04-20,interleaved-thinking-2025-05-14";
const ENTRYPOINT: &str = "sdk-cli";
const IDENTITY: &str = "You are a Claude agent, built on Anthropic's Claude Agent SDK.";
const CCH_SALT: &str = "59cf53e54c78";
const CCH_POSITIONS: [usize; 3] = [4, 7, 20];
const TOOL_PREFIX: &str = "mcp_";

/// Maps the tool names sent to Anthropic back to ours.
#[derive(Debug, Default)]
pub(super) struct ToolNames(HashMap<String, String>);

impl ToolNames {
    /// Restores our tool name in a `content_block_start` SSE line; other lines pass unchanged.
    pub(super) fn restore_line(&self, line: String) -> String {
        let Some(data) = line.strip_prefix("data: ") else {
            return line;
        };
        let Ok(mut event) = serde_json::from_str::<Value>(data) else {
            return line;
        };
        let Some(block) = event
            .get_mut("content_block")
            .and_then(Value::as_object_mut)
            .filter(|block| block.get("type").and_then(Value::as_str) == Some("tool_use"))
        else {
            return line;
        };
        let Some(original) = block
            .get("name")
            .and_then(Value::as_str)
            .and_then(|name| self.0.get(name))
        else {
            return line;
        };
        block.insert("name".into(), Value::String(original.clone()));
        format!("data: {event}")
    }

    fn wire_name(&mut self, name: &str) -> Option<String> {
        let mut chars = name.chars();
        let first = chars.next()?;
        let wire: String = TOOL_PREFIX
            .chars()
            .chain(first.to_uppercase())
            .chain(chars)
            .collect();
        match self.0.get(&wire) {
            Some(original) if original != name => None,
            Some(_) => Some(wire),
            None => {
                self.0.insert(wire.clone(), name.to_owned());
                Some(wire)
            }
        }
    }
}

/// Rewrites a Messages API payload into the shape Claude Code sends.
///
/// Returns `None` when two of our tool names would collide on the wire.
pub(super) fn disguise(payload: &mut Value) -> Option<ToolNames> {
    let object = payload.as_object_mut()?;
    let billing = object
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| first_user_text(messages))
        .map(billing_header);
    let mut system: Vec<Value> = billing
        .into_iter()
        .map(|text| json!({"type": "text", "text": text}))
        .collect();
    system.push(json!({"type": "text", "text": IDENTITY}));
    match object.remove("system") {
        Some(Value::String(text)) if !text.is_empty() => {
            system.push(json!({"type": "text", "text": text}));
        }
        Some(Value::Array(blocks)) => system.extend(blocks),
        _ => {}
    }
    object.insert("system".into(), Value::Array(system));
    prefix_tool_names(object)
}

fn is_server_tool(tool: &Value) -> bool {
    tool.get("type")
        .and_then(Value::as_str)
        .is_some_and(|kind| kind != "custom")
}

fn prefix_tool_names(object: &mut Map<String, Value>) -> Option<ToolNames> {
    let mut names = ToolNames::default();
    let mut server_tools = HashSet::new();
    for tool in object
        .get_mut("tools")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if is_server_tool(tool) {
            if let Some(name) = tool.get("name").and_then(Value::as_str) {
                server_tools.insert(name.to_owned());
            }
            continue;
        }
        rename(tool, &mut names)?;
    }
    for block in object
        .get_mut("messages")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .filter_map(|message| message.get_mut("content").and_then(Value::as_array_mut))
        .flatten()
        .filter(|block| block.get("type").and_then(Value::as_str) == Some("tool_use"))
    {
        rename(block, &mut names)?;
    }
    if let Some(choice) = object.get_mut("tool_choice").filter(|choice| {
        choice.get("type").and_then(Value::as_str) == Some("tool")
            && choice
                .get("name")
                .and_then(Value::as_str)
                .is_none_or(|name| !server_tools.contains(name))
    }) {
        rename(choice, &mut names)?;
    }
    Some(names)
}

fn rename(item: &mut Value, names: &mut ToolNames) -> Option<()> {
    let Some(name) = item.get("name").and_then(Value::as_str) else {
        return Some(());
    };
    let wire = names.wire_name(name)?;
    item["name"] = Value::String(wire);
    Some(())
}

/// The first user message's first text block, which Anthropic hashes into the billing header.
fn first_user_text(messages: &[Value]) -> Option<&str> {
    let message = messages
        .iter()
        .find(|message| message.get("role").and_then(Value::as_str) == Some("user"))?;
    Some(match message.get("content") {
        Some(Value::String(text)) => text,
        Some(Value::Array(blocks)) => blocks
            .iter()
            .find(|block| block.get("type").and_then(Value::as_str) == Some("text"))
            .and_then(|block| block.get("text"))
            .and_then(Value::as_str)
            .unwrap_or_default(),
        _ => "",
    })
}

fn billing_header(text: &str) -> String {
    // The upstream client indexes UTF-16 code units and hashes a lone surrogate as U+FFFD.
    let sampled: String = CCH_POSITIONS
        .iter()
        .map(|&index| {
            text.encode_utf16().nth(index).map_or('0', |unit| {
                char::decode_utf16([unit])
                    .next()
                    .and_then(Result::ok)
                    .unwrap_or(char::REPLACEMENT_CHARACTER)
            })
        })
        .collect();
    let suffix = hex_prefix(
        &Sha256::digest(format!("{CCH_SALT}{sampled}{CLAUDE_CODE_VERSION}")),
        3,
    );
    let cch = hex_prefix(&Sha256::digest(text), 5);
    format!(
        "x-anthropic-billing-header: cc_version={CLAUDE_CODE_VERSION}.{suffix}; \
         cc_entrypoint={ENTRYPOINT}; cch={cch};"
    )
}

fn hex_prefix(bytes: &[u8], len: usize) -> String {
    bytes
        .iter()
        .flat_map(|byte| [byte >> 4, byte & 0x0f])
        .take(len)
        .map(|nibble| char::from_digit(u32::from(nibble), 16).unwrap_or('0'))
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn billing_header_matches_upstream_hashes() {
        // Expected values computed with the upstream TypeScript implementation.
        for (text, version, cch) in [
            ("Hello Claude, please help", "061", "32be1"),
            ("hi", "12a", "8f434"),
            ("🙂ab🙂cdefghijklmnopqrstu", "1eb", "79f74"),
        ] {
            assert_eq!(
                billing_header(text),
                format!(
                    "x-anthropic-billing-header: cc_version=2.1.284.{version}; \
                     cc_entrypoint=sdk-cli; cch={cch};"
                )
            );
        }
    }

    #[test]
    fn disguise_prepends_billing_and_identity_and_prefixes_tools() {
        let mut payload = json!({
            "model": "claude-sonnet-4-5",
            "system": [{"type": "text", "text": "ours"}],
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "hello"}]},
                {"role": "assistant", "content": [
                    {"type": "tool_use", "id": "t1", "name": "read", "input": {}}
                ]},
            ],
            "tools": [{"name": "read"}, {"name": "Bash"}],
        });
        let mut next = payload.clone();
        next["messages"].as_array_mut().unwrap().push(json!({
            "role":"user", "content":[{"type":"tool_result","tool_use_id":"t1","content":"done"}]
        }));
        disguise(&mut next).unwrap();
        let names = disguise(&mut payload).unwrap();
        for key in ["system", "tools", "messages"] {
            let previous = serde_json::to_vec(&payload[key]).unwrap();
            let later = serde_json::to_vec(&next[key]).unwrap();
            if key == "messages" {
                assert!(later.starts_with(&previous[..previous.len() - 1]));
            } else {
                assert_eq!(previous, later);
            }
        }
        let system = payload["system"].as_array().unwrap();
        assert!(
            system[0]["text"]
                .as_str()
                .unwrap()
                .starts_with("x-anthropic-billing-header:")
        );
        assert_eq!(system[1]["text"], IDENTITY);
        assert_eq!(system[2]["text"], "ours");
        assert_eq!(payload["tools"][0]["name"], "mcp_Read");
        assert_eq!(payload["tools"][1]["name"], "mcp_Bash");
        assert_eq!(payload["messages"][1]["content"][0]["name"], "mcp_Read");
        let line = names.restore_line(
            r#"data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t2","name":"mcp_Read","input":{}}}"#
                .to_owned(),
        );
        assert!(line.contains(r#""name":"read""#));
    }

    #[test]
    fn user_agent_reports_the_billed_version() {
        assert_eq!(
            USER_AGENT,
            format!("claude-cli/{CLAUDE_CODE_VERSION} (external, cli)")
        );
    }

    #[test]
    fn colliding_tool_names_are_refused() {
        let mut payload = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"name": "bash"}, {"name": "Bash"}],
        });
        assert!(disguise(&mut payload).is_none());
    }

    #[test]
    fn restore_line_leaves_text_alone() {
        let names = ToolNames::default();
        let line = r#"data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"\"name\": \"mcp_Read\""}}"#;
        assert_eq!(names.restore_line(line.to_owned()), line);
    }

    #[test]
    fn disguise_leaves_server_web_search_tool_unprefixed() {
        let mut payload = json!({
            "model": "claude-sonnet-4-5",
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "hello"}]},
                {"role": "assistant", "content": [
                    {"type": "tool_use", "id": "t1", "name": "read", "input": {}},
                    {"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "rust"}},
                    {"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1", "content": [
                        {"type": "web_search_result", "url": "https://docs.rs", "title": "Docs", "encrypted_content": "enc_1"}
                    ]}
                ]},
            ],
            "tools": [
                {"name": "read"},
                {"type": "custom", "name": "edit"},
                {"type": "web_search_20250305", "name": "web_search", "allowed_domains": ["docs.rs"], "max_uses": 3},
            ],
            "tool_choice": {"type": "tool", "name": "web_search"},
        });
        let names = disguise(&mut payload).unwrap();

        assert_eq!(payload["tools"][0]["name"], "mcp_Read");
        assert_eq!(payload["tools"][1]["name"], "mcp_Edit");
        assert_eq!(payload["tools"][2]["type"], "web_search_20250305");
        assert_eq!(payload["tools"][2]["name"], "web_search");
        assert_eq!(payload["tools"][2]["allowed_domains"], json!(["docs.rs"]));
        assert_eq!(payload["tools"][2]["max_uses"], 3);
        assert_eq!(payload["tool_choice"]["name"], "web_search");

        let assistant_blocks = payload["messages"][1]["content"].as_array().unwrap();
        assert_eq!(assistant_blocks[0]["name"], "mcp_Read");
        assert_eq!(assistant_blocks[1]["type"], "server_tool_use");
        assert_eq!(assistant_blocks[1]["name"], "web_search");
        assert_eq!(assistant_blocks[2]["type"], "web_search_tool_result");

        let custom_line = names.restore_line(
            r#"data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t2","name":"mcp_Read","input":{}}}"#
                .to_owned(),
        );
        assert!(custom_line.contains(r#""name":"read""#));

        let server_use_line = r#"data: {"type":"content_block_start","index":1,"content_block":{"type":"server_tool_use","id":"srvtoolu_2","name":"web_search","input":{}}}"#;
        assert_eq!(
            names.restore_line(server_use_line.to_owned()),
            server_use_line
        );

        let server_result_line = r#"data: {"type":"content_block_start","index":2,"content_block":{"type":"web_search_tool_result","tool_use_id":"srvtoolu_2","content":[]}}"#;
        assert_eq!(
            names.restore_line(server_result_line.to_owned()),
            server_result_line
        );
    }
}
