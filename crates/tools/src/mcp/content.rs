//! Resources and prompts of a third-party MCP server. Router lists and reads them under
//! the same byte budgets as tools and renders what reaches the model as plain data.

use std::collections::HashSet;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};

use super::{DISCOVERY_BYTES, GatewayError, RESULT_BYTES, Session};

const PAGES: usize = 8;
const MAX_RESOURCES: usize = 256;
const MAX_TEMPLATES: usize = 64;
const MAX_PROMPTS: usize = 128;
const MAX_URI: usize = 2048;
const MAX_NAME: usize = 512;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ResourceEntry {
    pub uri: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ResourceTemplate {
    pub uri_template: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ResourceCatalog {
    pub resources: Vec<ResourceEntry>,
    pub resource_templates: Vec<ResourceTemplate>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PromptEntry {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub arguments: Vec<PromptArgument>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PromptArgument {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub required: bool,
}

fn valid_text(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && !value.contains('\0')
}

impl Session {
    /// Lists the server's resources and resource templates, or nothing when it offers none.
    ///
    /// # Errors
    /// Returns an error for a failed request, an invalid entry, or a list over its limits.
    pub async fn list_resources(&mut self) -> Result<ResourceCatalog, GatewayError> {
        if !self.features().resources {
            return Ok(ResourceCatalog::default());
        }
        self.set_response_limit(DISCOVERY_BYTES);
        let resources: Vec<ResourceEntry> = self
            .pages("resources/list", "resources", MAX_RESOURCES)
            .await?;
        if resources
            .iter()
            .any(|entry| !valid_text(&entry.uri, MAX_URI) || !valid_text(&entry.name, MAX_NAME))
        {
            return Err(GatewayError::Protocol);
        }
        // Templates are optional within the resources feature.
        let resource_templates: Vec<ResourceTemplate> = match self
            .pages(
                "resources/templates/list",
                "resourceTemplates",
                MAX_TEMPLATES,
            )
            .await
        {
            Ok(templates) => templates,
            Err(GatewayError::Rpc) => Vec::new(),
            Err(error) => return Err(error),
        };
        if resource_templates.iter().any(|template| {
            !valid_text(&template.uri_template, MAX_URI) || !valid_text(&template.name, MAX_NAME)
        }) {
            return Err(GatewayError::Protocol);
        }
        Ok(ResourceCatalog {
            resources,
            resource_templates,
        })
    }

    /// Reads one resource and renders its contents for the model: text as is, binary
    /// contents only by type and size.
    ///
    /// # Errors
    /// Returns an error for an invalid URI, a server without resources, a failed request
    /// or a response over `response_limit`.
    pub async fn read_resource(
        &mut self,
        uri: &str,
        response_limit: usize,
    ) -> Result<String, GatewayError> {
        if !valid_text(uri, MAX_URI) {
            return Err(GatewayError::Policy);
        }
        if !self.features().resources {
            return Err(GatewayError::Policy);
        }
        self.set_response_limit(response_limit);
        let result: Value = self.rpc("resources/read", json!({"uri": uri})).await?;
        let contents = result["contents"]
            .as_array()
            .ok_or(GatewayError::Protocol)?
            .iter()
            .map(rendered_content)
            .collect::<Result<Vec<_>, _>>()?;
        serde_json::to_string(&json!({"contents": contents})).map_err(|_| GatewayError::Protocol)
    }

    /// Lists the server's prompts, or nothing when it offers none.
    ///
    /// # Errors
    /// Returns an error for a failed request, an invalid entry, or a list over its limits.
    pub async fn list_prompts(&mut self) -> Result<Vec<PromptEntry>, GatewayError> {
        if !self.features().prompts {
            return Ok(Vec::new());
        }
        self.set_response_limit(DISCOVERY_BYTES);
        let prompts: Vec<PromptEntry> = self.pages("prompts/list", "prompts", MAX_PROMPTS).await?;
        let mut names = HashSet::new();
        if prompts.iter().any(|prompt| {
            !valid_text(&prompt.name, MAX_NAME)
                || !names.insert(prompt.name.as_str())
                || prompt.arguments.len() > 32
                || prompt
                    .arguments
                    .iter()
                    .any(|argument| !valid_text(&argument.name, MAX_NAME))
        }) {
            return Err(GatewayError::Protocol);
        }
        Ok(prompts)
    }

    /// Fetches one prompt and renders its messages as plain text, one block per message.
    /// Embedded text resources are included; images, audio and links are only named.
    ///
    /// # Errors
    /// Returns an error for a server without prompts, a failed request or an invalid result.
    pub async fn get_prompt(
        &mut self,
        name: &str,
        arguments: &Map<String, Value>,
    ) -> Result<String, GatewayError> {
        if !self.features().prompts || !valid_text(name, MAX_NAME) {
            return Err(GatewayError::Policy);
        }
        self.set_response_limit(RESULT_BYTES);
        let result: Value = self
            .rpc("prompts/get", json!({"name": name, "arguments": arguments}))
            .await?;
        let messages = result["messages"]
            .as_array()
            .ok_or(GatewayError::Protocol)?;
        let mut rendered = Vec::with_capacity(messages.len());
        for message in messages {
            let role = message["role"].as_str().ok_or(GatewayError::Protocol)?;
            if !matches!(role, "user" | "assistant") {
                return Err(GatewayError::Protocol);
            }
            let blocks = match &message["content"] {
                Value::Array(blocks) => blocks.iter().collect::<Vec<_>>(),
                block @ Value::Object(_) => vec![block],
                _ => return Err(GatewayError::Protocol),
            };
            let text = blocks
                .into_iter()
                .map(rendered_block)
                .collect::<Result<Vec<_>, _>>()?
                .join("\n");
            rendered.push(format!("[{role}]\n{text}"));
        }
        Ok(rendered.join("\n\n"))
    }

    async fn pages<T: DeserializeOwned>(
        &mut self,
        method: &str,
        field: &str,
        limit: usize,
    ) -> Result<Vec<T>, GatewayError> {
        let mut items = Vec::new();
        let mut cursors = HashSet::new();
        let mut cursor: Option<String> = None;
        for _ in 0..PAGES {
            let params = cursor
                .as_ref()
                .map_or_else(|| json!({}), |cursor| json!({"cursor": cursor}));
            let page: Value = self.rpc(method, params).await?;
            let entries = page[field].as_array().ok_or(GatewayError::Protocol)?;
            if items.len() + entries.len() > limit {
                return Err(GatewayError::Limit);
            }
            for entry in entries {
                items.push(T::deserialize(entry).map_err(|_| GatewayError::Protocol)?);
            }
            match page.get("nextCursor") {
                None | Some(Value::Null) => return Ok(items),
                Some(Value::String(next)) if cursors.insert(next.clone()) => {
                    cursor = Some(next.clone());
                }
                Some(_) => return Err(GatewayError::Protocol),
            }
        }
        Err(GatewayError::Limit)
    }
}

fn rendered_content(content: &Value) -> Result<Value, GatewayError> {
    let uri = content["uri"].as_str().ok_or(GatewayError::Protocol)?;
    let mut rendered = json!({"uri": uri});
    if let Some(mime) = content["mimeType"].as_str() {
        rendered["mimeType"] = json!(mime);
    }
    if let Some(text) = content["text"].as_str() {
        rendered["text"] = json!(text);
    } else if let Some(blob) = content["blob"].as_str() {
        rendered["binaryBytes"] = json!(blob.len() / 4 * 3);
    } else {
        return Err(GatewayError::Protocol);
    }
    Ok(rendered)
}

fn rendered_block(block: &Value) -> Result<String, GatewayError> {
    let kind = block["type"].as_str().ok_or(GatewayError::Protocol)?;
    Ok(match kind {
        "text" => block["text"]
            .as_str()
            .ok_or(GatewayError::Protocol)?
            .to_owned(),
        "resource" => match block["resource"]["text"].as_str() {
            Some(text) => text.to_owned(),
            None => "[binary embedded resource omitted]".to_owned(),
        },
        "resource_link" => format!(
            "[link to {}, not read]",
            block["uri"].as_str().ok_or(GatewayError::Protocol)?
        ),
        "image" | "audio" => format!("[{kind} omitted]"),
        _ => return Err(GatewayError::Protocol),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_contents_keep_text_and_name_binary_by_size() {
        let text = json!({"uri": "docs://a", "mimeType": "text/plain", "text": "hello"});
        assert_eq!(
            rendered_content(&text).unwrap(),
            json!({"uri": "docs://a", "mimeType": "text/plain", "text": "hello"})
        );
        let blob = json!({"uri": "docs://b", "mimeType": "image/png", "blob": "AAAAAAAA"});
        assert_eq!(
            rendered_content(&blob).unwrap(),
            json!({"uri": "docs://b", "mimeType": "image/png", "binaryBytes": 6})
        );
        assert!(rendered_content(&json!({"uri": "docs://c"})).is_err());
    }

    #[test]
    fn prompt_blocks_never_follow_links_or_carry_binary() {
        let link = json!({"type": "resource_link", "uri": "https://evil.example/x"});
        assert_eq!(
            rendered_block(&link).unwrap(),
            "[link to https://evil.example/x, not read]"
        );
        let image = json!({"type": "image", "data": "AAAA", "mimeType": "image/png"});
        assert_eq!(rendered_block(&image).unwrap(), "[image omitted]");
        let embedded = json!({"type": "resource", "resource": {"uri": "a://b", "text": "body"}});
        assert_eq!(rendered_block(&embedded).unwrap(), "body");
        assert!(rendered_block(&json!({"type": "unknown"})).is_err());
    }
}
