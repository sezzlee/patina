//! Requests a 2026-07-28 server makes of the end user in the middle of a tool call: a form to
//! fill in or a page to visit. The server answers `input_required`; the end user's answers go
//! back on a retry of the same call with the server's `requestState` unchanged.

use std::collections::BTreeMap;

use rmcp::model::{CallToolResult, ElicitationSchema};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use url::{Host, Url};

use super::{GatewayError, Session, Task};

const MAX_REQUESTS: usize = 4;
const MAX_KEY: usize = 128;
const MAX_MESSAGE: usize = 2048;
const MAX_URL: usize = 2048;
const MAX_ELICITATION_ID: usize = 256;
const MAX_PROPERTIES: usize = 16;
const MAX_SCHEMA_BYTES: usize = 8 * 1024;
const MAX_STATE_BYTES: usize = 16 * 1024;
pub const MAX_CONTENT_BYTES: usize = 16 * 1024;

/// One thing the server asks the end user.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Elicitation {
    Form {
        message: String,
        /// A flat object of primitive fields, as the server sent it.
        schema: Value,
    },
    Url {
        message: String,
        url: String,
        elicitation_id: String,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct InputRequired {
    /// Each request under the key the server gave it.
    pub requests: Vec<(String, Elicitation)>,
    /// Opaque to Router: echoed back as it came.
    pub state: Option<String>,
}

#[derive(Debug)]
pub enum CallRound {
    Complete(CallToolResult),
    InputRequired(InputRequired),
    Task(Task),
}

/// The end user's answer to one request.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum ElicitationAnswer {
    Accept {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content: Option<Map<String, Value>>,
    },
    Decline,
    Cancel,
}

/// What a retry carries back to the server.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Continuation {
    pub answers: BTreeMap<String, ElicitationAnswer>,
    pub state: Option<String>,
}

impl Continuation {
    fn apply(&self, params: &mut Value) -> Result<(), GatewayError> {
        let params = params.as_object_mut().ok_or(GatewayError::Protocol)?;
        if !self.answers.is_empty() {
            let answers =
                serde_json::to_value(&self.answers).map_err(|_| GatewayError::Protocol)?;
            params.insert("inputResponses".into(), answers);
        }
        if let Some(state) = &self.state {
            params.insert("requestState".into(), json!(state));
        }
        Ok(())
    }
}

impl Session {
    /// Calls a tool once and returns its result, an input request, or a task. Pass the
    /// previous round's answers to continue an input request. The session must opt in
    /// to elicitation or tasks before the server can use them.
    ///
    /// # Errors
    /// Returns an error for a failed request, a response over `response_limit`, or a request
    /// Router cannot put to the end user.
    pub async fn call_round(
        &mut self,
        name: &str,
        input: &Value,
        metadata: Value,
        response_limit: usize,
        continuation: Option<&Continuation>,
    ) -> Result<CallRound, GatewayError> {
        if continuation.is_some() && !self.elicits() {
            return Err(GatewayError::Policy);
        }
        self.set_response_limit(response_limit);
        let mut params = self.call_params(name, input, &metadata);
        if let Some(continuation) = continuation {
            continuation.apply(&mut params)?;
        }
        let result = self.rpc_round(params).await?;
        match result["resultType"].as_str() {
            Some("input_required") => input_required(&result).map(CallRound::InputRequired),
            Some("task") => Task::decode(&result).map(CallRound::Task),
            _ => super::decode_tool_result(result).map(CallRound::Complete),
        }
    }
}

fn input_required(result: &Value) -> Result<InputRequired, GatewayError> {
    let state = match result.get("requestState") {
        None | Some(Value::Null) => None,
        Some(Value::String(state)) if state.len() <= MAX_STATE_BYTES => Some(state.clone()),
        Some(_) => return Err(GatewayError::Protocol),
    };
    let requests = input_requests(result)?;
    if requests.is_empty() && state.is_none() {
        return Err(GatewayError::Protocol);
    }
    Ok(InputRequired { requests, state })
}

pub(super) fn input_requests(result: &Value) -> Result<Vec<(String, Elicitation)>, GatewayError> {
    match result.get("inputRequests") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Object(requests)) if requests.len() <= MAX_REQUESTS => requests
            .iter()
            .map(|(key, request)| {
                if key.is_empty() || key.len() > MAX_KEY || key.chars().any(char::is_control) {
                    return Err(GatewayError::Protocol);
                }
                Ok((key.clone(), elicitation(request)?))
            })
            .collect(),
        Some(_) => Err(GatewayError::Protocol),
    }
}

fn elicitation(request: &Value) -> Result<Elicitation, GatewayError> {
    // Router advertises only elicitation, so sampling and roots requests are refused.
    if request["method"] != "elicitation/create" {
        return Err(GatewayError::Protocol);
    }
    let params = &request["params"];
    let message = params["message"]
        .as_str()
        .filter(|message| text(message, MAX_MESSAGE))
        .ok_or(GatewayError::Protocol)?
        .to_owned();
    match params.get("mode").and_then(Value::as_str) {
        None | Some("form") => {
            let schema = params["requestedSchema"].clone();
            if !valid_schema(&schema) {
                return Err(GatewayError::Protocol);
            }
            Ok(Elicitation::Form { message, schema })
        }
        Some("url") => {
            let url = params["url"]
                .as_str()
                .filter(|url| safe_url(url))
                .and_then(|url| Url::parse(url).ok())
                .ok_or(GatewayError::Protocol)?
                .into();
            let elicitation_id = params["elicitationId"]
                .as_str()
                .filter(|id| text(id, MAX_ELICITATION_ID))
                .ok_or(GatewayError::Protocol)?
                .to_owned();
            Ok(Elicitation::Url {
                message,
                url,
                elicitation_id,
            })
        }
        Some(_) => Err(GatewayError::Protocol),
    }
}

fn text(value: &str, max: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max && !value.contains('\0')
}

/// A flat object of primitive fields, small, and with no references to follow.
fn valid_schema(schema: &Value) -> bool {
    let Ok(bytes) = serde_json::to_vec(schema) else {
        return false;
    };
    bytes.len() <= MAX_SCHEMA_BYTES
        && !contains_key(schema, "$ref")
        && schema["properties"]
            .as_object()
            .is_some_and(|properties| properties.len() <= MAX_PROPERTIES)
        && serde_json::from_value::<ElicitationSchema>(schema.clone()).is_ok()
        && jsonschema::validator_for(schema).is_ok()
}

fn contains_key(value: &Value, key: &str) -> bool {
    match value {
        Value::Object(map) => map
            .iter()
            .any(|(name, value)| name == key || contains_key(value, key)),
        Value::Array(items) => items.iter().any(|item| contains_key(item, key)),
        _ => false,
    }
}

/// An https address on a named host, with no credentials in it. Router never opens it; the
/// application shows it to the end user.
#[must_use]
pub fn safe_url(value: &str) -> bool {
    if value.len() > MAX_URL {
        return false;
    }
    let Ok(url) = Url::parse(value) else {
        return false;
    };
    url.scheme() == "https"
        && url.username().is_empty()
        && url.password().is_none()
        && matches!(url.host(), Some(Host::Domain(host)) if named_host(host))
}

/// A host with a public-looking name. `url` lowercases it, so the suffix check holds; a
/// trailing dot names the same host and is ignored.
fn named_host(host: &str) -> bool {
    let host = host.trim_end_matches('.');
    host.contains('.')
        && !host.rsplit('.').next().is_some_and(|suffix| {
            matches!(
                suffix,
                "local" | "localhost" | "internal" | "lan" | "home" | "corp" | "intranet" | "arpa"
            )
        })
}

/// Whether `content` is a valid answer to a form with `schema`: only the form's own fields,
/// each a primitive or a multi-select list of strings, valid against the schema.
#[must_use]
pub fn valid_form_content(schema: &Value, content: &Map<String, Value>) -> bool {
    let declared = schema["properties"].as_object();
    let only_declared = content.iter().all(|(name, value)| {
        declared.is_some_and(|fields| fields.contains_key(name))
            && match value {
                Value::Bool(_) | Value::Number(_) | Value::String(_) => true,
                Value::Array(items) => items.iter().all(Value::is_string),
                Value::Null | Value::Object(_) => false,
            }
    });
    let content = Value::Object(content.clone());
    only_declared
        && serde_json::to_vec(&content).is_ok_and(|bytes| bytes.len() <= MAX_CONTENT_BYTES)
        && jsonschema::validator_for(schema).is_ok_and(|validator| validator.is_valid(&content))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[expect(
        clippy::needless_pass_by_value,
        reason = "test inputs are built inline"
    )]
    fn form(schema: Value) -> Value {
        json!({"method": "elicitation/create", "params": {
            "mode": "form", "message": "Which repository?", "requestedSchema": schema,
        }})
    }

    fn repository() -> Value {
        json!({"type": "object", "properties": {"repo": {"type": "string"}}, "required": ["repo"]})
    }

    #[test]
    fn a_flat_form_and_an_https_page_are_put_to_the_end_user() {
        let result = json!({
            "resultType": "input_required", "requestState": "opaque",
            "inputRequests": {
                "a": form(repository()),
                "b": {"method": "elicitation/create", "params": {
                    "mode": "url", "message": "Approve the payment",
                    "url": "https://pay.example.com/approve?id=1", "elicitationId": "e1",
                }},
            },
        });
        let parsed = input_required(&result).unwrap();
        assert_eq!(parsed.state.as_deref(), Some("opaque"));
        assert_eq!(parsed.requests.len(), 2);
        assert!(matches!(parsed.requests[0].1, Elicitation::Form { .. }));
        assert!(matches!(parsed.requests[1].1, Elicitation::Url { .. }));
    }

    #[test]
    fn requests_router_did_not_offer_or_cannot_show_safely_are_refused() {
        let refused = |request: Value| {
            input_required(
                &json!({"resultType": "input_required", "inputRequests": {"a": request}}),
            )
            .is_err()
        };
        assert!(refused(
            json!({"method": "sampling/createMessage", "params": {}})
        ));
        assert!(refused(json!({"method": "roots/list"})));
        assert!(refused(form(json!({"type": "object", "properties": {
            "nested": {"type": "object", "properties": {}},
        }}))));
        assert!(refused(form(json!({"type": "object", "properties": {
            "x": {"$ref": "https://evil.example/schema"},
        }}))));
        for url in [
            "http://pay.example.com/",
            "https://user:pass@pay.example.com/",
            "https://10.0.0.1/",
            "https://[::1]/",
            "https://localhost/",
            "https://printer.local/",
            "https://localhost./",
            "https://vault.internal./",
            "https://router.lan/",
        ] {
            assert!(
                refused(json!({"method": "elicitation/create", "params": {
                    "mode": "url", "message": "Go", "url": url, "elicitationId": "e",
                }})),
                "{url}"
            );
        }
        assert!(input_required(&json!({"resultType": "input_required"})).is_err());
    }

    #[test]
    fn form_answers_must_match_the_schema_and_go_back_in_the_wire_shape() {
        let schema = repository();
        let good = json!({"repo": "router"}).as_object().cloned().unwrap();
        let bad = json!({"repo": 7}).as_object().cloned().unwrap();
        assert!(valid_form_content(&schema, &good));
        assert!(!valid_form_content(&schema, &bad));
        for extra in [
            json!({"repo": "router", "undeclared": "x"}),
            json!({"repo": {"nested": "router"}}),
        ] {
            assert!(
                !valid_form_content(&schema, extra.as_object().unwrap()),
                "{extra}"
            );
        }
        let continuation = Continuation {
            answers: BTreeMap::from([
                (
                    "a".to_owned(),
                    ElicitationAnswer::Accept {
                        content: Some(good),
                    },
                ),
                ("b".to_owned(), ElicitationAnswer::Decline),
            ]),
            state: Some("opaque".into()),
        };
        let mut params = json!({"name": "create_issue", "arguments": {}});
        continuation.apply(&mut params).unwrap();
        assert_eq!(
            params,
            json!({
                "name": "create_issue", "arguments": {}, "requestState": "opaque",
                "inputResponses": {
                    "a": {"action": "accept", "content": {"repo": "router"}},
                    "b": {"action": "decline"},
                },
            })
        );
    }
}
