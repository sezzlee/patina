use std::sync::LazyLock;

use oi_kit_provider_types::errors::ProviderError;
use regex::Regex;
use reqwest::StatusCode;
use serde_json::Value;

const MAX_MESSAGE_CHARS: usize = 1_000;
const MAX_IDENTIFIER_CHARS: usize = 100;
const REQUEST_FIELDS: &[&str] = &[
    "input",
    "instructions",
    "messages",
    "prompt",
    "system",
    "contents",
    "systemInstruction",
    "system_instruction",
    "tools",
    "tool_choice",
];

static CREDENTIAL: LazyLock<Result<Regex, regex::Error>> = LazyLock::new(|| {
    Regex::new(
        r#"(?ix)
        (?P<label>
            [\w-]*(?:api[\s_-]*key|(?:access|refresh|id|auth|session)[\s_-]*token|secret|password|credential)
                (?:\s+provided)?\s*["']?\s*[:=]\s*
            | \b(?:key|token)=
            | \bbearer\s+
        )(?:"[^"]*"|'[^']*'|[^\s"'&,;<>]+)
        | \b(?:sk-|AIza|ya29\.|gh[pousr]_)[\w.*…+-]+
        | \beyJ[\w-]+\.[\w-]+\.[\w-]*
        | \b[A-Za-z0-9_\-+/]{40,}={0,2}
        "#,
    )
});

#[derive(Debug)]
pub(crate) struct Rejection {
    status: StatusCode,
    error_type: Option<String>,
    error_code: Option<String>,
    message: Option<String>,
}

impl Rejection {
    pub(crate) fn new(status: StatusCode, body: Option<&Value>, request: &Value) -> Self {
        Self::with_secret(status, body, request, None)
    }

    pub(crate) fn with_secret(
        status: StatusCode,
        body: Option<&Value>,
        request: &Value,
        secret: Option<&str>,
    ) -> Self {
        let secret = secret.filter(|value| !value.is_empty());
        let field = |name: &str| {
            let body = body?;
            body.get("error")
                .and_then(|error| error.get(name))
                .or_else(|| body.get(name))
        };
        let identifier = |name: &str| {
            let value = field(name)?.as_str()?;
            let cleaned = redact(value)?;
            (cleaned == value
                && !secret.is_some_and(|secret| value.contains(secret))
                && !value.is_empty()
                && value.len() <= MAX_IDENTIFIER_CHARS
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
                && !echoes_request(value, request))
            .then(|| value.to_owned())
        };
        let payload_parameter = field("param")
            .and_then(Value::as_str)
            .is_some_and(|parameter| {
                parameter
                    .split(['.', '['])
                    .any(|part| REQUEST_FIELDS.contains(&part))
            });
        let message = field("message")
            .and_then(Value::as_str)
            .filter(|message| !payload_parameter && !echoes_request(message, request))
            // The generic filter can remove part of the key and hide the rest from an exact match.
            .map(|message| match secret {
                Some(secret) => message.replace(secret, "[redacted]"),
                None => message.to_owned(),
            })
            .and_then(|message| redact(&message).map(std::borrow::Cow::into_owned))
            .map(|message| {
                message
                    .chars()
                    .map(|character| {
                        if character.is_control() {
                            ' '
                        } else {
                            character
                        }
                    })
                    .take(MAX_MESSAGE_CHARS)
                    .collect()
            });
        Self {
            status,
            error_type: identifier("type").or_else(|| identifier("status")),
            error_code: identifier("code"),
            message,
        }
    }

    pub(crate) fn wrap(self, classification: ProviderError) -> ProviderError {
        ProviderError::Http {
            status: self.status,
            error_type: self.error_type,
            error_code: self.error_code,
            message: self.message,
            source: Box::new(classification),
        }
    }
}

fn redact(text: &str) -> Option<std::borrow::Cow<'_, str>> {
    Some(
        CREDENTIAL
            .as_ref()
            .ok()?
            .replace_all(text, "${label}[redacted]"),
    )
}

pub(crate) async fn read_body(response: reqwest::Response) -> Option<Value> {
    oi_kit_providers::http_status::read_error_body(response)
        .await
        .and_then(|body| serde_json::from_str(&body).ok())
}

fn echoes_request(message: &str, request: &Value) -> bool {
    let request = request.get("request").unwrap_or(request);
    REQUEST_FIELDS.iter().any(|field| {
        let field_name = format!("\"{field}\"");
        message.contains(&field_name)
            || request
                .get(field)
                .is_some_and(|value| echoes_value(message, value))
    })
}

fn echoes_value(message: &str, value: &Value) -> bool {
    match value {
        Value::String(value) if !value.trim().is_empty() => {
            contains_echo(message, value)
                || serde_json::to_string(value)
                    .is_ok_and(|escaped| contains_echo(message, &escaped[1..escaped.len() - 1]))
        }
        Value::Array(items) => items.iter().any(|item| echoes_value(message, item)),
        Value::Object(fields) => fields.values().any(|value| echoes_value(message, value)),
        _ => false,
    }
}

fn contains_echo(message: &str, value: &str) -> bool {
    message.match_indices(value).any(|(start, _)| {
        value.len() >= 8
            || (!message[..start].ends_with(char::is_alphanumeric)
                && !message[start + value.len()..].starts_with(char::is_alphanumeric))
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn provider_rejection_redacts_credentials_before_bounding_the_message() {
        let body = json!({"error": {
            "message": format!("Bearer opaque-token https://example.test/?key=secret#fragment sk-proj-hidden {}", "é".repeat(1_100))
        }});
        let detail = Rejection::new(StatusCode::BAD_REQUEST, Some(&body), &Value::Null);
        let message = detail.message.as_deref().unwrap();
        assert_eq!(message.chars().count(), MAX_MESSAGE_CHARS);
        assert!(
            message
                .starts_with("Bearer [redacted] https://example.test/?key=[redacted] [redacted] ")
        );
    }

    #[test]
    fn provider_rejection_redacts_prefixed_labels_jwts_and_long_opaque_values() {
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl";
        let opaque = "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8S9t0";
        let body = json!({"error": {
            "message": format!("openai_api_key=abc x-session-token: def {jwt} {opaque} max_tokens: 200000")
        }});
        let detail = Rejection::new(StatusCode::BAD_REQUEST, Some(&body), &Value::Null);
        assert_eq!(
            detail.message.as_deref(),
            Some(
                "openai_api_key=[redacted] x-session-token: [redacted] [redacted] [redacted] max_tokens: 200000"
            )
        );
    }

    #[test]
    fn provider_rejection_drops_request_echoes() {
        let request = json!({
            "input": [
                {"role": "user", "content": "private user prompt"},
                {"type": "function_call_output", "output": "private tool result"},
                {"role": "user", "content": "Hi"},
            ],
        });
        for body in [
            json!({"error": {"message": "Bad value: private user prompt"}}),
            json!({"error": {"message": "Invalid argument", "param": "input[1].output"}}),
            json!({"error": {"message": format!("Invalid request: {request}")}}),
            json!({"error": {"message": "Unexpected value: 'private tool result'"}}),
            json!({"error": {"message": "Unexpected value: Hi."}}),
        ] {
            let detail = Rejection::new(StatusCode::BAD_REQUEST, Some(&body), &request);
            assert!(detail.message.is_none());
        }
        let body = json!({
            "error": {"message": "Invalid model parameter"},
            "request": request,
        });
        let detail = Rejection::new(StatusCode::BAD_REQUEST, Some(&body), &request);
        assert_eq!(detail.message.as_deref(), Some("Invalid model parameter"));
    }
}
