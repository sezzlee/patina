use reqwest::{Response, header::CONTENT_TYPE};
use rmcp::{model::JsonRpcMessage, transport::streamable_http_client::StreamableHttpPostResponse};
use serde::de::DeserializeOwned;
use serde_json::Value;
use zeroize::Zeroizing;

use super::{GatewayError, ResponseMode, notices::Notices};

pub(super) fn response_result<T: DeserializeOwned>(
    reply: StreamableHttpPostResponse,
    mode: ResponseMode,
) -> Result<T, GatewayError> {
    let StreamableHttpPostResponse::Json(message, _) = reply else {
        return Err(GatewayError::Protocol);
    };
    match message {
        JsonRpcMessage::Response(response) => serde_json::to_value(response.result)
            .and_then(serde_json::from_value)
            .map_err(|_| GatewayError::Protocol),
        JsonRpcMessage::Error(error) if matches!(mode, ResponseMode::TaskRpc) => {
            match error.error.code.0 {
                -32602 => Err(GatewayError::TaskNotFound),
                code => Err(GatewayError::TaskRpc(code)),
            }
        }
        JsonRpcMessage::Error(_) => Err(GatewayError::Rpc),
        _ => Err(GatewayError::Protocol),
    }
}

pub(super) async fn read_response(
    mut response: Response,
    id: &Value,
    remaining: &mut usize,
    notices: &Notices,
    mode: ResponseMode,
) -> Result<Value, GatewayError> {
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .ok_or(GatewayError::Protocol)?;
    let sse = match content_type.trim() {
        "text/event-stream" => true,
        "application/json" => false,
        _ => return Err(GatewayError::Protocol),
    };
    let mut body = Vec::new();
    let mut event = Vec::new();
    let mut skip_lf = false;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| GatewayError::Transport)?
    {
        *remaining = remaining
            .checked_sub(chunk.len())
            .ok_or(GatewayError::Limit)?;
        if !sse {
            body.extend_from_slice(&chunk);
            continue;
        }
        for &byte in &chunk {
            if byte == b'\n' && std::mem::take(&mut skip_lf) {
                continue;
            }
            skip_lf = byte == b'\r';
            if matches!(byte, b'\r' | b'\n') {
                if body.is_empty() && !event.is_empty() {
                    let parsed = parse_value(&event, id, notices, mode)?;
                    event.clear();
                    if let Some(message) = parsed {
                        return Ok(message);
                    }
                } else if let Some(data) = body.strip_prefix(b"data:") {
                    event.extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
                    event.push(b'\n');
                }
                body.clear();
            } else {
                body.push(byte);
            }
        }
    }
    if sse {
        return Err(GatewayError::Transport);
    }
    parse_value(&body, id, notices, mode)?.ok_or(GatewayError::Protocol)
}

fn withhold_echoes(value: &Value, secrets: &[Zeroizing<String>]) -> Result<(), GatewayError> {
    let normalized =
        Zeroizing::new(serde_json::to_string(value).map_err(|_| GatewayError::Protocol)?);
    for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
        let escaped = Zeroizing::new(
            serde_json::to_string(secret.as_str()).map_err(|_| GatewayError::Protocol)?,
        );
        if normalized.contains(&escaped[1..escaped.len() - 1]) {
            return Err(GatewayError::ResponseWithheld);
        }
    }
    Ok(())
}

/// One validated JSON-RPC response for `id`, or `None` for a notification or blank event.
pub(super) fn parse_value(
    body: &[u8],
    id: &Value,
    notices: &Notices,
    mode: ResponseMode,
) -> Result<Option<Value>, GatewayError> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    let value: Value = serde_json::from_slice(body).map_err(|_| GatewayError::Protocol)?;
    if value["jsonrpc"] != "2.0" {
        return Err(GatewayError::Protocol);
    }
    if value.get("id").is_none() && value["method"].is_string() {
        if !mode.advertises_tasks() || value["method"] != "notifications/progress" {
            notices.record(&value);
        }
        return Ok(None);
    }
    if &value["id"] != id {
        return Err(GatewayError::Protocol);
    }
    if value.get("error").is_some() == value.get("result").is_some() {
        return Err(GatewayError::Protocol);
    }
    withhold_echoes(&value, &notices.secrets)?;
    match value
        .get("result")
        .and_then(|result| result.get("resultType"))
    {
        None => Ok(Some(value)),
        Some(kind) if kind == "complete" => Ok(Some(value)),
        Some(kind)
            if kind == "input_required"
                && matches!(mode, ResponseMode::Round { elicits: true, .. }) =>
        {
            Ok(Some(value))
        }
        Some(kind) if kind == "task" && matches!(mode, ResponseMode::Round { tasks: true, .. }) => {
            Ok(Some(value))
        }
        Some(_) => Err(GatewayError::Protocol),
    }
}
