use patina_execution::{ClientError, MAX_RESULT_BYTES, OperationOutcome, RESULTS_DIRECTORY};
use patina_tools::{
    DispatchContext, DispatchOutcome, ToolOutput,
    mcp::{self, GatewayError},
};
use serde_json::{Value, json};
use uuid::Uuid;

pub(crate) async fn fit_result(
    model: String,
    context: &DispatchContext<'_>,
    workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
) -> DispatchOutcome {
    let limit = mcp::MODEL_BYTES.min(context.output_limit());
    if context.workflow_schema().is_some() || model.len() <= limit {
        return DispatchOutcome::Succeeded(ToolOutput::text(model, None));
    }
    if let Some(workspace) = workspace {
        deliver(workspace, model, context).await
    } else {
        DispatchOutcome::Failed(ToolOutput::text(
            format!(
                "The response exceeds the {limit}-byte limit. A smaller page or narrower request is needed."
            ),
            None,
        ))
    }
}

async fn deliver(
    workspace: &patina_worker::box_tools::BoxTools<'_>,
    result: String,
    context: &DispatchContext<'_>,
) -> DispatchOutcome {
    let size = result.len();
    let limit = mcp::MODEL_BYTES.min(context.output_limit());
    let longest_path = format!("{RESULTS_DIRECTORY}/{}-{}.json", Uuid::nil(), u64::MAX);
    if size > MAX_RESULT_BYTES || result_reference(&longest_path, size, None).len() > limit {
        return delivery_limit(size);
    }
    let preview = serde_json::from_str::<Value>(&result)
        .ok()
        .map(|value| preview(&value, 0));
    match workspace
        .deliver_result(result.into_bytes().into(), context)
        .await
    {
        Ok((path, OperationOutcome::ResultDelivered)) if !context.cancellation().is_cancelled() => {
            let mut model = result_reference(&path, size, preview);
            if model.len() > limit {
                model = result_reference(&path, size, None);
            }
            DispatchOutcome::Succeeded(ToolOutput::text(
                model,
                Some(if workspace.pending() {
                    format!("Gateway result saved ({size} bytes).")
                } else {
                    format!("Gateway result delivered to box ({size} bytes).")
                }),
            ))
        }
        Ok((_, OperationOutcome::OutputLimit)) | Err(ClientError::ResultLimit) => {
            delivery_limit(size)
        }
        Err(ClientError::SessionResultLimit) => {
            let note = "Full output not kept. Session limit.";
            let model = preview
                .map(|preview| json!({"message": note, "preview": preview}).to_string())
                .filter(|model| model.len() <= limit)
                .unwrap_or_else(|| json!({"message": note}).to_string());
            DispatchOutcome::Succeeded(ToolOutput::text(model, None))
        }
        Ok((_, OperationOutcome::Cancelled | OperationOutcome::ResultDelivered))
        | Err(ClientError::Cancelled) => DispatchOutcome::Rejected,
        Err(ClientError::UnknownOutcome { .. }) => DispatchOutcome::Uncertain,
        Ok(_) | Err(_) => DispatchOutcome::Failed(ToolOutput::text(
            "Could not deliver the gateway result to the box.".into(),
            Some(format!("Gateway result delivery failed ({size} bytes).")),
        )),
    }
}

fn delivery_limit(size: usize) -> DispatchOutcome {
    DispatchOutcome::Failed(ToolOutput::text(
        GatewayError::Limit.to_string(),
        Some(format!(
            "Gateway result exceeds the delivery budget ({size} bytes)."
        )),
    ))
}

fn result_reference(path: &str, size: usize, preview: Option<Value>) -> String {
    let mut result = json!({
        "path": path,
        "size_bytes": size,
    });
    if let Some(preview) = preview {
        result["preview"] = preview;
        result["message"] = "Open the full result with Read or Grep.".into();
    }
    result.to_string()
}

fn preview(value: &Value, depth: usize) -> Value {
    const ITEMS: usize = 3;
    const CHARS: usize = 80;
    match value {
        Value::Array(values) => json!({
            "type": "array",
            "items": values.len(),
            "first_items": values.iter().take(if depth < 2 { ITEMS } else { 0 })
                .map(|value| preview(value, depth + 1)).collect::<Vec<_>>(),
        }),
        Value::Object(fields) => json!({
            "type": "object",
            "fields": fields.len(),
            "first_fields": fields.iter().take(if depth < 3 { ITEMS } else { 0 })
                .map(|(key, value)| (key.chars().take(CHARS).collect::<String>(), preview(value, depth + 1)))
                .collect::<serde_json::Map<_, _>>(),
        }),
        Value::String(value) => json!({
            "type": "string",
            "size_bytes": value.len(),
            "prefix": value.chars().take(CHARS).collect::<String>(),
        }),
        value => value.clone(),
    }
}

#[cfg(test)]
mod tests;
