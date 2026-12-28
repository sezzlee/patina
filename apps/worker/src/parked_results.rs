use std::collections::HashMap;

use patina_contracts::v1::FailureCode;
use patina_execution::OperationOutcome;
use patina_object_store::ObjectStore;
use patina_tools::DispatchContext;
use patina_worker::box_tools::BoxTools;
use serde::Deserialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::run_error::{RunError, failure};

/// A delivered result a parked run kept in object storage, by the path the model saw.
#[derive(Deserialize)]
pub(crate) struct SavedResult {
    pub(crate) path: String,
    pub(crate) key: String,
}

/// Compatibility reader for result files saved by the previous worker.
pub(crate) struct ParkedResults<'a> {
    pub tools: &'a BoxTools<'a>,
    pub objects: &'a dyn ObjectStore,
    pub cancellation: &'a CancellationToken,
}

impl ParkedResults<'_> {
    /// Delivers the saved results into this lease's box and returns each old path's new one.
    pub(crate) async fn restore(
        &self,
        saved: &[SavedResult],
    ) -> Result<HashMap<String, String>, RunError> {
        let context = DispatchContext::new(self.cancellation);
        let mut paths = HashMap::with_capacity(saved.len());
        for result in saved {
            let data = self
                .objects
                .get(&result.key)
                .await
                .map_err(|_| unavailable())?
                .ok_or_else(unavailable)?;
            match self.tools.deliver_result(data, &context).await {
                Ok((path, OperationOutcome::ResultDelivered)) => {
                    paths.insert(result.path.clone(), path);
                }
                Ok(_) | Err(_) if self.cancellation.is_cancelled() => {
                    return Err(RunError::Cancelled);
                }
                Ok(_) | Err(_) => return Err(unavailable()),
            }
        }
        Ok(paths)
    }
}

pub(crate) fn unavailable() -> RunError {
    RunError::Failed(failure(
        FailureCode::Internal,
        "The results delivered to the run's box could not be kept while it waited.",
    ))
}

/// Points the old result paths in a saved message's tool responses and plain text at their
/// paths in the new box. Thinking blocks are left alone: providers sign them.
pub(crate) fn rewrite_paths(message: &mut Value, paths: &HashMap<String, String>) {
    let Some(blocks) = message.get_mut("content").and_then(Value::as_array_mut) else {
        return;
    };
    for block in blocks {
        if matches!(
            block.get("type").and_then(Value::as_str),
            Some("toolResponse" | "text")
        ) {
            rewrite_strings(block, paths);
        }
    }
}

fn rewrite_strings(value: &mut Value, paths: &HashMap<String, String>) {
    match value {
        Value::String(text) => {
            for (old, new) in paths {
                if text.contains(old.as_str()) {
                    *text = text.replace(old.as_str(), new);
                }
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| rewrite_strings(item, paths)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| rewrite_strings(field, paths)),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}
