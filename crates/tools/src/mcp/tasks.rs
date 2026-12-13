use std::collections::BTreeMap;

use rmcp::model::{CallToolResult, ErrorData};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{
    Elicitation, ElicitationAnswer, GatewayError, Session, decode_tool_result,
    elicitation::input_requests, http::short_progress_message, validate_output,
};

pub(super) const EXTENSION: &str = "io.modelcontextprotocol/tasks";
pub(super) const GET: &str = "tasks/get";
pub(super) const UPDATE: &str = "tasks/update";
pub(super) const CANCEL: &str = "tasks/cancel";
const MAX_TASK_ID_BYTES: usize = 256;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Working,
    InputRequired,
    Completed,
    Failed,
    Cancelled,
}

/// Metadata returned both when a task is created and when it is polled.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Task {
    pub task_id: String,
    pub status: TaskStatus,
    pub poll_interval_ms: Option<u64>,
    pub ttl_ms: Option<u64>,
    #[serde(default)]
    pub created_at: String,
    pub last_updated_at: String,
    pub status_message: Option<String>,
}

impl Task {
    pub(super) fn decode(value: &Value) -> Result<Self, GatewayError> {
        // A null TTL means unlimited, while an omitted TTL is invalid.
        value.get("ttlMs").ok_or(GatewayError::Protocol)?;
        let mut task = Self::deserialize(value).map_err(|_| GatewayError::Protocol)?;
        check_id(&task.task_id)?;
        task.status_message = task
            .status_message
            .as_deref()
            .and_then(short_progress_message);
        Ok(task)
    }
}

#[derive(Debug)]
pub struct TaskSnapshot {
    pub task: Task,
    pub state: TaskState,
}

#[derive(Debug)]
pub enum TaskState {
    Working,
    InputRequired(Vec<(String, Elicitation)>),
    /// The result can carry `isError`; it is still a completed task.
    Completed(CallToolResult),
    Failed {
        code: i32,
    },
    Cancelled,
}

impl Session {
    /// Reads task state using its ID on any opted-in session with the same server.
    ///
    /// # Errors
    /// Returns an error for an unavailable task, invalid response, or exceeded response limit.
    pub async fn get_task(
        &mut self,
        task_id: &str,
        output_schema: Option<&Value>,
        response_limit: usize,
    ) -> Result<TaskSnapshot, GatewayError> {
        check_id(task_id)?;
        let mut response = self
            .rpc_task(GET, json!({"taskId": task_id}), response_limit)
            .await?;
        let task = Task::decode(&response)?;
        if task.task_id != task_id {
            return Err(GatewayError::Protocol);
        }
        let state = match task.status {
            TaskStatus::Working => TaskState::Working,
            TaskStatus::InputRequired => {
                let requests = input_requests(&response)?;
                if requests.is_empty() {
                    return Err(GatewayError::Protocol);
                }
                TaskState::InputRequired(requests)
            }
            TaskStatus::Completed => {
                let result = decode_tool_result(response["result"].take())?;
                if result.is_error != Some(true) {
                    validate_output(&result, output_schema)?;
                }
                TaskState::Completed(result)
            }
            TaskStatus::Failed => {
                let error = ErrorData::deserialize(&response["error"])
                    .map_err(|_| GatewayError::Protocol)?;
                TaskState::Failed { code: error.code.0 }
            }
            TaskStatus::Cancelled => TaskState::Cancelled,
        };
        Ok(TaskSnapshot { task, state })
    }

    /// Sends answers once. A transport failure can leave their delivery uncertain.
    ///
    /// # Errors
    /// Returns an error for an unavailable task, invalid acknowledgement, or failed request.
    pub async fn update_task(
        &mut self,
        task_id: &str,
        answers: &BTreeMap<String, ElicitationAnswer>,
        response_limit: usize,
    ) -> Result<(), GatewayError> {
        check_id(task_id)?;
        self.task_ack(
            UPDATE,
            json!({"taskId": task_id, "inputResponses": answers}),
            response_limit,
        )
        .await
    }

    /// Requests cooperative cancellation. Acknowledgement only confirms receipt.
    ///
    /// # Errors
    /// Returns an error for an unavailable task, invalid acknowledgement, or failed request.
    pub async fn cancel_task(
        &mut self,
        task_id: &str,
        response_limit: usize,
    ) -> Result<(), GatewayError> {
        check_id(task_id)?;
        self.task_ack(CANCEL, json!({"taskId": task_id}), response_limit)
            .await
    }

    async fn task_ack(
        &mut self,
        method: &str,
        params: Value,
        response_limit: usize,
    ) -> Result<(), GatewayError> {
        let result = self.rpc_task(method, params, response_limit).await?;
        if result.as_object().is_some_and(|fields| {
            fields
                .keys()
                .all(|key| matches!(key.as_str(), "resultType" | "_meta"))
        }) {
            Ok(())
        } else {
            Err(GatewayError::Protocol)
        }
    }
}

fn check_id(task_id: &str) -> Result<(), GatewayError> {
    if task_id.is_empty() || task_id.len() > MAX_TASK_ID_BYTES {
        return Err(GatewayError::Protocol);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{GatewayError, Task, TaskStatus};

    fn created() -> serde_json::Value {
        json!({"resultType":"task","taskId":"t-1","status":"working","ttlMs":null,
            "createdAt":"2026-12-09T10:00:00Z","lastUpdatedAt":"2026-12-09T10:00:00Z"})
    }

    #[test]
    fn a_task_needs_its_ttl_and_a_bounded_id() {
        let task = Task::decode(&created()).unwrap();
        assert_eq!((task.status, task.ttl_ms), (TaskStatus::Working, None));
        let mut no_ttl = created();
        no_ttl.as_object_mut().unwrap().remove("ttlMs");
        let mut long_id = created();
        long_id["taskId"] = json!("x".repeat(257));
        let mut unknown = created();
        unknown["status"] = json!("paused");
        for invalid in [no_ttl, long_id, unknown] {
            assert!(matches!(
                Task::decode(&invalid),
                Err(GatewayError::Protocol)
            ));
        }
    }
}
