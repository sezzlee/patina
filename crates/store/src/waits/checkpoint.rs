use patina_contracts::{ApplicationId, RunId};
use uuid::Uuid;

use crate::StoreError;
use crate::gateway::GrantKey;
use crate::run::fence::RunFence;

const CHECKPOINT: &str = "checkpoint";
pub(super) const TASK_ID: &str = "task-id";
pub(super) const OUTCOME: &str = "task-outcome";

pub(super) fn aad(app: ApplicationId, run: RunId, part: &str) -> String {
    format!("patina/mcp/{part}/v1\n{}\n{}", app.0, run.0)
}

pub(super) fn key() -> Result<GrantKey, StoreError> {
    GrantKey::configured()?.ok_or(StoreError::GatewaySecret)
}

pub(crate) fn seal_workflow_outcome(
    app: ApplicationId,
    run: RunId,
    text: &str,
) -> Result<String, StoreError> {
    key()?.seal(text, aad(app, run, OUTCOME).as_bytes())
}

pub(super) fn checkpoint_aad(run: RunFence, call: Uuid, binding: Option<(Uuid, i32)>) -> String {
    let mut value = aad(run.application_id, run.run_id, CHECKPOINT);
    if let Some((generation, fence)) = binding {
        use std::fmt::Write;
        let _ = write!(value, "\nbox/v1/{generation}/{fence}/{call}");
    }
    value
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
pub enum WorkflowResume {
    Delivered,
    Rejected,
}
