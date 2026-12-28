use patina_contracts::{RunId, SessionId, WorkflowId};
use serde_json::Value;
use sqlx::FromRow;
use uuid::Uuid;

use super::fence::RunFence;
use crate::access::policy::{BoxToolAccess, EffectiveWebSearch};

#[derive(FromRow)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Each flag maps to an independent column in the dispatch query."
)]
pub(crate) struct QueuedRun {
    pub(crate) workflow_id: Option<Uuid>,
    pub(crate) reasoning_effort: Option<String>,
    pub(crate) web_search_off: Option<bool>,
    pub(crate) gateway_requested: bool,
    pub(crate) external_servers: i16,
    pub(crate) application_id: Uuid,
    pub(crate) id: Uuid,
    pub(crate) fence: i32,
    pub(crate) needs_box: bool,
    pub(crate) box_enabled: bool,
    pub(crate) execution_policy: Option<Value>,
    pub(crate) max_native_tools: String,
    pub(crate) max_web_search: String,
    #[sqlx(skip)]
    pub(crate) network_hosts: Vec<String>,
    pub(crate) session_id: Uuid,
    pub(crate) input: Value,
    pub(crate) context: Option<String>,
    pub(crate) instructions: Option<Value>,
    pub(crate) output_schema: Option<Value>,
    pub(crate) deadline_ms: Option<i32>,
    pub(crate) max_output_tokens: i32,
    pub(crate) model: Option<String>,
    pub(crate) settings: Value,
    pub(crate) pinned: Option<sqlx::types::Json<crate::access::models::PinnedModel>>,
    pub(crate) credential_ref: Option<String>,
    pub(crate) retry_provider: bool,
    pub(crate) image_input: Option<bool>,
    pub(crate) profile_id: Option<String>,
    pub(crate) profile_revision: Option<i32>,
    pub(crate) agent_identity: Option<Value>,
    pub(crate) child_agents: Option<sqlx::types::Json<Vec<patina_contracts::v1::ChildAgent>>>,
    pub(crate) split_owner_node_id: Option<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimAccess {
    Execute,
    /// Deliver the sealed child result after revocation without starting new work.
    DeliverWorkflowResult,
}

#[derive(FromRow)]
pub struct PlanningOwner {
    pub tenant_id: String,
    pub actor_id: String,
    pub snapshot_id: Option<Uuid>,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent claim attributes include tool grants, provider capabilities and recovery state"
)]
pub struct ClaimedRun {
    pub reporting: bool,
    pub planning: Option<Box<PlanningOwner>>,
    pub child_agents: Vec<patina_contracts::v1::ChildAgent>,
    pub split_owner_node_id: Option<Uuid>,
    pub harness: patina_contracts::admin::HarnessSettings,
    pub team_root_id: Option<RunId>,
    pub workflow_id: Option<WorkflowId>,
    pub reasoning_effort: Option<String>,
    pub gateway_requested: bool,
    /// How many external MCP servers the run selected at acceptance.
    pub external_servers: i16,
    pub fence: RunFence,
    pub session_id: SessionId,
    pub input: Value,
    pub context: Option<String>,
    pub instructions: Option<Value>,
    pub output_schema: Option<Value>,
    /// What is left of the run's execution budget, which its first claim started.
    pub deadline_ms: Option<i32>,
    pub effective_deadline: Option<chrono::DateTime<chrono::Utc>>,
    /// The run parked on an MCP task and continues its saved turn.
    pub resumed: bool,
    pub access: ClaimAccess,
    pub max_output_tokens: i32,
    pub model: Option<String>,
    pub settings: Value,
    pub pinned: Option<crate::access::models::PinnedModel>,
    pub effective_sandbox: patina_contracts::admin::SandboxMode,
    pub box_tools: BoxToolAccess,
    pub web_search: EffectiveWebSearch,
    pub credential_ref: Option<String>,
    pub image_input: bool,
}

impl ClaimedRun {
    #[must_use]
    pub fn uses_children(&self) -> bool {
        self.split_owner_node_id.is_some() || !self.child_agents.is_empty()
    }

    #[must_use]
    pub fn is_standalone(&self) -> bool {
        self.workflow_id.is_none() && self.team_root_id.is_none()
    }
}
