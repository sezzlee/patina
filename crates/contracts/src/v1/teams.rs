use super::{AgentSelector, SessionFilePath};
use crate::{RunId, SessionId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateTeam {
    pub limits: TeamLimits,
    pub members: Vec<NewMember>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TeamLimits {
    pub max_messages: i32,
    pub max_tasks: i32,
    pub max_turns: i32,
    pub max_parallel: i32,
    pub duration_ms: i32,
    pub credits: i64,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NewMember {
    pub name: String,
    pub agent: AgentSelector,
    pub send: bool,
    pub wake: bool,
    pub assign: bool,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Team {
    pub id: Uuid,
    pub limits: TeamLimits,
    pub members: Vec<TeamMember>,
    pub tasks: Vec<MemberTask>,
    pub shares: Vec<TeamShare>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Three independent permissions plus the revocation state are part of the wire contract."
)]
pub struct TeamMember {
    pub name: String,
    pub session_id: SessionId,
    pub send: bool,
    pub wake: bool,
    pub assign: bool,
    pub revoked: bool,
    /// Present for an active member turn, including a wake without a task.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub active_run: Option<ActiveMemberRun>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActiveMemberRun {
    pub run_id: RunId,
    pub status: crate::RunStatus,
    pub pending_inputs: Vec<super::PendingInput>,
}
#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemberTask {
    pub root_id: RunId,
    pub run_id: RunId,
    pub member: String,
    pub status: String,
    pub text: Option<String>,
}
#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TeamShare {
    pub id: Uuid,
    pub member: String,
    pub finding: Option<String>,
    pub path: Option<String>,
    pub sha256: Option<String>,
}
#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PublishTeamShare {
    pub session_id: SessionId,
    pub finding: Option<String>,
    pub path: Option<SessionFilePath>,
}
