use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{ApplicationId, ProfileId, RunId, RunStatus};

use super::CapacityCredentialRef;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct AdminLiveSnapshot {
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    pub snapshot_at: DateTime<Utc>,
    pub totals: LiveTotals,
    pub applications: Vec<LiveApplication>,
    pub workers: Vec<LiveWorker>,
    pub provider_limit_scopes: Vec<LiveProviderScope>,
    pub recorded_runner_hosts: Vec<LiveRunnerHost>,
    pub oldest_queued_runs: Vec<LiveRun>,
    pub longest_running_runs: Vec<LiveRun>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LiveTotals {
    pub running: i64,
    pub queued: i64,
    pub held: i64,
    pub needs_attention: i64,
    pub finished_last_five_minutes: LiveFinishedCounts,
    pub held_reasons: Vec<LiveHeldCount>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LiveFinishedCounts {
    pub succeeded: i64,
    pub failed: i64,
    pub cancelled: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LiveApplication {
    pub application_id: ApplicationId,
    pub application_name: String,
    pub running: i64,
    pub queued: i64,
    pub held: i64,
    pub max_active_runs: i32,
    pub active_runs: i64,
    pub at_active_run_limit: bool,
    /// Runs counted against the application's queue limit: queued, held or parked on an MCP task.
    pub waiting_runs: i64,
    pub max_queued_runs: i32,
    pub at_queue_limit: bool,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub oldest_queued_age_seconds: Option<i64>,
    /// How long runs created in the last 15 minutes waited before they first started.
    pub queue_wait: LiveQueueWait,
    pub held_reasons: Vec<LiveHeldCount>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LiveQueueWait {
    pub started_runs: i64,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub p50_seconds: Option<f64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub p95_seconds: Option<f64>,
}

/// `box_capacity_full` means compatible launchers lack free slots, CPU, or memory.
/// `box_capacity_unknown` means a potentially eligible launcher's sample is missing or expired.
/// `no_compatible_worker` means no live worker meets the run's credential, retention, and box requirements.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum LiveHeldReason {
    ProviderScopeCoolingDown,
    ProviderScopeFull,
    BoxCapacityUnavailable,
    BoxCapacityFull,
    BoxCapacityUnknown,
    NoCompatibleWorker,
    BoxPreparationRetry,
    BoxPreparationInProgress,
    DispatchDeferred,
    DispatchIneligible,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminLiveQuery {
    pub application_id: Option<ApplicationId>,
    pub reason: Option<LiveHeldReason>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LiveHeldCount {
    pub reason: LiveHeldReason,
    pub count: i64,
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = Option<String>, format = DateTime, required = true)
    )]
    pub latest_until: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LiveRun {
    pub run_id: RunId,
    pub application_id: ApplicationId,
    pub application_name: String,
    pub profile_id: ProfileId,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub model: Option<String>,
    pub status: RunStatus,
    pub age_seconds: i64,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub held_reason: Option<LiveHeldReason>,
    #[cfg_attr(feature = "openapi", schema(value_type = Option<String>, format = DateTime, required = true))]
    pub held_until: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum LiveAdmissionMode {
    Fixed,
    Resource,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LiveWorker {
    pub instance_id: Uuid,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub name: Option<String>,
    pub registration_age_seconds: i64,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub last_heartbeat_age_seconds: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub admission_sample_age_seconds: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    pub expires_at: DateTime<Utc>,
    pub draining: bool,
    pub slots: i32,
    pub published_slots: i32,
    pub runs_held: i64,
    pub admission_mode: LiveAdmissionMode,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub box_max_run_ms: Option<i32>,
    pub box_named_network: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LiveProviderScope {
    pub id: Uuid,
    pub credentials: Vec<CapacityCredentialRef>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub max_concurrent: Option<i32>,
    pub permits_in_use: i64,
    #[cfg_attr(feature = "openapi", schema(value_type = Option<String>, format = DateTime, required = true))]
    pub cooldown_until: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LiveRunnerHost {
    pub id: String,
    pub slots: i32,
    pub slots_in_use: i64,
}
