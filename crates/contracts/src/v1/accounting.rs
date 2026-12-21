use serde::{Deserialize, Serialize};

use crate::RunId;

use super::Usage;

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum SettlementRecord {
    RunSettlement {
        #[cfg_attr(feature = "openapi", schema(rename = "tenantId"))]
        tenant_id: String,
        #[cfg_attr(feature = "openapi", schema(rename = "actorId"))]
        actor_id: String,
        #[cfg_attr(feature = "openapi", schema(rename = "usageSequence"))]
        usage_sequence: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "runId"))]
        run_id: RunId,
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "terminalStatus", required = true)
        )]
        terminal_status: Option<SettlementTerminalStatus>,
        #[cfg_attr(feature = "openapi", schema(required = true))]
        usage: Option<Box<Usage>>,
    },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SettlementTerminalStatus {
    Succeeded,
    Failed,
    Cancelled,
    NeedsAttention,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SettlementPage {
    pub records: Vec<SettlementRecord>,
    pub next_cursor: String,
    pub has_more: bool,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub cursor_expires_at: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SettlementSnapshotPage {
    pub records: Vec<SettlementRecord>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub next_cursor: Option<String>,
    pub feed_cursor: String,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub cursor_expires_at: String,
}
