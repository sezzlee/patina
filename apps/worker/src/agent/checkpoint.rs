use std::collections::HashSet;

use oi_kit_provider_types::conversation::message::{Message, ToolResponse};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    PendingPark, RunError, UsageTotals, compaction, history::encode_history, ledger, tool_calls,
};
use crate::parked_results::SavedResult;

#[expect(
    clippy::too_many_arguments,
    reason = "The checkpoint captures the complete interrupted turn"
)]
pub(super) fn pending_park(
    step: u32,
    base_seq: i64,
    messages: &[Message],
    conversation: &compaction::Conversation,
    ledger_history: &[Vec<Message>],
    input_budget: usize,
    usage: &UsageTotals,
    seen: &HashSet<String>,
    pending: tool_calls::Pending,
) -> RunError {
    let Ok(messages) = encode_history(messages.iter().cloned()) else {
        return RunError::Store;
    };
    let Ok(snapshot) = ledger::Snapshot::capture(conversation, ledger_history) else {
        return RunError::Store;
    };
    let Ok(checkpoint) = serde_json::to_string(&CheckpointRef {
        version: CHECKPOINT_VERSION,
        step,
        base_seq,
        messages: &messages,
        snapshot,
        overflow_retried: conversation.overflow_retried,
        input_budget,
        context_observation: conversation.observation,
        usage,
        seen,
        parked: &pending.at,
    }) else {
        return RunError::Store;
    };
    RunError::Park(Box::new(PendingPark {
        tool_call_id: pending.at.event_id,
        call: pending.call,
        checkpoint,
    }))
}

pub(super) const CHECKPOINT_VERSION: u32 = 2;

pub(super) fn unresumable(reason: &'static str) -> RunError {
    tracing::warn!(reason, "a parked run could not resume");
    RunError::Store
}

/// The turn of a run parked on an external task, which the resumed run continues.
#[derive(Deserialize)]
pub(super) struct Checkpoint {
    pub(super) version: u32,
    pub(super) step: u32,
    pub(super) base_seq: i64,
    pub(super) messages: Vec<Value>,
    #[serde(default)]
    pub(super) compacted: Option<ParkedCompaction>,
    #[serde(default)]
    pub(super) snapshot: Option<ledger::Snapshot>,
    #[serde(default)]
    pub(super) overflow_retried: bool,
    #[serde(default)]
    pub(super) input_budget: Option<usize>,
    #[serde(default)]
    pub(super) context_observation: Option<(usize, usize)>,
    #[serde(default)]
    pub(super) history_dropped: usize,
    #[serde(default)]
    pub(super) removed_results: Vec<(usize, usize, ToolResponse)>,
    pub(super) usage: UsageTotals,
    pub(super) seen: HashSet<String>,
    pub(super) parked: tool_calls::Parked,
    #[serde(default)]
    pub(super) results: Vec<SavedResult>,
}

#[derive(Serialize)]
struct CheckpointRef<'a> {
    version: u32,
    step: u32,
    base_seq: i64,
    messages: &'a [Value],
    snapshot: ledger::Snapshot,
    overflow_retried: bool,
    input_budget: usize,
    context_observation: Option<(usize, usize)>,
    usage: &'a UsageTotals,
    seen: &'a HashSet<String>,
    parked: &'a tool_calls::Parked,
}

#[derive(Deserialize, Serialize)]
pub(super) struct ParkedCompaction {
    pub(super) prefix: Vec<Value>,
    pub(super) current_start: usize,
}
