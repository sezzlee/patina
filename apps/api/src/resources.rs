use std::fmt::Write as _;

use chrono::{DateTime, SecondsFormat, Utc};
use patina_contracts::{
    RunStatus,
    v1::{
        AccountingState, BlockedCapacity, DigestVersion, DispatchCapacity, RunAccounting,
        RunFailure, RunOutcome, RunResponse, SubmissionDigest, SubmissionReceipt, Unblocked, Usage,
    },
};
use patina_store::{
    credits::AccountingRecord,
    runs::{Capacity, RunWithProfile},
    submissions::SubmissionReceipt as StoredReceipt,
};
use serde::de::DeserializeOwned;

use crate::error::ApiError;

pub(crate) fn timestamp(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn from_name<T: DeserializeOwned>(name: Option<String>) -> Result<T, ApiError> {
    Ok(serde_json::from_value(serde_json::Value::String(
        required(name)?,
    ))?)
}

fn required<T>(value: Option<T>) -> Result<T, ApiError> {
    value.ok_or_else(ApiError::internal)
}

pub(crate) fn run(record: RunWithProfile) -> Result<RunResponse, ApiError> {
    let outcome = match record.run.status {
        RunStatus::Queued => RunOutcome::Queued,
        RunStatus::Running => RunOutcome::Running,
        RunStatus::WaitingApproval => RunOutcome::WaitingApproval,
        RunStatus::WaitingMcpTask => RunOutcome::WaitingMcpTask,
        RunStatus::Recovering => RunOutcome::Recovering,
        RunStatus::Cancelled => RunOutcome::Cancelled,
        RunStatus::NeedsAttention => RunOutcome::NeedsAttention {
            attention: from_name(record.attention)?,
        },
        RunStatus::Succeeded => RunOutcome::Succeeded {
            result: serde_json::from_value(required(record.result)?)?,
        },
        RunStatus::Failed => RunOutcome::Failed {
            failure: RunFailure {
                code: from_name(record.failure_code)?,
                message: required(record.failure_message)?,
                reason: record
                    .failure_reason
                    .map(|reason| from_name(Some(reason)))
                    .transpose()?,
            },
        },
    };
    Ok(RunResponse {
        id: record.run.id,
        session_id: record.run.session_id,
        profile_id: record.run.profile_id,
        profile_revision: record.run.profile_revision,
        usage: patina_contracts::v1::RunUsage {
            usage: Usage {
                input_tokens: record.input_tokens,
                output_tokens: record.output_tokens,
                observation: record
                    .usage_observation
                    .map(serde_json::from_value)
                    .transpose()?,
            },
            cached_input_tokens: record
                .model_call_usage
                .as_ref()
                .map(|usage| usage.0.cached_input_tokens),
            reasoning_tokens: record
                .model_call_usage
                .as_ref()
                .map(|usage| usage.0.reasoning_tokens),
            cost_usd: record.model_call_usage.map(|usage| usage.0.cost_usd),
        },
        created_at: timestamp(record.created_at),
        updated_at: timestamp(record.updated_at),
        outcome,
    })
}

pub(crate) fn receipt(record: StoredReceipt) -> Result<SubmissionReceipt, ApiError> {
    let version: DigestVersion = from_name(Some(record.digest_version))?;
    let mut value = String::with_capacity(record.digest.len() * 2);
    for byte in record.digest {
        write!(value, "{byte:02x}").map_err(|_| ApiError::internal())?;
    }
    Ok(SubmissionReceipt {
        session_id: record.session_id,
        idempotency_key: record.idempotency_key,
        run_id: record.run_id,
        digest: SubmissionDigest { version, value },
        profile_id: record.profile_id,
        profile_revision: record.profile_revision,
        accepted_at: timestamp(record.accepted_at),
    })
}

pub(crate) fn blocked_capacity(capacity: Capacity) -> Result<Option<BlockedCapacity>, ApiError> {
    match capacity {
        Capacity::Unblocked => Ok(None),
        Capacity::Blocked { reason, retry_at } => Ok(Some(BlockedCapacity {
            state: from_name(Some(reason))?,
            retry_at: retry_at.map(timestamp),
        })),
    }
}

pub(crate) fn accounting(record: AccountingRecord) -> Result<RunAccounting, ApiError> {
    let state = match record.status.as_str() {
        "reserved" => AccountingState::Reserved {
            attempt_id: (),
            held: record.held,
        },
        "executing" => AccountingState::Executing {
            attempt_id: required(record.attempt_id)?,
            held: record.held,
        },
        "pending" => AccountingState::Pending {
            attempt_id: required(record.attempt_id)?,
            held: record.held,
            review_at: timestamp(required(record.review_at)?),
        },
        "released" => AccountingState::Released {
            attempt_id: (),
            committed: 0,
        },
        "settled" => AccountingState::Settled {
            attempt_id: required(record.attempt_id)?,
            committed: record.committed,
        },
        "unresolved" => AccountingState::Unresolved {
            attempt_id: required(record.attempt_id)?,
            committed: record.committed,
        },
        _ => return Err(ApiError::internal()),
    };
    Ok(RunAccounting {
        run_id: record.run_id,
        revision: record.revision,
        allocation_revision: record.allocation_revision,
        resets_at: timestamp(record.resets_at),
        declared_provider_overshoot: record.declared_provider_overshoot,
        observed_provider_overshoot: record.observed_provider_overshoot,
        capacity: Some(blocked_capacity(record.capacity)?.map_or(
            DispatchCapacity::Unblocked {
                state: Unblocked::Unblocked,
            },
            DispatchCapacity::Blocked,
        )),
        state,
    })
}
