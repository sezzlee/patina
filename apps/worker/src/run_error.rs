use std::time::Duration;

use oi_kit_provider_types::errors::ProviderError;
use patina_contracts::{
    admin::ProviderFailureDetail,
    v1::{FailureCode, FailureReason, LimitReason, RunFailure},
};
use patina_store::StoreError;

pub(crate) enum RunError {
    Handover,
    Cancelled,
    BoxMutationUncertain,
    FenceLost,
    Store,
    Failed(RunFailure),
    ProviderFailed(RunFailure, Box<ProviderFailureDetail>),
    RequestRejected(RunFailure, Box<ProviderFailureDetail>),
    Limit(LimitReason, Option<chrono::DateTime<chrono::Utc>>),
    RateLimited(Option<Duration>, Box<ProviderFailureDetail>),
    ContextLengthExceeded(Option<Box<ProviderFailureDetail>>),
    /// A call became an external task: the worker saves the run's workspace, then parks it.
    Park(Box<PendingPark>),
    /// The run parked on an external task and gave back its lease; a later claim resumes it.
    Parked,
}

/// A run's saved turn and the external task it waits on, not yet parked.
pub(crate) struct PendingPark {
    pub(crate) tool_call_id: uuid::Uuid,
    pub(crate) call: Box<patina_tools::ParkedCall>,
    pub(crate) checkpoint: String,
}

impl PendingPark {
    #[cfg(test)]
    pub(crate) fn fixture(server_id: uuid::Uuid) -> Self {
        Self {
            tool_call_id: uuid::Uuid::now_v7(),
            call: Box::new(patina_tools::ParkedCall::Task(patina_tools::RemoteTask {
                server_id,
                server_url: "https://mcp.example/mcp".to_owned(),
                operation_id: None,
                grant_generation: None,
                task_id: zeroize::Zeroizing::new("t-1".to_owned()),
                ttl: None,
                created_at: String::new(),
                poll_after: Duration::ZERO,
            })),
            checkpoint: "{}".to_owned(),
        }
    }
}

impl RunError {
    pub(super) fn park_result(
        parked: &Result<patina_store::mcp_tasks::Parked, StoreError>,
    ) -> Self {
        use patina_store::mcp_tasks::Parked;
        match parked {
            Ok(Parked::Parked) => RunError::Parked,
            Ok(Parked::FenceLost) => RunError::FenceLost,
            Ok(Parked::CancelRequested) => RunError::Cancelled,
            Ok(Parked::DeadlineExceeded) => deadline_exceeded(),
            Ok(Parked::ServerUnavailable) => RunError::Failed(failure(
                FailureCode::ToolGatewayUnavailable,
                "The MCP server for the task was deleted.",
            )),
            Ok(Parked::Refused) => RunError::Failed(failure(
                FailureCode::Internal,
                "The run could not wait for its external task.",
            )),
            // Empty joins finish inline before the worker releases the turn.
            Ok(Parked::Immediate(_) | Parked::WorkflowRefused(_)) | Err(_) => RunError::Store,
        }
    }
}

pub(crate) const SANDBOX_LOST: &str = "The run lost its sandbox.";
pub(crate) const SANDBOX_LEASE_EXPIRED: &str = "The run's sandbox lease expired.";

impl RunError {
    pub(crate) fn sandbox_stopped(mutation_pending: bool, message: &str) -> Self {
        if mutation_pending {
            Self::BoxMutationUncertain
        } else {
            Self::Failed(failure(FailureCode::Internal, message))
        }
    }
}

impl From<StoreError> for RunError {
    fn from(_: StoreError) -> Self {
        Self::Store
    }
}

pub(crate) fn deadline_exceeded() -> RunError {
    RunError::Failed(failure(
        FailureCode::DeadlineExceeded,
        "The run exceeded its deadline.",
    ))
}

pub(crate) fn failure(code: FailureCode, message: &str) -> RunFailure {
    RunFailure {
        message: message.to_owned(),
        reason: match code {
            FailureCode::DeadlineExceeded => Some(FailureReason::Deadline),
            FailureCode::ModelCallLimitExceeded => Some(FailureReason::ModelCalls),
            _ => None,
        },
        code,
    }
}

impl RunError {
    pub(crate) fn from_provider(error: ProviderError, provider: &str, model: &str) -> Self {
        let (error, http_status, error_type, error_code, detail_message) = match error {
            ProviderError::Http {
                status,
                error_type,
                error_code,
                message,
                source,
            } => (
                *source,
                Some(status.as_u16()),
                error_type,
                error_code,
                message,
            ),
            error => (error, None, None, None, None),
        };
        if let Some((reason, delay)) = patina_providers::refusal(&error) {
            let reset = delay
                .and_then(|delta| chrono::TimeDelta::from_std(delta).ok())
                .and_then(|delta| chrono::Utc::now().checked_add_signed(delta));
            return Self::Limit(reason, reset);
        }
        // Billing also treats auth, quota and configuration errors as pre-generation
        // failures. Only bad input warrants discarding history. Some adapters report
        // invalid images without an HTTP envelope.
        let rejected = matches!(http_status, None | Some(400 | 413 | 415 | 422))
            && matches!(
                error,
                ProviderError::RequestFailed(_)
                    | ProviderError::InvalidValue(_)
                    | ProviderError::Refusal { .. }
            );
        let detail = Box::new(ProviderFailureDetail {
            provider: provider.chars().take(100).collect(),
            model: model.chars().take(200).collect(),
            http_status,
            error_type,
            error_code,
            message: detail_message,
        });
        let (code, message) = match error {
            ProviderError::RateLimitExceeded { retry_delay, .. } => {
                return Self::RateLimited(retry_delay, detail);
            }
            ProviderError::ContextLengthExceeded(_) => {
                return Self::ContextLengthExceeded(Some(detail));
            }
            ProviderError::Authentication(_) | ProviderError::NotConfigured => (
                FailureCode::ProviderAuthExpired,
                "The model provider did not accept the credential.",
            ),
            ProviderError::ServerError(_) | ProviderError::NetworkError(_) => (
                FailureCode::ProviderUnavailable,
                "The model provider could not be reached.",
            ),
            ProviderError::Refusal { .. } => {
                (FailureCode::ProviderError, "The model refused the request.")
            }
            _ => (
                FailureCode::ProviderError,
                "The model provider could not complete the request.",
            ),
        };
        if rejected {
            Self::RequestRejected(failure(code, message), detail)
        } else {
            Self::ProviderFailed(failure(code, message), detail)
        }
    }
}

pub(super) fn rate_limited_failure() -> RunFailure {
    failure(
        FailureCode::ProviderRateLimited,
        "The model provider is rate limiting requests.",
    )
}

pub(super) fn context_length_failure() -> RunFailure {
    failure(
        FailureCode::ProviderError,
        "The conversation is too long for the model's context window.",
    )
}
