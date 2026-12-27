use axum::{
    Json,
    extract::rejection::{JsonRejection, PathRejection, QueryRejection},
    http::{HeaderValue, StatusCode, header::RETRY_AFTER},
    response::{IntoResponse, Response},
};
use patina_contracts::v1::{ErrorCode, ErrorDetails, ErrorResponse, InvalidField, UnavailableTool};
use patina_store::{EnvelopeViolation, PolicyRefusal, UnsupportedFeature};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
#[error("{message}")]
pub(crate) struct ApiError {
    status: StatusCode,
    code: ErrorCode,
    message: String,
    run_id: Option<patina_contracts::RunId>,
    retry_after: Option<i64>,
    resets_at: Option<String>,
    details: Option<Box<ErrorDetails>>,
}

impl ApiError {
    pub(crate) fn new(status: StatusCode, code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            run_id: None,
            retry_after: None,
            resets_at: None,
            details: None,
        }
    }

    pub(crate) fn session_busy(id: patina_contracts::RunId, message: &'static str) -> Self {
        let mut error = Self::new(StatusCode::CONFLICT, ErrorCode::SessionBusy, message);
        error.run_id = Some(id);
        error
    }

    pub(crate) fn plan_limit(details: patina_contracts::v1::PlanLimitExceeded) -> Self {
        let mut error = Self::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::PlanLimitExceeded,
            details.to_string(),
        );
        error.details = Some(Box::new(ErrorDetails::PlanLimitExceeded(details)));
        error
    }

    pub(crate) fn gateway_tools_unavailable(unavailable_tools: Vec<UnavailableTool>) -> Self {
        let mut error = Self::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::GatewayToolsUnavailable,
            "One or more requested gateway tools are unavailable.",
        );
        error.details = Some(Box::new(ErrorDetails::GatewayToolsUnavailable {
            unavailable_tools,
        }));
        error
    }

    pub(crate) fn validation(field: &str) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidRequest,
            format!("The request is not valid: {field}."),
        )
    }

    pub(crate) fn malformed(status: StatusCode) -> Self {
        Self::new(
            status,
            ErrorCode::InvalidRequest,
            "The request is not valid.",
        )
    }

    pub(crate) fn call(code: ErrorCode) -> Self {
        let (status, message) = match code {
            ErrorCode::CallCycle => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "The call would repeat an ancestor.",
            ),
            ErrorCode::CallDepthExceeded => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "The call exceeds the execution depth limit.",
            ),
            ErrorCode::AllocationExceeded => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "The call exceeds the available allocation.",
            ),
            ErrorCode::ExecutionStopped => (StatusCode::CONFLICT, "The execution has stopped."),
            _ => (
                StatusCode::FORBIDDEN,
                "The requested authority is unavailable.",
            ),
        };
        Self::new(status, code, message)
    }

    pub(crate) fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, ErrorCode::Forbidden, message)
    }

    pub(crate) fn not_found(message: &'static str) -> Self {
        Self::new(StatusCode::NOT_FOUND, ErrorCode::NotFound, message)
    }

    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::UnsupportedCapability,
            message,
        )
    }

    pub(crate) fn owned_by_plugin() -> Self {
        Self::new(
            StatusCode::CONFLICT,
            ErrorCode::OwnedByPlugin,
            "This resource belongs to a plugin. Manage it through the plugin.",
        )
    }

    pub(crate) fn internal() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorCode::Internal,
            "An internal error occurred.",
        )
    }

    pub(crate) fn retry(code: ErrorCode, message: &'static str, seconds: i64) -> Self {
        let mut error = Self::new(StatusCode::TOO_MANY_REQUESTS, code, message);
        error.retry_after = Some(seconds);
        error
    }

    pub(crate) fn budget_exhausted(resets_at: String, seconds: i64) -> Self {
        let mut error = Self::retry(
            ErrorCode::ApplicationBudgetExhausted,
            "The application has reached its monthly USD budget.",
            seconds,
        );
        error.resets_at = Some(resets_at);
        error
    }

    pub(crate) fn unsupported_feature(feature: UnsupportedFeature) -> Self {
        match feature {
            UnsupportedFeature::ReasoningEffort => Self::unsupported(
                "The selected reasoningEffort is unavailable for this session's model.",
            ),
            UnsupportedFeature::UnsupportedAdapter => {
                Self::forbidden("The profile is not available to this application.")
            }
            UnsupportedFeature::Subscription => {
                Self::unsupported("The profile requires a subscription.")
            }
            UnsupportedFeature::Gateway => {
                Self::unsupported("The profile requires a fenced gateway grant.")
            }
            UnsupportedFeature::ApprovalForwarding => {
                Self::unsupported("The profile does not support approval forwarding.")
            }
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let request_id = Uuid::new_v4();
        let mut response = (
            self.status,
            Json(ErrorResponse {
                code: self.code,
                message: self.message,
                request_id,
                run_id: self.run_id,
                resets_at: self.resets_at,
                details: self.details.map(|d| *d),
            }),
        )
            .into_response();
        response.extensions_mut().insert(request_id);
        if let Some(seconds) = self.retry_after
            && let Ok(value) = HeaderValue::from_str(&seconds.to_string())
        {
            response.headers_mut().insert(RETRY_AFTER, value);
        }
        response
    }
}

impl From<patina_store::StoreError> for ApiError {
    fn from(error: patina_store::StoreError) -> Self {
        if matches!(
            error,
            patina_store::StoreError::GatewayConfirmationUnavailable
        ) {
            return Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::Unavailable,
                "Gateway access could not be confirmed. Retry the input request.",
            );
        }
        // StoreError's own text is fixed; its sources may carry SQL values, so they stay out.
        tracing::error!(error = %error, "store operation failed");
        Self::internal()
    }
}

impl From<JsonRejection> for ApiError {
    fn from(rejection: JsonRejection) -> Self {
        use std::error::Error as _;
        let JsonRejection::JsonDataError(error) = &rejection else {
            return Self::malformed(rejection.status());
        };
        let mut source = error.source();
        while let Some(error) = source {
            if let Some(error) =
                error.downcast_ref::<serde_path_to_error::Error<serde_json::Error>>()
            {
                return Self::validation(&field_path(error));
            }
            source = error.source();
        }
        Self::validation("request")
    }
}

/// The failing field's path as TS reports it (`limits.runQuota.runs`, indices as
/// segments). Serde's message is never used: it can quote the submitted value.
pub(crate) fn field_path(error: &serde_path_to_error::Error<serde_json::Error>) -> String {
    use serde_path_to_error::Segment;
    let mut segments: Vec<&Segment> = error.path().iter().collect();
    let message = error.inner().to_string();
    // The last key of an unknown field is the caller's own text; TS reports the
    // object that holds it.
    if message.starts_with("unknown field") {
        segments.pop();
    }
    // Serde reports a missing field at its parent; TS names the field itself,
    // which comes from the schema, not from the request.
    let missing = message
        .strip_prefix("missing field `")
        .and_then(|rest| rest.split('`').next());
    let mut parts = Vec::with_capacity(segments.len() + 1);
    for segment in segments {
        match segment {
            Segment::Seq { index } => parts.push(index.to_string()),
            Segment::Map { key }
                if !key.is_empty()
                    && key.len() <= 64
                    && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') =>
            {
                parts.push(key.clone());
            }
            Segment::Enum { .. } => {}
            Segment::Map { .. } | Segment::Unknown => return "request".to_owned(),
        }
    }
    parts.extend(missing.map(str::to_owned));
    if parts.is_empty() {
        "request".to_owned()
    } else {
        parts.join(".")
    }
}

impl From<QueryRejection> for ApiError {
    fn from(_: QueryRejection) -> Self {
        Self::malformed(StatusCode::BAD_REQUEST)
    }
}

impl From<PathRejection> for ApiError {
    fn from(_: PathRejection) -> Self {
        Self::validation("request")
    }
}

impl From<serde_json::Error> for ApiError {
    fn from(_: serde_json::Error) -> Self {
        Self::internal()
    }
}

impl From<InvalidField> for ApiError {
    fn from(field: InvalidField) -> Self {
        Self::validation(field.0)
    }
}

impl From<PolicyRefusal> for ApiError {
    fn from(refusal: PolicyRefusal) -> Self {
        match refusal {
            PolicyRefusal::PolicyOutsideEnvelope { violations } => {
                let labels: Vec<_> = violations
                    .into_iter()
                    .map(|violation| match violation {
                        EnvelopeViolation::NativeTools => "native tools",
                        EnvelopeViolation::WebSearch => "web search",
                        EnvelopeViolation::GatewayToolTimeout => "gateway tool timeout",
                        EnvelopeViolation::ApprovalForwarding => "approval forwarding",
                        EnvelopeViolation::GatewayOwnedWrites => "gateway-owned writes",
                        EnvelopeViolation::BoxNetwork => "box network",
                    })
                    .collect();
                let detail = if labels.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", labels.join(", "))
                };
                Self::forbidden(format!(
                    "The execution policy asks for more than the application is allowed{detail}."
                ))
            }
            PolicyRefusal::VersionUnavailable => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::Unavailable,
                "The execution policy requires compatible workers and resource limits.",
            ),
            PolicyRefusal::PolicyUnsupported => {
                Self::unsupported("The profile's adapter does not take an execution policy.")
            }
            PolicyRefusal::SubscriptionNotAllowed => Self::forbidden(
                "The profile runs on a subscription, which the application's envelope does not allow.",
            ),
            PolicyRefusal::UnsupportedFeature(feature) => Self::unsupported_feature(feature),
        }
    }
}
