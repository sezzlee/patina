pub(crate) mod inputs;
#[cfg(feature = "openapi")]
pub(super) mod openapi;

use std::time::Duration;

use axum::{
    Json,
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
};
use patina_contracts::{
    RunId, SessionId,
    v1::{
        Capabilities, Enforcement, ErrorCode, PositiveInt, ReconcileSubmissionRequest,
        Reconciliation, RunAccepted, RunAccounting, RunLimits, RunResponse, SubmissionEvents,
        SubmissionSnapshot, SubmitRunRequest,
    },
};
use patina_store::{
    credits::find_run_accounting,
    execution::{ADAPTER, MIN_OUTPUT_TOKENS},
    gateway::external::SelectionRefusal,
    profiles::{ProfileRevision, allows_reasoning_effort, effective_model},
    runs::{
        AcceptRunOutcome, CapacityLimit, LimitField, RequestedTools, RunAdmission, RunOptions,
        accept_run_with_tools, find_run, find_run_by_idempotency_key, request_run_cancel,
    },
    sessions::find_session,
    skills::PinRefusal,
    submissions::{ReconcileSubmissionOutcome, SubmissionDigest, reconcile_submission},
};
use sqlx::PgPool;

use crate::{
    NoStore,
    error::ApiError,
    extract::{ResourceId, Scope, decode, idempotency_key, query_flag},
    no_store,
    profiles::limit_enforcement,
    resources,
};

pub(crate) async fn submit(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(session_id): ResourceId,
    axum::Extension(wakeups): axum::Extension<crate::events::StreamWakeups>,
    mut request: Request,
) -> Result<axum::response::Response, ApiError> {
    use axum::response::IntoResponse as _;

    let key = idempotency_key(request.headers())?.to_owned();
    let include_receipt = query_flag(request.uri().query(), "includeReceipt");
    let include_accounting = query_flag(request.uri().query(), "includeAccounting");
    let wait = wait_seconds(request.uri().query())?;
    let mut request: SubmitRunRequest = decode(&mut request)?;
    request.validate()?;

    let session_id = SessionId(session_id);
    let scope = scope.as_store_scope();
    let session = find_session(&pool, scope, session_id)
        .await?
        .ok_or_else(|| ApiError::not_found("The session was not found."))?;
    let revision = &session.revision;
    let limits = effective_limits(revision, request.limits);
    let model = model_override(revision, request.model.as_deref())?;
    if !allows_reasoning_effort(
        &revision.settings,
        effective_model(&revision.settings, model),
        request
            .reasoning_effort
            .map(patina_contracts::v1::ReasoningEffort::as_str),
    ) {
        return Err(ApiError::unsupported(
            "The profile revision does not allow this reasoningEffort.",
        ));
    }
    let capabilities: Capabilities = serde_json::from_value(revision.capabilities.clone())?;
    check_capabilities(&request, &capabilities)?;
    let digest = request.digest(&revision.profile_id, revision.revision)?;
    let weight = request.weight.map_or(1, PositiveInt::get);
    let input = serde_json::to_value(request.input)?;
    let instructions = request.instructions.map(serde_json::to_value).transpose()?;
    let output_schema = request.output_schema.map(serde_json::Value::Object);
    let tags = request.tags.map(serde_json::to_value).transpose()?;
    let admission = RunAdmission {
        application_id: scope.application_id,
        session_id,
        idempotency_key: &key,
        request_digest: &digest,
        include_receipt,
        input: &input,
        instructions: instructions.as_ref(),
        output_schema: output_schema.as_ref(),
        deadline_ms: limits.deadline_ms,
        max_output_tokens: limits.max_output_tokens,
        model,
        weight: i16::try_from(weight).map_err(|_| ApiError::internal())?,
        unsupported_limit: limits.unsupported,
        options: RunOptions {
            input_wait_ms: request
                .limits
                .and_then(|limits| limits.input_wait_ms)
                .map(|value| i32::try_from(value.get()).unwrap_or(i32::MAX)),
            feature: request.feature.as_deref(),
            tags: tags.as_ref(),
            reasoning_effort: request.reasoning_effort,
            tools: request.tools.as_ref(),
        },
    };
    let requested = RequestedTools {
        gateway: request.tool_gateway.as_ref(),
        mcp_servers: request.mcp_servers.as_deref().unwrap_or_default(),
        skills: request.skills.as_deref(),
    };
    let outcome = accept_run_with_tools(&pool, &admission, requested).await?;
    let accepted = accepted(outcome, include_accounting)?;
    if let Some(wait) = wait
        && tokio::time::timeout(
            wait,
            crate::events::wait_for_terminal(
                &pool,
                scope.application_id,
                accepted.run_id,
                &wakeups,
            ),
        )
        .await
        .ok()
        .transpose()?
            == Some(true)
        && let Some(record) = find_run(&pool, scope, accepted.run_id).await?
    {
        return Ok((StatusCode::OK, Json(resources::run(record)?)).into_response());
    }
    Ok((StatusCode::ACCEPTED, Json(accepted)).into_response())
}

fn wait_seconds(query: Option<&str>) -> Result<Option<Duration>, ApiError> {
    let mut fields = url::form_urlencoded::parse(query.unwrap_or_default().as_bytes())
        .filter(|(key, _)| key == "wait");
    let Some((_, value)) = fields.next() else {
        return Ok(None);
    };
    if fields.next().is_some() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ApiError::validation("wait"));
    }
    value
        .parse::<u64>()
        .ok()
        .filter(|seconds| (1..=60).contains(seconds))
        .map(Duration::from_secs)
        .map(Some)
        .ok_or_else(|| ApiError::validation("wait"))
}

fn check_capabilities(
    request: &SubmitRunRequest,
    capabilities: &Capabilities,
) -> Result<(), ApiError> {
    if request.input.has_images() && !capabilities.image_input {
        return Err(ApiError::unsupported(
            "The profile of this session does not support image input.",
        ));
    }
    if (request.tool_gateway.is_some() || request.mcp_servers.is_some()) && !capabilities.tools {
        return Err(ApiError::unsupported(
            "The profile of this session cannot use tools.",
        ));
    }
    if request.output_schema.is_some() && !capabilities.structured_output {
        return Err(ApiError::unsupported(
            "The profile of this session does not support structured output.",
        ));
    }
    Ok(())
}

fn model_override<'a>(
    revision: &ProfileRevision,
    requested: Option<&'a str>,
) -> Result<Option<&'a str>, ApiError> {
    let model = requested.filter(|model| Some(*model) != effective_model(&revision.settings, None));
    if model.is_some_and(|model| {
        !revision
            .allowed_models
            .iter()
            .any(|allowed| allowed == model)
    }) {
        return Err(ApiError::unsupported(
            "The profile of this session does not offer this model.",
        ));
    }
    Ok(model)
}

struct EffectiveLimits {
    deadline_ms: i32,
    max_output_tokens: i32,
    unsupported: Option<LimitField>,
}

fn effective_limits(revision: &ProfileRevision, requested: Option<RunLimits>) -> EffectiveLimits {
    fn narrowed(default: i32, requested: Option<PositiveInt>) -> i32 {
        requested
            .and_then(|n| i32::try_from(n.get()).ok())
            .map_or(default, |n| default.min(n))
    }
    let requested = requested.unwrap_or_default();
    let deadline_ms = narrowed(revision.deadline_ms, requested.deadline_ms);
    let max_output_tokens = narrowed(revision.max_output_tokens, requested.max_output_tokens);
    let credential = revision.credential_ref.as_deref();
    let enforcement = limit_enforcement(&revision.adapter, credential);
    let unsupported = if (crate::profiles::uses_chatgpt(credential)
        && requested.max_output_tokens.is_some())
        || (revision.adapter == ADAPTER
            && max_output_tokens < MIN_OUTPUT_TOKENS
            && max_output_tokens < revision.max_output_tokens)
    {
        Some(LimitField::MaxOutputTokens)
    } else if deadline_ms < revision.deadline_ms
        && enforcement.deadline_ms == Enforcement::Unsupported
    {
        Some(LimitField::DeadlineMs)
    } else if max_output_tokens < revision.max_output_tokens
        && enforcement.max_output_tokens == Enforcement::Unsupported
    {
        Some(LimitField::MaxOutputTokens)
    } else {
        None
    };
    EffectiveLimits {
        deadline_ms,
        max_output_tokens,
        unsupported,
    }
}

fn accepted(outcome: AcceptRunOutcome, include_accounting: bool) -> Result<RunAccepted, ApiError> {
    let acceptance = match outcome {
        AcceptRunOutcome::Accepted(value) | AcceptRunOutcome::Replayed(value) => value,
        AcceptRunOutcome::NotFound => {
            return Err(ApiError::not_found("The session or run was not found."));
        }
        AcceptRunOutcome::IdempotencyConflict => {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                ErrorCode::IdempotencyConflict,
                "The idempotency key was already used with a different request.",
            ));
        }
        AcceptRunOutcome::SessionBusy => {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                ErrorCode::SessionBusy,
                "The session already has an active run.",
            ));
        }
        AcceptRunOutcome::UnsupportedLimit(field) => {
            let field = match field {
                LimitField::InputWaitMs => "inputWaitMs",
                LimitField::DeadlineMs => "deadlineMs",
                LimitField::MaxOutputTokens => "maxOutputTokens",
            };
            return Err(ApiError::unsupported(format!(
                "The profile cannot enforce {field}."
            )));
        }
        AcceptRunOutcome::PolicyRefused(refusal) => return Err(refusal.into()),
        AcceptRunOutcome::GatewayUnavailable => {
            return Err(ApiError::unsupported(
                "The application has no tool gateway registered.",
            ));
        }
        AcceptRunOutcome::McpServerRefused(refusal) => return Err(mcp_refusal(refusal)),
        AcceptRunOutcome::SkillRefused(refusal) => return Err(skill_refusal(&refusal)),
        AcceptRunOutcome::UnsupportedFeature(feature) => {
            return Err(ApiError::unsupported_feature(feature));
        }
        AcceptRunOutcome::CapacityExceeded(limit) => {
            let message = match limit {
                CapacityLimit::Application => {
                    "The application has reached its limit of waiting runs."
                }
                CapacityLimit::Tenant => "The tenant has reached its limit of waiting runs.",
            };
            return Err(ApiError::retry(ErrorCode::CapacityExceeded, message, 5));
        }
        AcceptRunOutcome::QuotaExceeded {
            retry_after_seconds,
        } => {
            return Err(ApiError::retry(
                ErrorCode::QuotaExceeded,
                "The application has used up its run quota for the current window.",
                i64::from(retry_after_seconds),
            ));
        }
        AcceptRunOutcome::AllowanceExhausted {
            resets_at,
            retry_after_seconds,
        } => {
            return Err(if include_accounting {
                ApiError::allowance_exhausted(resources::timestamp(resets_at), retry_after_seconds)
            } else {
                ApiError::retry(
                    ErrorCode::QuotaExceeded,
                    "The workspace allowance is used up.",
                    retry_after_seconds,
                )
            });
        }
    };
    let run = acceptance.run;
    Ok(RunAccepted {
        run_id: run.id,
        session_id: run.session_id,
        profile_id: run.profile_id,
        profile_revision: run.profile_revision,
        status: run.status,
        receipt: acceptance.receipt.map(resources::receipt).transpose()?,
    })
}

pub(crate) async fn get_run(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(run_id): ResourceId,
) -> Result<Json<RunResponse>, ApiError> {
    let record = find_run(&pool, scope.as_store_scope(), RunId(run_id))
        .await?
        .ok_or_else(run_not_found)?;
    Ok(Json(resources::run(record)?))
}

pub(crate) async fn by_key(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(session_id): ResourceId,
    headers: HeaderMap,
) -> Result<Json<RunResponse>, ApiError> {
    let key = idempotency_key(&headers)?;
    let record =
        find_run_by_idempotency_key(&pool, scope.as_store_scope(), SessionId(session_id), key)
            .await?
            .ok_or_else(run_not_found)?;
    Ok(Json(resources::run(record)?))
}

pub(crate) async fn send_message(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
    mut request: Request,
) -> Result<(StatusCode, Json<patina_contracts::v1::RunMessageReceipt>), ApiError> {
    use patina_store::run_messages::{EnqueueOutcome, enqueue};
    let body = decode(&mut request)?;
    let key = idempotency_key(request.headers())?;
    match enqueue(&pool, scope.as_store_scope(), RunId(id), key, &body).await? {
        EnqueueOutcome::Accepted(receipt) => Ok((StatusCode::ACCEPTED, Json(receipt))),
        EnqueueOutcome::Replayed(receipt) => Ok((StatusCode::OK, Json(receipt))),
        EnqueueOutcome::NotFound => Err(run_not_found()),
        EnqueueOutcome::InvalidText => Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::InvalidRequest,
            "Supply nonblank text of at most 8192 UTF-8 bytes without NUL.",
        )),
        EnqueueOutcome::IdempotencyConflict => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::IdempotencyConflict,
            "The idempotency key was already used with different text.",
        )),
        EnqueueOutcome::Closed => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The run is not accepting messages.",
        )),
        EnqueueOutcome::Full => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The run has too many pending messages.",
        )),
    }
}

pub(crate) async fn cancel(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(run_id): ResourceId,
) -> Result<(StatusCode, Json<RunResponse>), ApiError> {
    let record = request_run_cancel(&pool, scope.as_store_scope(), RunId(run_id))
        .await?
        .ok_or_else(run_not_found)?;
    Ok((StatusCode::ACCEPTED, Json(resources::run(record)?)))
}

pub(crate) async fn reconcile(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(session_id): ResourceId,
    mut request: Request,
) -> Result<NoStore<Json<Reconciliation>>, ApiError> {
    let key = idempotency_key(request.headers())?.to_owned();
    let request: ReconcileSubmissionRequest = decode(&mut request)?;
    let digest = SubmissionDigest {
        version: request.digest.version.as_str(),
        value: &request.digest.bytes()?,
    };
    let outcome = reconcile_submission(
        &pool,
        scope.as_store_scope(),
        SessionId(session_id),
        &key,
        digest,
    )
    .await?;
    let response = match outcome {
        ReconcileSubmissionOutcome::Accepted(record) => {
            let snapshot = if let Some(run) = record.run {
                let events = SubmissionEvents {
                    last_event_seq: run.last_event_seq,
                    available: run.events_purged_at.is_none() && run.last_event_seq > 0,
                };
                Some(Box::new(SubmissionSnapshot {
                    run: resources::run(run)?,
                    events,
                }))
            } else {
                None
            };
            Reconciliation::Accepted {
                receipt: resources::receipt(record.receipt)?,
                snapshot,
            }
        }
        ReconcileSubmissionOutcome::Absent => Reconciliation::Absent,
        ReconcileSubmissionOutcome::Conflict => Reconciliation::Conflict,
        ReconcileSubmissionOutcome::Unresolved => Reconciliation::Unresolved,
    };
    Ok(no_store(Json(response)))
}

pub(crate) async fn accounting(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(run_id): ResourceId,
) -> Result<NoStore<Json<RunAccounting>>, ApiError> {
    let record = find_run_accounting(&pool, scope.as_store_scope(), RunId(run_id))
        .await?
        .ok_or_else(|| ApiError::not_found("Run accounting was not found."))?;
    Ok(no_store(Json(resources::accounting(record)?)))
}

pub(crate) fn run_not_found() -> ApiError {
    ApiError::not_found("The run was not found.")
}
pub(crate) mod gateway_grant;

fn skill_refusal(refusal: &PinRefusal) -> ApiError {
    match refusal {
        PinRefusal::Unknown(_) => ApiError::not_found("A skill in skills was not found."),
        PinRefusal::TooMany => ApiError::validation("skills"),
    }
}

fn mcp_refusal(refusal: SelectionRefusal) -> ApiError {
    match refusal {
        SelectionRefusal::NotFound => {
            ApiError::not_found("An MCP server in mcpServers was not found.")
        }
        SelectionRefusal::Disabled => {
            ApiError::unsupported("An MCP server in mcpServers is disabled.")
        }
        SelectionRefusal::AuthMode => ApiError::unsupported(
            "An MCP server in mcpServers does not accept the requested authMode.",
        ),
        SelectionRefusal::Expired => ApiError::validation("mcpServers"),
        SelectionRefusal::ConnectionNotFound => {
            ApiError::not_found("An MCP connection in mcpServers was not found.")
        }
        SelectionRefusal::ConnectionInactive => ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "An MCP connection in mcpServers needs the end user to authorize it again.",
        ),
        SelectionRefusal::NoSealingKey => {
            ApiError::unsupported("External MCP servers are not configured.")
        }
        SelectionRefusal::BoxNetwork => ApiError::unsupported(
            "External MCP servers are not available to a sandbox with named network hosts.",
        ),
    }
}
