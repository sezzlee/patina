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
        Reconciliation, RunAccepted, RunLimits, RunResponse, SubmissionEvents, SubmissionSnapshot,
        SubmitRunRequest,
    },
};
use patina_store::{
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
use patina_tools::mcp::user_catalog::Refusal;
use sqlx::PgPool;

use crate::{
    NoStore,
    error::ApiError,
    extract::{ResourceId, Scope, decode, idempotency_key, query_flag},
    gateway_discovery::GatewayDiscoveries,
    no_store,
    profiles::limit_enforcement,
    resources,
};

#[expect(
    clippy::too_many_lines,
    reason = "Keep session pin, narrowed options and idempotent admission together."
)]
pub(crate) async fn submit(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(session_id): ResourceId,
    axum::Extension(wakeups): axum::Extension<crate::events::StreamWakeups>,
    axum::Extension(discoveries): axum::Extension<GatewayDiscoveries>,
    mut request: Request,
) -> Result<axum::response::Response, ApiError> {
    use axum::response::IntoResponse as _;

    let key = idempotency_key(request.headers())?.to_owned();
    let include_receipt = query_flag(request.uri().query(), "includeReceipt");
    let wait = wait_seconds(request.uri().query())?;
    let mut request: SubmitRunRequest = decode(&mut request)?;
    request.validate()?;

    let session_id = SessionId(session_id);
    let scope = scope.as_store_scope();
    let session = find_session(&pool, scope, session_id)
        .await?
        .ok_or_else(|| ApiError::not_found("The session was not found."))?;
    let revision = &session.revision;
    // An agent ceiling must not hide an invalid submitted deadline.
    if revision.deadline_ms.is_none()
        && request
            .limits
            .and_then(|l| l.deadline_ms)
            .is_some_and(|ms| i32::try_from(ms.get()).is_err())
    {
        return Err(ApiError::validation("limits.deadlineMs"));
    }
    // Receipts cover the submitted body, before intersecting with session limits.
    let digest = request.digest(&revision.profile_id, revision.revision)?;
    let agent = session
        .session
        .agent_body
        .map(serde_json::from_value::<patina_contracts::v1::AgentDefinition>)
        .transpose()?;
    let effort = agent.as_ref().and_then(|a| a.reasoning_effort);
    let instructions = agent
        .as_ref()
        .map(patina_contracts::v1::AgentDefinition::effective_instructions)
        .transpose()?
        .flatten();
    if let Some(a) = &agent {
        if let Some(ceiling) = a.limits {
            request.limits = Some(request.limits.unwrap_or_default().narrowed(ceiling));
        }
        if let Some(schema) = &a.output_schema {
            if request.output_schema.as_ref().is_some_and(|s| s != schema) {
                return Err(ApiError::validation("outputSchema"));
            }
            request.output_schema = Some(schema.clone());
        }
        if let Some(allowed) = a.tools.as_ref().and_then(|t| t.external.as_ref())
            && request
                .mcp_servers
                .iter()
                .flatten()
                .any(|s| !allowed.contains(&s.server_id))
        {
            return Err(ApiError::not_found("Server unavailable."));
        }
        request.tools = a.narrow_tools(request.tools);
    }
    let limits = effective_limits(revision, request.limits)?;
    let model = model_override(revision, agent.as_ref().and_then(|a| a.model.as_deref()))?;
    if !allows_reasoning_effort(
        &revision.settings,
        effective_model(&revision.settings, model),
        effort.map(patina_contracts::v1::ReasoningEffort::as_str),
    ) {
        return Err(ApiError::unsupported(
            "The profile revision does not allow this reasoningEffort.",
        ));
    }
    let capabilities: Capabilities = serde_json::from_value(revision.capabilities.clone())?;
    check_capabilities(&request, &capabilities, revision)?;
    let weight = request.weight.map_or(1, PositiveInt::get);
    let input = serde_json::to_value(request.input)?;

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
            resource_limits: request.resource_limits,
            context: request.context.as_deref(),
            max_total_input_wait_ms: request
                .limits
                .and_then(|limits| limits.max_total_input_wait_ms),
            input_wait_ms: request
                .limits
                .and_then(|limits| limits.input_wait_ms)
                .map(|value| i32::try_from(value.get()).unwrap_or(i32::MAX)),
            experiment_variant_id: request.experiment_variant_id.as_deref(),
            feature: request.feature.as_deref(),
            tags: tags.as_ref(),
            reasoning_effort: effort,
            tools: request.tools.as_ref(),
        },
    };
    let requested = RequestedTools {
        listed: None,
        require_gateway_tools: request.require_gateway_tools.unwrap_or(false),
        gateway: request.tool_gateway.as_ref(),
        mcp_servers: request.mcp_servers.as_deref().unwrap_or_default(),
        skills: request.skills.as_deref(),
    };
    let mut outcome = accept_run_with_tools(&pool, &admission, requested).await?;
    if let (AcceptRunOutcome::GatewayDiscoveryRequired, Some(grant)) = (&outcome, requested.gateway)
    {
        discoveries
            .refresh(&pool, scope.application_id, grant)
            .await?;
        outcome = accept_run_with_tools(&pool, &admission, requested).await?;
    }
    if let Some(grant) = requested.gateway
        && let AcceptRunOutcome::CatalogRequired(pending) = outcome
    {
        let listed = pending
            .list(&discoveries.user_catalogs, grant)
            .await
            .map_err(crate::gateway_discovery::catalog_error)?;
        outcome = accept_run_with_tools(
            &pool,
            &admission,
            RequestedTools {
                listed: Some(&listed),
                ..requested
            },
        )
        .await?;
    }
    let accepted = accepted(&pool, scope, outcome).await?;
    if let Some(wait) = wait
        && let Some(record) = wait_for_run(&pool, scope, accepted.run_id, &wakeups, wait).await?
    {
        return Ok((
            StatusCode::OK,
            Json(resources::run(&pool, scope, record).await?),
        )
            .into_response());
    }
    Ok((StatusCode::ACCEPTED, Json(accepted)).into_response())
}

async fn wait_for_run(
    pool: &PgPool,
    scope: patina_store::sessions::ActorScope<'_>,
    id: RunId,
    wakeups: &crate::events::StreamWakeups,
    wait: Duration,
) -> Result<Option<patina_store::runs::RunWithProfile>, ApiError> {
    if tokio::time::timeout(
        wait,
        crate::events::wait_for_terminal(pool, scope.application_id, id, wakeups),
    )
    .await
    .ok()
    .transpose()?
        == Some(true)
    {
        return Ok(find_run(pool, scope, id).await?);
    }
    Ok(None)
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
    revision: &ProfileRevision,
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
    if request.output_schema.is_some() && !revision.supports_structured_output() {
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
    deadline_ms: Option<i32>,
    max_output_tokens: i32,
    unsupported: Option<LimitField>,
}

fn effective_limits(
    revision: &ProfileRevision,
    requested: Option<RunLimits>,
) -> Result<EffectiveLimits, ApiError> {
    fn narrowed(default: i32, requested: Option<PositiveInt>) -> i32 {
        requested
            .and_then(|n| i32::try_from(n.get()).ok())
            .map_or(default, |n| default.min(n))
    }
    let requested = requested.unwrap_or_default();
    let deadline_ms = match revision.deadline_ms {
        Some(limit) => Some(narrowed(limit, requested.deadline_ms)),
        None => requested
            .deadline_ms
            .map(|value| i32::try_from(value.get()))
            .transpose()
            .map_err(|_| ApiError::validation("limits.deadlineMs"))?,
    };
    let max_output_tokens = narrowed(revision.max_output_tokens, requested.max_output_tokens);
    let credential = revision.credential_ref.as_deref();
    let enforcement = limit_enforcement(&revision.adapter, credential);
    let unsupported = if !revision.supports_output_limit(requested.max_output_tokens) {
        Some(LimitField::MaxOutputTokens)
    } else if deadline_ms != revision.deadline_ms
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
    Ok(EffectiveLimits {
        deadline_ms,
        max_output_tokens,
        unsupported,
    })
}

async fn accepted(
    pool: &PgPool,
    scope: patina_store::sessions::ActorScope<'_>,
    outcome: AcceptRunOutcome,
) -> Result<RunAccepted, ApiError> {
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
        AcceptRunOutcome::SessionBusy(run) => {
            return Err(ApiError::session_busy(
                run,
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
        AcceptRunOutcome::CatalogRefused(reason) => {
            return Err(crate::gateway_discovery::catalog_error(reason));
        }
        AcceptRunOutcome::CatalogRequired(_) => {
            return Err(crate::gateway_discovery::catalog_error(Refusal::Mismatch));
        }
        AcceptRunOutcome::GatewayUnavailable => {
            return Err(ApiError::unsupported(
                "The application has no tool gateway registered.",
            ));
        }
        AcceptRunOutcome::GatewayDiscoveryRequired => {
            return Err(crate::gateway_discovery::unavailable());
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
        AcceptRunOutcome::GatewayToolsUnavailable(tools) => {
            return Err(ApiError::gateway_tools_unavailable(tools));
        }
        AcceptRunOutcome::AuthorityExceeded => {
            return Err(ApiError::call(ErrorCode::AuthorityExceeded));
        }
        AcceptRunOutcome::ApplicationBudgetExhausted { resets_at } => {
            return Err(ApiError::budget_exhausted(
                resources::timestamp(resets_at),
                (resets_at - chrono::Utc::now()).num_seconds().max(1),
            ));
        }
    };
    let run = acceptance.run;
    let mut details = resources::ledger(pool, scope, &run).await?;
    Ok(RunAccepted {
        unavailable_tools: run.unavailable_tools.map(|tools| tools.0),
        execution_root_id: details.as_ref().map(|s| s.execution_root_id),
        execution_node_id: details.as_ref().map(|s| s.execution_node_id),
        effective_resource_limits: details.as_ref().map(|s| s.effective_resource_limits),
        exhaustion: details.as_mut().and_then(|s| s.exhaustion.take()),
        resources: details.map(|s| s.resources),
        execution_policy_version: run.execution_policy_version,
        experiment_variant_id: run.experiment_variant_id,
        run_id: run.id,
        session_id: run.session_id,
        profile_id: patina_contracts::ProfileId(run.profile_id.ok_or_else(ApiError::internal)?),
        profile_revision: run.profile_revision.ok_or_else(ApiError::internal)?,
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
    Ok(Json(
        resources::run(&pool, scope.as_store_scope(), record).await?,
    ))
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
    Ok(Json(
        resources::run(&pool, scope.as_store_scope(), record).await?,
    ))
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

pub(crate) async fn resume(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(id): ResourceId,
    mut request: Request,
) -> Result<(StatusCode, Json<patina_contracts::v1::ResumeRunReceipt>), ApiError> {
    let body = decode(&mut request)?;
    resume_scoped(
        &pool,
        scope.as_store_scope(),
        RunId(id),
        idempotency_key(request.headers())?,
        body,
        patina_store::limit_waits::Authority::Application,
    )
    .await
}

pub(crate) async fn resume_scoped(
    pool: &PgPool,
    scope: patina_store::sessions::ActorScope<'_>,
    id: RunId,
    key: &str,
    body: patina_contracts::v1::ResumeRunRequest,
    authority: patina_store::limit_waits::Authority,
) -> Result<(StatusCode, Json<patina_contracts::v1::ResumeRunReceipt>), ApiError> {
    let result =
        patina_store::limit_waits::resume_with_authority(pool, scope, id, key, body, authority)
            .await?;
    let (status, waiting_on_usd) = resume_result(&result, false)?;
    Ok((
        status,
        Json(patina_contracts::v1::ResumeRunReceipt {
            run_id: id,
            waiting_on_usd,
        }),
    ))
}

pub(crate) async fn resume_execution(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(root): ResourceId,
    mut request: Request,
) -> Result<
    (
        StatusCode,
        NoStore<Json<patina_contracts::v1::ResumeExecutionReceipt>>,
    ),
    ApiError,
> {
    let body = decode(&mut request)?;
    let result = patina_store::limit_waits::resume_execution(
        &pool,
        scope.as_store_scope(),
        root,
        idempotency_key(request.headers())?,
        body,
        patina_store::limit_waits::Authority::Application,
    )
    .await?;
    execution_receipt(root, &result)
}

pub(crate) fn execution_receipt(
    root: uuid::Uuid,
    result: &patina_store::limit_waits::Resume,
) -> Result<
    (
        StatusCode,
        NoStore<Json<patina_contracts::v1::ResumeExecutionReceipt>>,
    ),
    ApiError,
> {
    let (status, waiting_on_usd) = resume_result(result, true)?;
    Ok((
        status,
        no_store(Json(patina_contracts::v1::ResumeExecutionReceipt {
            execution_root_id: root,
            waiting_on_usd,
        })),
    ))
}

fn resume_result(
    result: &patina_store::limit_waits::Resume,
    execution: bool,
) -> Result<(StatusCode, Option<bool>), ApiError> {
    use patina_store::limit_waits::Resume;
    Ok(match result {
        Resume::Accepted => (StatusCode::ACCEPTED, None),
        Resume::Replayed => (StatusCode::OK, None),
        Resume::WaitingOnUsd { .. } => (StatusCode::OK, Some(true)),
        Resume::NotFound if execution => {
            return Err(ApiError::not_found("The execution was not found."));
        }
        Resume::NotFound => return Err(run_not_found()),
        Resume::OperatorRequired => {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                ErrorCode::Conflict,
                "Only an operator can resume a provider limit. Applications can raise the USD ceiling or add model calls.",
            ));
        }
        Resume::Conflict => {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                ErrorCode::Conflict,
                if execution {
                    "The execution is not waiting on a resumable limit."
                } else {
                    "The run is not waiting on a resumable limit."
                },
            ));
        }
        Resume::IdempotencyConflict => {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                ErrorCode::IdempotencyConflict,
                "The key was used with a different increase.",
            ));
        }
        Resume::InvalidDelta => {
            return Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                ErrorCode::InvalidRequest,
                "Supply a positive increase for the exhausted run limit.",
            ));
        }
    })
}

pub(crate) async fn cancel(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(run_id): ResourceId,
    axum::Extension(wakeups): axum::Extension<crate::events::StreamWakeups>,
    uri: axum::http::Uri,
) -> Result<(StatusCode, Json<RunResponse>), ApiError> {
    let wait = wait_seconds(uri.query())?;
    let scope = scope.as_store_scope();
    let id = RunId(run_id);
    let mut record = request_run_cancel(&pool, scope, id)
        .await?
        .ok_or_else(run_not_found)?;
    let mut status = StatusCode::ACCEPTED;
    if let Some(wait) = wait {
        if !crate::events::is_terminal(record.run.status) {
            if let Some(done) = wait_for_run(&pool, scope, id, &wakeups, wait).await? {
                record = done;
            } else {
                record = find_run(&pool, scope, id)
                    .await?
                    .ok_or_else(run_not_found)?;
            }
        }
        if crate::events::is_terminal(record.run.status) {
            status = StatusCode::OK;
        }
    }
    Ok((status, Json(resources::run(&pool, scope, record).await?)))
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
                    run: resources::run(&pool, scope.as_store_scope(), run).await?,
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
        SelectionRefusal::TooMany(limit) => ApiError::new(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidRequest,
            format!("mcpServers exceeds this application's maxRunMcpServers limit of {limit}."),
        ),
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

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ExecutionQuery {
    experiment_variant_id: String,
    after: Option<uuid::Uuid>,
}

pub(crate) async fn roots(
    State(pool): State<PgPool>,
    scope: Scope,
    query: Result<axum::extract::Query<ExecutionQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<NoStore<Json<patina_contracts::v1::ExecutionRoots>>, ApiError> {
    let axum::extract::Query(filter) = query?;
    if !patina_contracts::v1::valid_run_feature(&filter.experiment_variant_id) {
        return Err(ApiError::validation("experimentVariantId"));
    }
    Ok(no_store(Json(
        patina_store::evidence::roots(
            &pool,
            scope.as_store_scope(),
            &filter.experiment_variant_id,
            filter.after,
        )
        .await?,
    )))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ResourcesQuery {
    node_id: Option<uuid::Uuid>,
}
pub(crate) async fn execution_resources(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(root): ResourceId,
    query: Result<axum::extract::Query<ResourcesQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<NoStore<Json<patina_contracts::v1::ExecutionResources>>, ApiError> {
    let axum::extract::Query(filter) = query?;
    let result = patina_store::ledger::resource_snapshot(
        &pool,
        patina_store::ledger::Reader::Actor(scope.as_store_scope()),
        root,
        filter.node_id,
    )
    .await?
    .ok_or_else(|| ApiError::not_found("The execution was not found."))?;
    Ok(no_store(Json(result)))
}

pub(crate) async fn tree(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(root): ResourceId,
) -> Result<NoStore<Json<patina_contracts::v1::ExecutionTree>>, ApiError> {
    let access = patina_store::evidence::Access::Actor(scope.as_store_scope());
    let trace = patina_store::evidence::tree(&pool, access, root)
        .await?
        .ok_or_else(|| ApiError::not_found("The execution was not found."))?;
    Ok(no_store(Json(trace)))
}
