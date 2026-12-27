use crate::plans::{admin_detail, admin_list, admin_preview, admin_receipt};
use std::{borrow::Cow, collections::HashMap};

use axum::{
    Extension, Json,
    extract::{Path, RawQuery, Request, State},
    http::StatusCode,
    response::IntoResponse,
};
use chrono::DateTime;
use patina_contracts::{
    ApplicationId, ProfileId, RunId, SessionId,
    admin::{
        ADMIN_RUNS_PAGE_DEFAULT, ADMIN_RUNS_PAGE_MAX, AdminRun, AdminRunCredential, AdminRunDetail,
        AdminRunEventPage, AdminRunSort, CapacityCredentialKind, ListAdminProblemsQuery,
        ListAdminProblemsResponse, ListAdminRunsQuery, ListAdminRunsResponse, ModelCallUsage,
        valid_name,
    },
    v1::{
        AnswerRunInputRequest, ResumeRunRequest, RunInputDetail, RunInputReceipt, Usage,
        js_whitespace,
    },
};
use patina_store::{
    admin::runs::{self, OperatorRun, OperatorRunDetail},
    events::{EventAccess, list_run_events_with_access},
    run_control,
    sessions::ActorScope,
};
use sqlx::PgPool;

use super::Source;
use crate::{
    NoStore,
    error::ApiError,
    events::{admin_events, cursor_expired, cursor_number, operator_event, operator_progress},
    extract::{ResourceId, decode, parse_body},
    no_store,
    resources::timestamp,
    runs::{inputs, run_not_found},
};

admin_routes! {
    () {
        post "/applications/{application_id}/executions/{root_id}/resume" => resume_execution;
        get "/applications/{application_id}/executions/{root_id}" => tree;
        post "/applications/{application_id}/executions/{root_id}/plans/{plan_id}/publication/preview" => admin_preview;
        get "/applications/{application_id}/executions/{root_id}/plans/{plan_id}/publications/{receipt_id}" => admin_receipt;
        get "/applications/{application_id}/executions/{root_id}/plans" => admin_list;
        get "/applications/{application_id}/executions/{root_id}/plans/{plan_id}" => admin_detail;
        get "/problems" => problems;
        get "/runs" => list;
        get "/runs/{run_id}" => detail;
        get "/runs/{run_id}/inputs/{input_id}" => get_input;
        post "/runs/{run_id}/inputs/{input_id}" => answer_input;
        get "/runs/{run_id}/events" => admin_events;
        get "/runs/{run_id}/events/page" => events_page;
        post "/runs/{run_id}/resume" => resume;
        post "/runs/{run_id}/cancel" => cancel;
    }
}

async fn problems(
    State(pool): State<PgPool>,
    RawQuery(query): RawQuery,
) -> Result<impl IntoResponse, ApiError> {
    let mut fields = query_fields(query.as_deref());
    let mut invalid = Vec::new();
    let application_id = parse_field(&mut fields, &mut invalid, "applicationId", |value| {
        ResourceId::parse(value).ok().map(|id| ApplicationId(id.0))
    });
    let category = parse_field(&mut fields, &mut invalid, "category", |value| {
        serde_json::from_value(value.into()).ok()
    });
    let created_from = parse_field(&mut fields, &mut invalid, "createdFrom", parse_timestamp);
    let created_to = parse_field(&mut fields, &mut invalid, "createdTo", parse_timestamp);
    if matches!((created_from, created_to), (Some(from),Some(to)) if from >= to) {
        invalid.push("createdTo");
    }
    let before = parse_field(&mut fields, &mut invalid, "before", |value| {
        let (micros, id) = value.split_once('.')?;
        Some((
            DateTime::from_timestamp_micros(micros.parse().ok()?)?,
            ResourceId::parse(id).ok()?.0,
        ))
    });
    let limit = parse_field(&mut fields, &mut invalid, "limit", page_limit)
        .unwrap_or(ADMIN_RUNS_PAGE_DEFAULT);
    validate_fields(&fields, invalid)?;
    let mut rows = patina_store::admin::problems::list(
        &pool,
        ListAdminProblemsQuery {
            application_id,
            category,
            created_from,
            created_to,
            before,
            limit,
        },
    )
    .await?;
    let next_before = if rows.len() > usize::from(limit) {
        rows.pop();
        rows.last()
            .map(|row| format!("{}.{}", row.last_seen.timestamp_micros(), row.report_id))
    } else {
        None
    };
    Ok(no_store(Json(ListAdminProblemsResponse {
        problems: rows.into_iter().map(Into::into).collect(),
        next_before,
    })))
}

async fn list(
    Extension(source): Extension<Source>,
    State(pool): State<PgPool>,
    RawQuery(query): RawQuery,
) -> Result<impl IntoResponse, ApiError> {
    let query = parse_query(query.as_deref())?;
    let limit = query.limit;
    let paginated = query.sort == AdminRunSort::Newest;
    let mut runs = runs::list_runs(&pool, query, i32::from(limit) + i32::from(paginated)).await?;
    let next_before = if runs.len() > usize::from(limit) {
        runs.pop();
        runs.last().map(|run| run.id)
    } else {
        None
    };
    Ok(no_store(Json(ListAdminRunsResponse {
        runs: runs
            .into_iter()
            .map(|run| to_admin_run(run, source))
            .collect(),
        next_before,
    })))
}

async fn detail(
    State(pool): State<PgPool>,
    ResourceId(run_id): ResourceId,
) -> Result<impl IntoResponse, ApiError> {
    let run = runs::find_run_detail(&pool, RunId(run_id))
        .await?
        .ok_or_else(run_not_found)?;
    let mut detail = to_admin_run_detail(run);
    let app = detail.run.application_id;
    detail.ledger = patina_store::ledger::resource_snapshot(
        &pool,
        patina_store::ledger::Reader::Operator(app),
        run_id,
        None,
    )
    .await?;
    if detail.ledger.is_some() {
        detail.authority = patina_store::ledger::evidence(&pool, app, run_id).await?;
        detail.charges = patina_store::ledger::charges(&pool, app, run_id).await?;
    }
    Ok(no_store(Json(detail)))
}

async fn events_page(
    State(pool): State<PgPool>,
    ResourceId(run_id): ResourceId,
    RawQuery(query): RawQuery,
) -> Result<impl IntoResponse, ApiError> {
    let mut fields = query_fields(query.as_deref());
    let mut invalid = Vec::new();
    let after = parse_field(&mut fields, &mut invalid, "after", cursor_number).unwrap_or(0);
    let limit = parse_field(&mut fields, &mut invalid, "limit", page_limit)
        .unwrap_or(ADMIN_RUNS_PAGE_DEFAULT);
    validate_fields(&fields, invalid)?;

    let run_id = RunId(run_id);
    let progress = operator_progress(&pool, run_id).await?;
    if progress.events_purged && after < progress.last_event_seq {
        return Err(cursor_expired());
    }
    let mut events = list_run_events_with_access(
        &pool,
        progress.application_id,
        EventAccess::Operator,
        run_id,
        after,
        i64::from(limit) + 1,
    )
    .await?;
    // Retention can remove the ledger between the progress and page reads.
    if events.is_empty()
        && after < progress.last_event_seq
        && operator_progress(&pool, run_id).await?.events_purged
    {
        return Err(cursor_expired());
    }
    let next_after = if events.len() > usize::from(limit) {
        events.pop();
        events.last().map(|event| event.seq)
    } else {
        None
    };
    let mut events: Vec<_> = events.into_iter().map(operator_event).collect();
    if let (Some(first), Some(last)) = (events.first(), events.last()) {
        let diagnostics =
            run_control::diagnostics(&pool, progress.application_id, run_id, first.seq, last.seq)
                .await?;
        for diagnostic in diagnostics {
            if let Some(event) = events
                .iter_mut()
                .find(|event| event.seq == diagnostic.event_seq)
                && let Some(payload) = event.payload.as_object_mut()
                && let Some(controls) = payload
                    .entry("agentControls")
                    .or_insert_with(|| serde_json::json!([]))
                    .as_array_mut()
            {
                controls.push(serde_json::json!({
                    "reason": diagnostic.kind,
                    "boundary": diagnostic.boundary,
                    "evidence": diagnostic.evidence.map(|value| value.0),
                }));
            }
        }
    }
    Ok(no_store(Json(AdminRunEventPage { events, next_after })))
}

fn run_scope(run: &OperatorRun) -> ActorScope<'_> {
    ActorScope {
        application_id: run.application_id,
        tenant_id: &run.tenant_id,
        actor_id: &run.actor_id,
    }
}

async fn input_owner(pool: &PgPool, id: RunId) -> Result<OperatorRun, ApiError> {
    runs::find_run_detail(pool, id)
        .await?
        .map(|detail| detail.run)
        .ok_or_else(inputs::not_found)
}

async fn get_input(
    State(pool): State<PgPool>,
    Path((run, input)): Path<(String, String)>,
) -> NoStore<Result<Json<RunInputDetail>, ApiError>> {
    no_store(
        async {
            let (run, input) = inputs::ids(&run, &input)?;
            let owner = input_owner(&pool, run).await?;
            inputs::get_scoped(&pool, run_scope(&owner), run, input).await
        }
        .await,
    )
}

async fn answer_input(
    State(pool): State<PgPool>,
    Path((run, input)): Path<(String, String)>,
    request: Request,
) -> NoStore<Result<Json<RunInputReceipt>, ApiError>> {
    no_store(
        async {
            let (run, input) = inputs::ids(&run, &input)?;
            let answer = decode::<AnswerRunInputRequest>(&mut parse_body(request).await?)?;
            let owner = input_owner(&pool, run).await?;
            if matches!(
                answer,
                AnswerRunInputRequest::Approve | AnswerRunInputRequest::ApproveAlways
            ) && inputs::get_scoped(&pool, run_scope(&owner), run, input)
                .await?
                .0
                .application_only
                == Some(true)
            {
                return Err(ApiError::forbidden(
                    "Only the owning application can approve this write.",
                ));
            }
            inputs::answer_scoped(&pool, run_scope(&owner), run, input, &answer).await
        }
        .await,
    )
}

async fn resume(
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
    headers: axum::http::HeaderMap,
    body: Result<Json<ResumeRunRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let key = crate::extract::idempotency_key(&headers)?;
    let Json(body) = body?;
    let run = runs::find_run_detail(&pool, RunId(id))
        .await?
        .ok_or_else(run_not_found)?
        .run;
    let (status, receipt) = crate::runs::resume_scoped(
        &pool,
        run_scope(&run),
        run.id,
        key,
        body,
        patina_store::limit_waits::Authority::Operator,
    )
    .await?;
    Ok((status, no_store(receipt)))
}

async fn cancel(
    Extension(source): Extension<Source>,
    State(pool): State<PgPool>,
    ResourceId(run_id): ResourceId,
) -> Result<impl IntoResponse, ApiError> {
    let run = runs::request_run_cancel(&pool, RunId(run_id))
        .await?
        .ok_or_else(run_not_found)?;
    tracing::info!(application_id = %run.application_id.0, %run_id, "requested run cancellation");
    Ok((
        StatusCode::ACCEPTED,
        no_store(Json(to_admin_run(run, source))),
    ))
}

fn parse_query(query: Option<&str>) -> Result<ListAdminRunsQuery, ApiError> {
    let mut fields = query_fields(query);
    let mut invalid = Vec::new();
    let application_id = parse_field(&mut fields, &mut invalid, "applicationId", |value| {
        ResourceId::parse(value).ok().map(|id| ApplicationId(id.0))
    });
    let experiment_variant_id =
        parse_field(&mut fields, &mut invalid, "experimentVariantId", |value| {
            patina_contracts::v1::valid_run_feature(value).then(|| value.to_owned())
        });
    let status = parse_field(&mut fields, &mut invalid, "status", |value| {
        serde_json::from_value(value.into()).ok()
    });
    let before = parse_field(&mut fields, &mut invalid, "before", |value| {
        ResourceId::parse(value).ok().map(|id| RunId(id.0))
    });
    let after = parse_field(&mut fields, &mut invalid, "after", |value| {
        ResourceId::parse(value).ok().map(|id| RunId(id.0))
    });
    let sort = parse_field(&mut fields, &mut invalid, "sort", |value| {
        serde_json::from_value(value.into()).ok()
    })
    .unwrap_or_default();
    if sort == AdminRunSort::Cost {
        invalid.extend(before.map(|_| "before"));
        invalid.extend(after.map(|_| "after"));
    }
    let session_id = parse_field(&mut fields, &mut invalid, "sessionId", |value| {
        ResourceId::parse(value).ok().map(|id| SessionId(id.0))
    });
    let profile_id = parse_field(&mut fields, &mut invalid, "profileId", |value| {
        valid_name(value).then(|| ProfileId(value.to_owned()))
    });
    let model = parse_field(&mut fields, &mut invalid, "model", |value| {
        (!value.is_empty()).then(|| value.to_owned())
    });
    let created_from = parse_field(&mut fields, &mut invalid, "createdFrom", parse_timestamp);
    let created_to = parse_field(&mut fields, &mut invalid, "createdTo", parse_timestamp);
    let limit = parse_field(&mut fields, &mut invalid, "limit", page_limit)
        .unwrap_or(ADMIN_RUNS_PAGE_DEFAULT);
    validate_fields(&fields, invalid)?;
    Ok(ListAdminRunsQuery {
        experiment_variant_id,
        application_id,
        status,
        before,
        after,
        session_id,
        profile_id,
        model,
        created_from,
        created_to,
        sort,
        limit,
    })
}

fn parse_timestamp(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    DateTime::parse_from_rfc3339(value).ok().map(Into::into)
}

fn query_fields(query: Option<&str>) -> HashMap<Cow<'_, str>, Option<Cow<'_, str>>> {
    let mut fields = HashMap::new();
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        fields
            .entry(key)
            .and_modify(|value| *value = None)
            .or_insert(Some(value));
    }
    fields
}

fn validate_fields(
    fields: &HashMap<Cow<'_, str>, Option<Cow<'_, str>>>,
    mut invalid: Vec<&'static str>,
) -> Result<(), ApiError> {
    if !fields.is_empty() {
        invalid.push("request");
    }
    if !invalid.is_empty() {
        return Err(ApiError::validation(&invalid.join(", ")));
    }
    Ok(())
}

fn parse_field<T>(
    fields: &mut HashMap<Cow<'_, str>, Option<Cow<'_, str>>>,
    invalid: &mut Vec<&'static str>,
    name: &'static str,
    parse: impl FnOnce(&str) -> Option<T>,
) -> Option<T> {
    let value = fields.remove(name)?;
    let parsed = value.as_deref().and_then(parse);
    if parsed.is_none() {
        invalid.push(name);
    }
    parsed
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "The bounds and integer check guarantee a lossless conversion"
)]
fn page_limit(value: &str) -> Option<u8> {
    let value = value.trim_matches(js_whitespace);
    let number = match value.as_bytes() {
        [b'0', b'x' | b'X', ..] => radix_limit(&value[2..], 16),
        [b'0', b'o' | b'O', ..] => radix_limit(&value[2..], 8),
        [b'0', b'b' | b'B', ..] => radix_limit(&value[2..], 2),
        _ => value.parse::<f64>().ok(),
    };
    number
        .filter(|number| (1.0..=f64::from(ADMIN_RUNS_PAGE_MAX)).contains(number))
        .filter(|number| number.fract() == 0.0)
        .map(|number| number as u8)
}

fn radix_limit(value: &str, radix: u32) -> Option<f64> {
    if value.starts_with('+') {
        return None;
    }
    u8::from_str_radix(value, radix).ok().map(f64::from)
}

fn to_admin_run(run: OperatorRun, source: Source) -> AdminRun {
    AdminRun {
        execution_policy_version: run.execution_policy_version,
        experiment_variant_id: run.experiment_variant_id,
        id: run.id,
        application_id: run.application_id,
        session_id: run.session_id,
        tenant_id: run.tenant_id,
        actor_id: run.actor_id,
        profile_id: run.profile_id.map(patina_contracts::ProfileId),
        profile_revision: run.profile_revision,
        credential: run_credential(run.credential_ref.as_deref()),
        status: run.status,
        model: run.model,
        deadline_ms: run.deadline_ms,
        deadline_at: run.execution_deadline_at.map(timestamp),
        failure_code: run.failure_code,
        failure_message: run.failure_message.filter(|_| source == Source::Panel),
        attempts_count: run.attempts_count,
        total_cost_usd: run.total_cost_usd,
        total_tokens: run
            .total_input_tokens
            .zip(run.total_output_tokens)
            .and_then(|(input, output)| input.checked_add(output)),
        duration_ms: run.duration_ms,
        attention: run.attention.filter(|_| source == Source::Panel),
        wait_reason: (run.status == patina_contracts::RunStatus::Waiting).then(|| {
            if run.limit_wait.is_some() {
                patina_contracts::v1::WaitReason::Limit
            } else if let Some(reason) = run.coordination_wait {
                reason.0
            } else if run.waiting_for_box {
                patina_contracts::v1::WaitReason::Box
            } else if run
                .pending_inputs
                .iter()
                .all(|input| input.origin.is_some())
            {
                patina_contracts::v1::WaitReason::McpTask
            } else {
                patina_contracts::v1::WaitReason::Input
            }
        }),
        waiting_workflow_id: run.waiting_workflow_id.map(patina_contracts::WorkflowId),
        limit: run.limit_wait.map(|v| v.0),
        pending_inputs: run.pending_inputs.0,
        usage: Usage {
            input_tokens: run.input_tokens,
            output_tokens: run.output_tokens,
            observation: run.usage_observation.map(|observation| observation.0),
        },
        created_at: timestamp(run.created_at),
        updated_at: timestamp(run.updated_at),
        started_at: run.started_at.map(timestamp),
        finished_at: run.finished_at.map(timestamp),
        cancel_requested_at: run.cancel_requested_at.map(timestamp),
    }
}

fn run_credential(reference: Option<&str>) -> Option<AdminRunCredential> {
    let (kind, name) = reference?.split_once(':')?;
    CapacityCredentialKind::parse(kind)
        .filter(|_| valid_name(name))
        .map(|kind| AdminRunCredential {
            kind,
            name: name.to_owned(),
        })
}

fn to_admin_run_detail(detail: OperatorRunDetail) -> AdminRunDetail {
    let token_totals = ModelCallUsage {
        input_tokens: detail.run.total_input_tokens,
        output_tokens: detail.run.total_output_tokens,
        cache_read_tokens: detail.cache_read_tokens,
        cache_write_tokens: detail.cache_write_tokens,
        reasoning_tokens: detail.reasoning_tokens,
    };
    AdminRunDetail {
        unavailable_tools: detail.unavailable_tools.map(|tools| tools.0),
        workflow_step: detail.workflow_step.map(|step| step.0),
        ledger: None,
        authority: None,
        charges: vec![],
        run: to_admin_run(detail.run, Source::Panel),
        provider_detail: detail.provider_detail.map(|detail| detail.0),
        application_name: detail.application_name,
        snapshot_id: detail.snapshot_id,
        team: detail.team.map(|t| t.0),
        agent: detail.agent_identity.map(|v| v.0),
        attention_at: detail.attention_at.map(timestamp),
        attempts: detail.attempts.0,
        last_event_seq: detail.last_event_seq,
        last_event_type: detail.last_event_type,
        last_event_at: detail.last_event_at.map(timestamp),
        events_purged: detail.events_purged,
        token_totals,
        input: detail.input,
        instructions: detail.instructions,
        result: detail.result,
        workspace_drops: detail.workspace_drops.map(|report| report.0),
    }
}

async fn tree(
    State(pool): State<PgPool>,
    path: Result<axum::extract::Path<(String, String)>, axum::extract::rejection::PathRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let axum::extract::Path((app, root)) = path?;
    let access =
        patina_store::evidence::Access::Operator(ApplicationId(ResourceId::parse(&app)?.0));
    let trace = patina_store::evidence::tree(&pool, access, ResourceId::parse(&root)?.0)
        .await?
        .ok_or_else(|| ApiError::not_found("The execution was not found."))?;
    Ok(no_store(Json(trace)))
}

async fn resume_execution(
    State(pool): State<PgPool>,
    path: Result<axum::extract::Path<(String, String)>, axum::extract::rejection::PathRejection>,
    headers: axum::http::HeaderMap,
    body: Result<
        Json<patina_contracts::v1::ResumeRunRequest>,
        axum::extract::rejection::JsonRejection,
    >,
) -> Result<impl IntoResponse, ApiError> {
    let axum::extract::Path((app, root)) = path?;
    let application_id = ApplicationId(ResourceId::parse(&app)?.0);
    let id = ResourceId::parse(&root)?.0;
    let Json(body) = body?;
    let key = crate::extract::idempotency_key(&headers)?;
    let (tenant, actor) = patina_store::limit_waits::execution_owner(&pool, application_id, id)
        .await?
        .ok_or_else(|| ApiError::not_found("The execution was not found."))?;
    let scope = patina_store::sessions::ActorScope {
        application_id,
        tenant_id: &tenant,
        actor_id: &actor,
    };
    let result = patina_store::limit_waits::resume_execution(
        &pool,
        scope,
        id,
        key,
        body,
        patina_store::limit_waits::Authority::Operator,
    )
    .await?;
    crate::runs::execution_receipt(id, &result)
}
