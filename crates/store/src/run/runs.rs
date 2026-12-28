// file-length-exemption: Admission, lookup and cancellation share the application and session scope of a run.
use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, RunId, RunStatus, SessionId, WorkflowId,
    v1::{ReasoningEffort, RunModelCallUsage, RunToolOverrides, UnavailableTool},
};
use serde_json::Value;
use sqlx::{FromRow, PgConnection, PgPool, Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

use crate::access::policy::{Envelope, refuse_policy};
use crate::database::rows::DbRunStatus;
use crate::gateway::external::{self, SelectionRefusal};
use crate::run::submissions::{SubmissionReceipt, acceptance_receipt};
use crate::session::sessions::{ActorScope, AdmissionLock, lock_application_for_admission};
use crate::{
    StoreError,
    access::policy::{PolicyRefusal, UnsupportedFeature},
};

pub const RUN_DISPATCH_TOPIC: &str = "run.dispatch";

#[derive(Clone, Copy, Debug)]
pub enum LimitField {
    InputWaitMs,
    DeadlineMs,
    MaxOutputTokens,
}

pub struct RunAdmission<'a> {
    pub application_id: ApplicationId,
    pub session_id: SessionId,
    pub idempotency_key: &'a str,
    pub request_digest: &'a [u8],
    pub include_receipt: bool,
    pub input: &'a Value,
    pub instructions: Option<&'a Value>,
    pub output_schema: Option<&'a Value>,
    pub deadline_ms: Option<i32>,
    pub max_output_tokens: i32,
    pub model: Option<&'a str>,
    pub weight: i16,
    pub unsupported_limit: Option<LimitField>,
    pub options: RunOptions<'a>,
}

#[derive(Clone, Copy, Default)]
pub struct RunOptions<'a> {
    pub resource_limits: Option<patina_contracts::v1::ResourceLimits>,
    pub experiment_variant_id: Option<&'a str>,
    pub context: Option<&'a str>,
    pub input_wait_ms: Option<i32>,
    pub max_total_input_wait_ms: Option<patina_contracts::v1::PositiveInt>,
    pub feature: Option<&'a str>,
    pub tags: Option<&'a Value>,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub tools: Option<&'a RunToolOverrides>,
}

#[derive(Debug, FromRow)]
pub struct AcceptedRun {
    pub unavailable_tools: Option<sqlx::types::Json<Vec<UnavailableTool>>>,
    pub execution_policy_version: String,
    pub experiment_variant_id: Option<String>,
    #[sqlx(try_from = "Uuid")]
    pub id: RunId,
    #[sqlx(try_from = "Uuid")]
    pub session_id: SessionId,
    #[sqlx(try_from = "DbRunStatus")]
    pub status: RunStatus,
    pub profile_id: Option<String>,
    pub profile_revision: Option<i32>,
}

#[derive(Debug)]
pub struct Acceptance {
    pub run: AcceptedRun,
    pub receipt: Option<SubmissionReceipt>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapacityLimit {
    Application,
    Tenant,
}

#[derive(Debug)]
pub enum AcceptRunOutcome {
    AuthorityExceeded,
    ApplicationBudgetExhausted { resets_at: DateTime<Utc> },
    Accepted(Acceptance),
    Replayed(Acceptance),
    NotFound,
    IdempotencyConflict,
    UnsupportedLimit(LimitField),
    SessionBusy(RunId),
    GatewayUnavailable,
    GatewayToolsUnavailable(Vec<UnavailableTool>),
    GatewayDiscoveryRequired,
    CatalogRequired(Box<crate::gateway::user_catalog::Pending>),
    CatalogRefused(patina_tools::mcp::user_catalog::Refusal),
    McpServerRefused(SelectionRefusal),
    SkillRefused(crate::definitions::skills::PinRefusal),
    PolicyRefused(PolicyRefusal),
    UnsupportedFeature(UnsupportedFeature),
    CapacityExceeded(CapacityLimit),
    QuotaExceeded { retry_after_seconds: i32 },
}

#[derive(FromRow)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent admission predicates from the same database snapshot"
)]
struct AdmissionState {
    requires_nested_workflow: bool,
    requires_planning: bool,
    max_model_calls: Option<i32>,
    tenant_id: String,
    actor_id: String,
    workflow_id: Option<Uuid>,
    split_owner_node_id: Option<Uuid>,
    execution_policy: Option<Value>,
    agent_adapter: bool,
    adapter: String,
    settings: Value,
    pinned: Option<sqlx::types::Json<crate::access::models::PinnedModel>>,
    credential_ref: Option<String>,
    #[sqlx(flatten)]
    envelope: Envelope,
    max_input_wait_ms: i32,
    max_run_mcp_servers: i32,
    max_queued_runs: i32,
    max_queued_runs_per_tenant: Option<i32>,
    run_quota: Option<i32>,
    existing_run_id: Option<Uuid>,
    existing_digest: Option<Vec<u8>>,
    has_retained_receipt: bool,
    blocking_run_id: Option<Uuid>,
    queued: i32,
    tenant_queued: i32,
    recent: i32,
    quota_frees_in_seconds: Option<i32>,
}

impl AdmissionState {
    fn unsupported_effort(&self, admission: &RunAdmission<'_>) -> bool {
        let Some(model) = &self.pinned else {
            return false;
        };
        admission
            .options
            .reasoning_effort
            .map(ReasoningEffort::as_str)
            .or_else(|| self.settings.get("effort")?.as_str())
            .is_some_and(|effort| {
                crate::access::models::unsupported_effort(
                    model.capabilities.thinking_mode,
                    model.capabilities.reasoning_efforts.as_deref(),
                    effort,
                )
            })
    }

    /// A sandbox that can reach named hosts could carry tool data out, so it gets no data tools.
    fn opens_box_network(&self) -> bool {
        self.execution_policy.as_ref().is_some_and(|policy| {
            policy
                .pointer("/network/allow")
                .and_then(Value::as_array)
                .is_some_and(|hosts| !hosts.is_empty())
                || policy
                    .pointer("/network/packageSources")
                    .and_then(Value::as_bool)
                    == Some(true)
        })
    }

    fn capacity_limit(&self) -> Option<CapacityLimit> {
        if self.queued >= self.max_queued_runs {
            Some(CapacityLimit::Application)
        } else if self
            .max_queued_runs_per_tenant
            .is_some_and(|limit| self.tenant_queued >= limit)
        {
            Some(CapacityLimit::Tenant)
        } else {
            None
        }
    }
}

/// Tools a run asks for beyond its profile: the application's gateway and external MCP servers.
#[derive(Clone, Copy, Default)]
pub struct RequestedTools<'a> {
    pub require_gateway_tools: bool,
    pub gateway: Option<&'a patina_contracts::v1::FencedGrant>,
    pub listed: Option<&'a crate::gateway::user_catalog::Listed<'a>>,
    pub mcp_servers: &'a [patina_contracts::v1::McpServerSelection],
    pub skills: Option<&'a [String]>,
}

pub async fn accept_run(
    pool: &PgPool,
    admission: &RunAdmission<'_>,
) -> Result<AcceptRunOutcome, StoreError> {
    accept_run_with_tools(pool, admission, RequestedTools::default()).await
}

pub async fn accept_run_with_tools(
    pool: &PgPool,
    admission: &RunAdmission<'_>,
    requested: RequestedTools<'_>,
) -> Result<AcceptRunOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    lock_application_for_admission(&mut tx, admission.application_id, AdmissionLock::Exclusive)
        .await?;
    let outcome = check_and_accept_run(&mut tx, admission, requested).await?;
    tx.commit().await?;
    Ok(outcome)
}

/// The caller must hold the exclusive application admission lock at READ COMMITTED.
pub async fn accept_run_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    admission: &RunAdmission<'_>,
) -> Result<AcceptRunOutcome, StoreError> {
    check_and_accept_run(tx, admission, RequestedTools::default()).await
}

#[expect(
    clippy::too_many_lines,
    reason = "Admission checks and root creation share a transaction"
)]
async fn check_and_accept_run(
    tx: &mut Transaction<'_, Postgres>,
    admission: &RunAdmission<'_>,
    requested: RequestedTools<'_>,
) -> Result<AcceptRunOutcome, StoreError> {
    let Some(state) = admission_state(tx, admission, &[]).await? else {
        return Ok(AcceptRunOutcome::NotFound);
    };
    if state.split_owner_node_id.is_some() || state.workflow_id.is_some() {
        return Ok(AcceptRunOutcome::NotFound);
    }
    if state.adapter != crate::execution::ADAPTER || !state.agent_adapter {
        return Ok(AcceptRunOutcome::UnsupportedFeature(
            UnsupportedFeature::UnsupportedAdapter,
        ));
    }
    if let (Some(run_id), Some(existing_digest)) = (state.existing_run_id, &state.existing_digest) {
        if admission.request_digest != existing_digest {
            return Ok(AcceptRunOutcome::IdempotencyConflict);
        }
        return Ok(acceptance_result(tx, admission, RunId(run_id))
            .await?
            .map_or(AcceptRunOutcome::NotFound, AcceptRunOutcome::Replayed));
    }
    if state.requires_nested_workflow
        && !crate::execution::fleet::nested_workflow_fleet_ready(tx).await?
    {
        return Ok(AcceptRunOutcome::PolicyRefused(
            PolicyRefusal::VersionUnavailable,
        ));
    }
    if !query_scalar::<_, bool>(
        "SELECT s.snapshot_id IS NULL OR s.gateway_target IS NOT NULL OR EXISTS(
             SELECT FROM application_profile p WHERE (p.application_id,p.profile_id)=(s.application_id,s.profile_id))
         FROM session s WHERE s.application_id=$1 AND s.id=$2",
    )
    .bind(admission.application_id.0)
    .bind(admission.session_id.0)
    .fetch_one(&mut **tx)
    .await?
    {
        return Ok(AcceptRunOutcome::NotFound);
    }
    if state.has_retained_receipt {
        return Ok(AcceptRunOutcome::IdempotencyConflict);
    }
    if state.unsupported_effort(admission) {
        return Ok(AcceptRunOutcome::UnsupportedFeature(
            UnsupportedFeature::ReasoningEffort,
        ));
    }
    if let Some(field) = admission.unsupported_limit {
        return Ok(AcceptRunOutcome::UnsupportedLimit(field));
    }
    if admission
        .options
        .input_wait_ms
        .is_some_and(|wait| !(1..=state.max_input_wait_ms).contains(&wait))
    {
        return Ok(AcceptRunOutcome::UnsupportedLimit(LimitField::InputWaitMs));
    }
    if requested.mcp_servers.len() > usize::try_from(state.max_run_mcp_servers).unwrap_or_default()
    {
        return Ok(AcceptRunOutcome::McpServerRefused(
            SelectionRefusal::TooMany(state.max_run_mcp_servers),
        ));
    }
    if let Some(id) = state.blocking_run_id {
        return Ok(AcceptRunOutcome::SessionBusy(RunId(id)));
    }
    if let Some(refusal) = refuse_policy(
        &state.envelope,
        &state.adapter,
        state.credential_ref.as_deref(),
        &state.settings,
        state.execution_policy.as_ref(),
    )? {
        return Ok(AcceptRunOutcome::PolicyRefused(refusal));
    }
    let gateway = if let Some(grant) = requested.gateway {
        if state.opens_box_network() {
            return Ok(AcceptRunOutcome::GatewayUnavailable);
        }
        let prepared = crate::gateway::prepare_grant(tx, admission.application_id, grant).await?;
        let Some(grant) = prepared else {
            if grant.catalog_digest().is_some() {
                return Ok(AcceptRunOutcome::CatalogRefused(
                    patina_tools::mcp::user_catalog::Refusal::Disabled,
                ));
            }
            return Ok(AcceptRunOutcome::GatewayUnavailable);
        };
        Some(grant)
    } else {
        None
    };
    if !requested.mcp_servers.is_empty() {
        let refusal = if state.opens_box_network() {
            Some(SelectionRefusal::BoxNetwork)
        } else {
            external::check_selection(
                tx,
                admission.application_id,
                (&state.tenant_id, &state.actor_id),
                requested.mcp_servers,
            )
            .await?
        };
        if let Some(refusal) = refusal {
            return Ok(AcceptRunOutcome::McpServerRefused(refusal));
        }
    }
    let skills = match crate::definitions::skills::select_run_skills(
        tx,
        admission.application_id,
        requested.skills,
    )
    .await?
    {
        Ok(selected) => selected,
        Err(refusal) => return Ok(AcceptRunOutcome::SkillRefused(refusal)),
    };
    if let Some(limit) = state.capacity_limit() {
        return Ok(AcceptRunOutcome::CapacityExceeded(limit));
    }
    if state.run_quota.is_some_and(|quota| state.recent >= quota) {
        return Ok(AcceptRunOutcome::QuotaExceeded {
            retry_after_seconds: state.quota_frees_in_seconds.unwrap_or(1).max(1),
        });
    }
    let scope = ActorScope {
        application_id: admission.application_id,
        tenant_id: &state.tenant_id,
        actor_id: &state.actor_id,
    };
    let member = crate::coordination::teams::membership(tx, scope, admission.session_id).await?;
    if member.as_ref().is_some_and(|m| m.revoked) {
        return Ok(AcceptRunOutcome::NotFound);
    }
    let (id, unavailable) = match Box::pin(fund_run(
        tx,
        scope,
        admission,
        &state,
        gateway.as_ref(),
        requested,
        member.as_ref(),
    ))
    .await?
    {
        Ok(id) => id,
        Err(outcome) => return Ok(outcome),
    };
    let run_id = insert_run(
        tx,
        admission,
        gateway.as_ref(),
        None,
        id,
        None,
        &unavailable,
    )
    .await?;
    if let Some(listed) = requested.listed {
        listed.pin_root(tx, run_id.0).await?;
    }
    if let Some(member) = member {
        crate::coordination::teams::attach(tx, scope, admission, run_id, &member).await?;
    }
    crate::definitions::skills::pin_run_skills(tx, admission.application_id, run_id, skills)
        .await?;
    if !requested.mcp_servers.is_empty() {
        external::attach_to_run(tx, admission.application_id, run_id, requested.mcp_servers)
            .await?;
    }
    let accepted = acceptance_result(tx, admission, run_id)
        .await?
        .ok_or(sqlx::Error::RowNotFound)?;
    Ok(AcceptRunOutcome::Accepted(accepted))
}

#[expect(
    clippy::too_many_lines,
    reason = "The selected policy, resource limits and authority are pinned in one admission"
)]
async fn fund_run(
    tx: &mut Transaction<'_, Postgres>,
    scope: ActorScope<'_>,
    admission: &RunAdmission<'_>,
    state: &AdmissionState,
    gateway: Option<&crate::gateway::PreparedGrant>,
    requested: RequestedTools<'_>,
    member: Option<&crate::coordination::teams::Membership>,
) -> Result<Result<(Uuid, Vec<UnavailableTool>), AcceptRunOutcome>, StoreError> {
    use crate::ledger::{Limits, Outcome, RootAdmission, authority as binding};
    let unavailable = || AcceptRunOutcome::PolicyRefused(PolicyRefusal::VersionUnavailable);
    let Some(policy) = query_scalar::<_,Vec<u8>>(
        "SELECT sha256(convert_to(jsonb_build_array(
                    'root-ledger-v2'::text,a.root_max_usd,a.root_execution_limit_us,
                    a.root_wall_limit_us,a.root_human_wait_limit_us,a.root_max_depth,a.root_max_parallel,
                    a.root_max_model_attempts,a.root_max_model_turns,a.root_max_children,a.root_max_descendants,
                    a.root_max_workflow_calls,a.root_max_invocations,a.root_max_invocation_attempts,
                    a.root_max_tasks,a.root_max_messages,s.profile_id,s.profile_revision,$3::bytea
                )::text,'UTF8'))
         FROM application a JOIN session s ON s.application_id=a.id
         WHERE (a.id,s.id)=($1,$2)
           AND EXISTS (SELECT FROM pg_trigger WHERE tgrelid='worker_registration'::regclass AND tgname='require_authority_worker' AND tgenabled='O')
           AND a.root_max_model_attempts IS NOT NULL AND a.root_max_model_turns IS NOT NULL
",
    )
    .bind(scope.application_id.0)
    .bind(admission.session_id.0)
    .bind(admission.request_digest)
    .fetch_optional(&mut **tx)
    .await? else {
        return Ok(Err(unavailable()));
    };
    let Ok(mut profile) = crate::access::profiles::resource_limits(&state.settings) else {
        return Ok(Err(unavailable()));
    };
    let mut request = admission.options.resource_limits.unwrap_or_default();
    profile.max_model_attempts = profile
        .max_model_attempts
        .into_iter()
        .chain(state.max_model_calls)
        .min();
    request.execution_ms = request
        .execution_ms
        .into_iter()
        .chain(admission.deadline_ms.map(i64::from))
        .min();
    request.human_wait_ms = request
        .human_wait_ms
        .into_iter()
        .chain(
            admission
                .options
                .max_total_input_wait_ms
                .and_then(|n| i64::try_from(n.get()).ok()),
        )
        .min();
    if !profile.valid() || !request.valid() {
        return Ok(Err(unavailable()));
    }
    let (mut a, missing) =
        match binding::resolve_root(tx, scope, admission, gateway, requested).await {
            Ok(binding::RootAuthority::Resolved(a, missing)) => (*a, missing),
            Ok(binding::RootAuthority::Exceeded) => {
                return Ok(Err(AcceptRunOutcome::AuthorityExceeded));
            }
            Ok(binding::RootAuthority::CatalogRequired(pending)) => {
                return Ok(Err(AcceptRunOutcome::CatalogRequired(pending)));
            }
            Ok(binding::RootAuthority::CatalogRefused(reason)) => {
                return Ok(Err(AcceptRunOutcome::CatalogRefused(reason)));
            }
            Ok(binding::RootAuthority::GatewayDiscoveryRequired) => {
                return Ok(Err(AcceptRunOutcome::GatewayDiscoveryRequired));
            }
            Err(StoreError::Policy(_) | StoreError::InvalidPolicy) => {
                return Ok(Err(unavailable()));
            }
            Err(e) => return Err(e),
        };
    if requested.require_gateway_tools && !missing.is_empty() {
        return Ok(Err(AcceptRunOutcome::GatewayToolsUnavailable(missing)));
    }
    if let Some(m) = member {
        a = m.bind(a, admission.session_id, &mut request)?;
    }
    let authority = a.digest()?;
    let outcome = crate::ledger::admit_root(
        tx,
        scope,
        &RootAdmission {
            session: admission.session_id,
            key: admission.idempotency_key,
            request_digest: admission.request_digest,
            policy_digest: &policy,
            authority_digest: &authority,
            experiment_variant: admission.options.experiment_variant_id,
            profile: Limits::from(profile),
            request: Limits::from(request),
        },
        state.requires_nested_workflow,
        state.requires_planning
            || a.permissions
                .rights
                .contains(&patina_runtime::authority::Right::AmendOwnPlan),
        member.map(|m| &*m.limits),
    )
    .await?;
    Ok(match outcome {
        Outcome::Applied(id) => {
            binding::bind(tx, scope.application_id.0, id.0, id.0, &a).await?;
            Ok((id.0, missing))
        }
        Outcome::Replayed(_) | Outcome::Conflict => Err(AcceptRunOutcome::IdempotencyConflict),
        Outcome::NotFound => Err(AcceptRunOutcome::NotFound),
        Outcome::AllocationExceeded(crate::ledger::Dimension::ApplicationBudget) => {
            let resets_at: DateTime<Utc> = query_scalar(
                "SELECT (date_trunc('month',now() AT TIME ZONE 'UTC')+interval '1 month') AT TIME ZONE 'UTC'",
            )
            .fetch_one(&mut **tx)
            .await?;
            Err(AcceptRunOutcome::ApplicationBudgetExhausted { resets_at })
        }
        _ => Err(unavailable()),
    })
}

async fn admission_state(
    tx: &mut PgConnection,
    admission: &RunAdmission<'_>,
    workflow_path: &[Uuid],
) -> Result<Option<AdmissionState>, StoreError> {
    // A separate statement on purpose: a statement that waited for the lock
    // still reads other tables as of before the wait, and would not count
    // the run that was accepted in the meantime.
    Ok(query_as(
        "SELECT pr.max_model_calls, target.model_capabilities -> coalesce($6::text, pr.settings->>'model') AS pinned,
                -- Any live member can be called later in this job, even if the lead has no pins.
                coalesce(x.manifest ? 'stepWorkflows',false) OR peers.nested AS requires_nested_workflow,
                coalesce(x.manifest ? 'requiresPlanning',false) OR peers.planning AS requires_planning, target.tenant_id, target.actor_id, target.workflow_id,
                target.split_owner_node_id, target.execution_policy, (target.gateway_target IS NOT NULL OR pr.adapter_kind = 'agent') AS agent_adapter,
                coalesce(pr.adapter,'patina') AS adapter, coalesce(pr.settings,'{}') || CASE WHEN target.agent_body#>>'{tools,delegation}'='false' THEN jsonb_build_object('delegate',false) ELSE '{}'::jsonb END AS settings, pr.credential_ref,
                a.max_native_tools, a.max_web_search, a.max_gateway_tool_timeout_seconds,
                a.allow_subscription, a.allow_approval_forwarding, a.gateway_owns_writes, a.box_network_hosts, a.box_network_package_sources,
                a.max_input_wait_ms, a.max_run_mcp_servers, a.max_queued_runs, a.max_queued_runs_per_tenant, a.run_quota,
                existing.id AS existing_run_id, existing.request_digest AS existing_digest,
                $4::boolean AND EXISTS (
                    SELECT 1 FROM submission_receipt receipt
                    WHERE receipt.application_id = a.id AND receipt.session_id = target.id
                      AND receipt.idempotency_key = $3::text
                      AND receipt.accepted_at > statement_timestamp() - submission_receipt_retention()
                ) AS has_retained_receipt,
                (SELECT r.id FROM run r WHERE r.application_id = a.id AND r.session_id = target.id
                      AND r.status IN ('queued', 'running', 'waiting_mcp_task', 'needs_attention') LIMIT 1
                ) AS blocking_run_id,
                queue.queued, queue.tenant_queued,
                quota.recent, quota.frees_in_seconds AS quota_frees_in_seconds
         FROM application a
         JOIN session target ON target.application_id = a.id AND target.id = $2::uuid
         LEFT JOIN execution_snapshot x ON (x.application_id,x.id)=(a.id,target.snapshot_id)
         CROSS JOIN LATERAL (
             SELECT coalesce(bool_or(p.manifest#>'{targets,0}' IS NOT NULL),false) AS nested,
                    coalesce(bool_or(p.manifest ? 'requiresPlanning'),false) AS planning
             FROM team_member lead JOIN team_member m USING(application_id,team_id)
             JOIN session s ON (s.application_id,s.id)=(m.application_id,m.session_id)
             JOIN execution_snapshot p ON (p.application_id,p.id)=(s.application_id,s.snapshot_id)
             WHERE (lead.application_id,lead.session_id)=(a.id,target.id) AND NOT m.revoked
         ) peers
         LEFT JOIN profile_revision pr ON (pr.profile_id, pr.revision) = (target.profile_id, target.profile_revision)
         LEFT JOIN run existing ON existing.application_id = a.id AND existing.session_id = target.id
           AND existing.idempotency_key = $3::text
         CROSS JOIN LATERAL (
             SELECT count(*)::int AS queued, count(*) FILTER (WHERE s.tenant_id = target.tenant_id)::int AS tenant_queued
             FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
             WHERE r.application_id=a.id AND r.workflow_id IS NULL AND r.status IN ('queued','waiting_mcp_task')
               AND NOT EXISTS (SELECT FROM team_turn x WHERE (x.application_id,x.run_id)=(r.application_id,r.id) AND x.root_id<>x.run_id)
               -- A parked caller cannot release its queue position until this dependency runs.
               AND NOT EXISTS (
                   SELECT FROM workflow_call c
                   WHERE r.status='waiting_mcp_task' AND r.id=ANY($5::uuid[])
                     AND (c.application_id,c.parent_run_id,c.wait_generation)=(r.application_id,r.id,r.wait_generation)
                     AND c.state='waiting' AND (c.child_workflow_id=ANY($5) OR c.member_tasks && $5)
               )
         ) queue
         CROSS JOIN LATERAL (
             SELECT COALESCE(sum(charges.count), 0)::int AS recent,
                    ceil(extract(epoch FROM min(charges.created_at)
                      + make_interval(secs => a.run_quota_window_seconds) - clock_timestamp()))::int AS frees_in_seconds
             FROM (
                 SELECT r.created_at, 1 AS count FROM run r WHERE r.application_id = a.id
                   AND r.created_at > now() - make_interval(secs => a.run_quota_window_seconds)
                 UNION ALL
                 SELECT q.created_at, q.count FROM deleted_run_quota q WHERE q.application_id = a.id
                   AND q.created_at > now() - make_interval(secs => a.run_quota_window_seconds)
             ) charges
         ) quota
         WHERE a.id = $1::uuid AND target.deletion_requested_at IS NULL",
    )
    .bind(admission.application_id.0)
    .bind(admission.session_id.0)
    .bind(admission.idempotency_key)
    .bind(admission.include_receipt)
    .bind(workflow_path)
    .bind(admission.model)
    .fetch_optional(tx)
    .await?)
}

// Child admission shares the application lock and the same live policy,
// session exclusion and quota view as an ordinary run.
pub(crate) async fn check_child(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    admission: &RunAdmission<'_>,
    gateway: bool,
    workflow_path: &[Uuid],
) -> Result<crate::ledger::Outcome<()>, StoreError> {
    use crate::ledger::Outcome;
    let Some(state) = admission_state(tx, admission, workflow_path).await? else {
        return Ok(Outcome::NotFound);
    };
    if state.tenant_id != scope.tenant_id || state.actor_id != scope.actor_id {
        return Ok(Outcome::NotFound);
    }
    if state.blocking_run_id.is_some()
        || state.existing_run_id.is_some()
        || state.capacity_limit().is_some()
        || state.run_quota.is_some_and(|quota| state.recent >= quota)
    {
        return Ok(Outcome::Busy);
    }
    if state.unsupported_effort(admission)
        || (gateway && state.opens_box_network())
        || !state.agent_adapter
        || refuse_policy(
            &state.envelope,
            &state.adapter,
            state.credential_ref.as_deref(),
            &state.settings,
            state.execution_policy.as_ref(),
        )?
        .is_some()
    {
        return Ok(Outcome::AuthorityExceeded);
    }
    Ok(Outcome::Applied(()))
}

pub(crate) async fn insert_run(
    tx: &mut PgConnection,
    admission: &RunAdmission<'_>,
    gateway: Option<&crate::gateway::PreparedGrant>,
    workflow: Option<WorkflowId>,
    id: Uuid,
    parent: Option<Uuid>,
    unavailable: &[UnavailableTool],
) -> Result<RunId, StoreError> {
    let sealed = gateway
        .map(|grant| grant.seal(admission.application_id, RunId(id)))
        .transpose()?;
    let id = query_scalar(
        "WITH pin AS (
             SELECT snapshot_id FROM session WHERE application_id=$1 AND id=$2
         ), accepted AS (
             INSERT INTO run (application_id, session_id, idempotency_key, request_digest,
                              input, instructions, output_schema, deadline_ms, max_output_tokens, model, weight, last_event_seq,
                              id, gateway_version, gateway_product_fence, gateway_grant_generation,
                              gateway_registration_generation, gateway_fenced_token, gateway_token_digest,
                              feature, tags, reasoning_effort, tool_overrides, long_run_control, workflow_id, input_wait_ms, snapshot_id, execution_digest, context, max_total_input_wait_ms, execution_parent_run_id, experiment_variant_id, execution_policy_version, execution_node_id,user_catalog_digest,unavailable_tools)
             SELECT $1::uuid, $2::uuid, $3::text, $4::bytea, $5::jsonb, $6::jsonb, $7::jsonb,
                     $8::int, $9::int, $10::text, $11::smallint, 1,
                     $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, true, $24,
                     LEAST(COALESCE($25::integer, 86400000), (SELECT max_input_wait_ms FROM application WHERE id = $1)),
                     snapshot_id, sha256('patina/run-execution/v1'::bytea || uuid_send(snapshot_id) || $4::bytea),
                     $26::text, $27::bigint, $28, $29, $30,$31,$32,$33
             FROM pin RETURNING id
         ), first_event AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT $1::uuid, id, 1, 'status.changed', '{\"status\":\"queued\"}'::jsonb FROM accepted
         )
         INSERT INTO outbox (run_id, topic, eligible_at)
         SELECT id, $12::text, now()
         FROM accepted RETURNING run_id",
    )
    .bind(admission.application_id.0)
    .bind(admission.session_id.0)
    .bind(admission.idempotency_key)
    .bind(admission.request_digest)
    .bind(admission.input)
    .bind(admission.instructions)
    .bind(admission.output_schema)
    .bind(admission.deadline_ms)
    .bind(admission.max_output_tokens)
    .bind(admission.model)
    .bind(admission.weight)
    .bind(RUN_DISPATCH_TOPIC)
    .bind(id)
    .bind(gateway.map(|_| 1_i32))
    .bind(gateway.map(|grant| grant.product_fence))
    .bind(gateway.map(|grant| grant.generation))
    .bind(gateway.map(|grant| grant.registration))
    .bind(sealed.as_ref().map(|(envelope, _)| envelope))
    .bind(sealed.as_ref().map(|(_, digest)| digest.as_slice()))
    .bind(admission.options.feature)
    .bind(admission.options.tags)
    .bind(admission.options.reasoning_effort.map(ReasoningEffort::as_str))
    .bind(admission.options.tools.map(sqlx::types::Json))
    .bind(workflow.map(|id| id.0))
    .bind(admission.options.input_wait_ms)
    .bind(admission.options.context)
    .bind(admission.options.max_total_input_wait_ms.map(|n| i64::try_from(n.get()).unwrap_or(i64::MAX)))
    .bind(parent)
    .bind(admission.options.experiment_variant_id)
    .bind(crate::execution::AUTHORITY).bind(id)
    .bind(gateway.and_then(|g|g.catalog_digest.as_deref()))
    .bind((!unavailable.is_empty()).then_some(sqlx::types::Json(unavailable)))
    .fetch_one(&mut *tx)
    .await?;
    Ok(RunId(id))
}

async fn acceptance_result(
    tx: &mut PgConnection,
    admission: &RunAdmission<'_>,
    run_id: RunId,
) -> Result<Option<Acceptance>, StoreError> {
    let run = query_as(
        "SELECT r.unavailable_tools, r.execution_policy_version, r.experiment_variant_id, r.id, r.session_id, r.status, s.profile_id, s.profile_revision
         FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         WHERE r.application_id = $1::uuid AND r.id = $2::uuid",
    )
    .bind(admission.application_id.0)
    .bind(run_id.0)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(run) = run else { return Ok(None) };
    let receipt = if admission.include_receipt {
        acceptance_receipt(
            tx,
            admission.application_id,
            admission.session_id,
            admission.idempotency_key,
            run_id,
        )
        .await?
    } else {
        None
    };
    Ok(Some(Acceptance { run, receipt }))
}

#[derive(Debug, FromRow)]
pub struct RunWithProfile {
    pub anomalies: sqlx::types::Json<Vec<patina_contracts::v1::RunAnomaly>>,
    pub limit_wait: Option<sqlx::types::Json<patina_contracts::v1::LimitWait>>,
    pub waiting_for_box: bool,
    pub waiting_workflow_id: Option<Uuid>,
    pub coordination_wait: Option<sqlx::types::Json<patina_contracts::v1::WaitReason>>,
    pub pending_inputs: sqlx::types::Json<Vec<patina_contracts::v1::PendingInput>>,
    #[sqlx(flatten)]
    pub run: AcceptedRun,
    #[sqlx(try_from = "Uuid")]
    pub application_id: ApplicationId,
    pub idempotency_key: String,
    pub request_digest: Vec<u8>,
    pub input: Value,
    pub instructions: Option<Value>,
    pub output_schema: Option<Value>,
    pub deadline_ms: Option<i32>,
    pub max_output_tokens: i32,
    pub result: Option<Value>,
    pub failure_code: Option<String>,
    pub failure_message: Option<String>,
    pub failure_reason: Option<String>,
    pub attention: Option<String>,
    pub attention_at: Option<DateTime<Utc>>,
    pub input_tokens: Option<i32>,
    pub output_tokens: Option<i32>,
    pub usage_observation: Option<Value>,
    pub model_call_usage: Option<sqlx::types::Json<RunModelCallUsage>>,
    pub fence: i32,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub last_event_seq: i32,
    pub cancel_requested_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub events_purged_at: Option<DateTime<Utc>>,
    pub model: Option<String>,
    pub weight: i16,
}

// Workflow calls and team joins also use the ledger's children wait kind.
// Only the current generation identifies the destination or sealed answer.
macro_rules! coordination_wait {
    () => {
        "CASE WHEN r.status='waiting_mcp_task' AND r.wait_generation IS NOT NULL THEN
           coalesce((SELECT CASE WHEN c.split_group_id IS NOT NULL THEN 'children'
                                 WHEN c.member_tasks IS NOT NULL THEN 'member'
                                 WHEN c.child_workflow_id IS NOT NULL OR c.purged_workflow_id IS NOT NULL THEN 'workflow' END
                       FROM workflow_call c WHERE (c.application_id,c.parent_run_id,c.wait_generation)=
                       (r.application_id,r.id,r.wait_generation) AND c.state='waiting'),
                    (SELECT 'children' FROM run_agent_checkpoint c WHERE (c.application_id,c.run_id,c.fence,c.split_answer_generation)=
                       (r.application_id,r.id,r.fence,r.wait_generation))) END"
    };
}
pub(crate) use coordination_wait;

// The receipt can outlive the child or its current wait. Only link to a
// workflow the caller's session could still read and interact with.
macro_rules! waiting_workflow_id {
    ($tenant:literal, $actor:literal) => {
        concat!("CASE WHEN r.status='waiting_mcp_task' AND r.wait_generation IS NOT NULL
                   AND r.cancel_requested_at IS NULL AND r.limit_wait IS NULL AND r.box_wait_tool_call_id IS NULL
                 THEN (SELECT w.id FROM workflow_call c
                       JOIN workflow w ON (w.application_id,w.id)=(c.application_id,c.child_workflow_id)
                       WHERE (c.application_id,c.parent_run_id,c.wait_generation)=(r.application_id,r.id,r.wait_generation)
                         AND c.state='waiting' AND w.rust_owned AND w.status='running' AND w.cancel_requested_at IS NULL
                         AND NOT workflow_cancel_pending(w.application_id,w.id)
                         AND (w.tenant_id,w.actor_id)=(", $tenant, ",", $actor, ")) END")
    };
}
pub(crate) use waiting_workflow_id;

macro_rules! run_with_profile_sql {
    ($predicate:literal) => {
        concat!(
            "SELECT r.unavailable_tools, r.execution_policy_version, r.experiment_variant_id, r.id, r.application_id, r.session_id, r.status, s.profile_id, s.profile_revision,
                    ", crate::run::runs::waiting_workflow_id!("s.tenant_id", "s.actor_id"), " AS waiting_workflow_id,
                    to_jsonb(", crate::run::runs::coordination_wait!(), ") AS coordination_wait,CASE WHEN r.status='waiting_mcp_task' THEN r.limit_wait END AS limit_wait, r.box_wait_tool_call_id IS NOT NULL AS waiting_for_box, visible_pending_inputs(r.application_id,r.id) AS pending_inputs,r.idempotency_key, r.request_digest, r.input, r.instructions,
                    r.output_schema, r.deadline_ms, r.max_output_tokens,
                    r.result, r.failure_code, r.failure_message,
                    r.failure_reason, r.attention, r.attention_at, r.input_tokens, r.output_tokens,
                    r.usage_observation, r.fence, r.lease_owner, r.lease_expires_at, r.last_event_seq,
                    r.cancel_requested_at,
                    r.created_at, r.updated_at, r.finished_at, r.events_purged_at, r.model, r.weight,
                    (SELECT coalesce(jsonb_agg(jsonb_build_object(
                        'kind', a.kind, 'action', a.action, 'firstSeq', a.first_seq,
                        'count', a.count, 'lastStep', a.last_step) ORDER BY a.first_seq), '[]')
                     FROM run_anomaly a WHERE (a.application_id,a.run_id)=(r.application_id,r.id)) AS anomalies,
                    CASE WHEN r.status IN ('succeeded', 'failed', 'cancelled') THEN (
                        SELECT jsonb_build_object(
                            'cachedInputTokens', sum(c.cache_read_tokens),
                            'reasoningTokens', sum(c.reasoning_tokens),
                            'costUsd', CASE WHEN bool_and(c.cost_usd IS NOT NULL
                                OR (c.credential_kind = 'subscription' AND c.finished_at IS NOT NULL))
                                THEN trim_scale(sum(COALESCE(c.cost_usd, 0)))::text END
                        ) FROM operator_model_call c
                        WHERE (c.application_id, c.run_id) = (r.application_id, r.id)
                    ) END AS model_call_usage
             FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
             WHERE r.application_id = $1::uuid AND ",
            $predicate
        )
    };
}

pub(crate) use run_with_profile_sql;

pub async fn find_run(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run_id: RunId,
) -> Result<Option<RunWithProfile>, StoreError> {
    read_run_with_profile(pool, scope, RunLookup::Id(run_id)).await
}

pub async fn find_run_by_idempotency_key(
    pool: &PgPool,
    scope: ActorScope<'_>,
    session_id: SessionId,
    key: &str,
) -> Result<Option<RunWithProfile>, StoreError> {
    read_run_with_profile(pool, scope, RunLookup::Key(session_id, key)).await
}

enum RunLookup<'a> {
    Id(RunId),
    Key(SessionId, &'a str),
}

async fn read_run_with_profile(
    pool: &PgPool,
    scope: ActorScope<'_>,
    lookup: RunLookup<'_>,
) -> Result<Option<RunWithProfile>, StoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    let row = match lookup {
        RunLookup::Id(id) => {
            query_as(run_with_profile_sql!(
                "s.tenant_id = $2::text AND s.actor_id = $3::text AND r.id = $4::uuid
             AND r.workflow_id IS NULL AND s.workflow_id IS NULL AND s.split_owner_node_id IS NULL"
            ))
            .bind(scope.application_id.0)
            .bind(scope.tenant_id)
            .bind(scope.actor_id)
            .bind(id.0)
            .fetch_optional(&mut *tx)
            .await?
        }
        RunLookup::Key(session_id, key) => {
            query_as(run_with_profile_sql!(
                "s.tenant_id = $2::text AND s.actor_id = $3::text
             AND r.workflow_id IS NULL AND s.workflow_id IS NULL AND s.split_owner_node_id IS NULL
             AND r.session_id = $4::uuid AND r.idempotency_key = $5::text"
            ))
            .bind(scope.application_id.0)
            .bind(scope.tenant_id)
            .bind(scope.actor_id)
            .bind(session_id.0)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await?
        }
    };
    tx.commit().await?;
    Ok(row)
}

pub async fn request_run_cancel(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run_id: RunId,
) -> Result<Option<RunWithProfile>, StoreError> {
    let mut tx = pool.begin().await?;
    let visible = query_scalar::<_, Uuid>(
        "SELECT r.id FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         WHERE r.application_id = $1::uuid AND s.tenant_id = $2::text AND s.actor_id = $3::text AND r.id = $4::uuid
           AND r.workflow_id IS NULL AND s.split_owner_node_id IS NULL",
    )
    .bind(scope.application_id.0).bind(scope.tenant_id).bind(scope.actor_id).bind(run_id.0)
    .fetch_optional(&mut *tx).await?;
    if visible.is_none() {
        return Ok(None);
    }
    cancel_run_in_transaction(&mut tx, scope.application_id, run_id).await?;
    let row = query_as(run_with_profile_sql!("r.id = $2::uuid"))
        .bind(scope.application_id.0)
        .bind(run_id.0)
        .fetch_optional(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(row)
}

pub async fn cancel_run_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    application_id: ApplicationId,
    run_id: RunId,
) -> Result<(), StoreError> {
    if let Some(guard) = crate::ledger::Guard::lock(tx, application_id, run_id).await? {
        guard.lock_split_runs(tx).await?;
        crate::waits::mcp_tasks::lock_input_workflow(tx, application_id, run_id).await?;
        guard.cancel(tx).await?;
    }
    // A terminal run takes no lock through either cancellation update.
    // Keep it and its session visible through the response read.
    query("SELECT id FROM run WHERE (application_id,id)=($1,$2) FOR KEY SHARE")
        .bind(application_id.0)
        .bind(run_id.0)
        .execute(&mut **tx)
        .await?;
    cancel_operational(tx, application_id, run_id).await
}

#[expect(
    clippy::too_many_lines,
    reason = "Run cancellation and all pending destination events share a single transaction"
)]
pub(crate) async fn cancel_operational(
    tx: &mut Transaction<'_, Postgres>,
    application_id: ApplicationId,
    run_id: RunId,
) -> Result<(), StoreError> {
    query(
        "UPDATE run SET cancel_requested_at = COALESCE(cancel_requested_at, now()), updated_at = now()
         WHERE application_id = $1::uuid AND id = $2::uuid AND status NOT IN ('succeeded', 'failed', 'cancelled')",
    )
    .bind(application_id.0).bind(run_id.0).execute(&mut **tx).await?;
    // The ledger drains children later. Close their questions before publishing
    // the owner's terminal event so subscribers see the resolutions.
    query(
        "UPDATE run_input i SET state='closed',resolution='run_cancelled'
           FROM visible_run_inputs($1,$2,NULL) v
           WHERE (i.application_id,i.run_id,i.id)=($1,v.asking_run,v.input_id)
             AND v.origin IS NOT NULL AND i.state='open'",
    )
    .bind(application_id.0)
    .bind(run_id.0)
    .execute(&mut **tx)
    .await?;
    // Team order: lead run, root turn, job clock. The UPDATE above
    // locks the run before the outcome trigger records cancellation.
    crate::coordination::teams::stop_root(tx, application_id, run_id).await?;
    // A parked run, or one queued to resume, ends here too. Its open tool call is closed, and a
    // write whose task has not finished leaves the run in `needs_attention` instead.
    let ended = query_as::<_, (i32, bool, Option<Uuid>)>(
        "WITH parked AS (
             SELECT box_wait_tool_call_id AS tool_call_id, false AS unresolved FROM run WHERE (application_id,id)=($1,$2)
                AND box_wait_tool_call_id IS NOT NULL
             UNION ALL
             SELECT rejected_call_id, false FROM run_agent_checkpoint
             WHERE (application_id,run_id)=($1,$2) AND rejected_call_id IS NOT NULL
             UNION ALL
             SELECT c.tool_call_id, false FROM workflow_call c JOIN run r
               ON (r.application_id,r.id,r.wait_generation)=(c.application_id,c.parent_run_id,c.wait_generation)
             WHERE (r.application_id,r.id)=($1,$2) AND c.state IN ('waiting','ready','abandoned')
             UNION ALL
             SELECT t.tool_call_id,
                    EXISTS (SELECT FROM gateway_operation o
                            WHERE (o.application_id, o.run_id, o.id)
                                = (t.application_id, t.run_id, t.operation_id)
                              AND o.state = 'task_pending') AS unresolved
             FROM run_mcp_task t WHERE (t.application_id, t.run_id) = ($1::uuid, $2::uuid)
               AND t.phase IN ('working', 'ready')
             UNION ALL
             SELECT DISTINCT i.tool_call_id,
                    EXISTS (SELECT FROM gateway_operation o
                            WHERE (o.application_id,o.run_id,o.tool_call_id) = (i.application_id,i.run_id,i.tool_call_id)
                              AND o.effect='write' AND o.state IN ('sent','task_pending'))
             FROM run_input i JOIN run r ON (r.application_id,r.id,r.wait_generation) = (i.application_id,i.run_id,i.wait_generation)
             WHERE (r.application_id,r.id) = ($1,$2) AND r.sealed_continuation IS NOT NULL
         ), expiry AS (
             SELECT stop_reason FROM execution_root WHERE application_id=$1
               AND id=coalesce((
                   SELECT r.execution_root_id FROM run r JOIN run_agent_checkpoint c
                     ON (c.application_id,c.run_id,c.fence,c.split_answer_generation)=
                        (r.application_id,r.id,r.fence,r.wait_generation)
                   WHERE (r.application_id,r.id)=($1,$2) AND r.status='waiting_mcp_task'
               ),$2)
               AND stop_reason IN ('execution','wall','human_wait')
               AND NOT coalesce((SELECT unresolved FROM parked),false)
         )
         UPDATE run SET
             failure_code=CASE WHEN EXISTS(SELECT FROM expiry) THEN 'resource_exhausted' END,
             failure_message=CASE WHEN EXISTS(SELECT FROM expiry) THEN 'The execution reached its time limit.' END,
             failure_reason=(SELECT stop_reason FROM expiry),
             status = CASE WHEN (SELECT unresolved FROM parked) THEN 'needs_attention'::run_status
                           WHEN EXISTS(SELECT FROM expiry) THEN 'failed'::run_status
                           ELSE 'cancelled'::run_status END,
             attention = CASE WHEN (SELECT unresolved FROM parked) THEN 'recovery_unsupported' END,
             attention_at = CASE WHEN (SELECT unresolved FROM parked) THEN now() END,
             finished_at = CASE WHEN (SELECT unresolved FROM parked) THEN NULL ELSE now() END,
             box_preparation_id = NULL, box_preparation_expires_at = NULL,
             paused_budget = NULL, updated_at = now(),
             last_event_seq = last_event_seq + 1 + (EXISTS (SELECT FROM parked))::int
         WHERE application_id = $1::uuid AND id = $2::uuid
           AND (status IN ('queued', 'waiting_mcp_task')
                OR (status = 'needs_attention' AND NOT EXISTS (SELECT FROM parked)
                    AND NOT EXISTS (
                        SELECT FROM execution_plan p
                        CROSS JOIN LATERAL plan_write_sources(p.application_id,p.root_id,p.id) s
                        WHERE (p.application_id,p.owner_run_id)=($1,$2) AND s.disposition='uncertain')))
         RETURNING last_event_seq, status = 'needs_attention', (SELECT tool_call_id FROM parked)",
    )
    .bind(application_id.0)
    .bind(run_id.0)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((seq, attention, parked_call)) = ended {
        query("DELETE FROM outbox WHERE run_id = $1 AND topic = $2")
            .bind(run_id.0)
            .bind(RUN_DISPATCH_TOPIC)
            .execute(&mut **tx)
            .await?;
        if let Some(tool_call) = parked_call {
            query(
                "INSERT INTO run_event (application_id, run_id, seq, type, payload)
                 VALUES ($1, $2, $3, 'tool.completed', jsonb_build_object('toolCallId', $4::uuid,
                         'outcome', CASE WHEN $5 THEN 'uncertain' ELSE 'failed' END))",
            )
            .bind(application_id.0)
            .bind(run_id.0)
            .bind(seq - 1)
            .bind(tool_call)
            .bind(attention)
            .execute(&mut **tx)
            .await?;
        }
        if attention {
            query(
                "INSERT INTO run_event (application_id, run_id, seq, type, payload)
                 VALUES ($1, $2, $3, 'status.changed', '{\"status\":\"needs_attention\"}'::jsonb)",
            )
            .bind(application_id.0)
            .bind(run_id.0)
            .bind(seq)
            .execute(&mut **tx)
            .await?;
            return Ok(());
        }
        crate::session::session_history::finish_wait(tx, application_id, run_id).await?;
        query("DELETE FROM provider_run_permit WHERE application_id = $1 AND run_id = $2")
            .bind(application_id.0)
            .bind(run_id.0)
            .execute(&mut **tx)
            .await?;
        query(
            "WITH expired AS (SELECT failure_code,failure_message,failure_reason FROM run WHERE (application_id,id)=($1,$2) AND status='failed')
             INSERT INTO run_event (application_id,run_id,seq,type,payload)
             SELECT $1,$2,$3,'run.failed',jsonb_build_object('failure',jsonb_build_object('code',failure_code,'message',failure_message,'reason',failure_reason)) FROM expired
             UNION ALL SELECT $1,$2,$3,'run.cancelled','{}'::jsonb WHERE NOT EXISTS(SELECT FROM expired)",
        )
        .bind(application_id.0)
        .bind(run_id.0)
        .bind(seq)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}
