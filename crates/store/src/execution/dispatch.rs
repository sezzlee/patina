use patina_contracts::{ApplicationId, RunId, SessionId, WorkflowId};
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::{
    fair_dispatch::{DispatchScope, next_fair_run},
    fleet::{AUTHORITY, WorkerRegistration},
};
use crate::{
    StoreError,
    access::{
        policy::{BoxToolAccess, EffectiveSearchMode, EffectiveWebSearch},
        profiles::ADAPTER,
    },
    box_capacity::{
        hosting::{BoxBudget, BoxCandidate, BoxDispatch, BoxHosting, Dispatch},
        preparation::reserve_box_preparation,
    },
    run::{
        claim::{ClaimAccess, ClaimedRun, PlanningOwner, QueuedRun},
        fence::{RunFence, profile_granted},
    },
    session::session_boxes::{self, Placement},
};

fn harness(settings: &Value) -> Result<patina_contracts::admin::HarnessSettings, StoreError> {
    let Some(mut value) = settings.get("harness").cloned() else {
        return Ok(patina_contracts::admin::HarnessSettings::default());
    };
    if let Some(actions) = value.get_mut("anomalies").and_then(Value::as_object_mut) {
        actions.remove("budget_burn_rate");
    }
    Ok(serde_json::from_value(value)?)
}

pub async fn dispatch_run_with_session_host(
    pool: &PgPool,
    worker: &WorkerRegistration,
    application: Option<ApplicationId>,
    lease_ms: i32,
    max_queue_ms: i32,
    box_hosting: Option<BoxHosting>,
    host: Option<crate::session::session_boxes::SessionBoxHost>,
) -> Result<Dispatch, StoreError> {
    dispatch_scoped_run(
        pool,
        worker,
        DispatchScope {
            adapter: ADAPTER,
            application,
        },
        lease_ms,
        max_queue_ms,
        match (box_hosting, host) {
            (Some(hosting), Some(host)) => BoxDispatch::AvailableWithSession(hosting, host),
            (Some(hosting), None) => BoxDispatch::Available(hosting),
            (None, _) => BoxDispatch::Unavailable,
        },
    )
    .await
}

pub async fn claim_with_ready_box(
    pool: &PgPool,
    worker: &WorkerRegistration,
    application: Option<ApplicationId>,
    lease_ms: i32,
    max_queue_ms: i32,
    candidate: BoxCandidate,
) -> Result<Option<ClaimedRun>, StoreError> {
    match dispatch_scoped_run(
        pool,
        worker,
        DispatchScope {
            adapter: ADAPTER,
            application,
        },
        lease_ms,
        max_queue_ms,
        BoxDispatch::Ready(candidate),
    )
    .await?
    {
        Dispatch::Claimed(run) => Ok(Some(*run)),
        Dispatch::Idle | Dispatch::PrepareBox(_) => Ok(None),
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "Claim and attempt creation share one transaction"
)]
pub(super) async fn dispatch_scoped_run(
    pool: &PgPool,
    worker: &WorkerRegistration,
    scope: DispatchScope<'_>,
    lease_ms: i32,
    max_queue_ms: i32,
    boxes: BoxDispatch,
) -> Result<Dispatch, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
        .await?;
    query("SELECT set_config('patina.long_run_control','on',true),set_config('patina.limit_waits','on',true)")
        .execute(&mut *tx)
        .await?;
    let preparation_id = boxes.ready().map(|candidate| candidate.preparation_id);
    let Some((mut row, admission, ledger)) =
        next_fair_run(&mut tx, scope, worker, max_queue_ms, &boxes).await?
    else {
        tx.commit().await?;
        return Ok(Dispatch::Idle);
    };
    let Some(access) = claim_access(&mut tx, &row).await? else {
        fail_unclaimable(&mut tx, &row, REVOKED_PROFILE).await?;
        ledger.retire(&mut tx).await?;
        tx.commit().await?;
        return Ok(Dispatch::Idle);
    };
    let Ok(harness) = harness(&row.settings) else {
        let message = format!("The profile's harness settings are not valid for {AUTHORITY}.");
        fail_unclaimable(&mut tx, &row, &message).await?;
        ledger.retire(&mut tx).await?;
        tx.commit().await?;
        return Ok(Dispatch::Idle);
    };
    if row.needs_box && preparation_id.is_none() {
        let Some(fence) = row.fence.checked_add(1) else {
            return Ok(Dispatch::Idle);
        };
        let identity = RunFence {
            application_id: ApplicationId(row.application_id),
            run_id: RunId(row.id),
            fence,
        };
        let execution_deadline_at: Option<_> = query_scalar(
            "SELECT execution_deadline_at FROM run WHERE (application_id, id) = ($1, $2)",
        )
        .bind(identity.application_id.0)
        .bind(identity.run_id.0)
        .fetch_one(&mut *tx)
        .await?;
        let preparation_id = reserve_box_preparation(&mut tx, identity).await?;
        let session_box = match session_boxes::reserve(
            &mut tx,
            &row,
            identity,
            preparation_id,
            boxes.session_host(),
        )
        .await?
        {
            Placement::Wait => return Ok(Dispatch::Idle),
            Placement::Fresh => None,
            Placement::Persistent(reservation) => Some(Box::new(reservation)),
        };
        if !ledger.prepare(&mut tx, identity).await? {
            return Ok(Dispatch::Idle);
        }
        let budget = match (execution_deadline_at, row.deadline_ms) {
            (Some(at), _) => BoxBudget::Until(at),
            (None, Some(ms)) => BoxBudget::BeforeClaim(i64::from(ms)),
            (None, None) => {
                let Some(deadline) = ledger.deadline(&mut tx).await? else {
                    return Ok(Dispatch::Idle);
                };
                BoxBudget::BeforeClaim(deadline.remaining_ms)
            }
        };
        let max_run_ms = boxes.max_lifetime_ms().ok_or(StoreError::LedgerInvariant)?;
        tx.commit().await?;
        return Ok(Dispatch::PrepareBox(BoxCandidate {
            identity,
            preparation_id,
            budget,
            max_run_ms,
            network_hosts: row.network_hosts,
            session_box,
        }));
    }
    // Keep the queued-to-running transition (and its long-run control trigger)
    // inside the locked ready claim. A failed claim rolls this back too.
    if let Some(id) = preparation_id {
        query(
            "UPDATE run SET status='queued' WHERE (application_id,id,fence)=($1,$2,$3)
               AND status='waiting_mcp_task' AND box_wait_tool_call_id IS NOT NULL
               AND box_preparation_id=$4 AND box_preparation_expires_at>clock_timestamp()",
        )
        .bind(row.application_id)
        .bind(row.id)
        .bind(row.fence)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    }
    let claimed: Option<(i32, Option<i32>, bool, Option<Uuid>)> = query_as(concat!(
        "WITH claimed AS (
             UPDATE run SET status = 'running', fence = fence + 1, lease_owner = $3::uuid::text,
                 durable_fence = fence + 1,
                 long_run_control = true,
                 step_sequence = step_sequence + 1,
                 lease_expires_at = clock_timestamp() + $4 * interval '1 ms',
                 last_event_seq = last_event_seq + 1, updated_at = clock_timestamp(),
                  gateway_claim_binding = CASE WHEN gateway_version = 1 THEN
                      (SELECT jsonb_build_object('name', a.tool_gateway_name, 'url', a.tool_gateway_url)
                       FROM application a WHERE a.id = run.application_id
                       AND a.gateway_registration_generation = run.gateway_registration_generation)
                  END,
                  box_eligible = COALESCE(box_eligible,$8),
                  box_session_requests = box_session_requests + $9::bool::int,
                  box_session_restarts = box_session_restarts + $10::bool::int,
                  box_attached_fence = CASE WHEN $7::uuid IS NOT NULL THEN fence + 1 END,
                  box_opened_at = COALESCE(box_opened_at, CASE WHEN $7::uuid IS NOT NULL THEN clock_timestamp() END),
                  box_preparation_id = NULL, box_preparation_expires_at = NULL,
                  execution_deadline_at = COALESCE(execution_deadline_at, LEAST(
                      clock_timestamp() + deadline_ms * interval '1 ms',
                      (SELECT workflow_deadline(j.deadline_at,j.paused_budget) FROM team_job j JOIN team_turn x
                       ON (x.application_id,x.root_id)=(j.application_id,j.id) WHERE (x.application_id,x.run_id)=(run.application_id,run.id)),
                      (SELECT workflow_deadline(w.deadline_at,w.paused_budget) FROM workflow w
                       WHERE (w.application_id, w.id) = (run.application_id, run.workflow_id) AND w.rust_owned)))
             WHERE application_id = $1 AND id = $2 AND status = 'queued' AND cancel_requested_at IS NULL
               AND (step_sequence > 0 OR execution_deadline_at IS NOT NULL OR created_at > clock_timestamp() - (
                   SELECT ", queue_timeout_ms!("$6"), " FROM session s
                   LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
                   WHERE (s.application_id, s.id) = (run.application_id, run.session_id)) * interval '1 ms')
               AND (execution_deadline_at IS NULL OR execution_deadline_at > clock_timestamp())
               AND (workflow_id IS NULL OR EXISTS (
                   SELECT FROM workflow w WHERE (w.application_id, w.id) = (run.application_id, run.workflow_id)
                     AND w.rust_owned AND w.status = 'running' AND w.cancel_requested_at IS NULL AND NOT workflow_cancel_pending(w.application_id,w.id)
                     AND workflow_deadline(w.deadline_at,w.paused_budget) > clock_timestamp()))
               AND ($7::uuid IS NULL OR (box_preparation_id = $7 AND box_preparation_expires_at > clock_timestamp()
                    AND (NOT $9::bool OR EXISTS (
                        SELECT FROM session_box b WHERE (b.application_id,b.run_id,b.preparation_id)=(run.application_id,run.id,$7)
                          AND b.state='active' AND NOT b.retire_on_stop AND b.active_until>clock_timestamp()))))
             RETURNING application_id, id AS run_id, fence, last_event_seq, step_sequence,
                 CASE WHEN execution_deadline_at IS NOT NULL THEN
                     GREATEST(1, ceil(extract(epoch FROM execution_deadline_at - clock_timestamp()) * 1000))::int END
                     AS remaining_ms,
                 (run.step_sequence > 1 OR recovery_count > 0
                  OR EXISTS (SELECT FROM run_agent_checkpoint c
                         WHERE (c.application_id, c.run_id) = (run.application_id, run.id))
                  OR EXISTS (SELECT FROM run_mcp_task t
                         WHERE (t.application_id, t.run_id) = (run.application_id, run.id)
                           AND t.phase = 'ready')) AS resumed,
                 (SELECT x.root_id FROM team_turn x
                  WHERE (x.application_id,x.run_id)=(run.application_id,run.id)) AS team_root_id
         ), resumed_turn AS (
             DELETE FROM run_partial_turn p USING claimed c
             WHERE c.resumed AND (p.application_id,p.run_id)=(c.application_id,c.run_id)
         ), checkpoint AS (
             INSERT INTO run_step (application_id, run_id, sequence, fence, kind, payload)
             SELECT application_id, run_id, step_sequence, fence, 'started', 'null'::jsonb
             FROM claimed
         ), started AS (
             INSERT INTO run_event (application_id, run_id, seq, type, payload)
             SELECT application_id, run_id, last_event_seq,
                    CASE WHEN resumed THEN 'status.changed' ELSE 'run.started' END,
                    CASE WHEN resumed THEN '{\"status\":\"running\"}'::jsonb ELSE $5 END
             FROM claimed
         ), consumed AS (
             DELETE FROM outbox o USING claimed c WHERE o.run_id = c.run_id AND o.topic = 'run.dispatch'
         )
         SELECT fence, remaining_ms, resumed, team_root_id FROM claimed"
    ))
    .bind(row.application_id)
    .bind(row.id)
    .bind(worker.instance_id)
    .bind(lease_ms)
    .bind({
        let mut event = json!({});
        if let Some(id) = row.profile_id {
            event = json!({"profileId":id,"profileRevision":row.profile_revision});
        }
        if let Some(agent) = row.agent_identity {
            event["agent"] = agent;
        }
        event
    })
    .bind(max_queue_ms)
    .bind(preparation_id)
    .bind(row.box_enabled)
    .bind(boxes.ready().is_some_and(|c| c.session_box.is_some()))
    .bind(boxes.ready().and_then(|c| c.session_box.as_ref()).is_some_and(|s|s.restarted))
    .fetch_optional(&mut *tx)
    .await?;
    let Some((fence, _remaining_ms, resumed, team_root_id)) = claimed else {
        return Ok(Dispatch::Idle);
    };
    let fence = RunFence {
        application_id: ApplicationId(row.application_id),
        run_id: RunId(row.id),
        fence,
    };
    query(
        "INSERT INTO attempt (run_id, fence, worker_id, provider_key_id, subscription_account_id)
           VALUES ($1, $2, $3::uuid::text, $4, $5)",
    )
    .bind(fence.run_id.0)
    .bind(fence.fence)
    .bind(worker.instance_id)
    .bind(admission.credential.provider_key_id)
    .bind(admission.credential.subscription_account_id)
    .execute(&mut *tx)
    .await?;
    if !resumed {
        crate::run::run_anomalies::start(
            &mut tx,
            fence,
            crate::access::profiles::effective_model(&row.settings, row.model.as_deref()),
            harness.anomalies,
        )
        .await?;
    }
    admission.acquire(&mut tx, fence).await?;
    query(
        "UPDATE run SET lease_expires_at = clock_timestamp() + $4 * interval '1 ms'
         WHERE application_id = $1 AND id = $2 AND fence = $3",
    )
    .bind(fence.application_id.0)
    .bind(fence.run_id.0)
    .bind(fence.fence)
    .bind(lease_ms)
    .execute(&mut *tx)
    .await?;
    let planning = if ledger.owns_plan() {
        Some(Box::new(
            query_as::<_, PlanningOwner>(
                "SELECT s.tenant_id,s.actor_id,r.snapshot_id FROM run r JOIN session s
             ON (s.application_id,s.id)=(r.application_id,r.session_id)
             WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)",
            )
            .bind(fence.application_id.0)
            .bind(fence.run_id.0)
            .bind(fence.fence)
            .fetch_one(&mut *tx)
            .await?,
        ))
    } else {
        None
    };
    let child_agents = if ledger.permits_tool(patina_tools::children::NAME, false) {
        row.child_agents.map(|j| j.0).unwrap_or_default()
    } else {
        Vec::new()
    };
    let delegate = ledger.permits_tool(patina_tools::delegate::NAME, false);
    let reporting = ledger.permits_tool(patina_tools::problem::NAME, false);
    let binding = ledger.authority().clone();
    let Some(effective) = ledger
        .claimed(&mut tx, fence, preparation_id.is_some())
        .await?
    else {
        return Ok(Dispatch::Idle);
    };
    tx.commit().await?;
    let mut box_tools = crate::access::policy::box_tool_access(
        row.box_enabled,
        row.execution_policy.as_ref(),
        &row.max_native_tools,
    );
    let mut web_search = if row.web_search_off == Some(true) {
        EffectiveWebSearch::Off
    } else {
        crate::access::policy::effective_web_search(
            &row.settings,
            row.execution_policy.as_ref(),
            &row.max_web_search,
        )
    };
    {
        use patina_runtime::authority::{Native, Right, Search};
        let p = binding.permissions;
        row.model = Some(binding.model);
        row.settings["askUser"] = json!(p.rights.contains(&Right::Ask));
        row.settings["delegate"] = json!(delegate);
        row.box_enabled &= p.rights.contains(&Right::Sandbox);
        if !row.box_enabled || !p.rights.contains(&Right::Workspace) || p.native != Native::Full {
            box_tools = BoxToolAccess::None;
        }
        if !row.box_enabled {
            row.settings["sandboxMode"] = json!("off");
        }
        if let EffectiveWebSearch::Enabled { mode, domains } = &mut web_search {
            if p.search == Search::Cached {
                *mode = EffectiveSearchMode::Cached;
            }
            if let Some(allowed) = &p.domains {
                if domains.is_empty() {
                    domains.extend(allowed.iter().cloned());
                } else {
                    domains.retain(|d| allowed.contains(d));
                }
            }
            if p.search == Search::Off || (p.domains.is_some() && domains.is_empty()) {
                web_search = EffectiveWebSearch::Off;
            }
        }
    }
    Ok(Dispatch::Claimed(Box::new(ClaimedRun {
        reporting,
        planning,
        child_agents,
        split_owner_node_id: row.split_owner_node_id,
        harness,
        team_root_id: team_root_id.map(RunId),
        workflow_id: row.workflow_id.map(WorkflowId),
        gateway_requested: row.gateway_requested,
        external_servers: row.external_servers,
        fence,
        session_id: SessionId(row.session_id),
        input: row.input,
        context: row.context,
        reasoning_effort: row.reasoning_effort,
        instructions: row.instructions,
        output_schema: row.output_schema,
        deadline_ms: Some(i32::try_from(effective.remaining_ms).unwrap_or(i32::MAX)),
        effective_deadline: Some(effective.at),
        resumed,
        access,
        max_output_tokens: row.max_output_tokens,
        model: row.model,
        effective_sandbox: if row.box_enabled {
            patina_contracts::admin::SandboxMode::from_settings(&row.settings)
        } else {
            patina_contracts::admin::SandboxMode::Off
        },
        box_tools,
        web_search,
        settings: row.settings,
        pinned: row.pinned.map(|model| model.0),
        credential_ref: row.credential_ref,
        image_input: row.image_input.unwrap_or(false),
    })))
}

async fn claim_access(
    tx: &mut PgConnection,
    row: &QueuedRun,
) -> Result<Option<ClaimAccess>, StoreError> {
    // Model-free gateway sessions have no profile.
    if row.profile_id.is_none() {
        return Ok(Some(ClaimAccess::Execute));
    }
    let run = RunFence {
        application_id: ApplicationId(row.application_id),
        run_id: RunId(row.id),
        fence: row.fence,
    };
    if profile_granted(tx, run).await? == Some(true) {
        return Ok(Some(ClaimAccess::Execute));
    }
    let ready = query_scalar::<_,bool>(
        "SELECT EXISTS(SELECT FROM workflow_call c JOIN run r
         ON (r.application_id,r.id,r.wait_generation)=(c.application_id,c.parent_run_id,c.wait_generation)
         WHERE c.application_id=$1 AND c.parent_run_id=$2 AND c.state='ready')",
    )
    .bind(row.application_id)
    .bind(row.id)
    .fetch_one(tx)
    .await?;
    Ok(ready.then_some(ClaimAccess::DeliverWorkflowResult))
}

const REVOKED_PROFILE: &str = "The application no longer has access to this profile.";

async fn fail_unclaimable(
    tx: &mut PgConnection,
    row: &QueuedRun,
    message: &str,
) -> Result<(), StoreError> {
    query(concat!("WITH pending AS MATERIALIZED (
            SELECT parked_tool_call($1,$2) AS call, ",unsafe_recovery!()," AS unresolved
            FROM run r WHERE (r.application_id,r.id)=($1,$2)),
        failed AS (UPDATE run SET
            status=CASE WHEN unresolved THEN 'needs_attention' ELSE 'failed' END::run_status,
            attention=CASE WHEN unresolved THEN 'recovery_unsupported' END,
            attention_at=CASE WHEN unresolved THEN clock_timestamp() END,
            failure_code=CASE WHEN NOT unresolved THEN 'unsupported_capability' END,
            failure_message=CASE WHEN NOT unresolved THEN $3 END,
            updated_at=clock_timestamp(),finished_at=CASE WHEN NOT unresolved THEN clock_timestamp() END,
            box_preparation_id=NULL,box_preparation_expires_at=NULL,
            last_event_seq=last_event_seq+1+(pending.call IS NOT NULL)::int
            FROM pending WHERE (application_id,id)=($1,$2) AND status IN ('queued','waiting_mcp_task')
            RETURNING id,last_event_seq,failure_code,failure_message,pending.call,pending.unresolved),
        consumed AS (DELETE FROM outbox o USING failed f WHERE o.run_id=f.id AND o.topic='run.dispatch'),
        closed AS (INSERT INTO run_event(application_id,run_id,seq,type,payload)
            SELECT $1,$2,last_event_seq-1,'tool.completed',jsonb_build_object('toolCallId',call,
                'outcome',CASE WHEN unresolved THEN 'uncertain' ELSE 'failed' END)
            FROM failed WHERE call IS NOT NULL)
        INSERT INTO run_event(application_id,run_id,seq,type,payload)
            SELECT $1,$2,last_event_seq,CASE WHEN unresolved THEN 'status.changed' ELSE 'run.failed' END,
                CASE WHEN unresolved THEN jsonb_build_object('status','needs_attention')
                ELSE jsonb_build_object('failure',jsonb_build_object('code',failure_code,'message',failure_message)) END FROM failed"))
        .bind(row.application_id).bind(row.id).bind(message).execute(tx).await?;
    Ok(())
}
