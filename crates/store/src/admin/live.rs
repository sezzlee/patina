use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, ProfileId, RunId,
    admin::{
        AdminLiveQuery, AdminLiveSnapshot, CapacityCredentialRef, LiveActivityKind,
        LiveApplication, LiveBoard, LiveBoardRun, LiveFinishedCounts, LiveHeldCount,
        LiveHeldReason, LiveProviderScope, LiveRun, LiveRunActivity, LiveRunOutcome, LiveRunState,
        LiveRunUsage, LiveTotals, LiveWorker,
    },
};
use sqlx::{FromRow, PgConnection, PgPool, query, query_as, query_scalar, types::Json};
use uuid::Uuid;

use crate::{
    StoreError,
    access::profiles::ADAPTER,
    admin::runs::effective_model,
    box_capacity::{box_lifetime_ms, needs_box},
    execution::{mapped_provider_scopes, plain_agent_run, worker_compatible},
    provider::provider_capacity::{credential_lookup, effective_cooldown, live_permits},
};

macro_rules! pending_queue {
    () => {
        concat!(
            "pending AS MATERIALIZED (
         SELECT r.id, r.application_id, r.created_at, p.credential_ref,
                r.box_preparation_expires_at, r.box_start_failures,
                dispatch.due_at,
                r.cancel_requested_at IS NOT NULL OR (r.execution_deadline_at <= now()) IS TRUE
                    OR coalesce(p.adapter,'patina') <> $1 OR NOT ", plain_agent_run!(), " AS ineligible,
                ", needs_box!(), " AS needs_box,
                ",box_lifetime_ms!()," AS deadline_ms, r.fence,
                (s.execution_policy ? 'network') IS TRUE AS named_network
         FROM run r
         JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
         LEFT JOIN LATERAL (
             SELECT o.eligible_at AS due_at
             FROM outbox o WHERE o.run_id = r.id AND o.topic = 'run.dispatch'
             ORDER BY o.eligible_at DESC, o.id DESC LIMIT 1
         ) dispatch ON true
         WHERE r.status = 'queued'
     )"
        )
    };
}

macro_rules! queue_classification {
    () => {
        concat!(
            mapped_provider_scopes!(), ",
     scope_status AS MATERIALIZED (
         SELECT lim.id, ", effective_cooldown!(), " AS cooldown_until,
                CASE WHEN lim.max_concurrent IS NOT NULL THEN (", live_permits!("now()"), ")
                     >= lim.max_concurrent ELSE false END AS is_full
         FROM (SELECT scope_id AS id FROM mapped UNION SELECT shared_scope_id FROM mapped) scopes
         JOIN provider_limit_scope lim USING (id)
     ), blocked AS (
         SELECT m.credential_ref, max(s.cooldown_until) FILTER (WHERE s.cooldown_until > now()) AS until,
                bool_or(s.is_full) AS is_full
         FROM mapped m JOIN scope_status s ON s.id IN (m.scope_id, m.shared_scope_id)
         GROUP BY m.credential_ref
     ), live_workers AS MATERIALIZED (
         -- Classification only asks whether any worker can serve a run.
         -- Check each distinct set of capabilities once per queued run.
         SELECT DISTINCT (adapters->$1::text->>'providerKeyId') AS key_id,
                (adapters->$1::text->'subscriptionsResolved') IS NOT DISTINCT FROM 'true'::jsonb AS subscriptions,
                box_max_run_ms, box_named_network,
                CASE WHEN box_capacity_expires_at > now() THEN box_capacity_available END AS available
         FROM worker_registration
         WHERE expires_at > now() AND NOT draining AND adapters ? $1
     ), classified AS MATERIALIZED (
         SELECT q.id, q.application_id, q.created_at,
                CASE
                    WHEN q.ineligible THEN 'dispatch_ineligible'
                    WHEN q.box_preparation_expires_at > now() THEN 'box_preparation_in_progress'
                    WHEN q.due_at > now() AND q.needs_box AND q.box_start_failures > 0
                        THEN 'box_preparation_retry'
                    WHEN q.due_at > now() THEN 'dispatch_deferred'
                    WHEN q.needs_box AND q.fence = 2147483647
                        THEN 'box_capacity_unavailable'
                    WHEN NOT COALESCE(w.compatible, false) THEN 'no_compatible_worker'
                    WHEN q.needs_box AND NOT COALESCE(w.box_available, false) THEN
                        CASE
                            WHEN w.box_unknown THEN 'box_capacity_unknown'
                            WHEN w.compatible_host THEN 'box_capacity_full'
                            WHEN w.hostable THEN 'no_compatible_worker'
                            ELSE 'box_capacity_unavailable'
                        END
                    WHEN b.until IS NOT NULL THEN 'provider_scope_cooling_down'
                    WHEN b.is_full THEN 'provider_scope_full'
                END AS reason,
                b.until AS cooldown_until, q.box_preparation_expires_at, q.due_at
         FROM pending q
         CROSS JOIN LATERAL (
             SELECT bool_or(compatible) AS compatible, bool_or(hostable) AS hostable,
                    bool_or(hostable) FILTER (WHERE compatible) AS compatible_host,
                    bool_or(hostable AND available) FILTER (WHERE compatible) AS box_available,
                    bool_or(available IS NULL AND (hostable OR box_max_run_ms IS NULL))
                        FILTER (WHERE compatible) AS box_unknown
             FROM (
                 SELECT box_max_run_ms, available,
                        q.deadline_ms <= box_max_run_ms AND (NOT q.named_network OR box_named_network) AS hostable,
                        ", worker_compatible!("q.credential_ref", "worker.key_id", "worker.subscriptions"), " AS compatible
                 FROM live_workers worker
             ) candidates
         ) w
         LEFT JOIN blocked b USING (credential_ref)
     )"
        )
    };
}

const RUNS_SQL: &str = concat!(
    "WITH ", pending_queue!(), ", ", queue_classification!(), ", reasons AS (
         SELECT application_id, reason, count(*) AS count,
                max(NULLIF(cooldown_until, 'infinity')) FILTER
                    (WHERE reason = 'provider_scope_cooling_down') AS latest_until
         FROM classified WHERE reason IS NOT NULL GROUP BY application_id, reason
     ), reason_counts AS (
         SELECT application_id, jsonb_agg(jsonb_build_object(
                    'reason', reason, 'count', count, 'latestUntil', latest_until
                ) ORDER BY reason) AS reasons
         FROM reasons GROUP BY application_id
     ), queue_counts AS (
         SELECT application_id, count(*) FILTER (WHERE reason IS NULL) AS queued,
                count(*) FILTER (WHERE reason IS NOT NULL) AS held, min(created_at) AS oldest
         FROM classified GROUP BY application_id
     ), active_counts AS (
         SELECT application_id, count(*) FILTER (WHERE status = 'running') AS running,
                count(*) FILTER (WHERE workflow_id IS NULL
                                 AND status = 'running') AS active
         FROM run WHERE status IN ('queued', 'running', 'waiting_mcp_task')
         GROUP BY application_id
     ), waiting_counts AS (
         SELECT application_id, count(*) AS waiting
         FROM run WHERE status IN ('queued', 'waiting_mcp_task')
         GROUP BY application_id
     ), queue_waits AS (
         SELECT r.application_id, count(*) AS started,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY GREATEST(0, extract(epoch FROM t.started_at - r.created_at))) AS p50,
                percentile_cont(0.95) WITHIN GROUP (ORDER BY GREATEST(0, extract(epoch FROM t.started_at - r.created_at))) AS p95
         FROM application a
         JOIN run r ON r.application_id = a.id AND r.created_at > now() - interval '15 minutes'
         JOIN attempt t ON (t.run_id, t.fence) = (r.id, 1)
         GROUP BY r.application_id
     ), app_rows AS (
         SELECT a.id AS \"applicationId\", a.name AS \"applicationName\",
                a.max_active_runs AS \"maxActiveRuns\", COALESCE(ac.active, 0) AS \"activeRuns\",
                COALESCE(ac.active, 0) >= a.max_active_runs AS \"atActiveRunLimit\",
                COALESCE(wc.waiting, 0) AS \"waitingRuns\", a.max_queued_runs AS \"maxQueuedRuns\",
                COALESCE(wc.waiting, 0) >= a.max_queued_runs AS \"atQueueLimit\",
                jsonb_build_object('startedRuns', COALESCE(qw.started, 0),
                                   'p50Seconds', round(qw.p50::numeric, 1),
                                   'p95Seconds', round(qw.p95::numeric, 1)) AS \"queueWait\",
                COALESCE(ac.running, 0) AS running, COALESCE(q.queued, 0) AS queued,
                COALESCE(q.held, 0) AS held, COALESCE(c.reasons, '[]') AS \"heldReasons\",
                CASE WHEN q.oldest IS NOT NULL THEN
                    GREATEST(0, floor(extract(epoch FROM now() - q.oldest)))::bigint
                END AS \"oldestQueuedAgeSeconds\"
         FROM application a
         LEFT JOIN active_counts ac ON ac.application_id = a.id
         LEFT JOIN queue_counts q ON q.application_id = a.id
         LEFT JOIN reason_counts c ON c.application_id = a.id
         LEFT JOIN waiting_counts wc ON wc.application_id = a.id
         LEFT JOIN queue_waits qw ON qw.application_id = a.id
     ), oldest_queued AS (
         SELECT id, application_id, created_at AS since, reason,
                CASE reason
                    WHEN 'provider_scope_cooling_down' THEN cooldown_until
                    WHEN 'box_preparation_in_progress' THEN box_preparation_expires_at
                    WHEN 'box_preparation_retry' THEN due_at
                    WHEN 'dispatch_deferred' THEN due_at
                END AS until
         FROM classified
         WHERE ($2::uuid IS NULL OR application_id = $2)
           AND ($3::jsonb IS NULL OR reason = ($3 #>> '{}'))
         ORDER BY created_at, id LIMIT 20
     ), longest_running AS (
         SELECT r.id, r.application_id, COALESCE(attempt.started_at, r.updated_at) AS since,
                NULL::text AS reason, NULL::timestamptz AS until
         FROM run r LEFT JOIN attempt ON (attempt.run_id, attempt.fence) = (r.id, r.fence)
         WHERE r.status = 'running' AND ($2::uuid IS NULL OR r.application_id = $2)
           AND $3::jsonb IS NULL
         ORDER BY since, r.id LIMIT 20
     ), run_rows AS (
         SELECT r.id AS \"runId\", r.application_id AS \"applicationId\",
                a.name AS \"applicationName\", s.profile_id AS \"profileId\", r.status,
                ", effective_model!(), " AS model,
                GREATEST(0, floor(extract(epoch FROM now() - x.since)))::bigint AS \"ageSeconds\",
                x.reason AS \"heldReason\", NULLIF(x.until, 'infinity') AS \"heldUntil\", x.since
         FROM (SELECT * FROM oldest_queued UNION ALL SELECT * FROM longest_running) x
         JOIN run r ON (r.application_id, r.id) = (x.application_id, x.id)
         JOIN application a ON a.id = r.application_id
         JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
     )
     SELECT COALESCE((SELECT jsonb_agg(a ORDER BY a.\"applicationName\", a.\"applicationId\") FROM app_rows a), '[]'),
            COALESCE(jsonb_agg(to_jsonb(rr) - 'since' ORDER BY since, \"runId\")
                         FILTER (WHERE status = 'queued'), '[]'),
            COALESCE(jsonb_agg(to_jsonb(rr) - 'since' ORDER BY since, \"runId\")
                         FILTER (WHERE status = 'running'), '[]')
     FROM run_rows rr"
);

const WORKERS_SQL: &str = "WITH held AS (
        SELECT lease_owner, count(*) AS runs
        FROM run WHERE status = 'running' AND lease_expires_at > now() GROUP BY lease_owner
    ), workers AS (
        SELECT w.instance_id AS \"instanceId\", w.worker_id AS name, w.expires_at AS \"expiresAt\",
               GREATEST(0, floor(extract(epoch FROM now() - w.registered_at)))::bigint AS \"registrationAgeSeconds\",
               CASE WHEN w.last_heartbeat_at IS NOT NULL THEN
                   GREATEST(0, floor(extract(epoch FROM now() - w.last_heartbeat_at)))::bigint
               END AS \"lastHeartbeatAgeSeconds\",
               CASE WHEN w.admission_sampled_at IS NOT NULL THEN
                   GREATEST(0, floor(extract(epoch FROM now() - w.admission_sampled_at)))::bigint
               END AS \"admissionSampleAgeSeconds\",
               w.draining, w.slots, LEAST(w.slots, w.admission_slots) AS \"publishedSlots\",
               COALESCE(h.runs, 0) AS \"runsHeld\",
               CASE WHEN w.admission_slots IS NULL THEN 'fixed' ELSE 'resource' END AS \"admissionMode\",
               w.box_max_run_ms AS \"boxMaxRunMs\", w.box_named_network AS \"boxNamedNetwork\"
        FROM worker_registration w LEFT JOIN held h ON h.lease_owner = w.worker_id
        WHERE w.adapters ? $1 AND (w.expires_at > now() OR h.runs > 0)
    )
    SELECT COALESCE(jsonb_agg(w ORDER BY w.\"instanceId\"), '[]') FROM workers w";

const SCOPES_SQL: &str = concat!(
    "WITH names AS (
        SELECT m.scope_id, m.shared_scope_id,
               CASE WHEN k.id IS NOT NULL THEN 'apikey' ELSE s.provider END AS kind,
               COALESCE(k.name, s.name) AS name
        FROM provider_credential_limit m
        LEFT JOIN provider_key k ON k.id = m.provider_key_id
        LEFT JOIN subscription_account s ON s.id = m.subscription_account_id
    ), credentials AS (
        SELECT scope.id, jsonb_agg(jsonb_build_object('kind', n.kind, 'name', n.name)
                         ORDER BY n.kind, n.name) AS refs
        FROM names n CROSS JOIN LATERAL (VALUES (n.scope_id), (n.shared_scope_id)) scope(id)
        WHERE scope.id IS NOT NULL GROUP BY scope.id
    )
    SELECT lim.id, lim.max_concurrent, (",
    live_permits!("now()"),
    ") AS permits_in_use,
           CASE WHEN ",
    effective_cooldown!(),
    " > now() THEN
               NULLIF(",
    effective_cooldown!(),
    ", 'infinity') END AS cooldown_until,
           COALESCE(c.refs, '[]') AS credentials
    FROM provider_limit_scope lim LEFT JOIN credentials c ON c.id = lim.id ORDER BY lim.id"
);

const FINISHED_SQL: &str = "SELECT count(*) FILTER (WHERE status = 'succeeded'),
        count(*) FILTER (WHERE status = 'failed'), count(*) FILTER (WHERE status = 'cancelled')
    FROM (
        SELECT status FROM run WHERE events_purged_at IS NULL
            AND finished_at > now() - interval '5 minutes' AND finished_at <= now()
        UNION ALL
        SELECT status FROM run WHERE events_purged_at IS NOT NULL
            AND finished_at > now() - interval '5 minutes' AND finished_at <= now()
    ) recent";

type RunRows = (
    Json<Vec<LiveApplication>>,
    Json<Vec<LiveRun>>,
    Json<Vec<LiveRun>>,
);
type ScopeRow = (
    uuid::Uuid,
    Option<i32>,
    i64,
    Option<chrono::DateTime<chrono::Utc>>,
    Json<Vec<CapacityCredentialRef>>,
);

async fn load_workers(conn: &mut PgConnection) -> Result<Vec<LiveWorker>, StoreError> {
    let Json(workers) = query_scalar::<_, Json<Vec<LiveWorker>>>(WORKERS_SQL)
        .bind(ADAPTER)
        .fetch_one(conn)
        .await?;
    Ok(workers)
}

async fn load_provider_scopes(
    conn: &mut PgConnection,
) -> Result<Vec<LiveProviderScope>, StoreError> {
    let scope_rows: Vec<ScopeRow> = query_as(SCOPES_SQL).fetch_all(conn).await?;
    Ok(scope_rows
        .into_iter()
        .map(
            |(id, max_concurrent, permits_in_use, cooldown_until, Json(credentials))| {
                LiveProviderScope {
                    id,
                    max_concurrent,
                    permits_in_use,
                    cooldown_until,
                    credentials,
                }
            },
        )
        .collect())
}

pub async fn snapshot(
    pool: &PgPool,
    filters: AdminLiveQuery,
) -> Result<AdminLiveSnapshot, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await?;
    // Compilation can dominate the runtime of this polling query.
    query("SET LOCAL jit = off").execute(&mut *tx).await?;
    let (snapshot_at, needs_attention) =
        query_as("SELECT now(), (SELECT count(*) FROM run WHERE status = 'needs_attention')")
            .fetch_one(&mut *tx)
            .await?;
    let (Json(applications), Json(oldest_queued_runs), Json(longest_running_runs)): RunRows =
        query_as(RUNS_SQL)
            .bind(ADAPTER)
            .bind(filters.application_id.map(|id| id.0))
            .bind(filters.reason.map(Json))
            .fetch_one(&mut *tx)
            .await?;
    let (succeeded, failed, cancelled) = query_as(FINISHED_SQL).fetch_one(&mut *tx).await?;
    let workers = load_workers(&mut tx).await?;
    let box_hosts = query_scalar::<_, Json<patina_contracts::admin::LiveBoxHost>>(BOX_HOSTS)
        .bind(filters.application_id.map(|id| id.0))
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(|row| row.0)
        .collect();
    let app = filters.application_id.map(|id| id.0);
    let box_waiters = query_scalar(
        "SELECT count(*) FROM run WHERE status='waiting_mcp_task'
         AND box_wait_tool_call_id IS NOT NULL AND ($1::uuid IS NULL OR application_id=$1)",
    )
    .bind(app)
    .fetch_one(&mut *tx)
    .await?;
    let box_usage = query_scalar::<_, Json<patina_contracts::admin::LiveBoxUsage>>(BOX_USAGE)
        .bind(app)
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(|row| row.0)
        .collect();
    let provider_limit_scopes = load_provider_scopes(&mut tx).await?;
    tx.commit().await?;
    let totals = totals(
        &applications,
        needs_attention,
        LiveFinishedCounts {
            succeeded,
            failed,
            cancelled,
        },
    );
    Ok(AdminLiveSnapshot {
        snapshot_at,
        totals,
        applications,
        workers,
        box_hosts,
        box_waiters,
        box_usage,
        provider_limit_scopes,
        oldest_queued_runs,
        longest_running_runs,
    })
}

pub const BOARD_LIMIT: i64 = 500;
const FINISHED_VISIBLE_SECONDS: i32 = 30;

const BOARD_SQL: &str = concat!(
    "WITH ",
    pending_queue!(),
    ", ",
    queue_classification!(),
    ", picked AS (
         SELECT x.application_id, x.id FROM (
             SELECT application_id, id, status, created_at FROM run
             WHERE status IN ('queued', 'running', 'waiting_mcp_task')
             UNION ALL
             SELECT application_id, id, status, created_at FROM run WHERE status = 'needs_attention'
             UNION ALL
             SELECT application_id, id, status, created_at FROM run
             WHERE finished_at > now() - make_interval(secs => $2) AND events_purged_at IS NULL
         ) x
         ORDER BY CASE x.status WHEN 'running' THEN 0 WHEN 'waiting_mcp_task' THEN 1
                      WHEN 'queued' THEN 2 WHEN 'needs_attention' THEN 3 ELSE 4 END,
                  x.created_at, x.id
         LIMIT $3
     )
     SELECT r.id, r.application_id, a.name AS application_name, s.profile_id,
            ", effective_model!(), " AS model, p.credential_ref, r.status::text AS status,
            r.cancel_requested_at IS NOT NULL AS cancel_requested,
            CASE WHEN r.status = 'queued'
                 THEN date_trunc('milliseconds', COALESCE(NULLIF(o.eligible_at, 'infinity'), o.created_at, r.created_at))
                 ELSE r.created_at END AS queued_at,
            CASE WHEN r.status <> 'queued' THEN att.started_at END AS started_at,
            r.finished_at, r.failure_code, r.input_tokens, r.output_tokens,
            w.instance_id AS worker_id, to_jsonb(c.reason) AS held_reason,
            CASE c.reason
                WHEN 'provider_scope_cooling_down' THEN NULLIF(c.cooldown_until, 'infinity')
                WHEN 'box_preparation_in_progress' THEN c.box_preparation_expires_at
                WHEN 'box_preparation_retry' THEN c.due_at
                WHEN 'dispatch_deferred' THEN c.due_at
            END AS held_until,
            r.box_wait_tool_call_id IS NOT NULL AS box_wait,
            COALESCE(inp.open, 0) AS open_inputs, COALESCE(inp.approvals, 0) AS open_approvals,
            ev.type AS last_event_type, ev.tool AS last_event_tool,
            COALESCE(queued_scopes.ids, held_scopes.ids, '{}') AS provider_scope_ids
     FROM picked pk
     JOIN run r ON (r.application_id, r.id) = (pk.application_id, pk.id)
     JOIN application a ON a.id = r.application_id
     JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
     LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
     LEFT JOIN classified c ON c.id = r.id
     LEFT JOIN LATERAL (
         SELECT eligible_at, created_at FROM outbox
         WHERE run_id = r.id AND topic = 'run.dispatch'
         ORDER BY eligible_at DESC, id DESC LIMIT 1
     ) o ON r.status = 'queued'
     LEFT JOIN attempt att ON (att.run_id, att.fence) = (r.id, r.fence)
     LEFT JOIN worker_registration w ON r.status = 'running' AND w.worker_id = r.lease_owner
     LEFT JOIN LATERAL (
         SELECT count(*) FILTER (WHERE i.state = 'open') AS open,
                count(*) FILTER (WHERE i.state = 'open' AND i.kind = 'approval') AS approvals
         FROM run_input i WHERE (i.application_id, i.run_id) = (r.application_id, r.id)
     ) inp ON r.status IN ('running', 'waiting_mcp_task')
     LEFT JOIN LATERAL (
         SELECT e.type, CASE WHEN e.type = 'tool.requested' THEN left(e.payload->>'name', 80) END AS tool
         FROM run_event e WHERE e.run_id = r.id AND e.type <> 'mcp.progress'
         ORDER BY e.seq DESC LIMIT 1
     ) ev ON r.status IN ('running', 'waiting_mcp_task')
     LEFT JOIN LATERAL (
         SELECT array_agg(DISTINCT scope.id) AS ids
         FROM mapped m CROSS JOIN LATERAL (VALUES (m.scope_id), (m.shared_scope_id)) scope(id)
         WHERE m.credential_ref = p.credential_ref AND scope.id IS NOT NULL
     ) queued_scopes ON r.status = 'queued'
     LEFT JOIN LATERAL (
         SELECT array_agg(permit.scope_id) AS ids FROM provider_run_permit permit
         WHERE (permit.application_id, permit.run_id, permit.fence) = (r.application_id, r.id, r.fence)
     ) held_scopes ON r.status = 'running'
     ORDER BY CASE r.status WHEN 'running' THEN 0 WHEN 'waiting_mcp_task' THEN 1
                  WHEN 'queued' THEN 2 WHEN 'needs_attention' THEN 3 ELSE 4 END,
              r.created_at, r.id"
);

#[derive(FromRow)]
struct BoardRow {
    id: Uuid,
    application_id: Uuid,
    application_name: String,
    profile_id: Option<String>,
    model: Option<String>,
    credential_ref: Option<String>,
    status: String,
    cancel_requested: bool,
    queued_at: DateTime<Utc>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
    failure_code: Option<String>,
    input_tokens: Option<i32>,
    output_tokens: Option<i32>,
    worker_id: Option<Uuid>,
    held_reason: Option<Json<LiveHeldReason>>,
    held_until: Option<DateTime<Utc>>,
    box_wait: bool,
    open_inputs: i64,
    open_approvals: i64,
    last_event_type: Option<String>,
    last_event_tool: Option<String>,
    provider_scope_ids: Vec<Uuid>,
}

impl BoardRow {
    fn state(&self) -> LiveRunState {
        let holds_a_lease = matches!(self.status.as_str(), "running" | "waiting_mcp_task");
        match self.status.as_str() {
            "queued" => match self.held_reason.as_ref().map(|reason| reason.0) {
                Some(LiveHeldReason::BoxPreparationInProgress) => LiveRunState::PreparingBox,
                Some(_) => LiveRunState::Held,
                None => LiveRunState::Queued,
            },
            _ if holds_a_lease && self.open_approvals > 0 => LiveRunState::WaitingApproval,
            _ if holds_a_lease && self.open_inputs > 0 => LiveRunState::WaitingInput,
            "running" => LiveRunState::Running,
            "waiting_mcp_task" => LiveRunState::Waiting,
            "needs_attention" => LiveRunState::NeedsAttention,
            _ => LiveRunState::Finished,
        }
    }

    fn activity(&self, state: LiveRunState) -> Option<LiveRunActivity> {
        let kind = match state {
            LiveRunState::WaitingInput | LiveRunState::WaitingApproval => LiveActivityKind::Input,
            LiveRunState::Waiting if self.box_wait => LiveActivityKind::Box,
            LiveRunState::Running | LiveRunState::Waiting => {
                match self.last_event_type.as_deref()? {
                    "tool.requested" => LiveActivityKind::Tool,
                    "subagent.started" => LiveActivityKind::Subagent,
                    "workflow.call.started" => LiveActivityKind::Workflow,
                    "input.requested" => LiveActivityKind::Input,
                    "run.succeeded" | "run.failed" | "run.cancelled" => return None,
                    _ => LiveActivityKind::ModelCall,
                }
            }
            _ => return None,
        };
        Some(LiveRunActivity {
            name: (kind == LiveActivityKind::Tool)
                .then(|| self.last_event_tool.clone())
                .flatten(),
            kind,
        })
    }

    fn into_run(self) -> LiveBoardRun {
        let state = self.state();
        let activity = self.activity(state);
        let outcome = match self.status.as_str() {
            "succeeded" => Some(LiveRunOutcome::Succeeded),
            "failed" => Some(LiveRunOutcome::Failed),
            "cancelled" => Some(LiveRunOutcome::Cancelled),
            _ => None,
        };
        let usage =
            (self.input_tokens.is_some() || self.output_tokens.is_some()).then(|| LiveRunUsage {
                input_tokens: i64::from(self.input_tokens.unwrap_or(0)),
                output_tokens: i64::from(self.output_tokens.unwrap_or(0)),
            });
        let queued = self.status == "queued";
        LiveBoardRun {
            run_id: RunId(self.id),
            application_id: ApplicationId(self.application_id),
            application_name: self.application_name,
            profile_id: self.profile_id.map(ProfileId),
            model: self.model,
            credential_ref: self.credential_ref,
            provider_scope_ids: self.provider_scope_ids,
            state,
            held_reason: self.held_reason.map(|reason| reason.0).filter(|_| queued),
            held_until: self.held_until,
            worker_id: self.worker_id,
            queued_at: self.queued_at,
            started_at: self.started_at,
            finished_at: self.finished_at,
            outcome,
            failure_code: self.failure_code,
            cancel_requested: self.cancel_requested,
            activity,
            usage,
        }
    }
}

pub async fn board(pool: &PgPool) -> Result<LiveBoard, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await?;
    query("SET LOCAL jit = off").execute(&mut *tx).await?;
    let snapshot_at = query_scalar("SELECT now()").fetch_one(&mut *tx).await?;
    let mut rows: Vec<BoardRow> = query_as(BOARD_SQL)
        .bind(ADAPTER)
        .bind(FINISHED_VISIBLE_SECONDS)
        .bind(BOARD_LIMIT + 1)
        .fetch_all(&mut *tx)
        .await?;
    let workers = load_workers(&mut tx).await?;
    let provider_scopes = load_provider_scopes(&mut tx).await?;
    tx.commit().await?;

    let truncated = rows.len() > usize::try_from(BOARD_LIMIT).unwrap_or(usize::MAX);
    if truncated {
        rows.pop();
    }
    Ok(LiveBoard {
        snapshot_at,
        runs: rows.into_iter().map(BoardRow::into_run).collect(),
        truncated,
        workers,
        provider_scopes,
    })
}

fn totals(
    applications: &[LiveApplication],
    needs_attention: i64,
    finished: LiveFinishedCounts,
) -> LiveTotals {
    let mut totals = LiveTotals {
        running: 0,
        queued: 0,
        held: 0,
        needs_attention,
        finished_last_five_minutes: finished,
        held_reasons: Vec::new(),
    };
    let mut reasons = BTreeMap::new();
    for app in applications {
        totals.running += app.running;
        totals.queued += app.queued;
        totals.held += app.held;
        for item in &app.held_reasons {
            let totals = reasons.entry(item.reason).or_insert(LiveHeldCount {
                reason: item.reason,
                count: 0,
                latest_until: None,
            });
            totals.count += item.count;
            totals.latest_until = totals.latest_until.max(item.latest_until);
        }
    }
    totals.held_reasons = reasons.into_values().collect();
    totals
}

// Within the latest launcher incarnation prefer a fresh registration,
// even if a duplicate worker just drained.
const BOX_HOSTS: &str = concat!(
    "WITH samples AS (
         SELECT box_host_sample AS sample, box_host_sampled_at AS sampled_at,
                box_max_run_ms, box_named_network, instance_id,
                COALESCE(box_capacity_expires_at>now() AND expires_at>now() AND NOT draining
                    AND box_capacity_sampled_at=box_host_sampled_at,false) AS fresh,
                max(box_host_sampled_at) OVER (PARTITION BY box_host_sample->>'host',
                    box_host_sample->>'incarnation') AS latest
         FROM worker_registration WHERE box_host_sample IS NOT NULL
           AND box_host_sampled_at>now()-interval '24 hours'
     ), hosts AS (
         SELECT DISTINCT ON (sample->>'host') * FROM samples
         ORDER BY sample->>'host',latest DESC,fresh DESC,sampled_at DESC,instance_id
     ), waiting AS MATERIALIZED (
         SELECT ",box_lifetime_ms!()," AS remaining_ms, (s.execution_policy ? 'network') IS TRUE AS named
         FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
         WHERE r.status='waiting_mcp_task' AND r.box_wait_tool_call_id IS NOT NULL
           AND r.cancel_requested_at IS NULL AND (r.execution_deadline_at>now() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL))
           AND ($1::uuid IS NULL OR r.application_id=$1)
           AND (r.box_preparation_expires_at IS NULL OR r.box_preparation_expires_at<=now())
           AND EXISTS (SELECT FROM outbox d WHERE d.run_id=r.id AND d.topic='run.dispatch' AND d.eligible_at<=now())
     )
     SELECT jsonb_build_object('sample',sample,'sampledAt',sampled_at,'stale',NOT fresh,
        'compatibleWaiters', CASE WHEN fresh AND box_max_run_ms IS NOT NULL THEN
            (SELECT count(*) FROM waiting WHERE remaining_ms<=box_max_run_ms AND (NOT named OR box_named_network))
        END)
     FROM hosts ORDER BY sample->>'host'"
);

// Sandbox telemetry is grouped by the profile's sandbox mode. A gateway step has no sandbox.
const BOX_USAGE: &str = "
SELECT jsonb_build_object(
    'applicationId', r.application_id,'profileId',s.profile_id,'profileRevision',s.profile_revision,
    'model',coalesce(r.model,p.settings->>'model','default'),'sandboxMode',p.settings->>'sandboxMode',
    'outcome',CASE WHEN r.status='waiting_mcp_task' THEN 'waiting' ELSE r.status::text END,
    'workflow',r.workflow_id IS NOT NULL,'started',count(*),'eligible',count(*) FILTER(WHERE box_eligible),
    'opened',count(box_opened_at),'demanded',count(box_demanded_at),
    'acquisitionFailures',count(*) FILTER(WHERE box_demanded_at IS NOT NULL AND box_opened_at IS NULL AND r.status='failed'),
    'withoutBoxWithUploads',count(*) FILTER(WHERE had_uploads AND box_opened_at IS NULL),
    'changedUploadsWithoutBox',count(*) FILTER(WHERE changed_uploads AND box_opened_at IS NULL),
    'unreadableUploads',count(*) FILTER(WHERE had_uploads AND NOT workspace_readable),
    'unused',count(*) FILTER(WHERE box_opened_at IS NOT NULL AND box_operations=0),
    'trivialOnlyV1',count(*) FILTER(WHERE box_operations>0 AND box_operations=box_trivial_v1),
    'sessionRequests',sum(box_session_requests),'sessionRestarts',sum(box_session_restarts),
    'waitMs',coalesce(sum(extract(epoch FROM box_opened_at-box_demanded_at)*1000)
        FILTER(WHERE box_opened_at>=box_demanded_at),0)::bigint,
    'waitCount',count(*) FILTER(WHERE box_opened_at>=box_demanded_at))
FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
JOIN profile_revision p ON (p.profile_id,p.revision)=(s.profile_id,s.profile_revision)
WHERE r.created_at >= now()-interval '24 hours' AND r.box_eligible IS NOT NULL
  AND ($1::uuid IS NULL OR r.application_id=$1)
GROUP BY r.application_id,s.profile_id,s.profile_revision,coalesce(r.model,p.settings->>'model','default'),
         p.settings->>'sandboxMode',r.status,(r.workflow_id IS NOT NULL)
ORDER BY count(*) DESC, r.application_id,s.profile_id,s.profile_revision";
