use std::collections::BTreeMap;

use patina_contracts::admin::{
    AdminLiveQuery, AdminLiveSnapshot, CapacityCredentialRef, LiveApplication, LiveFinishedCounts,
    LiveHeldCount, LiveProviderScope, LiveRun, LiveRunnerHost, LiveTotals, LiveWorker,
};
use sqlx::{PgPool, query, query_as, query_scalar, types::Json};

use crate::{
    StoreError,
    admin::runs::effective_model,
    box_capacity::needs_box,
    execution::{
        ADAPTER, mapped_provider_scopes, plain_agent_run, worker_compatible,
        worker_supports_unretained,
    },
    provider_capacity::{credential_lookup, effective_cooldown, live_permits},
};

const RUNS_SQL: &str = concat!(
    "WITH pending AS MATERIALIZED (
         SELECT r.id, r.application_id, r.created_at, p.credential_ref,
                r.box_preparation_expires_at, r.box_start_failures,
                GREATEST(r.capacity_retry_at, dispatch.due_at) AS due_at,
                r.cancel_requested_at IS NOT NULL OR r.execution_deadline_at <= now()
                    OR p.adapter <> $1 OR NOT ", plain_agent_run!(), " AS ineligible,
                ", needs_box!(), " AS needs_box,
                r.deadline_ms, r.fence, r.retention IS NOT NULL AS unretained,
                (s.execution_policy ? 'network') IS TRUE AS named_network
         FROM run r
         JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
         LEFT JOIN LATERAL (
             SELECT CASE WHEN r.retention = 'none' AND o.eligible_at = 'infinity'
                         THEN NULL ELSE o.eligible_at END AS due_at
             FROM outbox o WHERE o.run_id = r.id AND o.topic = 'run.dispatch'
             ORDER BY o.eligible_at DESC, o.id DESC LIMIT 1
         ) dispatch ON true
         WHERE r.status = 'queued'
     ), ", mapped_provider_scopes!(), ",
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
         SELECT (adapters->$1::text->>'providerKeyId') AS key_id,
                (adapters->$1::text->'subscriptionsResolved') IS NOT DISTINCT FROM 'true'::jsonb AS subscriptions,
                ", worker_supports_unretained!("$1::text"), " AS unretained,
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
                        ", worker_compatible!("q.credential_ref", "worker.key_id", "worker.subscriptions", "q.unretained", "worker.unretained"), " AS compatible
                 FROM live_workers worker
             ) candidates
         ) w
         LEFT JOIN blocked b USING (credential_ref)
     ), reasons AS (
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
                                 AND status IN ('running', 'waiting_approval', 'recovering')) AS active
         FROM run WHERE status IN ('queued', 'running', 'waiting_approval', 'waiting_mcp_task', 'recovering')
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
         JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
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

const HOSTS_SQL: &str = "WITH hosts AS (
        SELECT h.id, h.slots, count(r.host_id) AS \"slotsInUse\"
        FROM runner_host h
        LEFT JOIN runner_reservation r ON r.host_id = h.id AND r.released_at IS NULL
        GROUP BY h.id
    )
    SELECT COALESCE(jsonb_agg(h ORDER BY h.id), '[]') FROM hosts h";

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
    let Json(workers): Json<Vec<LiveWorker>> = query_scalar(WORKERS_SQL)
        .bind(ADAPTER)
        .fetch_one(&mut *tx)
        .await?;
    let Json(recorded_runner_hosts): Json<Vec<LiveRunnerHost>> =
        query_scalar(HOSTS_SQL).fetch_one(&mut *tx).await?;
    let scope_rows: Vec<ScopeRow> = query_as(SCOPES_SQL).fetch_all(&mut *tx).await?;
    tx.commit().await?;

    let provider_limit_scopes = scope_rows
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
        .collect();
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
        provider_limit_scopes,
        recorded_runner_hosts,
        oldest_queued_runs,
        longest_running_runs,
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
