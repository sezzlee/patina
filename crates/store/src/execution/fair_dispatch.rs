use patina_runtime::fair_queue::{
    FAIR_USAGE_HALF_LIFE_SECONDS, FairUsage, ServiceClass, choose_class,
};
use serde::Deserialize;
use sqlx::{Connection, query, query_as, types::Json};

use super::{
    ApplicationId, FromRow, PgConnection, QueuedRun, StoreError, Uuid, WorkerRegistration,
};
use crate::box_capacity::{BoxDispatch, box_lifetime_ms, needs_box};
use crate::provider_capacity::{
    Admission, Deferral, check_claim, credential_lookup, effective_cooldown, live_permits,
};

const MAX_CANDIDATES: i64 = 256;
const MAX_PAGES: usize = 4;
const USAGE_WINDOW_SECONDS: i32 = FAIR_USAGE_HALF_LIFE_SECONDS * 6;

macro_rules! mapped_provider_scopes {
    () => {
        concat!(
            "mapped AS MATERIALIZED (
                SELECT refs.credential_ref, mapping.scope_id, mapping.shared_scope_id
                FROM (SELECT DISTINCT credential_ref FROM pending WHERE credential_ref IS NOT NULL) refs
                CROSS JOIN LATERAL (",
            credential_lookup!("refs.credential_ref"),
            ") credential
                JOIN provider_credential_limit mapping
                  ON mapping.provider_key_id = credential.provider_key_id
                     OR mapping.subscription_account_id = credential.subscription_account_id
            )"
        )
    };
}

pub(crate) use mapped_provider_scopes;

#[derive(Clone, Copy)]
pub(super) struct DispatchScope<'a> {
    pub adapter: &'a str,
    pub application: Option<ApplicationId>,
}

// Match runtime::fair_queue's hierarchical rank. Rank each class independently;
// the runtime still chooses the class using worker slots and decayed usage.
const CANDIDATES_SQL: &str = concat!(
    "WITH pending AS (
        SELECT r.id AS run_id, r.application_id, r.execution_node_id, r.workflow_id, s.tenant_id, s.actor_id, r.weight,
               date_trunc('milliseconds', COALESCE(NULLIF(o.eligible_at, 'infinity'), o.created_at, r.created_at)) AS queued_at,
               ", background_run!(), " AS background, p.credential_ref, r.retry_provider
        FROM run r
        LEFT JOIN LATERAL (
            SELECT eligible_at, created_at FROM outbox
            WHERE run_id = r.id AND topic = 'run.dispatch'
            ORDER BY eligible_at DESC, id DESC LIMIT 1
        ) o ON true ",
    eligible_profile!(),
    eligible_claim!(""),
    "AND ", worker_compatible!("p.credential_ref", "$3::text", "$5"), "
     AND (NOT ", needs_box!(), " OR s.execution_policy->'network' IS NULL OR ($17 AND EXISTS (
         SELECT FROM application a WHERE a.id=r.application_id
           AND coalesce(s.execution_policy#>'{network,allow}', '[]'::jsonb) <@ to_jsonb(a.box_network_hosts)
           AND (s.execution_policy#>>'{network,packageSources}' IS DISTINCT FROM 'true' OR a.box_network_package_sources))))
     AND $18::jsonb ? r.execution_policy_version
     AND ($16 OR NOT EXISTS (SELECT FROM team_turn x WHERE (x.application_id,x.run_id)=(r.application_id,r.id)))
     AND (NOT ", needs_box!(), " OR ", crate::session_boxes::session_box_eligible!("$15", "$9"), ")
     AND (o.eligible_at IS NULL OR o.eligible_at <= statement_timestamp())
     AND r.id <> ALL($7::uuid[])
     AND (NOT ", needs_box!(), " OR (", box_lifetime_ms!(), " <= $8::bigint AND r.fence < 2147483647))
     AND (($9::uuid IS NULL AND (r.box_preparation_expires_at IS NULL
                                 OR r.box_preparation_expires_at <= statement_timestamp()))
          OR (r.id = $9 AND r.application_id = $10
          AND r.box_preparation_id = $12 AND r.box_preparation_expires_at > statement_timestamp()
         AND r.fence = $11 AND ", needs_box!(), "))
    ), ",
    mapped_provider_scopes!(),
    ", scope_status AS MATERIALIZED (
        SELECT lim.id, ", effective_cooldown!(), " > statement_timestamp() OR lim.credit_exhausted_at IS NOT NULL AS cooling,
               CASE WHEN lim.max_concurrent IS NOT NULL THEN (",
    live_permits!(),
    ") >= lim.max_concurrent ELSE false END AS is_full
        FROM (SELECT scope_id AS id FROM mapped UNION SELECT shared_scope_id FROM mapped) scopes
        JOIN provider_limit_scope lim ON lim.id = scopes.id
    ), blocked AS (
        SELECT mapped.credential_ref,
               CASE WHEN bool_or(status.is_full) THEN 2 WHEN bool_or(status.cooling) THEN 1 END AS deferral
        FROM mapped JOIN scope_status status ON status.id IN (mapped.scope_id, mapped.shared_scope_id)
        GROUP BY mapped.credential_ref
    ), executing AS MATERIALIZED (
        SELECT r.application_id, s.tenant_id, r.workflow_id IS NOT NULL AS workflow_run, count(*)::int AS runs
        FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
        WHERE r.application_id IN (SELECT application_id FROM pending)
          AND (r.workflow_id IS NULL OR EXISTS (SELECT FROM workflow w
               WHERE (w.application_id,w.id) = (r.application_id,r.workflow_id) AND w.rust_owned))
          AND (r.status = 'running'
               OR (r.status IN ('queued','waiting_mcp_task') AND r.box_preparation_expires_at > statement_timestamp()
                   AND r.id IS DISTINCT FROM $9::uuid))
        -- Separate application pools share a single tenant ceiling.
        GROUP BY r.application_id, GROUPING SETS ((r.workflow_id IS NOT NULL), (s.tenant_id))
    ), capped AS (
        SELECT pending.run_id FROM pending JOIN application a ON a.id = pending.application_id
        LEFT JOIN executing app_runs
               ON app_runs.application_id = pending.application_id AND app_runs.tenant_id IS NULL
              AND app_runs.workflow_run = (pending.workflow_id IS NOT NULL)
        LEFT JOIN executing tenant_runs
               ON (tenant_runs.application_id, tenant_runs.tenant_id) = (pending.application_id, pending.tenant_id)
        WHERE COALESCE(app_runs.runs, 0) >= CASE WHEN pending.workflow_id IS NULL
              THEN a.max_active_runs ELSE a.max_active_workflow_runs END
           OR COALESCE(tenant_runs.runs, 0) >= a.max_active_runs_per_tenant
    ), checked AS (
        SELECT pending.*, CASE WHEN NOT pending.retry_provider OR blocked.deferral=2 THEN blocked.deferral END AS deferral FROM pending LEFT JOIN blocked USING (credential_ref)
        WHERE pending.run_id NOT IN (SELECT run_id FROM capped)
    ), usage AS MATERIALIZED (
        SELECT s.application_id, s.tenant_id, s.actor_id,
               coalesce(p.adapter,'patina') = $1 AS in_pool, ", background_run!(), " AS background,
               count(*) FILTER (WHERE a.ended_at IS NULL AND a.fence = r.fence AND r.status = 'running'
                                AND r.lease_expires_at > statement_timestamp()) AS running,
               sum(extract(epoch FROM COALESCE(a.ended_at, statement_timestamp()) - a.started_at)::float8
                   * power(0.5, extract(epoch FROM statement_timestamp()
                               - COALESCE(a.ended_at, statement_timestamp()))::float8 / $13)) AS seconds
        FROM attempt a
        JOIN run r ON r.id = a.run_id
        JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
        LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
        WHERE EXISTS (SELECT FROM checked WHERE deferral IS NULL)
          AND (a.ended_at IS NULL OR a.ended_at > statement_timestamp() - make_interval(secs => $14))
          AND ($2::uuid IS NULL OR r.application_id = $2 OR p.adapter = $1)
        GROUP BY s.application_id, s.tenant_id, s.actor_id, in_pool, background
    ), heads AS (
        SELECT run_id, application_id, execution_node_id, tenant_id, actor_id, background, queued_at,
               first_value(queued_at) OVER app AS app_age,
               first_value(run_id) OVER app AS app_head,
               first_value(weight) OVER tenant AS tenant_weight,
               first_value(queued_at) OVER tenant AS tenant_age,
               first_value(run_id) OVER tenant AS tenant_head,
               first_value(weight) OVER actor AS actor_weight,
               first_value(queued_at) OVER actor AS actor_age,
               first_value(run_id) OVER actor AS actor_head
        FROM checked WHERE deferral IS NULL
        WINDOW app AS (PARTITION BY background, application_id ORDER BY queued_at, run_id),
               tenant AS (PARTITION BY background, application_id, tenant_id ORDER BY queued_at, run_id),
               actor AS (PARTITION BY background, application_id, tenant_id, actor_id ORDER BY queued_at, run_id)
    ), group_usage AS MATERIALIZED (
        SELECT application_id, tenant_id, actor_id, sum(running)::float8 AS running, sum(seconds) AS seconds
        FROM usage
        GROUP BY GROUPING SETS ((application_id), (application_id, tenant_id),
                               (application_id, tenant_id, actor_id))
    ), ranked AS (
        SELECT c.run_id, c.application_id, c.execution_node_id, c.tenant_id, c.actor_id, c.background, row_number() OVER (
            PARTITION BY c.background ORDER BY
                (COALESCE(au.running, 0) + 1) / a.weight, COALESCE(au.seconds, 0) / a.weight, c.app_age, c.app_head,
                (COALESCE(tu.running, 0) + 1) / c.tenant_weight, COALESCE(tu.seconds, 0) / c.tenant_weight,
                c.tenant_age, c.tenant_head,
                (COALESCE(xu.running, 0) + 1) / c.actor_weight, COALESCE(xu.seconds, 0) / c.actor_weight,
                c.actor_age, c.actor_head, c.queued_at, c.run_id
        ) AS position
        FROM heads c JOIN application a ON a.id = c.application_id
        LEFT JOIN group_usage au ON au.application_id = c.application_id AND au.tenant_id IS NULL
        LEFT JOIN group_usage tu ON tu.application_id = c.application_id AND tu.tenant_id = c.tenant_id
                                AND tu.actor_id IS NULL
        LEFT JOIN group_usage xu ON (xu.application_id, xu.tenant_id, xu.actor_id) =
                                    (c.application_id, c.tenant_id, c.actor_id)
    ), actor_rounds AS (
        SELECT *, row_number() OVER (
            PARTITION BY background, application_id, tenant_id, actor_id ORDER BY position
        ) AS actor_round FROM ranked
    ), tenant_rounds AS (
        SELECT *, row_number() OVER (
            PARTITION BY background, application_id, tenant_id ORDER BY actor_round, position
        ) AS tenant_round FROM actor_rounds
    ), application_rounds AS (
        SELECT *, row_number() OVER (
            PARTITION BY background, application_id ORDER BY tenant_round, position
        ) AS application_round FROM tenant_rounds
    ), page AS (
        SELECT run_id, application_id, execution_node_id, background, position, row_number() OVER (
            PARTITION BY background ORDER BY application_round, position
        ) AS page_position FROM application_rounds
    )
    SELECT (SELECT COALESCE(jsonb_agg(page ORDER BY position), '[]'::jsonb)
            FROM page WHERE page_position <= $6) AS candidates,
           (SELECT COALESCE(sum(seconds), 0) FROM usage WHERE in_pool AND NOT background) AS interactive_seconds,
           (SELECT COALESCE(sum(seconds), 0) FROM usage WHERE in_pool AND background) AS background_seconds,
           count(*) FILTER (WHERE deferral = 1) AS cooling,
           count(*) FILTER (WHERE deferral = 2) AS full
    FROM checked"
);

const SLOTS_SQL: &str = concat!(
    "WITH registered AS (
    SELECT worker_id,
           NOT draining AND expires_at > statement_timestamp() AS live,
           admission_slots, LEAST(slots, admission_slots) AS admitted
    FROM worker_registration WHERE adapters ? $1
), occupied AS (
    SELECT r.lease_owner,
           count(*) FILTER (WHERE NOT ",
    background_run!(),
    ")::int AS interactive,
           count(*) FILTER (WHERE ",
    background_run!(),
    ")::int AS background
    FROM run r JOIN registered w ON w.worker_id = r.lease_owner
    JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
    LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
    WHERE r.status = 'running' AND r.lease_expires_at > statement_timestamp()
      AND (w.live OR w.admission_slots IS NOT NULL)
    GROUP BY r.lease_owner
)
SELECT (COALESCE(sum(o.interactive + o.background), 0) +
        COALESCE(sum(GREATEST(w.admitted - COALESCE(o.interactive + o.background, 0), 0))
                 FILTER (WHERE w.live), 0))::int AS capacity,
       COALESCE(sum(o.interactive), 0)::int AS interactive,
       COALESCE(sum(o.background), 0)::int AS background,
       COALESCE(sum(o.interactive + o.background)
                FILTER (WHERE w.worker_id = $2::uuid::text), 0)::int AS held
FROM registered w LEFT JOIN occupied o ON o.lease_owner = w.worker_id"
);

#[derive(FromRow)]
struct Slots {
    capacity: i32,
    interactive: i32,
    background: i32,
    held: i32,
}

#[derive(FromRow)]
struct CandidatePage {
    candidates: Json<Vec<CandidateRow>>,
    interactive_seconds: f64,
    background_seconds: f64,
    cooling: i64,
    full: i64,
}

#[derive(Deserialize)]
struct CandidateRow {
    execution_node_id: Option<Uuid>,
    run_id: Uuid,
    application_id: Uuid,
    background: bool,
}

impl CandidateRow {
    fn class(&self) -> ServiceClass {
        if self.background {
            ServiceClass::Background
        } else {
            ServiceClass::Interactive
        }
    }
}

const LOCK_RUN_SQL: &str = concat!(
    "SELECT r.execution_policy_version, r.application_id, r.id, r.fence, r.workflow_id, (r.gateway_version = 1) IS TRUE AS gateway_requested,
            (SELECT count(*)::smallint FROM run_mcp_server m
             WHERE (m.application_id, m.run_id) = (r.application_id, r.id)) AS external_servers, ",
    needs_box!(),
    " AS needs_box, coalesce(p.settings->>'sandboxMode','off') <> 'off'
            AND r.tool_overrides->>'native' IS DISTINCT FROM 'none' AS box_enabled, s.execution_policy,
            (SELECT a.max_native_tools FROM application a WHERE a.id = r.application_id) AS max_native_tools,
            (SELECT a.max_web_search FROM application a WHERE a.id = r.application_id) AS max_web_search,
            r.session_id, r.input, r.context, r.instructions, r.output_schema,
            r.deadline_ms, r.max_output_tokens, r.model,coalesce(p.settings,'{}') ||
 CASE WHEN s.agent_body#>>'{tools,questions}'='false' THEN jsonb_build_object('askUser',false) ELSE '{}'::jsonb END ||
 CASE WHEN s.agent_body#>>'{tools,delegation}'='false' THEN jsonb_build_object('delegate',false) ELSE '{}'::jsonb END AS settings,p.credential_ref,r.retry_provider,
            r.reasoning_effort,
            r.tool_overrides @> '{\"webSearch\":{\"mode\":\"off\"}}'::jsonb AS web_search_off,
            (p.capabilities -> 'imageInput') = 'true' AS image_input,
            s.profile_id, s.profile_revision,s.agent_identity,
            s.agent_body#>'{tools,children}' AS child_agents,
            s.split_owner_node_id FROM run r",
    eligible_profile!(),
    eligible_claim!("FOR SHARE OF w SKIP LOCKED"),
    "AND ", worker_compatible!("p.credential_ref", "$3::text", "$5"), "
     AND r.id = $6 AND r.application_id = $7
     AND $12::jsonb ? r.execution_policy_version
     AND ($11 OR NOT EXISTS (SELECT FROM team_turn x WHERE (x.application_id,x.run_id)=(r.application_id,r.id)))
     AND (NOT ",
    needs_box!(),
    " OR (", box_lifetime_ms!(), " <= $8::bigint AND r.fence < 2147483647))
     AND (($9::int IS NULL AND (r.box_preparation_expires_at IS NULL
                               OR r.box_preparation_expires_at <= statement_timestamp()))
          OR (r.fence = $9 AND r.box_preparation_id = $10
          AND r.box_preparation_expires_at > statement_timestamp() AND ",
    needs_box!(),
    "))
     AND NOT EXISTS (SELECT FROM outbox o WHERE o.run_id = r.id AND o.topic = 'run.dispatch'
                     AND o.eligible_at > statement_timestamp())
     FOR UPDATE OF r SKIP LOCKED"
);

pub(super) async fn next_fair_run(
    tx: &mut PgConnection,
    scope: DispatchScope<'_>,
    worker: &WorkerRegistration,
    max_queue_ms: i32,
    boxes: &BoxDispatch,
) -> Result<Option<(QueuedRun, Admission, Option<crate::ledger::Guard>)>, StoreError> {
    query("SELECT pg_advisory_xact_lock(hashtext('patina.fair_dispatch'))")
        .execute(&mut *tx)
        .await?;
    let registration: Option<(i32, bool, serde_json::Value)> = query_as(
        "SELECT LEAST(slots, admission_slots), (adapters->$2->>'teamVersion'='1') IS TRUE,
                coalesce(adapters->$2->'executionPolicyVersions',jsonb_build_array('legacy-v1'))
         FROM worker_registration WHERE instance_id = $1 AND adapters ? $2
         AND NOT draining AND expires_at > statement_timestamp() FOR SHARE",
    )
    .bind(worker.instance_id)
    .bind(scope.adapter)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((worker_slots, team_capable, policies)) = registration else {
        return Ok(None);
    };
    let slots: Slots = query_as(SLOTS_SQL)
        .bind(scope.adapter)
        .bind(worker.instance_id)
        .fetch_one(&mut *tx)
        .await?;
    let free = slots.capacity - slots.interactive - slots.background;
    if free <= 0 || slots.held >= worker_slots {
        return Ok(None);
    }

    let mut selection = Selection {
        scope,
        worker,
        max_queue_ms,
        boxes,
        team_capable,
        policies,
        rejected: Vec::new(),
    };
    for _ in 0..MAX_PAGES {
        let page = selection.page(tx).await?;
        let mut candidates = page.candidates.0;
        let full = i64::try_from(candidates.len()).is_ok_and(|n| n >= MAX_CANDIDATES);
        let interactive = FairUsage {
            running: slots.interactive,
            seconds: page.interactive_seconds,
        };
        let background = FairUsage {
            running: slots.background,
            seconds: page.background_seconds,
        };
        let mut refresh = false;
        while let Some(class) = choose_class(
            slots.capacity,
            free,
            interactive,
            background,
            candidates.iter().map(CandidateRow::class),
        ) {
            let Some(position) = candidates
                .iter()
                .position(|candidate| candidate.class() == class)
            else {
                break;
            };
            let candidate = candidates.remove(position);
            selection.rejected.push(candidate.run_id);
            match selection.lock(tx, candidate).await? {
                Ok(Some(claim)) => return Ok(Some(claim)),
                Err(reason) => {
                    tracing::debug!(reason = reason.as_str(), "provider claim deferred");
                    refresh = true;
                    break;
                }
                Ok(None) => {}
            }
        }
        if !refresh && !full {
            break;
        }
    }
    Ok(None)
}

struct Selection<'a> {
    scope: DispatchScope<'a>,
    worker: &'a WorkerRegistration,
    max_queue_ms: i32,
    boxes: &'a BoxDispatch,
    team_capable: bool,
    policies: serde_json::Value,
    rejected: Vec<Uuid>,
}

impl Selection<'_> {
    async fn page(&self, tx: &mut PgConnection) -> Result<CandidatePage, StoreError> {
        let ready = self.boxes.ready().map(|candidate| candidate.identity);
        let page: CandidatePage = query_as(CANDIDATES_SQL)
            .bind(self.scope.adapter)
            .bind(self.scope.application.map(|id| id.0))
            .bind(self.worker.provider_key_id.as_deref())
            .bind(self.max_queue_ms)
            .bind(self.worker.subscriptions_resolved)
            .bind(MAX_CANDIDATES)
            .bind(&self.rejected)
            .bind(self.boxes.max_lifetime_ms())
            .bind(ready.map(|run| run.run_id.0))
            .bind(ready.map(|run| run.application_id.0))
            .bind(ready.and_then(|run| run.fence.checked_sub(1)))
            .bind(self.boxes.ready().map(|candidate| candidate.preparation_id))
            .bind(f64::from(FAIR_USAGE_HALF_LIFE_SECONDS))
            .bind(f64::from(USAGE_WINDOW_SECONDS))
            .bind(self.boxes.session_host().map(|host| host.name.as_str()))
            .bind(self.team_capable)
            .bind(self.boxes.named_network())
            .bind(&self.policies)
            .fetch_one(tx)
            .await?;
        for (reason, deferred) in [
            (Deferral::Cooldown, page.cooling),
            (Deferral::Concurrency, page.full),
        ] {
            if deferred > 0 {
                tracing::debug!(
                    reason = reason.as_str(),
                    deferred,
                    "provider candidates deferred"
                );
            }
        }
        Ok(page)
    }

    async fn lock(
        &self,
        tx: &mut PgConnection,
        candidate: CandidateRow,
    ) -> Result<
        Result<Option<(QueuedRun, Admission, Option<crate::ledger::Guard>)>, Deferral>,
        StoreError,
    > {
        let mut savepoint = tx.begin().await?;
        let ledger = if let Some(node) = candidate.execution_node_id {
            let Some(guard) = crate::ledger::Guard::candidate(
                &mut savepoint,
                candidate.application_id,
                candidate.run_id,
                node,
                self.worker.instance_id,
            )
            .await?
            else {
                savepoint.rollback().await?;
                return Ok(Ok(None));
            };
            Some(guard)
        } else {
            None
        };
        let row: Option<QueuedRun> = query_as(LOCK_RUN_SQL)
            .bind(self.scope.adapter)
            .bind(self.scope.application.map(|id| id.0))
            .bind(self.worker.provider_key_id.as_deref())
            .bind(self.max_queue_ms)
            .bind(self.worker.subscriptions_resolved)
            .bind(candidate.run_id)
            .bind(candidate.application_id)
            .bind(self.boxes.max_lifetime_ms())
            .bind(
                self.boxes
                    .ready()
                    .and_then(|ready| ready.identity.fence.checked_sub(1)),
            )
            .bind(self.boxes.ready().map(|ready| ready.preparation_id))
            .bind(self.team_capable)
            .bind(&self.policies)
            .fetch_optional(&mut *savepoint)
            .await?;
        if let Some(mut row) = row {
            if let Some(guard) = &ledger
                && !guard.available(&mut savepoint).await?
            {
                savepoint.rollback().await?;
                return Ok(Ok(None));
            }
            if row.needs_box {
                let hosts = crate::policy::approved_box_hosts(
                    &mut savepoint,
                    ApplicationId(row.application_id),
                    row.execution_policy.as_ref(),
                )
                .await?;
                let Some(hosts) = hosts.filter(|hosts| self.boxes.hosts_allowed(hosts)) else {
                    savepoint.rollback().await?;
                    return Ok(Ok(None));
                };
                if let Some(a) = ledger.as_ref().and_then(crate::ledger::Guard::authority)
                    && (!a
                        .permissions
                        .rights
                        .contains(&patina_runtime::authority::Right::Sandbox)
                        || hosts.iter().any(|h| {
                            !(a.permissions
                                .rights
                                .contains(&patina_runtime::authority::Right::Network(h.clone()))
                                || patina_contracts::v1::PACKAGE_SOURCE_HOSTS.contains(&h.as_str())
                                    && a.permissions
                                        .rights
                                        .contains(&patina_runtime::authority::Right::Packages))
                        }))
                {
                    savepoint.rollback().await?;
                    return Ok(Ok(None));
                }
                row.network_hosts = hosts;
            }
            match check_claim(
                &mut savepoint,
                row.credential_ref.as_deref(),
                row.retry_provider,
            )
            .await?
            {
                Ok(admission) => {
                    savepoint.commit().await?;
                    return Ok(Ok(Some((row, admission, ledger))));
                }
                Err(reason) => {
                    savepoint.rollback().await?;
                    return Ok(Err(reason));
                }
            }
        }
        savepoint.rollback().await?;
        Ok(Ok(None))
    }
}

#[cfg(test)]
mod tests;
