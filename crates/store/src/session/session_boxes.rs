use patina_contracts::{ApplicationId, SessionId};
use patina_execution::launcher::SessionBoxKey;
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    run::{claim::QueuedRun, fence::RunFence},
};

const DEFAULT_IDLE_MS: i32 = 86_400_000;

#[derive(Clone)]
pub struct SessionBoxHost {
    pub name: String,
    pub incarnation: Uuid,
}

#[derive(Clone)]
pub struct Reservation {
    pub restarted: bool,
    pub key: SessionBoxKey,
    pub name: String,
    pub(crate) id: Uuid,
    pub(crate) run: RunFence,
}

async fn workspace_generation(
    connection: &mut PgConnection,
    application: ApplicationId,
    session: SessionId,
) -> Result<Vec<u8>, StoreError> {
    // Older workers could retain a workspace whose tar omitted the contents of hardlinks.
    Ok(query_scalar(
        "SELECT sha256(convert_to('workspace-v2:' || COALESCE(
            jsonb_agg(jsonb_build_array(path, object_key, encode(sha256, 'hex')) ORDER BY path)::text,
            '[]'), 'UTF8'))
         FROM session_file WHERE (application_id, session_id) = ($1, $2)
           AND split_part(path, '/', 1) <> '@results'",
    )
    .bind(application.0)
    .bind(session.0)
    .fetch_one(connection)
    .await?)
}

#[derive(sqlx::FromRow)]
struct Current {
    generation: Uuid,
    launcher_host: String,
    policy_digest: Option<String>,
    workspace_generation: Option<Vec<u8>>,
    state: String,
    covered: bool,
    prefer_host: bool,
    reusable: bool,
}

pub(crate) enum Placement {
    Wait,
    Fresh,
    Persistent(Reservation),
}

pub(crate) async fn reserve(
    tx: &mut PgConnection,
    row: &QueuedRun,
    run: RunFence,
    id: Uuid,
    host: Option<&SessionBoxHost>,
) -> Result<Placement, StoreError> {
    if row.workflow_id.is_some() || row.settings["sessionBox"].as_bool() != Some(true) {
        return Ok(Placement::Fresh);
    }
    let application = run.application_id.0;
    let session = row.session_id;
    let current: Option<Current> = query_as(
        "SELECT b.generation, b.launcher_host, b.policy_digest, b.workspace_generation,
                b.state,
                b.state = 'active' AND b.active_until > statement_timestamp() AS covered,
                b.state = 'stopped'
                    AND GREATEST(r.updated_at, r.created_at) > statement_timestamp() - interval '5 seconds'
                    AND b.last_used_at + b.idle_ms * interval '1 ms' > statement_timestamp() AS prefer_host,
                b.last_used_at + b.idle_ms * interval '1 ms' > statement_timestamp() AS reusable
         FROM session_box b JOIN run r ON (r.application_id, r.session_id) = (b.application_id, b.session_id)
         WHERE (b.application_id, b.session_id, r.id) = ($1, $2, $3)
            AND b.state IN ('active', 'stopped')
         FOR UPDATE OF b",
    )
    .bind(application)
    .bind(session)
    .bind(run.run_id.0)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(current) = &current {
        let matching_host = host.filter(|host| host.name == current.launcher_host);
        if current.covered || (current.prefer_host && matching_host.is_none()) {
            return Ok(Placement::Wait);
        }
        if current.state == "stopped"
            && current.reusable
            && let Some(host) = matching_host
        {
            let generation =
                workspace_generation(tx, run.application_id, SessionId(session)).await?;
            let previous_policy = current
                .policy_digest
                .clone()
                .filter(|_| current.workspace_generation.as_ref() == Some(&generation));
            return reserve_on_host(tx, row, run, id, host, current.generation, previous_policy)
                .await;
        }
        query(
            "UPDATE session_box SET state = 'evicting'
             WHERE (application_id, session_id, generation) = ($1, $2, $3)",
        )
        .bind(application)
        .bind(session)
        .bind(current.generation)
        .execute(&mut *tx)
        .await?;
    }
    let Some(host) = host else {
        return Ok(Placement::Fresh);
    };
    reserve_on_host(tx, row, run, id, host, Uuid::new_v4(), None).await
}

// Reservations block every other launcher until the preparing or renewing lease is spent.
macro_rules! session_box_eligible {
    ($host:literal, $prepared:literal) => {
        concat!(
            "(",
            $prepared,
            "::uuid IS NOT NULL
          OR r.workflow_id IS NOT NULL OR p.settings->'sessionBox' IS DISTINCT FROM 'true'::jsonb
          OR NOT EXISTS (
              SELECT 1 FROM session_box b
              WHERE (b.application_id, b.session_id) = (r.application_id, r.session_id)
              AND ((b.state = 'active' AND b.active_until > statement_timestamp())
                   OR (b.state = 'stopped'
                       AND b.last_used_at + b.idle_ms * interval '1 ms' > statement_timestamp()
                       AND b.launcher_host IS DISTINCT FROM ",
            $host,
            "::text
                       AND GREATEST(r.updated_at, r.created_at) > statement_timestamp() - interval '5 seconds'))
          ))"
        )
    };
}
pub(crate) use session_box_eligible;

async fn reserve_on_host(
    tx: &mut PgConnection,
    row: &QueuedRun,
    run: RunFence,
    id: Uuid,
    host: &SessionBoxHost,
    generation: Uuid,
    previous_policy: Option<String>,
) -> Result<Placement, StoreError> {
    let Some((prefix, _)) = host.name.split_once('/') else {
        return Ok(Placement::Fresh);
    };
    let key = SessionBoxKey {
        session_id: row.session_id,
        generation,
        previous_policy,
    };
    let name = key.name(prefix, run.application_id.0);
    let idle_ms = row.settings["sessionBoxIdleMs"]
        .as_i64()
        .and_then(|ms| i32::try_from(ms).ok())
        .filter(|ms| (60_000..=604_800_000).contains(ms))
        .unwrap_or(DEFAULT_IDLE_MS);
    query(
        "INSERT INTO session_box (application_id, session_id, generation, launcher_host,
            launcher_instance, box_name, state, run_id, preparation_id, active_until, idle_ms)
         VALUES ($1, $2, $3, $4, $5, $6, 'active', $7, $8,
                 clock_timestamp() + $10 * interval '1 ms', $9)
         ON CONFLICT (application_id, session_id, generation) DO UPDATE
         SET launcher_instance = EXCLUDED.launcher_instance, state = 'active',
             run_id = EXCLUDED.run_id, preparation_id = EXCLUDED.preparation_id,
             active_until = EXCLUDED.active_until, idle_ms = EXCLUDED.idle_ms",
    )
    .bind(run.application_id.0)
    .bind(row.session_id)
    .bind(generation)
    .bind(&host.name)
    .bind(host.incarnation)
    .bind(&name)
    .bind(run.run_id.0)
    .bind(id)
    .bind(idle_ms)
    .bind(i64::from(crate::box_capacity::preparation::BOX_PREPARE_TIMEOUT_MS) + 70_000)
    .execute(tx)
    .await?;
    Ok(Placement::Persistent(Reservation {
        key,
        name,
        id,
        run,
        restarted: false,
    }))
}

impl Reservation {
    pub async fn retire_unstarted(&self, pool: &PgPool) -> Result<(), StoreError> {
        query(
            "UPDATE session_box SET state = 'evicting'
             WHERE (application_id, session_id, generation, preparation_id) = ($1,$2,$3,$4)
               AND state = 'active'",
        )
        .bind(self.run.application_id.0)
        .bind(self.key.session_id)
        .bind(self.key.generation)
        .bind(self.id)
        .execute(pool)
        .await?;
        Ok(())
    }

    pub async fn cover_lease(
        &self,
        pool: &PgPool,
        heartbeat_ms: u64,
        prepared: bool,
    ) -> Result<bool, StoreError> {
        let covered_ms = i64::try_from(heartbeat_ms.min(60_000) * 2 + 5_000).unwrap_or(125_000);
        Ok(query(
            "UPDATE session_box b
             SET active_until = GREATEST(
                 CASE WHEN $7 THEN '-infinity'::timestamptz ELSE b.active_until END,
                 clock_timestamp() + $6 * interval '1 ms')
             FROM run r
             WHERE (b.application_id, b.session_id, b.generation, b.preparation_id) = ($1,$2,$3,$4)
               AND b.state = 'active' AND NOT b.retire_on_stop AND b.active_until > clock_timestamp()
               AND (r.application_id, r.id) = (b.application_id, b.run_id)
               AND ((r.status = 'running' AND r.fence = $5 AND r.lease_expires_at > clock_timestamp())
                    OR (r.status IN ('queued','waiting_mcp_task') AND r.fence = $5 - 1
                        AND r.box_preparation_id = b.preparation_id
                        AND r.box_preparation_expires_at > clock_timestamp()))",
        )
        .bind(self.run.application_id.0)
        .bind(self.key.session_id)
        .bind(self.key.generation)
        .bind(self.id)
        .bind(self.run.fence)
        .bind(covered_ms)
        .bind(prepared)
        .execute(pool)
        .await?.rows_affected() == 1)
    }

    // Call only while the run is non-terminal: application file writes are refused as busy
    // until then, so the files read here are the ones the run just exported into this box.
    pub async fn stopped(&self, pool: &PgPool, policy: &str) -> Result<(), StoreError> {
        let mut tx = pool.begin().await?;
        let workspace = workspace_generation(
            &mut tx,
            self.run.application_id,
            SessionId(self.key.session_id),
        )
        .await?;
        query(
            "UPDATE session_box SET state = 'stopped', policy_digest = $5,
                 workspace_generation = $6, last_used_at = clock_timestamp(), retry_at = '-infinity'
             WHERE (application_id, session_id, generation, preparation_id) = ($1,$2,$3,$4)
               AND state = 'active'",
        )
        .bind(self.run.application_id.0)
        .bind(self.key.session_id)
        .bind(self.key.generation)
        .bind(self.id)
        .bind(policy)
        .bind(workspace)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn removed(&self, pool: &PgPool) -> Result<(), StoreError> {
        query(
            "DELETE FROM session_box
             WHERE (application_id, session_id, generation, preparation_id) = ($1,$2,$3,$4)
               AND state = 'active'",
        )
        .bind(self.run.application_id.0)
        .bind(self.key.session_id)
        .bind(self.key.generation)
        .bind(self.id)
        .execute(pool)
        .await?;
        Ok(())
    }
}

#[derive(sqlx::FromRow)]
pub struct Eviction {
    application_id: Uuid,
    session_id: Uuid,
    generation: Uuid,
    pub box_name: String,
}

pub async fn pending_evictions(
    pool: &PgPool,
    scope: Option<ApplicationId>,
    host: &str,
    limit: u32,
) -> Result<Vec<Eviction>, StoreError> {
    Ok(query_as(
        "WITH candidates AS (
            SELECT b.application_id, b.session_id, b.generation
            FROM session_box b
            LEFT JOIN session s ON (s.application_id, s.id) = (b.application_id, b.session_id)
            WHERE ($1::uuid IS NULL OR b.application_id = $1) AND b.launcher_host = $2
              AND b.retry_at <= statement_timestamp()
              AND (b.state = 'evicting'
                   OR (b.state = 'active' AND b.active_until <= statement_timestamp())
                   OR (b.state = 'stopped' AND (s.id IS NULL OR s.deletion_requested_at IS NOT NULL
                       OR b.last_used_at + b.idle_ms * interval '1 ms' <= statement_timestamp())))
            ORDER BY b.last_used_at LIMIT $3 FOR UPDATE OF b SKIP LOCKED
         )
         UPDATE session_box b SET state = 'evicting', retry_at = clock_timestamp() + interval '1 minute'
         FROM candidates c
         WHERE (b.application_id, b.session_id, b.generation) = (c.application_id, c.session_id, c.generation)
         RETURNING b.application_id, b.session_id, b.generation, b.box_name",
    )
    .bind(scope.map(|id| id.0))
    .bind(host)
    .bind(i64::from(limit))
    .fetch_all(pool)
    .await?)
}

impl Eviction {
    pub async fn complete(self, pool: &PgPool) -> Result<(), StoreError> {
        query(
            "DELETE FROM session_box WHERE (application_id, session_id, generation) = ($1,$2,$3)
             AND state = 'evicting'",
        )
        .bind(self.application_id)
        .bind(self.session_id)
        .bind(self.generation)
        .execute(pool)
        .await?;
        Ok(())
    }
}
