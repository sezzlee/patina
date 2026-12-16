use patina_contracts::v1::{AnomalyAction as Action, RunAnomalyKind as Kind};
use serde_json::Value;
use sqlx::{PgPool, query, query_as, types::Json};

use crate::{
    StoreError,
    execution::{RunFence, lock_run_fence},
};

#[derive(Clone, Copy)]
pub enum ControlKind {
    Observation {
        repeated: Option<Action>,
        unchanged: bool,
    },
    LoopWarned,
    LoopStopped,
    LoopSummaryRequested,
    LoopSummary,
    OutputRecovery,
    OutputLimitExhausted,
    CreditAllowanceExhausted,
}

impl ControlKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Observation { .. } => "observation",
            Self::LoopWarned => "loop_warned",
            Self::LoopStopped => "loop_stopped",
            Self::LoopSummaryRequested => "loop_summary_requested",
            Self::LoopSummary => "loop_summary",
            Self::OutputRecovery => "output_recovery",
            Self::OutputLimitExhausted => "output_limit_exhausted",
            Self::CreditAllowanceExhausted => "credit_allowance_exhausted",
        }
    }
}

#[derive(sqlx::FromRow)]
pub struct ControlRow {
    pub boundary: i64,
    pub payload: Json<Value>,
}

#[derive(sqlx::FromRow)]
pub struct RequestControls {
    pub warning: Option<Json<Value>>,
    pub warnings: Vec<String>,
    pub stopped: bool,
    pub recovery_notice: Option<String>,
    pub recover_output: bool,
    pub stopped_at: Option<i64>,
    pub call_limit_reached: bool,
    pub credit_failure: Option<String>,
}

#[derive(sqlx::FromRow)]
pub struct DecisionResources {
    pub calls: Option<i64>,
    pub credits: Option<i64>,
}

/// Read the counters used by call admission without taking a hold. The first
/// call exchanges this run's speculative reservation for a per-call hold, so
/// that credit is available too. Other runs' holds remain unavailable.
///
/// # Errors
/// Returns an error if the query fails or the run has lost its fence.
pub async fn decision_resources(
    pool: &PgPool,
    run: RunFence,
) -> Result<DecisionResources, StoreError> {
    Ok(query_as(
        "SELECT p.max_model_calls::bigint - coalesce(r.model_calls, (
                    SELECT count(*) FROM operator_model_call m
                    WHERE (m.application_id,m.run_id)=(r.application_id,r.id))) AS calls,
                CASE WHEN b.ceiling IS NULL THEN NULL
                     WHEN (SELECT revoked FROM credit_allocation
                           WHERE application_id=$1 AND tenant_id=s.tenant_id
                           ORDER BY revision DESC LIMIT 1) THEN 0
                     ELSE b.ceiling - b.held - b.committed
                          + CASE WHEN c.period_start=b.period_start AND c.status='executing'
                                 THEN refundable_attempt_credit(c) ELSE 0 END
                END AS credits
         FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
         JOIN profile_revision p ON (p.profile_id,p.revision)=(s.profile_id,s.profile_revision)
         LEFT JOIN credit_budget b ON (b.application_id,b.tenant_id,b.period_start)
                                    =(r.application_id,s.tenant_id,credit_period_start())
         LEFT JOIN credit_reservation c ON (c.application_id,c.run_id)=(r.application_id,r.id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_one(pool)
    .await?)
}

/// Loads the control decisions relevant to a request boundary.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn request_controls(
    pool: &PgPool,
    run: RunFence,
    boundary: i64,
) -> Result<RequestControls, StoreError> {
    Ok(query_as(
        "SELECT EXISTS (
                    SELECT FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
                    JOIN profile_revision p ON (p.profile_id,p.revision)=(s.profile_id,s.profile_revision)
                    WHERE (r.application_id,r.id)=($1,$2) AND r.model_calls >= p.max_model_calls
                ) AS call_limit_reached,
                (SELECT payload FROM run_control WHERE (application_id, run_id, kind, boundary)
                        = ($1, $2, 'loop_warned', $3)) AS warning,
                (SELECT payload #>> '{}' FROM run_control WHERE (application_id,run_id,kind,boundary)
                        = ($1,$2,'output_recovery',$3)) AS recovery_notice,
                EXISTS (SELECT FROM run_anomaly WHERE (application_id,run_id,action)
                        = ($1,$2,'stop')) AS stopped,
                ARRAY(SELECT a.kind FROM run_anomaly a JOIN run_event e
                        ON (e.application_id,e.run_id,e.seq)=(a.application_id,a.run_id,a.first_seq)
                        WHERE (a.application_id,a.run_id,a.action)=($1,$2,'warn')
                          AND a.kind <> 'unchanged_round' AND (e.payload->>'step')::bigint=$3-1
                        ORDER BY a.kind) AS warnings,
                EXISTS (SELECT FROM run_control WHERE (application_id, run_id, kind, boundary)
                        = ($1, $2, 'output_recovery', $3)) AS recover_output,
                (SELECT boundary FROM run_control WHERE (application_id, run_id, kind)
                 = ($1, $2, 'loop_stopped') AND boundary <= $3 ORDER BY boundary DESC LIMIT 1) AS stopped_at,
                (SELECT payload #>> '{}' FROM run_control WHERE (application_id, run_id, kind)
                 = ($1, $2, 'credit_allowance_exhausted') ORDER BY boundary DESC LIMIT 1) AS credit_failure",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(boundary)
    .fetch_one(pool)
    .await?)
}

pub enum ControlWrite {
    Recorded,
    AlreadyRecorded,
    CancelRequested,
    FenceLost,
}

/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn recent(
    pool: &PgPool,
    run: RunFence,
    kind: ControlKind,
    limit: i64,
) -> Result<Vec<ControlRow>, StoreError> {
    Ok(query_as(
        "SELECT boundary, payload FROM run_control
         WHERE (application_id, run_id, kind) = ($1, $2, $3)
         ORDER BY boundary DESC LIMIT $4",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(kind.as_str())
    .bind(limit)
    .fetch_all(pool)
    .await?)
}

/// Writes a control record once, while the caller holds the active fence.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn record(
    pool: &PgPool,
    run: RunFence,
    kind: ControlKind,
    boundary: i64,
    payload: &Value,
) -> Result<ControlWrite, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let status: Option<(bool, i32)> = sqlx::query_as(
        "SELECT cancel_requested_at IS NOT NULL, last_event_seq FROM run
         WHERE (application_id, id, fence) = ($1, $2, $3)
           AND status = 'running' AND lease_expires_at > clock_timestamp()
           AND (execution_deadline_at > clock_timestamp() OR (execution_deadline_at IS NULL AND paused_budget IS NULL)) FOR UPDATE",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    let event_seq = match status {
        None => return Ok(ControlWrite::FenceLost),
        Some((true, _)) => return Ok(ControlWrite::CancelRequested),
        Some((false, seq)) => seq,
    };
    let result = query(
        "INSERT INTO run_control (application_id, run_id, kind, boundary, payload, event_seq)
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(kind.as_str())
    .bind(boundary)
    .bind(Json(payload))
    .bind(event_seq)
    .execute(&mut *tx)
    .await?;
    if result.rows_affected() == 1 {
        use crate::run_anomalies;
        match kind {
            ControlKind::LoopWarned | ControlKind::LoopStopped => {
                let action = if matches!(kind, ControlKind::LoopWarned) {
                    Action::Warn
                } else {
                    Action::Stop
                };
                run_anomalies::record(&mut tx, run, Kind::UnchangedRound, action, boundary - 1)
                    .await?;
            }
            ControlKind::Observation {
                repeated,
                unchanged,
            } => {
                if unchanged {
                    run_anomalies::record(
                        &mut tx,
                        run,
                        Kind::UnchangedRound,
                        Action::Report,
                        boundary,
                    )
                    .await?;
                }
                if let Some(action) = repeated {
                    run_anomalies::record(&mut tx, run, Kind::RepeatedRequest, action, boundary)
                        .await?;
                }
                run_anomalies::evaluate(&mut tx, run, Some(boundary), false).await?;
            }
            _ => {}
        }
    }
    tx.commit().await?;
    Ok(if result.rows_affected() == 1 {
        ControlWrite::Recorded
    } else {
        ControlWrite::AlreadyRecorded
    })
}

#[derive(sqlx::FromRow)]
pub struct ControlDiagnostic {
    pub event_seq: i32,
    pub kind: String,
    pub boundary: i64,
    pub evidence: Option<Json<Value>>,
}

/// Reads control diagnostics for the operator's event page.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn diagnostics(
    pool: &PgPool,
    application_id: patina_contracts::ApplicationId,
    run_id: patina_contracts::RunId,
    first: i32,
    last: i32,
) -> Result<Vec<ControlDiagnostic>, StoreError> {
    Ok(query_as(
        "SELECT event_seq, CASE kind WHEN 'loop_stopped' THEN 'agent_loop_detected' ELSE kind END AS kind,
                boundary, CASE WHEN kind IN ('loop_warned', 'loop_stopped') THEN payload END AS evidence
         FROM run_control WHERE (application_id, run_id) = ($1, $2)
           AND event_seq BETWEEN $3 AND $4
           AND kind IN ('loop_warned', 'loop_stopped', 'output_limit_exhausted', 'credit_allowance_exhausted')
         ORDER BY event_seq, boundary, kind",
    )
    .bind(application_id.0)
    .bind(run_id.0)
    .bind(first)
    .bind(last)
    .fetch_all(pool)
    .await?)
}
