pub(super) use patina_contracts::v1::WorkflowAnomalyKind as Kind;
use patina_runtime::anomalies::{Median, exceeds_rate};
use serde_json::Value;
use sqlx::{FromRow, PgConnection, query_as, query_scalar, types::Json};

use super::{Error, Event, Tick, append_events};

#[derive(FromRow)]
pub(super) struct Completed {
    pub path: String,
    pub output: Option<Value>,
    pub failure_code: Option<String>,
    pub elapsed_ms: Option<i64>,
    pub cost_microusd: Option<i64>,
}

pub(super) fn outliers(rows: &[Completed], finished: &[String]) -> Vec<Event> {
    let mut events = Vec::new();
    for current in rows.iter().filter(|row| finished.contains(&row.path)) {
        let peers = rows.iter().filter(|row| row.path != current.path);
        for (kind, value, baseline) in [
            (
                Kind::CostOutlier,
                current.cost_microusd,
                peers.clone().filter_map(|row| row.cost_microusd).collect(),
            ),
            (
                Kind::DurationOutlier,
                current.elapsed_ms,
                peers.filter_map(|row| row.elapsed_ms).collect(),
            ),
        ] {
            if let Some(detail) = value
                && detail > 0
                && Median::of(baseline).is_some_and(|median| median.exceeded_by(detail))
            {
                events.push(Event::AnomalyDetected {
                    kind,
                    path: Some(current.path.clone()),
                    detail,
                });
            }
        }
    }
    events
}

impl Tick {
    pub(super) async fn check_burn(&self, tx: &mut PgConnection) -> Result<(), Error> {
        let usage = query_as::<_,(i64,i64,i64,i64)>("WITH usage AS (
            SELECT b.ceiling, b.ceiling-b.remaining-coalesce((SELECT sum(
                    CASE WHEN NOT c.per_call_accounting AND c.status IN ('reserved','executing') THEN c.max_charge ELSE 0 END
                    + coalesce(calls.held,0) + coalesce(slices.remaining,0))
                FROM workflow_invocation i
                JOIN credit_reservation c ON (c.application_id,c.run_id)=(i.application_id,i.run_id)
                LEFT JOIN LATERAL (SELECT sum(h.held) AS held FROM model_call_credit h
                    WHERE (h.application_id,h.run_id)=(c.application_id,c.run_id) AND h.committed IS NULL) calls ON true
                LEFT JOIN LATERAL (SELECT sum(d.remaining) AS remaining FROM delegation_credit d
                    WHERE (d.application_id,d.run_id)=(c.application_id,c.run_id)) slices ON true
                WHERE (i.application_id,i.workflow_id)=(b.application_id,b.workflow_id) AND i.status='running'),0)::bigint AS spent,
                w.created_at,workflow_deadline(w.deadline_at,w.paused_budget,$3) AS deadline_at FROM workflow_credit_reservation b JOIN workflow w
                ON (w.application_id,w.id)=(b.application_id,b.workflow_id)
            WHERE (b.application_id,b.workflow_id)=($1,$2) AND NOT b.closed)
            SELECT spent, (extract(epoch FROM ($3-created_at))*1000000)::bigint,
                   ceiling, (extract(epoch FROM (deadline_at-created_at))*1000000)::bigint
            FROM usage WHERE $3::timestamptz > created_at AND $3 < deadline_at")
            .bind(self.app.0).bind(self.id.0).bind(self.now).fetch_optional(&mut *tx).await?;
        if let Some((detail, elapsed, ceiling, duration)) = usage
            && exceeds_rate(detail, elapsed, ceiling, duration)
        {
            self.record_anomalies(
                tx,
                &[Event::AnomalyDetected {
                    kind: Kind::BudgetBurnRate,
                    path: None,
                    detail,
                }],
            )
            .await?;
        }
        Ok(())
    }

    pub(super) async fn record_anomalies(
        &self,
        tx: &mut PgConnection,
        events: &[Event],
    ) -> Result<(), Error> {
        if events.is_empty() {
            return Ok(());
        }
        let fresh = query_scalar::<_,Json<Vec<Event>>>("SELECT coalesce(jsonb_agg(candidate ORDER BY position),'[]'::jsonb)
            FROM jsonb_array_elements($3) WITH ORDINALITY AS proposed(candidate,position)
            WHERE NOT EXISTS (SELECT FROM workflow_event e WHERE (e.application_id,e.workflow_id)=($1,$2)
                AND e.type='anomaly.detected' AND e.payload->>'kind'=candidate->>'kind'
                AND coalesce(e.payload->>'path','')=coalesce(candidate->>'path',''))")
            .bind(self.app.0).bind(self.id.0).bind(Json(events)).fetch_one(&mut *tx).await?;
        if !fresh.is_empty() {
            append_events(tx, self.app, self.id, &fresh, self.now).await?;
        }
        Ok(())
    }
}
