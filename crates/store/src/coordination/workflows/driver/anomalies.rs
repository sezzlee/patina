pub(super) use patina_contracts::v1::WorkflowAnomalyKind as Kind;
use patina_runtime::anomalies::Median;
use serde_json::Value;
use sqlx::{FromRow, PgConnection, query_scalar, types::Json};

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
