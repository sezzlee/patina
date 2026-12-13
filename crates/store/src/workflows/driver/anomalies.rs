pub(super) use patina_contracts::v1::WorkflowAnomalyKind as Kind;
use serde_json::Value;
use sqlx::{FromRow, PgConnection, query_scalar, types::Json};

use super::{Error, Event, Tick, append_events};

pub(super) const RETRY_THRESHOLD: i32 = 3;
const MIN_BASELINE: usize = 5;
const MEDIAN_MULTIPLE: i64 = 5;

#[derive(FromRow)]
pub(super) struct Completed {
    pub path: String,
    pub output: Option<Value>,
    pub failure_code: Option<String>,
    pub elapsed_ms: Option<i64>,
    pub cost_microusd: Option<i64>,
}

fn unusual(value: i64, mut baseline: Vec<i64>) -> bool {
    if baseline.len() < MIN_BASELINE {
        return false;
    }
    let middle = baseline.len() / 2;
    let even = baseline.len().is_multiple_of(2);
    let (lower, upper, _) = baseline.select_nth_unstable(middle);
    let lower = if even {
        lower.iter().copied().max().unwrap_or_default()
    } else {
        *upper
    };
    i128::from(value) * 2 > (i128::from(lower) + i128::from(*upper)) * i128::from(MEDIAN_MULTIPLE)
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
                && unusual(detail, baseline)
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
        let spent = query_scalar::<_,i64>("WITH usage AS (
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
                w.created_at,w.deadline_at FROM workflow_credit_reservation b JOIN workflow w
                ON (w.application_id,w.id)=(b.application_id,b.workflow_id)
            WHERE (b.application_id,b.workflow_id)=($1,$2) AND NOT b.closed)
            SELECT spent FROM usage WHERE $3::timestamptz > created_at AND $3 < deadline_at
             AND spent * extract(epoch FROM (deadline_at-created_at)) > ceiling * extract(epoch FROM ($3-created_at))")
            .bind(self.app.0).bind(self.id.0).bind(self.now).fetch_optional(&mut *tx).await?;
        if let Some(detail) = spent {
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

#[cfg(test)]
mod tests {
    use super::unusual;

    #[test]
    fn workflow_outliers_need_five_peers_and_exceed_five_times_the_median() {
        assert!(!unusual(500, vec![1, 2, 3, 4]));
        assert!(!unusual(10, vec![1, 2, 2, 5, 100]));
        assert!(unusual(11, vec![1, 2, 2, 5, 100]));
        assert!(!unusual(12, vec![1, 2, 2, 3, 5, 100]));
        assert!(unusual(13, vec![1, 2, 2, 3, 5, 100]));
    }
}
