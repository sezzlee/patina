use super::{Code, Error, Event, Status, Tick, anomalies, failed};
use crate::{
    ledger::{Dimension, Outcome, Spawn, SpawnLimits, SpawnParent, Work, spawn_batch},
    sessions::ActorScope,
};
use chrono::{DateTime, Utc};
use patina_runtime::authority::Restrictions;
use sqlx::{Postgres, Transaction, query_as};
use uuid::Uuid;

impl Tick {
    // The locked generation covers recording, the complete batch and its
    // started events. On a crash, all three replay together or none do.
    pub(super) async fn spawn(
        &self,
        mut tx: Transaction<'_, Postgres>,
        root: Uuid,
        generation: i32,
        running: i64,
        next: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let (tenant, actor, capacity):(String,String,i64)=query_as(
            "SELECT w.tenant_id,w.actor_id,greatest(0,least(
                w.max_parallel-$3::bigint,a.max_active_workflow_runs-active.total,
                a.max_active_runs_per_tenant-active.tenant))
             FROM workflow w JOIN application a ON a.id=w.application_id
             CROSS JOIN LATERAL (
               SELECT count(*) AS total,count(*) FILTER (WHERE other.tenant_id=w.tenant_id) AS tenant
               FROM run r JOIN workflow other ON (other.application_id,other.id)=(r.application_id,r.workflow_id)
               WHERE r.application_id=a.id AND other.rust_owned AND r.status IN ('queued','running')
             ) active WHERE (w.application_id,w.id)=($1,$2)")
            .bind(self.app.0).bind(self.id.0).bind(running).fetch_one(&mut *tx).await?;
        let scope = ActorScope {
            application_id: self.app,
            tenant_id: &tenant,
            actor_id: &actor,
        };
        let batch = self.ready_batch(&mut tx, capacity).await?;
        if batch.is_empty() {
            return self.commit(tx, Status::Running {}, next).await;
        }
        let inputs:Vec<serde_json::Value>=sqlx::query_scalar(
            "SELECT request FROM workflow_invocation WHERE (application_id,workflow_id)=($1,$2) AND ordinal=ANY($3) ORDER BY ordinal")
            .bind(self.app.0).bind(self.id.0).bind(batch.iter().map(|b|b.1).collect::<Vec<_>>()).fetch_all(&mut *tx).await?;
        if inputs.len() != batch.len() {
            return Err(Error::InvalidState);
        }
        let keys: Vec<_> = batch
            .iter()
            .map(|(_, ordinal, number, _)| format!("workflow:{}:{ordinal}:{number}", self.id.0))
            .collect();
        let restrictions = Restrictions::default();
        let requests: Vec<_> = batch
            .iter()
            .zip(&inputs)
            .zip(&keys)
            .map(|(((path, _, attempt, _), input), key)| Spawn {
                key,
                input,
                work: Work::WorkflowAttempt {
                    path,
                    attempt: *attempt,
                },
                restrictions: &restrictions,
                limits: SpawnLimits::default(),
            })
            .collect();
        let result = spawn_batch(
            &mut tx,
            scope,
            root,
            SpawnParent::Workflow {
                id: self.id,
                generation,
            },
            &requests,
        )
        .await?;
        if !matches!(result, Outcome::Applied(_) | Outcome::Replayed(_)) {
            sqlx::query("ROLLBACK TO SAVEPOINT workflow_admission")
                .execute(&mut *tx)
                .await?;
        }
        let status = match result {
            Outcome::Applied(_) | Outcome::Replayed(_) => {
                let events: Vec<_> = batch
                    .iter()
                    .filter_map(|(path, _, _, repeated)| {
                        Some(Event::AnomalyDetected {
                            kind: anomalies::Kind::RepeatedRequest,
                            path: Some(path.clone()),
                            detail: i64::from((*repeated)?),
                        })
                    })
                    .collect();
                self.record_anomalies(&mut tx, &events).await?;
                Status::Running {}
            }
            Outcome::Busy | Outcome::FenceLost | Outcome::AllocationExceeded(Dimension::Credit) => {
                Status::Running {}
            }
            Outcome::Stopped => Status::Cancelled {},
            Outcome::AllocationExceeded(_) | Outcome::DepthExceeded => failed(
                Code::InvocationLimit,
                "Workflow invocation limit exceeded.",
                None,
            ),
            Outcome::AllowanceExhausted => failed(
                Code::BudgetExhausted,
                "The workflow budget cannot cover the next attempt.",
                None,
            ),
            _ => failed(
                Code::InvocationFailed,
                "The invocation profile is unavailable.",
                None,
            ),
        };
        self.commit(tx, status, next).await
    }
}
