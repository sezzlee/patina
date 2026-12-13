use patina_contracts::{
    RunId, RunStatus,
    v1::{FailureCode, PositiveInt, WorkflowInvocationFailureCode as Code},
};
use patina_runtime::workflow::read_workflow_invocation_output;
use serde_json::{Map, Value};
use sqlx::{FromRow, Postgres, Transaction, query, query_as, query_scalar, types::Json};
use uuid::Uuid;

use super::anomalies::{Kind, RETRY_THRESHOLD};
use super::{Error, Event, Mode, Tick, append_events};
use crate::runs::cancel_run_in_transaction;

#[derive(Default)]
pub(super) struct Harvest {
    pub active: bool,
    pub exhausted: Option<String>,
    pub finished: Vec<String>,
}

#[derive(FromRow)]
struct Attempt {
    path: String,
    attempts: i32,
    run_id: Uuid,
    status: Json<RunStatus>,
    text: Option<String>,
    schema: Option<Json<Map<String, Value>>>,
    failure: Option<Json<FailureCode>>,
    unsafe_effect: bool,
    exhausted: bool,
}

enum ResultState {
    Active,
    Succeeded(Value),
    Retry(Code),
    Failed(Code),
}

fn classify(code: FailureCode) -> ResultState {
    use FailureCode as Run;
    match code {
        Run::ProviderTimeout
        | Run::ProviderRateLimited
        | Run::ProviderUnavailable
        | Run::ProviderError
        | Run::Interrupted
        | Run::QueueTimeout => ResultState::Retry(Code::Run(code)),
        Run::AttentionExpired => ResultState::Failed(Code::ToolOutcomeUncertain),
        Run::ImageUrlUnsupported
        | Run::ProviderAuthExpired
        | Run::AdapterCrashed
        | Run::DeadlineExceeded
        | Run::UnsupportedCapability
        | Run::ToolGatewayUnavailable
        | Run::Internal => ResultState::Failed(Code::Run(code)),
    }
}

impl Attempt {
    fn resolve(&mut self) -> Result<ResultState, Error> {
        use RunStatus as Run;
        match self.status.0 {
            Run::Queued
            | Run::Running
            | Run::WaitingApproval
            | Run::WaitingMcpTask
            | Run::Recovering => Ok(ResultState::Active),
            Run::Succeeded => {
                let text = self.text.as_deref().ok_or(Error::InvalidState)?;
                Ok(
                    match read_workflow_invocation_output(text, self.schema.as_deref()) {
                        Ok(output) => ResultState::Succeeded(output),
                        Err(_) if self.unsafe_effect => {
                            ResultState::Failed(Code::ToolOutcomeUncertain)
                        }
                        Err(_) => ResultState::Retry(Code::OutputInvalid),
                    },
                )
            }
            _ if self.unsafe_effect => Ok(ResultState::Failed(Code::ToolOutcomeUncertain)),
            Run::NeedsAttention => Ok(ResultState::Failed(Code::ToolOutcomeUncertain)),
            Run::Failed => Ok(classify(self.failure.take().ok_or(Error::InvalidState)?.0)),
            Run::Cancelled => Ok(ResultState::Retry(Code::Cancelled)),
        }
    }
}

impl Tick {
    async fn cancel_active(&self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Error> {
        // The general cancel path can resolve needs_attention. Lock and recheck live runs first.
        let runs = query_scalar::<_, Uuid>(
            "SELECT r.id FROM workflow_invocation i JOIN run r
               ON (r.application_id, r.workflow_id, r.id) = (i.application_id, i.workflow_id, i.run_id)
             WHERE i.application_id = $1 AND i.workflow_id = $2 AND i.status = 'running'
               AND r.status IN ('queued','running','waiting_approval','waiting_mcp_task','recovering')
               AND r.cancel_requested_at IS NULL ORDER BY r.id FOR NO KEY UPDATE OF r SKIP LOCKED",
        ).bind(self.app.0).bind(self.id.0).fetch_all(&mut **tx).await?;
        for run in runs {
            cancel_run_in_transaction(tx, self.app, RunId(run))
                .await
                .map_err(Error::Cancellation)?;
        }
        Ok(())
    }

    async fn active_attempts(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<Vec<Attempt>, Error> {
        Ok(query_as::<_, Attempt>(
            "SELECT i.path, i.attempts, i.run_id, to_jsonb(r.status) AS status,
                    r.result->>'text' AS text, i.request->'outputSchema' AS schema,
                    to_jsonb(r.failure_code) AS failure,
                    EXISTS (SELECT FROM run_control c JOIN workflow_credit_reservation b
                            ON (b.application_id,b.workflow_id) = (r.application_id,r.workflow_id)
                            WHERE (c.application_id,c.run_id,c.kind) = (r.application_id,r.id,'credit_allowance_exhausted')) AS exhausted,
                    EXISTS (SELECT FROM gateway_operation o
                            WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                              AND (o.effect <> 'read' OR o.state NOT IN ('succeeded', 'failed'))
                              AND NOT (o.effect='write' AND o.state='failed' AND EXISTS (
                                SELECT FROM run_approval a WHERE (a.application_id,a.run_id,a.fence,a.id)=
                                    (o.application_id,o.run_id,o.fence,o.approval_id)
                                  AND a.decision IN ('declined','expired')))) AS unsafe_effect
             FROM workflow_invocation i LEFT JOIN run r
               ON (r.application_id, r.workflow_id, r.id) = (i.application_id, i.workflow_id, i.run_id)
             WHERE i.application_id = $1 AND i.workflow_id = $2 AND i.status = 'running' ORDER BY i.ordinal",
        ).bind(self.app.0).bind(self.id.0).fetch_all(&mut **tx).await?)
    }

    pub(super) async fn harvest(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        max_attempts: i32,
        mode: Mode,
    ) -> Result<Harvest, Error> {
        if mode != Mode::Advance {
            self.cancel_active(tx).await?;
        }
        let mut harvest = Harvest::default();
        let mut events = Vec::new();
        for mut row in self.active_attempts(tx).await? {
            let result = row.resolve()?;
            let path = row.path.clone();
            let run_id = RunId(row.run_id);
            let attempt: PositiveInt = serde_json::from_value(row.attempts.into())?;
            let (status, output, failure, event) = match result {
                ResultState::Active => {
                    harvest.active = true;
                    continue;
                }
                ResultState::Succeeded(value) => (
                    "succeeded",
                    Some(value),
                    None,
                    Event::InvocationSucceeded {
                        path,
                        attempt,
                        run_id,
                    },
                ),
                ResultState::Retry(code)
                    if mode == Mode::Advance && !row.exhausted && row.attempts < max_attempts =>
                {
                    (
                        "pending",
                        None,
                        None,
                        Event::InvocationRetrying {
                            path,
                            attempt,
                            code,
                        },
                    )
                }
                ResultState::Failed(code) | ResultState::Retry(code) => (
                    "failed",
                    None,
                    Some(serde_json::to_value(&code)?),
                    Event::InvocationFailed {
                        path,
                        attempt,
                        code,
                    },
                ),
            };
            if row.exhausted && status == "failed" {
                harvest.exhausted = Some(row.path.clone());
            }
            if status != "pending" {
                harvest.finished.push(row.path.clone());
            } else if row.attempts == RETRY_THRESHOLD {
                self.record_anomalies(
                    tx,
                    &[Event::AnomalyDetected {
                        kind: Kind::RetryStorm,
                        path: Some(row.path.clone()),
                        detail: i64::from(row.attempts),
                    }],
                )
                .await?;
            }
            query("UPDATE workflow_invocation i SET status = $4, output = $5, failure_code = $6::jsonb #>> '{}',
                      elapsed_ms = coalesce(i.elapsed_ms,0) + greatest(0,extract(epoch FROM (r.finished_at - r.created_at))*1000)::bigint,
                      cost_microusd = coalesce((SELECT least(9223372036854775807::numeric,
                          coalesce(i.cost_microusd,0) + sum(coalesce(c.cost_usd,c.recovery_estimated_cost_usd))*1000000)::bigint
                          FROM operator_model_call c WHERE (c.application_id,c.run_id)=(r.application_id,r.id)
                          HAVING count(coalesce(c.cost_usd,c.recovery_estimated_cost_usd)) > 0), i.cost_microusd),
                      failure_message = CASE WHEN $6 IS NOT NULL THEN 'The invocation failed.' END,
                      run_id = CASE WHEN $4 <> 'pending' THEN i.run_id END FROM run r
                   WHERE (i.application_id,i.workflow_id,i.run_id)=($1,$2,$3) AND i.status = 'running'
                     AND (r.application_id,r.workflow_id,r.id)=(i.application_id,i.workflow_id,i.run_id)")
                .bind(self.app.0).bind(self.id.0).bind(run_id.0).bind(status).bind(output).bind(failure)
                .execute(&mut **tx).await?;
            events.push(event);
        }
        if !events.is_empty() {
            append_events(tx, self.app, self.id, &events, self.now).await?;
        }
        Ok(harvest)
    }
}
