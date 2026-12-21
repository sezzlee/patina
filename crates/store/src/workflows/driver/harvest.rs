use patina_contracts::{
    RunId, RunStatus,
    v1::{FailureCode, PositiveInt, WorkflowInvocationFailureCode as Code},
};
use patina_runtime::workflow::read_workflow_invocation_output;
use serde_json::{Map, Value};
use sqlx::{FromRow, Postgres, Transaction, query, query_as, query_scalar, types::Json};
use uuid::Uuid;

use super::anomalies::Kind;
use super::{Error, Event, Mode, Tick, append_events};
use crate::ledger::workflow::Subtree;
use crate::runs::cancel_run_in_transaction;
use patina_runtime::anomalies::RETRY_THRESHOLD;

#[derive(Default)]
pub(super) struct Harvest {
    pub active: bool,
    pub finished: Vec<String>,
}

#[derive(FromRow)]
struct Attempt {
    logical_work_id: Option<Uuid>,
    path: String,
    attempts: i32,
    retry: Option<Json<patina_contracts::v1::WorkflowRetry>>,
    run_id: Uuid,
    status: Json<RunStatus>,
    text: Option<String>,
    schema: Option<Json<Map<String, Value>>>,
    failure: Option<Json<FailureCode>>,
    unsafe_effect: bool,
    direct_read: bool,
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
        | Run::UnpricedModel
        | Run::ProviderAuthExpired
        | Run::DeadlineExceeded
        | Run::UnsupportedCapability
        | Run::ToolContractChanged
        | Run::InvalidToolOutput
        | Run::ToolGatewayUnavailable
        | Run::LimitWaitExpired
        | Run::ModelCallLimitExceeded
        | Run::AnomalyDetected
        | Run::ResourceExhausted
        | Run::ExecutionStopped
        | Run::Internal => ResultState::Failed(Code::Run(code)),
    }
}

impl Attempt {
    fn resolve(&mut self) -> Result<ResultState, Error> {
        use RunStatus as Run;
        match self.status.0 {
            Run::Queued | Run::Running | Run::Waiting => Ok(ResultState::Active),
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
            Run::Failed => {
                let code = self.failure.take().ok_or(Error::InvalidState)?.0;
                if self.direct_read
                    && matches!(
                        code,
                        FailureCode::ToolGatewayUnavailable | FailureCode::InvalidToolOutput
                    )
                {
                    return Ok(ResultState::Retry(Code::Run(code)));
                }
                Ok(classify(code))
            }
            Run::Cancelled => Ok(ResultState::Retry(Code::Cancelled)),
        }
    }
}

impl Tick {
    fn retry_at(
        &self,
        policy: &patina_contracts::v1::WorkflowRetry,
        attempt: i32,
    ) -> Result<chrono::DateTime<chrono::Utc>, Error> {
        let millis = (f64::from(policy.initial_delay_ms) * policy.backoff_rate.powi(attempt - 1))
            .ceil()
            .min(f64::from(policy.max_delay_ms));
        let delay = std::time::Duration::try_from_secs_f64(millis / 1000.0)
            .map_err(|_| Error::InvalidState)?;
        Ok(self.now + chrono::TimeDelta::milliseconds(i64::try_from(delay.as_millis())?))
    }

    pub(super) async fn cancel_active(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), Error> {
        // The general cancel path can resolve needs_attention. Lock and recheck live runs first.
        let runs = query_scalar::<_, Uuid>(
            "SELECT r.id FROM workflow_invocation i JOIN run r
               ON (r.application_id, r.workflow_id, r.id) = (i.application_id, i.workflow_id, i.run_id)
             WHERE i.application_id = $1 AND i.workflow_id = $2 AND i.status = 'running'
               AND r.status IN ('queued','running','waiting_mcp_task')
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
        mode: Mode,
    ) -> Result<Vec<Attempt>, Error> {
        Ok(query_as::<_, Attempt>(
            "SELECT i.logical_work_id,i.path, i.attempts, CASE WHEN $3 THEN i.request->'retry' END AS retry,i.run_id, to_jsonb(CASE WHEN r.status='waiting_mcp_task' THEN 'waiting' ELSE r.status::text END) AS status,
                    r.result->>'text' AS text, i.request->'outputSchema' AS schema,
                    to_jsonb(r.failure_code) AS failure,
                    (i.target_identity->>'effect') IS NOT DISTINCT FROM 'read' AS direct_read,
                    EXISTS (SELECT FROM run_control c JOIN workflow w
                            ON (w.application_id,w.id) = (r.application_id,r.workflow_id) AND w.requires_credit_root
                            WHERE (c.application_id,c.run_id,c.kind) = (r.application_id,r.id,'credit_allowance_exhausted')) AS exhausted,
                    (i.attempts > 1 AND workflow_step_has_write(
                        i.application_id,r.execution_root_id,i.workflow_id,i.ordinal,i.attempts-1))
                    OR run_subtree_has_write(r.application_id,r.execution_root_id,r.id,
                        harvesting => true,
                        invalid_tool_output => i.target_identity->>'kind' IS NOT DISTINCT FROM 'tool'
                            AND r.failure_code IS NOT DISTINCT FROM 'invalid_tool_output') AS unsafe_effect
             FROM workflow_invocation i LEFT JOIN run r
               ON (r.application_id, r.workflow_id, r.id) = (i.application_id, i.workflow_id, i.run_id)
             WHERE i.application_id = $1 AND i.workflow_id = $2 AND i.status = 'running' ORDER BY i.ordinal",
        ).bind(self.app.0).bind(self.id.0).bind(mode==Mode::Advance).fetch_all(&mut **tx).await?)
    }

    async fn fail_unsafe_retries(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        harvest: &mut Harvest,
        events: &mut Vec<Event>,
    ) -> Result<(), Error> {
        // A previous driver may have committed a retry and stopped before admission.
        let mut uncertain = Vec::new();
        let mut draining = Vec::new();
        if let Some(guard) = &self.guard {
            let pending = query_scalar::<_,Uuid>(
                "SELECT logical_work_id FROM workflow_invocation WHERE (application_id,workflow_id)=($1,$2)
                  AND status='pending' AND attempts>0 AND logical_work_id IS NOT NULL")
                .bind(self.app.0).bind(self.id.0).fetch_all(&mut **tx).await?;
            for logical in pending {
                match guard.attempts(tx, logical, true).await? {
                    Subtree::Live => draining.push(logical),
                    Subtree::Uncertain => uncertain.push(logical),
                    Subtree::Quiet => {}
                }
            }
        }
        let blocked = query_as::<_, (String, i32)>(
            "UPDATE workflow_invocation i SET status='failed',retry_at=NULL,
                    failure_code='tool_outcome_uncertain',failure_message='The invocation failed.'
             FROM workflow w WHERE (i.application_id,i.workflow_id)=($1,$2)
               AND (w.application_id,w.id)=(i.application_id,i.workflow_id)
               AND i.status='pending' AND i.attempts>0
               AND NOT coalesce(i.logical_work_id=ANY($3),false)
               AND (i.logical_work_id=ANY($4) OR workflow_step_has_write(i.application_id,w.execution_root_id,i.workflow_id,i.ordinal,i.attempts))
             RETURNING i.path,i.attempts",
        )
        .bind(self.app.0)
        .bind(self.id.0)
        .bind(draining)
        .bind(uncertain)
        .fetch_all(&mut **tx)
        .await?;
        for (path, attempt) in blocked {
            harvest.finished.push(path.clone());
            events.push(Event::InvocationFailed {
                path,
                attempt: serde_json::from_value(attempt.into())?,
                code: Code::ToolOutcomeUncertain,
            });
        }
        Ok(())
    }

    async fn resolve_attempt(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        row: &mut Attempt,
    ) -> Result<ResultState, Error> {
        let mut result = row.resolve()?;
        let stop = matches!(result, ResultState::Retry(_) | ResultState::Failed(_));
        if let (Some(guard), Some(logical)) = (&self.guard, row.logical_work_id)
            && (stop
                || (guard.check_success_subtree() && matches!(result, ResultState::Succeeded(_))))
        {
            match guard.attempts(tx, logical, stop).await? {
                Subtree::Live => return Ok(ResultState::Active),
                Subtree::Uncertain => result = ResultState::Failed(Code::ToolOutcomeUncertain),
                Subtree::Quiet => {}
            }
        }
        Ok(match result {
            failed @ ResultState::Failed(
                Code::ToolOutcomeUncertain | Code::Run(FailureCode::LimitWaitExpired),
            ) => failed,
            ResultState::Retry(_) | ResultState::Failed(_) if row.exhausted => {
                ResultState::Failed(Code::BudgetExhausted)
            }
            result => result,
        })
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
        self.fail_unsafe_retries(tx, &mut harvest, &mut events)
            .await?;
        for mut row in self.active_attempts(tx, mode).await? {
            let result = self.resolve_attempt(tx, &mut row).await?;
            let limit = row
                .retry
                .as_ref()
                .map_or(max_attempts, |r| r.max_attempts.min(max_attempts));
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
                ResultState::Retry(code) if mode == Mode::Advance && row.attempts < limit => (
                    "pending",
                    None,
                    None,
                    Event::InvocationRetrying {
                        path,
                        attempt,
                        code,
                    },
                ),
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
            let retry_at = if status == "pending" {
                row.retry
                    .map(|r| self.retry_at(&r, row.attempts))
                    .transpose()?
            } else {
                None
            };
            query("UPDATE workflow_invocation i SET retry_at=$7,status = $4, output = $5, failure_code = $6::jsonb #>> '{}',
                      elapsed_ms = coalesce(i.elapsed_ms,0) + greatest(0,extract(epoch FROM (r.finished_at - r.created_at))*1000)::bigint,
                      cost_microusd = coalesce((SELECT least(9223372036854775807::numeric,
                          coalesce(i.cost_microusd,0) + sum(coalesce(c.cost_usd,c.recovery_estimated_cost_usd))*1000000)::bigint
                          FROM operator_model_call c WHERE (c.application_id,c.run_id)=(r.application_id,r.id)
                          HAVING count(coalesce(c.cost_usd,c.recovery_estimated_cost_usd)) > 0), i.cost_microusd),
                      failure_message = CASE WHEN $6 IS NOT NULL THEN 'The invocation failed.' END,
                      run_id = CASE WHEN $4 <> 'pending' THEN i.run_id END FROM run r
                   WHERE (i.application_id,i.workflow_id,i.run_id)=($1,$2,$3) AND i.status = 'running'
                     AND (r.application_id,r.workflow_id,r.id)=(i.application_id,i.workflow_id,i.run_id)")
                .bind(self.app.0).bind(self.id.0).bind(run_id.0).bind(status).bind(output).bind(failure).bind(retry_at)
                .execute(&mut **tx).await?;
            events.push(event);
        }
        if !events.is_empty() {
            append_events(tx, self.app, self.id, &events, self.now).await?;
        }
        Ok(harvest)
    }
}
