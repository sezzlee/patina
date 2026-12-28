use std::{future::pending, sync::Arc, time::Duration};

use patina_contracts::ApplicationId;
use patina_store::{
    StoreError,
    execution::{
        expire_parked_runs, expire_queued_runs, fail_unhostable_box_runs, recover_expired_runs,
    },
    retention::{delete_expired_runs, delete_pending_session_batch, purge_expired_run_events},
};
use sqlx::PgPool;
use tokio::{sync::mpsc, time::interval};
use tracing::warn;
use uuid::Uuid;

use super::{WORKFLOW_HINTS, Worker, millis};
use crate::admission::Published;

const HOUSEKEEPING_INTERVAL: Duration = Duration::from_secs(600);
const TASK_SUPERVISION_INTERVAL: Duration = Duration::from_secs(1);
const HOUSEKEEPING_BATCH_SIZE: u32 = 100;
const REVOCATION_BATCH_SIZE: u32 = 8;
const SESSION_DELETION_EVENT_BATCH_SIZE: u32 = 1_000;

pub(crate) async fn warn_low_cache(
    pool: &PgPool,
    application: Option<ApplicationId>,
) -> Result<(), StoreError> {
    use patina_store::costs::{
        CACHE_RULE_VERSION, CACHE_THRESHOLD_PERCENT, evaluate_cache_warnings,
    };

    loop {
        let batch = evaluate_cache_warnings(pool, application, HOUSEKEEPING_BATCH_SIZE).await?;
        for (run, cache) in batch.warnings {
            warn!(
                run_id = %run.0,
                rule_version = CACHE_RULE_VERSION,
                measured_calls = cache.measured_calls,
                eligible_calls = cache.eligible_calls,
                input_tokens = cache.input_tokens,
                read_tokens = cache.read_tokens,
                share = cache.share,
                threshold = f64::from(CACHE_THRESHOLD_PERCENT) / 100.0,
                "low_prompt_cache"
            );
        }
        if !batch.full {
            return Ok(());
        }
    }
}

fn workflow_error_kind(error: &patina_store::workflows::WorkflowStoreError) -> &'static str {
    use patina_store::workflows::WorkflowStoreError as Error;
    match error {
        Error::Query(sqlx::Error::PoolClosed) => "PoolClosed",
        Error::Query(sqlx::Error::PoolTimedOut) => "PoolTimedOut",
        Error::Query(sqlx::Error::Database(_)) => "Database",
        Error::Query(sqlx::Error::ColumnDecode { .. }) => "ColumnDecode",
        Error::Query(sqlx::Error::Io(_)) => "Io",
        Error::Query(_) => "Query",
        Error::Json(_) => "Json",
        Error::Grant(_) => "Grant",
        Error::Admission(_) => "Admission",
        Error::Cancellation(_) => "Cancellation",
        Error::Range(_) => "Range",
        Error::Page(_) => "Page",
        Error::InvalidState => "InvalidState",
    }
}

impl Worker {
    pub(super) async fn maintain(self: Arc<Self>, ttl_ms: i32, mut admission: Option<Published>) {
        let heartbeat_period = millis(self.timing.heartbeat_ms);
        let mut heartbeat = interval(heartbeat_period);
        let mut sweep = interval(self.timing.poll);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                Ok(()) = async {
                    if let Some(admission) = &mut admission {
                        admission.sample.changed().await
                    } else {
                        std::future::pending().await
                    }
                } => {
                    if self.publish(ttl_ms, admission.as_ref()).await.is_err() {
                        warn!("worker admission heartbeat failed");
                    }
                }
                _ = heartbeat.tick() => {
                    if self.publish(ttl_ms, admission.as_ref()).await.is_err() {
                        warn!("worker heartbeat failed");
                    }
                    self.publish_box_capacity().await;
                }
                () = async {
                    match &self.launcher {
                        Some(launcher) => launcher.capacity_changed().await,
                        None => pending().await,
                    }
                } => self.publish_box_capacity().await,
                _ = sweep.tick() => {
                    if recover_expired_runs(&self.pool, self.application).await.is_err() {
                        warn!("expired run recovery failed");
                    }
                    if expire_queued_runs(&self.pool, self.application, self.timing.queue_ms).await.is_err() {
                        warn!("queue timeout sweep failed");
                    }
                    if fail_unhostable_box_runs(&self.pool, self.application).await.is_err() {
                        warn!("unhostable box run sweep failed");
                    }
                    if expire_parked_runs(&self.pool, self.application, HOUSEKEEPING_BATCH_SIZE).await.is_err() {
                        warn!("parked run attention sweep failed");
                    }
                }
            }
        }
    }

    pub(super) async fn drive_workflows(self: Arc<Self>, mut hints: mpsc::Receiver<Option<Uuid>>) {
        let mut batch = Vec::new();
        let mut sweep = interval(self.timing.workflow_poll);
        sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = sweep.tick() => {}
                1.. = hints.recv_many(&mut batch, WORKFLOW_HINTS) => {
                    let runs: Vec<_> = batch.drain(..).flatten().collect();
                    if !runs.is_empty() && let Err(error) = patina_store::workflows::wake_finished_steps(
                        &self.pool, self.application, &runs
                    ).await {
                        warn!(kind = workflow_error_kind(&error), "workflow wake failed");
                    }
                }
            }
            let advanced = match patina_store::workflows::database_now(&self.pool).await {
                Ok(now) => {
                    patina_store::workflows::advance_due_workflows(
                        &self.pool,
                        self.application,
                        now,
                        self.timing.workflow_batch,
                        self.timing.workflow_poll,
                    )
                    .await
                }
                Err(error) => Err(error),
            };
            if let Err(error) = advanced {
                warn!(
                    kind = workflow_error_kind(&error),
                    "workflow advancement failed"
                );
            }
        }
    }

    /// Polls the external tasks parked runs wait on, and ends parked runs whose time is up.
    pub(super) async fn supervise_tasks(self: Arc<Self>) {
        let owner = self.registration.instance_id.to_string();
        let mut sweep = interval(self.timing.poll.max(TASK_SUPERVISION_INTERVAL));
        sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            sweep.tick().await;
            if patina_store::limit_waits::maintain(
                &self.pool,
                self.application,
                HOUSEKEEPING_BATCH_SIZE,
            )
            .await
            .is_err()
            {
                warn!("limit wait maintenance failed");
            }
            if patina_store::run_inputs::expire(&self.pool, self.application)
                .await
                .is_err()
            {
                warn!("parked run expiry failed");
            }
            crate::gateway::tasks::poll_due(&self.pool, self.application, &owner, &self.gateways)
                .await;
            if patina_store::gateway::revocation::sweep(
                &self.pool,
                self.application,
                REVOCATION_BATCH_SIZE,
            )
            .await
            .is_err()
            {
                warn!("MCP grant revocation sweep failed");
            }
        }
    }

    pub(super) async fn housekeep(self: Arc<Self>) {
        let mut sweep = interval(HOUSEKEEPING_INTERVAL);
        sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            sweep.tick().await;
            if warn_low_cache(&self.pool, self.application).await.is_err() {
                warn!("cache warning sweep failed");
            }
            if self.sweep_housekeeping().await.is_err() {
                warn!("worker housekeeping sweep failed");
            }
        }
    }

    async fn sweep_housekeeping(&self) -> Result<(), StoreError> {
        if let Some(launcher) = &self.launcher
            && launcher
                .sweep_session_boxes(&self.pool, self.application)
                .await
                .is_err()
        {
            warn!("session box eviction sweep failed");
        }
        let limit = HOUSEKEEPING_BATCH_SIZE;
        let full = u64::from(limit);
        while patina_store::workflows::delete_expired_workflows(&self.pool, self.application, limit)
            .await?
            == full
        {}
        while purge_expired_run_events(&self.pool, self.application, limit).await? == full {}
        while delete_expired_runs(&self.pool, self.application, limit).await? == full {}
        while patina_store::gateway::oauth::delete_expired_attempts(
            &self.pool,
            self.application,
            limit,
        )
        .await?
            == full
        {}
        if let Some(objects) = &self.objects {
            for pending in
                patina_store::run_results::abandoned(&self.pool, self.application).await?
            {
                if objects.delete(&pending.object_key).await.is_ok() {
                    patina_store::run_results::discard(&self.pool, &pending).await?;
                }
            }
            crate::session_files::clean_prefixes(
                &self.pool,
                self.application,
                objects.as_ref(),
                limit,
            )
            .await?;
        }
        while delete_pending_session_batch(
            &self.pool,
            self.application,
            limit,
            SESSION_DELETION_EVENT_BATCH_SIZE,
        )
        .await?
        {}
        Ok(())
    }
}
