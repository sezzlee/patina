// file-length-exemption: Worker polling and supervision coordinate lease renewal, box release and shutdown for each claim.
use std::{future::pending, sync::Arc, time::Duration};

use oi_kit_provider_types::base::Provider;
use patina_contracts::{
    ApplicationId,
    admin::{ProviderKeyProvider, SubscriptionProvider},
    v1::FailureCode,
};
use patina_object_store::SharedObjectStore;
use patina_providers::{
    ApiKey, ApiKeyProvider, build_worker_api_key_provider, provider_key::ProviderKey,
};
use patina_store::{
    StoreError,
    box_capacity::{BoxCandidate, Dispatch},
    execution::{
        ClaimedRun, EffectiveSearchMode, EffectiveWebSearch, FinishState, Finished, LeaseState,
        RunFence, WorkerBoxCapacity, WorkerRegistration, claim_with_ready_box,
        dispatch_run_with_session_host, expire_parked_runs, expire_queued_runs,
        fail_unhostable_box_runs, find_provider_key, finish_run_with_history, recover_expired_runs,
        release_for_recovery, renew_lease,
    },
    notifications::{self, Notification, RunWakeups},
    provider_key_check::request_key_check_for_run,
    retention::{delete_expired_runs, delete_pending_session_batch, purge_expired_run_events},
};
use patina_worker::{
    SubscriptionKey,
    launcher::capacity::{BoxAvailability, LauncherCapacity, ReadyBox},
};
use sqlx::PgPool;
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinSet,
    time::{Instant, interval, sleep_until, timeout, timeout_at},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tracing::{debug, warn};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    admission::{Published, ResourceAdmission},
    agent::{AgentRun, BoxMutation, ContextTrimming, Interrupted, ModelSource, RemoteTools},
    gateway::platform::{PlatformPreparation, PlatformServer, PlatformTools},
    run_error::{
        PendingPark, RunError, SANDBOX_LEASE_EXPIRED, SANDBOX_LOST, context_length_failure,
        failure, rate_limited_failure,
    },
    subscriptions::{SubscriptionBackends, SubscriptionSource, subscription_unavailable},
};

const WORKFLOW_HINTS: usize = 1024;
const HOUSEKEEPING_INTERVAL: Duration = Duration::from_secs(600);
const TASK_SUPERVISION_INTERVAL: Duration = Duration::from_secs(1);
const HOUSEKEEPING_BATCH_SIZE: u32 = 100;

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

async fn sleep_until_handover(interrupt: &CancellationToken, grace: Duration) {
    interrupt.cancelled().await;
    tokio::time::sleep(grace).await;
}
const REVOCATION_BATCH_SIZE: u32 = 8;
const SESSION_DELETION_EVENT_BATCH_SIZE: u32 = 1_000;

pub(crate) struct Timing {
    pub concurrency: i32,
    pub lease_ms: i32,
    pub queue_ms: i32,
    pub poll: Duration,
    pub workflow_poll: Duration,
    pub workflow_batch: u32,
    pub heartbeat_ms: i32,
    pub drain: Duration,
    pub abort_grace: Duration,
}

pub(crate) struct Worker {
    pool: PgPool,
    gateways: crate::gateway::Gateways,
    timing: Timing,
    private_key: Option<ProviderKey>,
    #[cfg(any(test, feature = "eval-fixture"))]
    api_key_host: Option<String>,
    objects: Option<SharedObjectStore>,
    subscription: Option<(Arc<SubscriptionKey>, SubscriptionBackends)>,
    registration: WorkerRegistration,
    application: Option<ApplicationId>,
    admission: Option<ResourceAdmission>,
    launcher: Option<LauncherCapacity>,
    platform: Option<PlatformServer>,
    listen_url: Option<Zeroizing<String>>,
    cancel_wakeups: RunWakeups,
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
    #[cfg(any(test, feature = "eval-fixture"))]
    pub(crate) fn with_api_key_test_host(mut self, host: String) -> Self {
        self.api_key_host = Some(host);
        self
    }

    pub(crate) fn new(pool: PgPool, timing: Timing, private_key: Option<ProviderKey>) -> Self {
        let registration = WorkerRegistration {
            instance_id: Uuid::now_v7(),
            slots: timing.concurrency,
            provider_key_id: private_key.as_ref().map(|key| key.id().to_owned()),
            subscriptions_resolved: false,
        };
        Self {
            objects: None,
            pool,
            timing,
            private_key,
            #[cfg(any(test, feature = "eval-fixture"))]
            api_key_host: None,
            gateways: crate::gateway::Gateways::default(),
            subscription: None,
            registration,
            admission: None,
            launcher: None,
            platform: None,
            listen_url: None,
            cancel_wakeups: RunWakeups::default(),
            application: None,
        }
    }

    pub(crate) fn with_listen_url(mut self, url: Option<Zeroizing<String>>) -> Self {
        self.listen_url = url;
        self
    }

    fn start_notification_listener(
        &self,
        dispatch_wake: &Arc<Notify>,
        workflow_wake: mpsc::Sender<Option<Uuid>>,
    ) -> Option<AbortOnDropHandle<()>> {
        let url = self.listen_url.clone()?;
        let cancel_wakeups = self.cancel_wakeups.clone();
        let dispatch_wake = Arc::clone(dispatch_wake);
        Some(AbortOnDropHandle::new(tokio::spawn(async move {
            notifications::listen(
                &url,
                &[
                    notifications::DISPATCH,
                    notifications::RUN_CANCEL,
                    notifications::WORKFLOW,
                ],
                |hint| match hint {
                    Notification::Connected => {
                        dispatch_wake.notify_one();
                        cancel_wakeups.wake_all();
                        let _ = workflow_wake.try_send(None);
                    }
                    Notification::Dispatch => dispatch_wake.notify_one(),
                    Notification::RunCancel(run_id) => cancel_wakeups.wake(run_id),
                    Notification::Workflow(run) => {
                        // Backpressure here would also stall cancellation and dispatch.
                        let _ = workflow_wake.try_send(run.map(|id| id.0));
                    }
                    Notification::RunEvent(_) | Notification::BoxCapacity => {}
                },
            )
            .await;
        })))
    }

    pub(crate) fn with_subscription(
        mut self,
        key: Arc<SubscriptionKey>,
        backends: SubscriptionBackends,
    ) -> Self {
        self.subscription = Some((key, backends));
        self.registration.subscriptions_resolved = true;
        self
    }

    pub(crate) fn with_admission(mut self, admission: Option<ResourceAdmission>) -> Self {
        self.admission = admission;
        self
    }

    pub(crate) fn with_object_store(mut self, objects: Option<SharedObjectStore>) -> Self {
        self.objects = objects;
        self
    }

    pub(crate) fn with_launcher(mut self, launcher: Option<LauncherCapacity>) -> Self {
        self.launcher = launcher;
        self
    }

    pub(crate) fn with_platform(mut self, platform: Option<PlatformServer>) -> Self {
        self.platform = platform;
        self
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keeps dispatch, task ownership and shutdown ordering together"
    )]
    pub(crate) async fn run(mut self, shutdown: CancellationToken) -> Result<(), StoreError> {
        let ttl = self.timing.heartbeat_ms * 3;
        let hard_max = self.timing.concurrency;
        let permits = Arc::new(Semaphore::new(usize::try_from(hard_max).unwrap_or(1)));
        let (admission, sampler) = self
            .admission
            .take()
            .map(|resource| resource.spawn(Arc::clone(&permits), hard_max))
            .unzip();
        self.publish(ttl, admission.as_ref()).await?;

        let worker = Arc::new(self);
        let dispatch_wake = Arc::new(Notify::new());
        let (workflow_wake, hints) = mpsc::channel(WORKFLOW_HINTS);
        let _listener = worker.start_notification_listener(&dispatch_wake, workflow_wake);
        let maintenance = tokio::spawn(Arc::clone(&worker).maintain(ttl, admission.clone()));
        let housekeeping = tokio::spawn(Arc::clone(&worker).housekeep());
        let supervision = tokio::spawn(Arc::clone(&worker).supervise_tasks());
        let workflows = tokio::spawn(Arc::clone(&worker).drive_workflows(hints));
        let interrupt = CancellationToken::new();
        let mut runs = JoinSet::new();
        let preparations = Arc::new(Semaphore::new(1));
        let mut next_box_probe = Instant::now();
        let mut next_poll = Instant::now();

        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                Some(join) = runs.join_next(), if !runs.is_empty() => {
                    if join.is_err() { warn!("run task exited unexpectedly"); }
                    next_poll = Instant::now();
                }
                () = sleep_until(next_poll), if permits.available_permits() > 0 => {
                    let held = hard_max - i32::try_from(permits.available_permits()).unwrap_or(0);
                    if let Some(admission) = &admission
                        && admission.sample.borrow().slots(Instant::now(), admission.max_age()) <= held
                    {
                        debug!(reason = "resource", slots_in_use = held, "run claim deferred");
                        next_poll = Instant::now() + worker.poll_delay();
                        continue;
                    }
                    let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else { continue };
                    let probe = preparations.available_permits() > 0
                        && Instant::now() >= next_box_probe;
                    let capacity = match (&worker.launcher, probe) {
                        (Some(launcher), true) => launcher.available().await,
                        _ => None,
                    };
                    let claimed = timeout(
                        millis(worker.timing.lease_ms),
                        dispatch_run_with_session_host(
                            &worker.pool, &worker.registration, worker.application,
                            worker.timing.lease_ms, worker.timing.queue_ms,
                            capacity.as_ref().map(|capacity| capacity.hosting),
                            capacity.as_ref().and_then(|capacity| capacity.session_host.clone())
                                .filter(|_| worker.objects.is_some()),
                        ),
                    ).await;
                    match claimed {
                        Ok(Ok(Dispatch::Claimed(run))) => {
                            debug!(slots_in_use = held + 1, "worker run claimed");
                            let worker = Arc::clone(&worker);
                            let interrupt = interrupt.clone();
                            runs.spawn(async move {
                                let _permit = permit;
                                worker.process(&run, &interrupt, None, None).await;
                            });
                        }
                        Ok(Ok(Dispatch::PrepareBox(candidate))) => {
                            if let Some(capacity) = capacity
                                && let Ok(preparing) = Arc::clone(&preparations).try_acquire_owned()
                            {
                                next_box_probe = Instant::now() + worker.poll_delay();
                                let worker = Arc::clone(&worker);
                                let shutdown = shutdown.clone();
                                let interrupt = interrupt.clone();
                                drop(permit);
                                let slots = (Arc::clone(&permits), admission.clone());
                                runs.spawn(async move {
                                    worker.run_in_box(candidate, capacity, preparing, slots, &shutdown, &interrupt).await;
                                });
                            }
                        }
                        Ok(Ok(Dispatch::Idle)) => next_poll = Instant::now() + worker.poll_delay(),
                        Ok(Err(_)) | Err(_) => {
                            warn!("run claim failed");
                            next_poll = Instant::now() + worker.poll_delay();
                        }
                    }
                }
                () = dispatch_wake.notified() => {
                    if permits.available_permits() > 0 {
                        next_poll = Instant::now();
                    }
                }
            }
        }

        housekeeping.abort();
        supervision.abort();
        workflows.abort();
        let _ = workflows.await;
        let _ = housekeeping.await;
        let drain_until = Instant::now() + worker.timing.drain;
        if timeout(worker.timing.drain, worker.registration.drain(&worker.pool))
            .await
            .map_or(true, |result| result.is_err())
        {
            warn!("worker could not publish its draining state");
        }
        drain_runs(
            &mut runs,
            drain_until.saturating_duration_since(Instant::now()),
            &interrupt,
            worker.timing.abort_grace + millis(worker.timing.lease_ms),
        )
        .await;
        if let Some(launcher) = &worker.launcher {
            launcher.finish_cleanup().await;
        }

        maintenance.abort();
        let _ = maintenance.await;
        if let Some(sampler) = sampler {
            sampler.abort();
            let _ = sampler.await;
        }
        if let Ok(result) = timeout(
            millis(worker.timing.lease_ms),
            worker.registration.expire(&worker.pool),
        )
        .await
        {
            result
        } else {
            warn!("worker registration could not be expired");
            Ok(())
        }
    }

    fn poll_delay(&self) -> Duration {
        self.timing.poll.mul_f64(rand::random_range(0.8..1.2))
    }

    async fn publish(&self, ttl_ms: i32, admission: Option<&Published>) -> Result<(), StoreError> {
        if let Some(admission) = admission {
            let sample = admission.sample.borrow().registration(admission.max_age());
            self.registration
                .heartbeat_with_admission(&self.pool, ttl_ms, sample)
                .await
        } else {
            self.registration.heartbeat(&self.pool, ttl_ms).await
        }
    }

    async fn publish_box_capacity(&self) {
        let capacity = if let Some(launcher) = &self.launcher {
            launcher.capacity().await
        } else {
            WorkerBoxCapacity {
                sample: None,
                max_run_ms: None,
                named_network: false,
                available: Some(false),
            }
        };
        if self
            .registration
            .publish_box_capacity(&self.pool, capacity, self.timing.heartbeat_ms * 2)
            .await
            .is_err()
        {
            warn!("box capacity publication failed");
        }
    }

    async fn maintain(self: Arc<Self>, ttl_ms: i32, mut admission: Option<Published>) {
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

    async fn drive_workflows(self: Arc<Self>, mut hints: mpsc::Receiver<Option<Uuid>>) {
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
    async fn supervise_tasks(self: Arc<Self>) {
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

    async fn housekeep(self: Arc<Self>) {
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

    async fn ready_slot(
        &self,
        slots: (Arc<Semaphore>, Option<Published>),
        shutdown: &CancellationToken,
        claim_deadline: Instant,
    ) -> Option<OwnedSemaphorePermit> {
        let permit = tokio::select! {
            () = shutdown.cancelled() => None,
            result = timeout_at(claim_deadline, Arc::clone(&slots.0).acquire_owned()) => result.ok().and_then(Result::ok),
        };
        let held =
            self.timing.concurrency - i32::try_from(slots.0.available_permits()).unwrap_or(0);
        permit.filter(|_| {
            !shutdown.is_cancelled()
                && slots.1.as_ref().is_none_or(|sample| {
                    sample
                        .sample
                        .borrow()
                        .slots(Instant::now(), sample.max_age())
                        >= held
                })
        })
    }

    async fn run_in_box(
        &self,
        mut candidate: BoxCandidate,
        capacity: BoxAvailability,
        preparing: OwnedSemaphorePermit,
        slots: (Arc<Semaphore>, Option<Published>),
        shutdown: &CancellationToken,
        interrupt: &CancellationToken,
    ) {
        let Some(launcher) = &self.launcher else {
            self.release_box_preparation(&candidate, false).await;
            return;
        };
        let heartbeat_ms = capacity.renewable.then(|| {
            let ms = u64::from(self.timing.lease_ms.unsigned_abs());
            if candidate.session_box.is_some() {
                ms.min(60_000)
            } else {
                ms
            }
        });
        let ready = match launcher
            .prepare_with_store(
                &candidate,
                capacity.incarnation,
                heartbeat_ms,
                capacity.deadline_limited,
                shutdown,
                Some(&self.pool),
            )
            .await
        {
            Ok(ready) => ready,
            Err(error) => {
                self.preparation_failed(launcher, &candidate, &error, shutdown.is_cancelled())
                    .await;
                return;
            }
        };
        let claim_deadline = ready
            .deadline
            .min(Instant::now() + millis(self.timing.lease_ms));
        if let Some(_permit) = self.ready_slot(slots, shutdown, claim_deadline).await {
            if !ready.is_live().await {
                self.release_box_preparation(&candidate, true).await;
                self.release_ready_box(launcher, ready, &candidate).await;
                return;
            }
            if let Some(session) = &mut candidate.session_box {
                session.restarted = ready.restarted();
            }
            let claimed = timeout_at(
                claim_deadline,
                claim_with_ready_box(
                    &self.pool,
                    &self.registration,
                    self.application,
                    self.timing.lease_ms,
                    self.timing.queue_ms,
                    candidate.clone(),
                ),
            )
            .await;
            drop(preparing);
            match claimed {
                Ok(Ok(Some(mut run))) => {
                    if let (Some(heartbeat_ms), Some(ms)) = (
                        heartbeat_ms.filter(|_| capacity.deadline_limited),
                        run.deadline_ms,
                    ) {
                        let started = Instant::now();
                        if ready
                            .bind_deadline(heartbeat_ms, u64::from(ms.unsigned_abs()))
                            .await
                            .is_err()
                        {
                            warn!("could not bind box lease to the execution deadline");
                            self.supervise_run(&run, interrupt, None, None, |_| async {
                                Err(RunError::sandbox_stopped(
                                    false,
                                    "The sandbox lease could not be bound to the run deadline.",
                                ))
                            })
                            .await;
                            self.release_ready_box(launcher, ready, &candidate).await;
                            return;
                        }
                        let elapsed =
                            i32::try_from(started.elapsed().as_millis()).unwrap_or(i32::MAX);
                        run.deadline_ms = Some(ms.saturating_sub(elapsed).max(0));
                    }
                    Box::pin(self.process_in_box(&run, interrupt, &ready, &candidate)).await;
                    self.release_ready_box(launcher, ready, &candidate).await;
                    return;
                }
                Ok(Ok(None)) => {}
                Ok(Err(_)) | Err(_) => warn!("box run claim failed"),
            }
        }
        self.release_ready_box(launcher, ready, &candidate).await;
        self.release_box_preparation(&candidate, false).await;
    }

    async fn preparation_failed(
        &self,
        launcher: &LauncherCapacity,
        candidate: &BoxCandidate,
        error: &patina_worker::launcher::LauncherError,
        shutting_down: bool,
    ) {
        debug!(outcome = %error, "box not ready for claim");
        if matches!(
            error,
            patina_worker::launcher::LauncherError::SessionBoxesUnsupported
        ) {
            if let Some(box_) = &candidate.session_box
                && box_.retire_unstarted(&self.pool).await.is_err()
            {
                warn!("unsupported session box reservation could not be retired");
            }
        } else {
            launcher
                .confirm_session_removal(candidate, &self.pool)
                .await;
        }
        self.release_box_preparation(candidate, !shutting_down && error.counts_as_start_failure())
            .await;
    }

    async fn release_ready_box(
        &self,
        launcher: &LauncherCapacity,
        ready: ReadyBox,
        candidate: &BoxCandidate,
    ) {
        let retained = ready.was_retained();
        ready.release().await;
        if !retained {
            launcher
                .confirm_session_removal(candidate, &self.pool)
                .await;
        }
    }

    async fn release_box_preparation(&self, candidate: &BoxCandidate, failed: bool) {
        use patina_store::box_capacity::{record_box_start_failure, release_box_preparation};

        if !matches!(
            timeout(millis(self.timing.lease_ms), async {
                if failed {
                    record_box_start_failure(&self.pool, candidate).await
                } else {
                    release_box_preparation(&self.pool, candidate).await
                }
            })
            .await,
            Ok(Ok(()))
        ) {
            warn!("box preparation could not be released");
        }
    }

    async fn process_in_box(
        &self,
        run: &ClaimedRun,
        interrupt: &CancellationToken,
        ready: &ReadyBox,
        candidate: &BoxCandidate,
    ) {
        let session = candidate.session_box.as_deref();
        if candidate.deadline_ms.is_some() || candidate.execution_deadline_at.is_some() {
            return self.process(run, interrupt, Some(ready), session).await;
        }
        // Heartbeats cannot extend the runner's hard lease. Renew work
        // through the same checkpoint as a restart before the slice ends.
        let handover = interrupt.child_token();
        let process = self.process(run, &handover, Some(ready), session);
        tokio::pin!(process);
        let renew_by = ready.deadline - self.timing.abort_grace - Duration::from_secs(5);
        if timeout_at(renew_by, &mut process).await.is_err() {
            handover.cancel();
            process.await;
        }
    }

    async fn process(
        &self,
        run: &ClaimedRun,
        interrupt: &CancellationToken,
        ready: Option<&ReadyBox>,
        session_box: Option<&patina_store::session_boxes::Reservation>,
    ) {
        self.supervise_run(run, interrupt, ready, session_box, |agent| async move {
            let mutation = agent.box_mutation.clone();
            let execute = Box::pin(self.execute_model(run, agent, ready));
            let Some(ready) = ready else {
                return execute.await;
            };
            watch_box(ready.wait_for_loss(), ready.deadline, &mutation, execute).await
        })
        .await;
    }

    async fn execute_model(
        &self,
        run: &ClaimedRun,
        agent: AgentRun<'_>,
        ready: Option<&ReadyBox>,
    ) -> Result<Finished, RunError> {
        let tools = ready.map(|ready| {
            let tools = ready.tools(agent.deadline.unwrap_or(ready.deadline));
            if let Some(objects) = self.objects.as_deref() {
                tools.with_durable_results(patina_worker::box_tools::DurableResults {
                    pool: &self.pool,
                    objects,
                    run: run.fence,
                    session: run.session_id,
                })
            } else {
                tools.without_result_storage()
            }
        });
        let gateway = if run.gateway_requested {
            tokio::select! {
                biased;
                () = agent.cancellation.cancelled() => return Err(RunError::Cancelled),
                gateway = Box::pin(self.gateways.prepare(&self.pool, run.fence, agent.deadline)) => gateway?,
            }
        } else {
            None
        };
        if run.workflow_id.is_some() && run.input["kind"] == "gateway" {
            return agent.execute_gateway(gateway.as_ref()).await;
        }
        let external = if run.external_servers > 0 {
            tokio::select! {
                biased;
                () = agent.cancellation.cancelled() => return Err(RunError::Cancelled),
                external = Box::pin(self.gateways.prepare_external(&self.pool, run.fence, run.external_servers, agent.deadline)) => external?,
            }
        } else {
            None
        };
        let platform = self.prepare_platform(run, &agent).await?;
        let remote = RemoteTools {
            gateway: gateway.as_ref(),
            external: external.as_ref(),
            platform: platform.as_ref(),
        };
        if let Some((provider, account)) = run
            .credential_ref
            .as_deref()
            .and_then(SubscriptionProvider::parse_credential_ref)
        {
            let (key, backends) = self
                .subscription
                .as_ref()
                .ok_or_else(subscription_unavailable)?;
            let source = SubscriptionSource {
                pool: &self.pool,
                key,
                backends,
                fence: run.fence,
                provider,
                account,
            };
            agent
                .execute_for_box(ModelSource::Subscription(source), tools.as_ref(), remote)
                .await
        } else {
            let provider = self.api_key_provider(run).await?;
            agent
                .execute_for_box(
                    ModelSource::ApiKey(provider.as_ref()),
                    tools.as_ref(),
                    remote,
                )
                .await
        }
    }

    pub(crate) async fn prepare_platform<'a>(
        &'a self,
        run: &'a ClaimedRun,
        agent: &AgentRun<'_>,
    ) -> Result<Option<PlatformTools<'a>>, RunError> {
        // A cached run must not reach the live web, and Firecrawl always fetches live.
        let (
            Some(server),
            EffectiveWebSearch::Enabled {
                mode: EffectiveSearchMode::Live,
                domains,
            },
        ) = (&self.platform, &run.web_search)
        else {
            return Ok(None);
        };
        let prepared = tokio::select! {
            biased;
            () = agent.cancellation.cancelled() => return Err(RunError::Cancelled),
            prepared = Box::pin(server.prepare(domains, agent.deadline, run.image_input)) => prepared,
        };
        match prepared {
            PlatformPreparation::Ready(tools) => Ok(Some(tools)),
            PlatformPreparation::Unavailable(reason) => {
                warn!(reason = %reason, "platform firecrawl tool unavailable");
                Ok(None)
            }
        }
    }

    #[cfg(test)]
    pub(super) fn for_application(mut self, application: ApplicationId) -> Self {
        self.application = Some(application);
        self
    }

    async fn api_key_provider(&self, run: &ClaimedRun) -> Result<Arc<dyn Provider>, RunError> {
        let auth_failure = || {
            RunError::Failed(failure(
                FailureCode::ProviderAuthExpired,
                "The configured API key is unavailable to this worker.",
            ))
        };
        let reference = run.credential_ref.as_deref().ok_or_else(auth_failure)?;
        let name = reference
            .strip_prefix("apikey:")
            .filter(|name| !name.is_empty())
            .ok_or_else(auth_failure)?;
        let private_key = self.private_key.as_ref().ok_or_else(auth_failure)?;
        let sealed = find_provider_key(&self.pool, run.fence, name)
            .await?
            .ok_or_else(auth_failure)?;
        let provider = match ProviderKeyProvider::from_storage(&sealed.provider) {
            Some(ProviderKeyProvider::OpenAi) => ApiKeyProvider::OpenAi,
            Some(ProviderKeyProvider::Anthropic) => ApiKeyProvider::Anthropic,
            Some(ProviderKeyProvider::Gemini) => ApiKeyProvider::Google,
            None => {
                return Err(RunError::Failed(failure(
                    FailureCode::UnsupportedCapability,
                    "The provider key uses an unsupported provider.",
                )));
            }
        };
        let plaintext = private_key
            .open_provider_key(name, &sealed.key_id, &sealed.sealed_secret)
            .ok_or_else(auth_failure)?;
        #[cfg(any(test, feature = "eval-fixture"))]
        if let Some(host) = &self.api_key_host {
            return patina_providers::build_worker_api_key_provider_at(
                provider,
                host,
                ApiKey::new(plaintext.as_str()),
            )
            .map_err(|_| auth_failure());
        }
        build_worker_api_key_provider(provider, ApiKey::new(plaintext.as_str()))
            .map_err(|_| auth_failure())
    }

    #[cfg(test)]
    pub(super) async fn supervise<'a, F, Fut>(
        &'a self,
        run: &'a ClaimedRun,
        interrupt: &'a CancellationToken,
        execute: F,
    ) where
        F: FnOnce(AgentRun<'a>) -> Fut,
        Fut: Future<Output = Result<Finished, RunError>>,
    {
        Box::pin(self.supervise_run(run, interrupt, None, None, execute)).await;
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep the cancellation, lease, and execution race together"
    )]
    async fn supervise_run<'a, F, Fut>(
        &'a self,
        run: &'a ClaimedRun,
        interrupt: &'a CancellationToken,
        ready: Option<&'a ReadyBox>,
        session_box: Option<&'a patina_store::session_boxes::Reservation>,
        execute: F,
    ) where
        F: FnOnce(AgentRun<'a>) -> Fut,
        Fut: Future<Output = Result<Finished, RunError>>,
    {
        let cancellation = CancellationToken::new();
        let cancel_requested = CancellationToken::new();
        // Boxed so it can be dropped: an unpolled renewal would keep its run lock open.
        let mut lease = Box::pin(self.keep_lease(run.fence, &cancel_requested));
        let deadline = run.effective_deadline.map_or_else(
            || run.deadline_ms.map(|ms| Instant::now() + millis(ms)),
            |at| Some(Instant::now() + (at - chrono::Utc::now()).to_std().unwrap_or_default()),
        );
        let files = ready.zip(self.objects.as_deref());
        let trimming = ContextTrimming::default();
        let interrupted = Interrupted::default();
        let snapshot = if let Some((ready, objects)) = files {
            let deadline = deadline.unwrap_or(ready.deadline);
            let loaded = tokio::select! {
                biased;
                () = &mut lease => return,
                () = cancel_requested.cancelled() => Err(Stop::Cancelled),
                () = interrupt.cancelled() => {
                    drop(lease);
                    self.handover(run.fence).await;
                    return;
                }
                () = interrupt.cancelled() => Err(Stop::Shutdown),
                () = sleep_until(ready.deadline) => Err(Stop::SandboxLeaseExpired),
                result = timeout_at(deadline, crate::session_files::import(&self.pool, run.fence, objects, ready, deadline)) => match result {
                    Ok(Ok(snapshot)) => Ok(snapshot),
                    Ok(Err(_)) => Err(Stop::WorkspaceImport),
                    Err(_) => Err(Stop::Deadline),
                }
            };
            match loaded {
                Ok(snapshot) => snapshot,
                Err(stop) => {
                    drop(lease);
                    self.finish(run.fence, Ok(stop.outcome()), stop, &trimming, None)
                        .await;
                    return;
                }
            }
        } else {
            None
        };
        let agent_cancellation = cancellation.clone();
        let box_mutation = BoxMutation::default();
        let (result, stop) = {
            let execution = execute(AgentRun {
                gateways: &self.gateways,
                tool_cancel_grace: self.timing.abort_grace / 2,
                pool: &self.pool,
                run,
                cancellation: agent_cancellation,
                handover: interrupt,
                ready,
                box_mutation: box_mutation.clone(),
                deadline,
                context_trimming: trimming.clone(),
                interrupted: interrupted.clone(),
                objects: self.objects.as_deref(),
                #[cfg(test)]
                test_context_limit: None,
            });
            tokio::pin!(execution);
            let stop = tokio::select! {
                biased;
                () = &mut lease => {
                    cancellation.cancel();
                    // Let an in-flight dispatcher observe lease loss and close its operation.
                    let _ = timeout(self.timing.abort_grace, &mut execution).await;
                    return;
                }
                () = cancel_requested.cancelled() => Stop::Cancelled,
                () = interrupt.cancelled() => Stop::Shutdown,
                () = wait_for_deadline(deadline) => Stop::Deadline,
                result = &mut execution => {
                    let mut saved = ready.is_none();
                    let mut export_failed = false;
                    let mut stop = None;
                    if let (Some((ready, objects)), Some(_)) = (files, snapshot.as_ref())
                        && !matches!(result, Ok(Finished::Cancelled | Finished::NeedsAttention) | Err(RunError::Cancelled | RunError::FenceLost | RunError::BoxMutationUncertain))
                        && (!matches!(result, Err(RunError::Handover)) || session_box.is_some())
                    {
                        let save = async {
                            let Ok(Some(snapshot)) = patina_store::session_files::load_run_workspace(
                                &self.pool, run.fence,
                            ).await else {
                                return None;
                            };
                            crate::session_files::save_with_cache_status(
                                &self.pool, run.fence, objects, ready, &snapshot, &cancellation,
                                deadline.unwrap_or(ready.deadline).min(ready.deadline),
                            ).await
                        };
                        let completed = tokio::select! {
                            biased;
                            () = &mut lease => {
                                warn!("workspace_not_saved");
                                return;
                            }
                            () = cancel_requested.cancelled() => Err(Stop::Cancelled),
                            () = sleep_until_handover(interrupt, self.timing.abort_grace) => Err(Stop::Shutdown),
                            () = wait_for_deadline(deadline) => Err(Stop::Deadline),
                            () = sleep_until(ready.deadline) => Err(Stop::SandboxLeaseExpired),
                            saved = save => Ok(saved),
                        };
                        saved = match completed {
                            Ok(cache_status) => {
                                if cache_status == Some(true) && session_box.is_some() {
                                    tokio::select! {
                                        biased;
                                        () = &mut lease => return,
                                        () = cancel_requested.cancelled() => { stop = Some(Stop::Cancelled); }
                                        () = self.retain_session_box(session_box, ready, deadline.unwrap_or(ready.deadline)) => {}
                                    }
                                }
                                cache_status.is_some()
                            }
                            Err(reason) => {
                                stop = Some(reason);
                                false
                            }
                        };
                        if !saved {
                            warn!("workspace_not_saved");
                            export_failed = true;
                        }
                    }
                    // Release any in-flight lease renewal before parking locks the run row.
                    drop(lease);
                    if matches!(result, Err(RunError::Handover)) || matches!(stop, Some(Stop::Shutdown)) {
                        self.handover(run.fence).await;
                        return;
                    }
                    let mut partial = interrupted.take().unwrap_or_else(|_| {
                        warn!("interrupted history encoding failed");
                        None
                    });
                    let result = match (result, stop) {
                        (Err(RunError::Park(_) | RunError::Limit(..)), Some(stop)) => Ok(stop.outcome()),
                        (Ok(Finished::SucceededWithHistory(_, turn)), stop) if export_failed => {
                            partial = Some(patina_store::session_history::PartialTurn::from_answer(turn));
                            Ok(stop.unwrap_or(Stop::WorkspaceExport).outcome())
                        }
                        (Ok(Finished::Succeeded(_)), stop) if export_failed => {
                            Ok(stop.unwrap_or(Stop::WorkspaceExport).outcome())
                        }
                        (result, _) => self.settle_park(run.fence, result, saved, partial.as_ref()).await,
                    };
                    self.finish(run.fence, result, stop.unwrap_or(Stop::Cancelled), &trimming, partial).await;
                    return;
                }
            };
            if !matches!(stop, Stop::Shutdown) {
                cancellation.cancel();
            }
            // Give the execution future a chance to close its stream or tool call before abandoning it.
            let grace_end = if matches!(stop, Stop::Shutdown) {
                deadline
                    .into_iter()
                    .chain(ready.map(|r| r.deadline))
                    .min()
                    .unwrap_or_else(|| Instant::now() + self.timing.abort_grace)
            } else {
                Instant::now() + self.timing.abort_grace
            };
            let grace = timeout_at(
                grace_end.min(Instant::now() + self.timing.abort_grace),
                &mut execution,
            );
            tokio::pin!(grace);
            let result = tokio::select! {
                biased;
                () = &mut lease => {
                    let _ = (&mut grace).await;
                    return;
                }
                result = &mut grace => result,
            };
            let result = match result {
                Ok(Err(RunError::Handover | RunError::Cancelled)) | Err(_)
                    if matches!(stop, Stop::Shutdown) =>
                {
                    if !box_mutation.pending()
                        && let (Some(session_box), Some((ready, objects))) = (session_box, files)
                    {
                        let save = async {
                            let Ok(Some(snapshot)) =
                                patina_store::session_files::load_run_workspace(
                                    &self.pool, run.fence,
                                )
                                .await
                            else {
                                return;
                            };
                            if crate::session_files::save_with_cache_status(
                                &self.pool,
                                run.fence,
                                objects,
                                ready,
                                &snapshot,
                                &cancellation,
                                grace_end,
                            )
                            .await
                                == Some(true)
                            {
                                self.retain_session_box(Some(session_box), ready, grace_end)
                                    .await;
                            }
                        };
                        tokio::select! {
                            biased;
                            () = &mut lease => return,
                            () = cancel_requested.cancelled() => {},
                            _ = timeout_at(grace_end, save) => {},
                        }
                    }
                    drop(lease);
                    self.handover(run.fence).await;
                    return;
                }
                Ok(Ok(Finished::Cancelled) | Err(RunError::Cancelled)) | Err(_)
                    if box_mutation.pending() =>
                {
                    Err(RunError::BoxMutationUncertain)
                }
                Ok(Ok(Finished::Cancelled) | Err(RunError::Cancelled)) | Err(_) => {
                    Ok(stop.outcome())
                }
                Ok(Err(RunError::Park(_) | RunError::Limit(..)))
                    if ready.is_some() && !matches!(stop, Stop::Shutdown) =>
                {
                    Ok(stop.outcome())
                }
                Ok(result) => result,
            };
            (result, stop)
        };
        drop(lease);
        // Durable box mutations already saved the workspace at their committed boundaries.
        let can_park = ready.is_none() || matches!(stop, Stop::Shutdown);
        let partial = interrupted.take().unwrap_or_else(|_| {
            warn!("interrupted history encoding failed");
            None
        });
        let outcome = self
            .settle_park(run.fence, result, can_park, partial.as_ref())
            .await;
        self.finish(run.fence, outcome, stop, &trimming, partial)
            .await;
    }

    async fn retain_session_box(
        &self,
        reservation: Option<&patina_store::session_boxes::Reservation>,
        ready: &ReadyBox,
        deadline: Instant,
    ) {
        let Some(reservation) = reservation else {
            return;
        };
        let deadline = deadline
            .min(ready.deadline)
            .min(Instant::now() + Duration::from_secs(3));
        let retain = async {
            if let Ok(policy) = ready.retain(deadline).await
                && reservation.stopped(&self.pool, policy).await.is_err()
            {
                warn!("session box stop could not be recorded");
            }
        };
        if timeout_at(deadline, retain).await.is_err() {
            debug!("session box stop confirmation timed out");
        }
    }

    /// Parks a run whose call became an external task, once its workspace, if any, is saved.
    pub(super) async fn settle_park(
        &self,
        fence: RunFence,
        result: Result<Finished, RunError>,
        workspace_saved: bool,
        partial: Option<&patina_store::session_history::PartialTurn>,
    ) -> Result<Finished, RunError> {
        let outcome = if workspace_saved {
            match result {
                Err(RunError::Park(pending)) => pending.commit(&self.pool, fence, partial).await,
                Err(RunError::Limit(reason, reset)) => {
                    match patina_store::limit_waits::park_with_history(
                        &self.pool, fence, reason, reset, partial,
                    )
                    .await
                    {
                        Ok(patina_store::mcp_tasks::Parked::Refused) => {
                            RunError::BoxMutationUncertain
                        }
                        parked => RunError::park_result(&parked),
                    }
                }
                _ => return result,
            }
        } else if !matches!(result, Err(RunError::Park(_) | RunError::Limit(..))) {
            return result;
        } else if self.objects.is_none() {
            RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "This worker has no object storage to keep the run's workspace while it waits \
                 for an external task.",
            ))
        } else {
            RunError::Failed(failure(
                FailureCode::Internal,
                "The run's workspace could not be saved while it waited for an external task.",
            ))
        };
        Err(outcome)
    }

    async fn keep_lease(&self, fence: RunFence, cancel_requested: &CancellationToken) {
        let duration = millis(self.timing.lease_ms);
        let mut last_renewal = Instant::now();
        let mut next_renewal = last_renewal + duration / 3;
        let cancel_hint = self.watch_cancel_hints(fence);
        tokio::pin!(cancel_hint);
        loop {
            tokio::select! {
                biased;
                () = sleep_until(next_renewal) => {}
                () = &mut cancel_hint, if !cancel_requested.is_cancelled() => {
                    cancel_requested.cancel();
                    continue;
                }
            }
            let sent_at = Instant::now();
            let renewed = timeout_at(
                last_renewal + duration,
                renew_lease(&self.pool, fence, self.timing.lease_ms),
            )
            .await;
            match renewed {
                Ok(Ok(LeaseState::CancelRequested)) => cancel_requested.cancel(),
                Ok(Ok(LeaseState::Active)) => {}
                Ok(Ok(LeaseState::FenceLost)) => return,
                Ok(Err(_)) => {
                    next_renewal = (Instant::now()
                        + (duration / 10).min(Duration::from_millis(250)))
                    .min(last_renewal + duration);
                    if next_renewal <= Instant::now() {
                        return;
                    }
                    continue;
                }
                Err(_) => {
                    warn!("run lease renewal failed");
                    return;
                }
            }
            last_renewal = sent_at;
            next_renewal = sent_at + duration / 3;
        }
    }

    async fn handover(&self, fence: RunFence) {
        if !matches!(
            timeout(
                millis(self.timing.lease_ms),
                release_for_recovery(&self.pool, fence)
            )
            .await,
            Ok(Ok(_))
        ) {
            warn!("run lease release failed");
        }
    }

    async fn watch_cancel_hints(&self, fence: RunFence) {
        if self.listen_url.is_none() {
            return pending().await;
        }
        let mut wake = self.cancel_wakeups.subscribe(fence.run_id);
        loop {
            // Cancellation may commit between the claim and this subscription.
            match patina_store::execution::run_has_cancel_request(&self.pool, fence).await {
                Ok(true) => return,
                Ok(false) => {}
                Err(_) => warn!("run cancellation check failed"),
            }
            wake.changed().await;
        }
    }

    async fn finish(
        &self,
        fence: RunFence,
        result: Result<Finished, RunError>,
        stop: Stop,
        trimming: &ContextTrimming,
        partial: Option<patina_store::session_history::PartialTurn>,
    ) {
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(RunError::Failed(failure)) => Finished::Failed(failure),
            Err(RunError::RequestRejected(failure, detail)) => {
                Finished::RequestRejected(failure, detail)
            }
            Err(RunError::ProviderFailed(failure, detail)) => {
                if matches!(failure.code, FailureCode::ProviderAuthExpired)
                    && request_key_check_for_run(&self.pool, fence).await.is_err()
                {
                    warn!("provider key check request failed");
                }
                Finished::FailedWithProviderDetail(failure, detail)
            }
            Err(RunError::RateLimited(_, detail)) => {
                Finished::FailedWithProviderDetail(rate_limited_failure(), detail)
            }
            Err(RunError::ContextLengthExceeded(Some(detail))) => {
                Finished::RequestRejected(context_length_failure(), detail)
            }
            Err(RunError::ContextLengthExceeded(None)) => {
                Finished::Failed(context_length_failure())
            }
            Err(RunError::Cancelled) => stop.outcome(),
            Err(RunError::BoxMutationUncertain) => Finished::NeedsAttention,
            Err(RunError::FenceLost | RunError::Parked | RunError::Handover) => return,
            Err(RunError::Park(_) | RunError::Limit(..)) => Finished::Failed(failure(
                FailureCode::Internal,
                "The run could not wait for its external task.",
            )),
            Err(RunError::Store) => {
                warn!("run store operation failed");
                Finished::Failed(failure(
                    FailureCode::Internal,
                    "The worker could not record the run.",
                ))
            }
        };
        if timeout(
            millis(self.timing.lease_ms),
            finish_run_with_history(&self.pool, fence, outcome, trimming.snapshot(), partial),
        )
        .await
        .map_or(true, |result| {
            !matches!(result, Ok(FinishState::Finished | FinishState::FenceLost))
        }) {
            warn!("run completion write failed");
        }
    }
}

impl PendingPark {
    /// Parks the run under its fence.
    pub(crate) async fn commit(
        &self,
        pool: &PgPool,
        run: patina_store::execution::RunFence,
        partial: Option<&patina_store::session_history::PartialTurn>,
    ) -> RunError {
        use patina_store::mcp_tasks::{Destination, Park, Parked, park_call_with_history};
        use patina_tools::ParkedCall;

        let remote;
        let destination = match self.call.as_ref() {
            ParkedCall::Member(any) => Destination::Member(*any),
            ParkedCall::Children { group_id, mode } => Destination::Children {
                group_id: *group_id,
                mode: *mode,
            },
            ParkedCall::Workflow {
                snapshot,
                index,
                digest,
                input,
            } => Destination::Workflow {
                snapshot: *snapshot,
                index: *index,
                digest,
                input,
            },
            ParkedCall::Box(request) => Destination::Box(request),
            ParkedCall::Input(wait) => Destination::Input(wait),
            ParkedCall::Task(task) => {
                remote = Park {
                    tool_call_id: self.tool_call_id,
                    server_id: task.server_id,
                    server_url: &task.server_url,
                    operation_id: task.operation_id,
                    grant_generation: task.grant_generation,
                    task_id: &task.task_id,
                    expires_at: crate::gateway::tasks::task_expiry(&task.created_at, task.ttl),
                    poll_after: task.poll_after,
                    checkpoint: &self.checkpoint,
                };
                Destination::Task(&remote)
            }
        };
        let parked = park_call_with_history(
            pool,
            run,
            self.tool_call_id,
            &self.checkpoint,
            destination,
            partial,
        )
        .await;
        let parked = if let Ok(Parked::WorkflowRefused(reason)) = parked {
            patina_store::mcp_tasks::reject_workflow(
                pool,
                run,
                self.tool_call_id,
                &self.checkpoint,
                reason,
                partial,
            )
            .await
        } else {
            parked
        };
        RunError::park_result(&parked)
    }
}

pub(crate) async fn watch_box(
    loss: impl Future,
    deadline: Instant,
    mutation: &BoxMutation,
    execute: impl Future<Output = Result<Finished, RunError>>,
) -> Result<Finished, RunError> {
    let message = tokio::select! {
        biased;
        _ = loss => SANDBOX_LOST,
        () = sleep_until(deadline) => SANDBOX_LEASE_EXPIRED,
        result = execute => return result,
    };
    Err(RunError::sandbox_stopped(mutation.pending(), message))
}

#[derive(Clone, Copy)]
enum Stop {
    Cancelled,
    Deadline,
    Shutdown,
    WorkspaceImport,
    WorkspaceExport,
    SandboxLeaseExpired,
}

impl Stop {
    fn outcome(self) -> Finished {
        match self {
            Self::Deadline => Finished::Failed(failure(
                FailureCode::DeadlineExceeded,
                "The run exceeded its deadline.",
            )),
            Self::Shutdown => Finished::Failed(failure(
                FailureCode::Interrupted,
                "The run was interrupted by a restart of the service.",
            )),
            Self::Cancelled => Finished::Cancelled,
            Self::WorkspaceImport => Finished::Failed(failure(
                FailureCode::Internal,
                "The run could not load its session files.",
            )),
            Self::WorkspaceExport => Finished::Failed(failure(
                FailureCode::Internal,
                "The run could not save its session files.",
            )),
            Self::SandboxLeaseExpired => {
                Finished::Failed(failure(FailureCode::Internal, SANDBOX_LEASE_EXPIRED))
            }
        }
    }
}

pub(super) async fn drain_runs(
    runs: &mut JoinSet<()>,
    drain: Duration,
    interrupt: &CancellationToken,
    stop_bound: Duration,
) {
    async fn join(runs: &mut JoinSet<()>) {
        while let Some(result) = runs.join_next().await {
            if result.is_err() {
                warn!("run task exited unexpectedly");
            }
        }
    }

    if timeout(drain, join(runs)).await.is_err() {
        interrupt.cancel();
        if timeout(stop_bound, join(runs)).await.is_err() {
            runs.shutdown().await;
        }
    }
}

pub(crate) async fn wait_for_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(at) => sleep_until(at).await,
        None => std::future::pending().await,
    }
}

fn millis(value: i32) -> Duration {
    Duration::from_millis(u64::from(value.unsigned_abs()))
}

#[cfg(test)]
#[tokio::test]
async fn workflow_warning_reports_only_the_error_kind() -> crate::tests::TestResult {
    use tracing_subscriber::layer::SubscriberExt as _;

    struct Warnings(tokio::sync::mpsc::UnboundedSender<Vec<(String, String)>>);

    impl<Subscriber: tracing::Subscriber> tracing_subscriber::Layer<Subscriber> for Warnings {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, Subscriber>,
        ) {
            if event.metadata().level() == &tracing::Level::WARN {
                let mut fields = Vec::new();
                event.record(
                    &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                        fields.push((field.name().to_owned(), format!("{value:?}")));
                    },
                );
                self.0.send(fields).unwrap();
            }
        }
    }

    let fixture = crate::tests::Fixture::new(None).await?;
    fixture.pool.close().await;
    let (sender, mut warnings) = tokio::sync::mpsc::unbounded_channel();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(Warnings(sender)));
    let worker = Arc::new(fixture.worker());
    let fields = tokio::select! {
        () = worker.drive_workflows(mpsc::channel(1).1) => return Err("workflow driver stopped".into()),
        warning = tokio::time::timeout(Duration::from_secs(5), warnings.recv()) => warning?.ok_or("missing warning")?,
    };
    assert_eq!(
        fields,
        [
            ("message".into(), "workflow advancement failed".into()),
            ("kind".into(), "\"PoolClosed\"".into()),
        ]
    );
    Ok(())
}

#[cfg(test)]
mod notification_tests {
    use super::*;
    use crate::tests::{Fixture, TestResult};
    use patina_store::runs::request_run_cancel;
    use tokio::time::timeout;

    #[tokio::test]
    async fn postgres_notifications_advance_workflow_before_its_next_sweep() -> TestResult {
        use patina_contracts::v1::{RunResult, WorkflowStatus};
        use patina_store::execution::finish_run;
        use patina_store::workflows::get_workflow;
        use serde_json::json;

        let fixture = Fixture::new(None).await?;
        let url = Zeroizing::new(patina_store::test_database::url().await?.to_owned());
        let mut worker = fixture
            .worker()
            .for_application(fixture.app)
            .with_listen_url(Some(url));
        worker.timing.workflow_poll = Duration::from_secs(120);
        let dispatch = Arc::new(Notify::new());
        let (wake, mut hints) = mpsc::channel(WORKFLOW_HINTS);
        let _listener = worker.start_notification_listener(&dispatch, wake);
        let budget = Duration::from_secs(10);
        timeout(budget, hints.recv())
            .await?
            .ok_or("listener stopped")?;
        let agent = json!({
            "type":"inline","definition":{
                "formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}
            }
        });
        let id = crate::tests::workflows::submit(
            &fixture,
            json!({
                "definition":{"type":"inline","definition":{
                    "formatVersion":1,"inputSchema":{},"outputSchema":{},
                    "root":{"kind":"agent","id":"review","agent":agent,"prompt":["Read"]}
                }}
            }),
        )
        .await?;
        timeout(budget, hints.recv())
            .await?
            .ok_or("no creation notification")?;
        let _driver = AbortOnDropHandle::new(tokio::spawn(Arc::new(worker).drive_workflows(hints)));
        timeout(budget, async {
            loop {
                dispatch.notified().await;
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT FROM run WHERE application_id=$1 AND workflow_id=$2)",
                )
                .bind(fixture.app.0)
                .bind(id.0)
                .fetch_one(&fixture.pool)
                .await?;
                if exists {
                    break;
                }
            }
            let claim = fixture.claim().await?;
            assert_eq!(claim.workflow_id, Some(id));
            let result = RunResult::Text { text: "done".into(), citations: Vec::new() };
            assert_eq!(
                finish_run(&fixture.pool, claim.fence, Finished::Succeeded(result)).await?,
                FinishState::Finished
            );
            loop {
                let workflow = get_workflow(&fixture.pool, fixture.scope(), id)
                    .await?
                    .ok_or("missing workflow")?;
                if !matches!(workflow.status, WorkflowStatus::Running {}) {
                    assert!(matches!(workflow.status, WorkflowStatus::Succeeded { result } if result == "done"));
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?
    }

    #[tokio::test]
    async fn postgres_notifications_wake_dispatch_and_cancel_before_lease_renewal() -> TestResult {
        let fixture = Fixture::new(None).await?;
        let url = Zeroizing::new(patina_store::test_database::url().await?.to_owned());
        let mut worker = fixture.worker().with_listen_url(Some(url));
        worker.timing.lease_ms = 60_000;
        let dispatch = Arc::new(Notify::new());
        let _listener = worker.start_notification_listener(&dispatch, mpsc::channel(1).0);
        let budget = Duration::from_secs(10);
        timeout(budget, dispatch.notified()).await?;

        let id = fixture.enqueue(60_000).await?;
        timeout(budget, dispatch.notified()).await?;
        let claimed = fixture.claim().await?;
        assert_eq!(claimed.fence.run_id, id);
        assert!(matches!(
            renew_lease(&fixture.pool, claimed.fence, worker.timing.lease_ms).await?,
            LeaseState::Active
        ));

        let cancelled = CancellationToken::new();
        let mut hint = worker.cancel_wakeups.subscribe(id);
        let keep_lease = worker.keep_lease(claimed.fence, &cancelled);
        tokio::pin!(keep_lease);
        timeout(budget, async {
            tokio::select! {
                () = &mut keep_lease => Err("lease ended before cancellation".into()),
                result = async {
                    assert!(request_run_cancel(&fixture.pool, fixture.scope(), id).await?.is_some());
                    hint.changed().await;
                    cancelled.cancelled().await;
                    Ok(())
                } => {
                    result
                }
            }
        })
        .await?
    }
}
