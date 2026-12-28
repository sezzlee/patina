use std::{sync::Arc, time::Duration};

use patina_contracts::ApplicationId;
use patina_object_store::SharedObjectStore;
use patina_providers::provider_key::ProviderKey;
use patina_store::{
    StoreError,
    box_capacity::Dispatch,
    execution::{WorkerBoxCapacity, WorkerRegistration, dispatch_run_with_session_host},
    notifications::{self, Notification, RunWakeups},
};
use patina_worker::{SubscriptionKey, launcher::capacity::LauncherCapacity};
use sqlx::PgPool;
use tokio::{
    sync::{Notify, Semaphore, mpsc},
    task::JoinSet,
    time::{Instant, sleep_until, timeout},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tracing::{debug, warn};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    admission::{Published, ResourceAdmission},
    gateway::platform::PlatformServer,
    subscriptions::SubscriptionBackends,
};

mod execution;
mod maintenance;
mod preparation;
mod supervision;

#[cfg(test)]
pub(crate) use maintenance::warn_low_cache;
pub(crate) use supervision::watch_box;

const WORKFLOW_HINTS: usize = 1024;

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

    #[cfg(test)]
    pub(super) fn for_application(mut self, application: ApplicationId) -> Self {
        self.application = Some(application);
        self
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

fn millis(value: i32) -> Duration {
    Duration::from_millis(u64::from(value.unsigned_abs()))
}

#[cfg(test)]
mod tests;
