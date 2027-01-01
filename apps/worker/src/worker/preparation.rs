use std::sync::Arc;

use patina_store::{box_capacity::BoxCandidate, execution::claim_with_ready_box};
use patina_worker::launcher::capacity::{BoxAvailability, LauncherCapacity, ReadyBox};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, timeout, timeout_at},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use super::{Worker, millis};
use crate::{admission::Published, run_error::RunError};

impl Worker {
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

    pub(super) async fn run_in_box(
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
        let mut ready = match launcher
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
}
