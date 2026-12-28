use std::{future::pending, time::Duration};

use patina_contracts::v1::FailureCode;
use patina_store::{
    execution::{
        ClaimedRun, FinishState, Finished, LeaseState, RunFence, finish_run_with_history,
        release_for_recovery, renew_lease,
    },
    provider_key_check::request_key_check_for_run,
};
use patina_worker::launcher::capacity::ReadyBox;
use sqlx::PgPool;
use tokio::time::{Instant, sleep_until, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use super::{Worker, millis};
use crate::{
    agent::{AgentRun, BoxMutation, ContextTrimming, Interrupted},
    run_error::{
        PendingPark, RunError, SANDBOX_LEASE_EXPIRED, SANDBOX_LOST, context_length_failure,
        failure, rate_limited_failure,
    },
};

async fn sleep_until_handover(interrupt: &CancellationToken, grace: Duration) {
    interrupt.cancelled().await;
    tokio::time::sleep(grace).await;
}

impl Worker {
    #[cfg(test)]
    pub(crate) async fn supervise<'a, F, Fut>(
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
    pub(super) async fn supervise_run<'a, F, Fut>(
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
    pub(crate) async fn settle_park(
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

    pub(super) async fn keep_lease(&self, fence: RunFence, cancel_requested: &CancellationToken) {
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

pub(crate) async fn wait_for_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(at) => sleep_until(at).await,
        None => std::future::pending().await,
    }
}
