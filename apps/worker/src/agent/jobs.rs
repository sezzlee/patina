use oi_kit_provider_types::conversation::message::{Message, MessageMetadata};
use patina_execution::{
    OperationOutcome,
    box_tools::{ToolResult, whole_characters},
    jobs::{
        JobCursor, JobId, JobRequest, JobState, JobStatus, JobStream, MAX_POLL_MS, MAX_RUNNING_JOBS,
    },
};
use patina_store::execution::jobs::{self, End, Job};
use patina_tools::{
    DispatchOutcome, ToolOutput,
    box_tools::{BASH, JOB_STOP, JOB_WAIT},
};
use patina_worker::box_tools::{BoxReply, BoxTools};
use serde_json::{Value, json};
use std::{
    sync::{PoisonError, atomic::Ordering},
    time::Duration,
};
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{AgentRun, Finished, RunError};
use RunError::BoxMutationUncertain as Unknown;

fn status_view(number: i32, status: JobStatus) -> Value {
    let mut view = json!(status.state);
    view["id"] = json!(format!("job_{number}"));
    view["elapsed_ms"] = json!(status.elapsed_ms);
    view["remaining_ms"] = json!(status.remaining_ms);
    view
}

fn saved_view(row: &Job) -> Value {
    let mut view = row.final_status.clone().unwrap_or_default();
    view["id"] = json!(format!("job_{}", row.number));
    if let Some(reason) = &row.stop_reason {
        view["reason"] = json!(reason);
    }
    view
}

fn success(data: &Value, limit: usize) -> DispatchOutcome {
    let model = data.to_string();
    if model.len() > limit {
        return failed(&json!({"code":"output_limit"}));
    }
    DispatchOutcome::Succeeded(ToolOutput::text(model, None))
}
fn failed(data: &Value) -> DispatchOutcome {
    DispatchOutcome::Failed(ToolOutput::text(data.to_string(), None))
}

struct Page {
    status: JobStatus,
    next: JobCursor,
    stdout: JobStream,
    stderr: JobStream,
}

impl Page {
    fn observed(&self) -> JobCursor {
        JobCursor {
            stdout: self.stdout.observed_bytes,
            stderr: self.stderr.observed_bytes,
        }
    }

    fn render(&self, view: &mut Value, limit: usize) -> JobCursor {
        // Reserve space for metadata and JSON escaping even on binary output.
        let room = limit.saturating_sub(1024) / 12;
        let mut cursor = self.next;
        for (name, stream, next) in [
            ("stdout", &self.stdout, &mut cursor.stdout),
            ("stderr", &self.stderr, &mut cursor.stderr),
        ] {
            let bytes = stream
                .data
                .as_ref()
                .map_or(&[][..], patina_execution::OutputChunk::as_bytes);
            let mut shown = if json!(String::from_utf8_lossy(bytes)).to_string().len() <= room * 6 {
                bytes.len()
            } else {
                bytes.len().min(room)
            };
            let more = *next - ((bytes.len() - shown) as u64) < stream.observed_bytes;
            if more || self.status.state == JobState::Running {
                // The next page completes a cut character, unless nothing else fits here.
                let whole = whole_characters(&bytes[..shown]).len();
                if whole > 0 || !more {
                    shown = whole;
                }
            }
            let data = &mut view[name];
            data["text"] = json!(String::from_utf8_lossy(&bytes[..shown]));
            *next -= (bytes.len() - shown) as u64;
            data["skipped_bytes"] = json!(stream.skipped_bytes);
            data["unread_bytes"] = json!(stream.observed_bytes - *next);
        }
        cursor
    }
}

struct Lease<'a> {
    tools: &'a BoxTools<'a>,
    until: Instant,
    cancel: CancellationToken,
}

impl Lease<'_> {
    async fn send(&self, request: JobRequest) -> Result<ToolResult, RunError> {
        let result = self.tools.job(request, self.until, &self.cancel).await;
        match result {
            Ok(OperationOutcome::Mutation { result } | OperationOutcome::ReadOnly { result }) => {
                Ok(result)
            }
            Ok(OperationOutcome::Cancelled) | Err(patina_execution::ClientError::Cancelled) => {
                Err(RunError::Cancelled)
            }
            Ok(OperationOutcome::TimedOut) | Err(patina_execution::ClientError::Deadline) => {
                Err(super::deadline_exceeded())
            }
            _ => Err(Unknown),
        }
    }

    async fn poll(&self, id: JobId, cursor: JobCursor, wait_ms: u64) -> Result<Page, RunError> {
        let ToolResult::JobOutput {
            status,
            cursor: next,
            stdout,
            stderr,
        } = self
            .send(JobRequest::Poll {
                id,
                cursor,
                wait_ms,
            })
            .await?
        else {
            return Err(Unknown);
        };
        Ok(Page {
            status,
            next,
            stdout,
            stderr,
        })
    }

    async fn stop(&self, id: JobId) -> Result<(), RunError> {
        let ToolResult::Job { status } = self.send(JobRequest::Stop { id }).await? else {
            return Err(Unknown);
        };
        if status.state == JobState::Running {
            return Err(Unknown);
        }
        Ok(())
    }

    async fn end(&self, page: &Page, reason: Option<&'static str>) -> Result<End, RunError> {
        if page.status.state == JobState::Running {
            return Err(Unknown);
        }
        let mut streams = json!({});
        for (key, stream) in [("stdout", &page.stdout), ("stderr", &page.stderr)] {
            let mut size = 0;
            if let Some(path) = &stream.saved_path
                && let Some(saved) = self
                    .tools
                    .publish_job_stream(path, page.status.id, self.until)
                    .await
                    .map_err(|_| Unknown)?
            {
                streams[key]["saved_path"] = json!(path);
                size = saved as u64;
            }
            streams[key]["not_saved_bytes"] = json!(stream.observed_bytes.saturating_sub(size));
        }
        Ok(End {
            status: page.status,
            streams,
            reason: reason.filter(|_| page.status.state == JobState::Stopped),
        })
    }
}

impl AgentRun<'_> {
    pub(super) async fn supervise_jobs(
        &self,
        turns: impl Future<Output = Result<Finished, RunError>>,
    ) -> Result<Finished, RunError> {
        let result = {
            tokio::pin!(turns);
            tokio::select! {
                result = &mut turns => result,
                () = async {
                    tokio::select! {
                        () = self.handover.cancelled() => {},
                        () = self.cancellation.cancelled() => {},
                    }
                } => {
                    // Leave half the grace to stop jobs even when a provider stalls.
                    if self.box_mutation.open_jobs.load(Ordering::Acquire) {
                        let interrupted = if self.handover.is_cancelled() {
                            RunError::Handover
                        } else {
                            RunError::Cancelled
                        };
                        tokio::time::timeout(self.tool_cancel_grace, &mut turns)
                            .await.unwrap_or(Err(interrupted))
                    } else {
                        turns.await
                    }
                }
            }
        };
        if self.box_mutation.open_jobs.load(Ordering::Acquire)
            && !matches!(
                result,
                Err(RunError::FenceLost | RunError::BoxMutationUncertain)
            )
        {
            let reason =
                if self.handover.is_cancelled() || matches!(result, Err(RunError::Handover)) {
                    "worker moved"
                } else if matches!(result, Err(RunError::Park(_) | RunError::Limit(..))) {
                    "run waited"
                } else {
                    "run ended"
                };
            Box::pin(self.stop_jobs(reason)).await?;
        }
        result
    }

    fn job_lease(&self) -> Result<Lease<'_>, RunError> {
        let tools = self.box_mutation.tools.ok_or(Unknown)?;
        let deadline = tools.job_deadline().ok_or(Unknown)?;
        Ok(Lease {
            tools,
            until: self.deadline.unwrap_or(deadline).min(deadline),
            cancel: self.cancellation.child_token(),
        })
    }

    async fn record_ends(&self, ends: &[End]) -> Result<(), RunError> {
        if ends.is_empty() {
            return Ok(());
        }
        let running = jobs::list(self.pool, self.run.fence)
            .await?
            .iter()
            .any(|job| {
                job.final_status.is_none()
                    && ends.iter().all(|end| end.status.id.0 != job.tool_call_id)
            });
        // Until the post-exit export commits, recovery must still fence these jobs.
        match self.checkpoint_workspace(running).await {
            // A local-only workspace records its non-recoverability even on cancellation.
            Err(RunError::Cancelled) if self.objects.is_none() => {}
            result => result?,
        }
        if !jobs::finish(self.pool, self.run.fence, ends).await? {
            return Err(RunError::FenceLost);
        }
        self.box_mutation
            .open_jobs
            .store(running, Ordering::Release);
        Ok(())
    }

    async fn stop_jobs(&self, reason: &'static str) -> Result<(), RunError> {
        let mut lease = self.job_lease()?;
        // A cancelled model call cannot cancel the runner's cleanup.
        lease.cancel = CancellationToken::new();
        let grace = Instant::now() + self.tool_cancel_grace;
        // An answer or a wait has the rest of the lease to export a large workspace.
        lease.until = if self.cancellation.is_cancelled() || self.handover.is_cancelled() {
            grace
        } else {
            grace.max(lease.until)
        };
        timeout_at(lease.until, async {
            let rows = jobs::list(self.pool, self.run.fence).await?;
            let mut ids = Vec::new();
            for row in rows.iter().filter(|j| j.final_status.is_none()) {
                if row.fence != self.run.fence.fence {
                    return Err(Unknown);
                }
                let id = JobId(row.tool_call_id);
                lease.stop(id).await?;
                ids.push(id);
            }
            let mut ends = Vec::new();
            for id in ids {
                let page = lease.poll(id, JobCursor::default(), 0).await?;
                ends.push(lease.end(&page, Some(reason)).await?);
            }
            let mut cleanup = self.clone();
            cleanup.cancellation = lease.cancel.clone();
            cleanup.deadline = Some(lease.until);
            cleanup.record_ends(&ends).await
        })
        .await
        .map_err(|_| Unknown)?
        .map_err(|_| Unknown)
    }

    async fn refresh_jobs(&self) -> Result<Vec<Value>, RunError> {
        let rows = jobs::list(self.pool, self.run.fence).await?;
        if rows.iter().all(|j| j.final_status.is_some()) {
            return Ok(rows.iter().map(saved_view).collect());
        }
        let lease = self.job_lease()?;
        let ToolResult::Jobs { jobs } = lease.send(JobRequest::List).await? else {
            return Err(Unknown);
        };
        let mut views = Vec::new();
        let mut ends = Vec::new();
        for row in &rows {
            if row.final_status.is_some() {
                views.push(saved_view(row));
                continue;
            }
            let status = jobs
                .iter()
                .find(|s| s.id.0 == row.tool_call_id && row.fence == self.run.fence.fence)
                .ok_or(Unknown)?;
            let view = status_view(row.number, *status);
            if status.state != JobState::Running {
                let page = lease.poll(status.id, JobCursor::default(), 0).await?;
                ends.push(lease.end(&page, None).await?);
            }
            views.push(view);
        }
        self.record_ends(&ends).await?;
        Ok(views)
    }

    pub(super) async fn job_note(&self, initial: &[Job]) -> Result<Option<Message>, RunError> {
        let refreshed;
        let rows = if initial.iter().any(|r| r.final_status.is_none()) {
            self.refresh_jobs().await?;
            refreshed = jobs::list(self.pool, self.run.fence).await?;
            &refreshed[..]
        } else {
            initial
        };
        let running = rows.iter().filter(|r| r.final_status.is_none()).count();
        let ended: Vec<_> = rows
            .iter()
            .filter(|r| r.final_status.is_some() && !r.announced)
            .map(saved_view)
            .collect();
        if running == 0 && ended.is_empty() {
            return Ok(None);
        }
        let mut metadata = MessageMetadata::agent_only().with_run_context();
        if rows
            .iter()
            .any(|row| !row.announced && row.fence != self.run.fence.fence)
        {
            metadata.set_operation_note("patina", "job_resume", json!(true));
        }
        Ok(Some(
            Message::user()
                .with_text(format!(
                    "Background jobs: {running} of {MAX_RUNNING_JOBS} running. Ended: {}",
                    json!(ended)
                ))
                .with_metadata(metadata),
        ))
    }

    fn render_page(&self, page: &Page, view: &mut Value, limit: usize) -> DispatchOutcome {
        let next = page.render(view, limit);
        let result = success(view, limit);
        if matches!(result, DispatchOutcome::Succeeded(_)) {
            self.box_mutation
                .cursors
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(page.status.id.0, next);
        }
        result
    }

    async fn next_job_number(&self) -> Result<i32, RunError> {
        let rows = jobs::list(self.pool, self.run.fence).await?;
        Ok(rows.last().map_or(1, |r| r.number + 1))
    }

    pub(super) async fn foreground(
        &self,
        input: &Value,
        context: &patina_tools::DispatchContext<'_>,
    ) -> (DispatchOutcome, Option<i32>) {
        let Ok(lease) = self.job_lease() else {
            return (DispatchOutcome::Rejected, None);
        };
        match lease.tools.foreground(input, context, lease.until).await {
            BoxReply::Complete(outcome) => (outcome, None),
            BoxReply::Promoted {
                status,
                cursor,
                stdout,
                stderr,
            } => {
                let Ok(number) = self.next_job_number().await else {
                    return (DispatchOutcome::Uncertain, None);
                };
                self.box_mutation.open_jobs.store(true, Ordering::Release);
                let page = Page {
                    status,
                    next: cursor,
                    stdout,
                    stderr,
                };
                let mut view = status_view(number, status);
                (
                    self.render_page(&page, &mut view, context.output_limit()),
                    Some(number),
                )
            }
        }
    }

    async fn start_job(
        &self,
        lease: &Lease<'_>,
        call: Uuid,
        input: &Value,
        limit: usize,
    ) -> Result<(DispatchOutcome, Option<i32>), RunError> {
        let mut bash = match BoxTools::bash(input) {
            Ok(bash) => bash,
            Err(code) => return Ok((failed(&json!({"code":code})), None)),
        };
        let number = self.next_job_number().await?;
        let left = u64::try_from(
            lease
                .until
                .saturating_duration_since(Instant::now())
                .as_millis(),
        )
        .unwrap_or(u64::MAX);
        if left == 0 || self.cancellation.is_cancelled() {
            return Ok((DispatchOutcome::Rejected, None));
        }
        bash.timeout_ms = Some(bash.timeout_ms.unwrap_or(left).min(left));
        self.box_mutation.sent.store(true, Ordering::Release);
        let result = lease
            .send(JobRequest::Start {
                id: JobId(call),
                bash,
            })
            .await;
        if matches!(result, Err(Unknown)) {
            return Ok((DispatchOutcome::Uncertain, None));
        }
        self.box_mutation.sent.store(false, Ordering::Release);
        // The runner reports these only for a start it never spawned.
        if matches!(result, Err(RunError::Cancelled | RunError::Failed(_))) {
            return Ok((DispatchOutcome::Rejected, None));
        }
        Ok(match result? {
            ToolResult::Job { status } => {
                self.box_mutation.open_jobs.store(true, Ordering::Release);
                (success(&status_view(number, status), limit), Some(number))
            }
            ToolResult::JobError { error } => (failed(&json!(error)), None),
            ToolResult::Error { code } => (failed(&json!({"code":code})), None),
            _ => return Err(Unknown),
        })
    }

    pub(super) async fn job_call(
        &self,
        call: Uuid,
        name: &str,
        input: &Value,
        limit: usize,
    ) -> Result<(DispatchOutcome, Option<i32>), RunError> {
        if name == BASH {
            return self.start_job(&self.job_lease()?, call, input, limit).await;
        }
        let Some(id) = input["id"].as_str() else {
            let mut views = self.refresh_jobs().await?;
            for view in &mut views {
                if let Some(fields) = view.as_object_mut() {
                    fields.remove("stdout");
                    fields.remove("stderr");
                }
            }
            return Ok((success(&json!({"jobs":views}), limit), None));
        };
        let rows = jobs::list(self.pool, self.run.fence).await?;
        let Some(row) = rows.iter().find(|r| format!("job_{}", r.number) == id) else {
            return Ok((failed(&json!({"code":"unknown_job"})), None));
        };
        if row.fence != self.run.fence.fence {
            if row.final_status.is_none() {
                return Err(Unknown);
            }
            return Ok((success(&saved_view(row), limit), None));
        }
        let job = JobId(row.tool_call_id);
        let mut lease = self.job_lease()?;
        if name == JOB_STOP && row.final_status.is_none() {
            // Once accepted, a stop is itself cleanup. Cancellation can interrupt
            // a wait, but cannot leave a confirmed stop without its replay slot.
            lease.cancel = CancellationToken::new();
            lease.until = Instant::now() + self.tool_cancel_grace;
            lease.stop(job).await?;
        }
        let cursor = self
            .box_mutation
            .cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&job.0)
            .copied()
            .unwrap_or_default();
        let wait = if name == JOB_WAIT {
            input["wait_ms"].as_u64().unwrap_or_default().min(120_000)
        } else {
            0
        };
        let page = self.wait_page(&lease, job, cursor, wait).await?;
        let mut view = status_view(row.number, page.status);
        if row.final_status.is_some() {
            view = saved_view(row);
        } else if page.status.state != JobState::Running {
            let end = lease.end(&page, None).await?;
            view["stdout"] = end.streams["stdout"].clone();
            view["stderr"] = end.streams["stderr"].clone();
            let mut cleanup = self.clone();
            cleanup.cancellation = CancellationToken::new();
            cleanup.deadline = Some(Instant::now() + self.tool_cancel_grace);
            cleanup.record_ends(&[end]).await?;
        }
        let result = self.render_page(&page, &mut view, limit);
        Ok((result, None))
    }

    async fn wait_page(
        &self,
        lease: &Lease<'_>,
        id: JobId,
        cursor: JobCursor,
        wait: u64,
    ) -> Result<Page, RunError> {
        if wait == 0 {
            return lease.poll(id, cursor, 0).await;
        }
        let until = Instant::now() + Duration::from_millis(wait);
        let mut probe = cursor;
        loop {
            let ms = u64::try_from(until.saturating_duration_since(Instant::now()).as_millis())
                .unwrap_or_default()
                .min(MAX_POLL_MS);
            let poll = lease.poll(id, probe, ms);
            tokio::pin!(poll);
            let page = tokio::select! {
                biased;
                () = self.handover.cancelled() => {
                    lease.cancel.cancel();
                    match poll.await {
                        Ok(_) | Err(RunError::Cancelled) => {},
                        Err(error) => return Err(error),
                    }
                    // Close the read call before handing over its replay slot.
                    return self.job_lease()?.poll(id, cursor, 0).await;
                }
                result = &mut poll => result?,
            };
            if page.status.state != JobState::Running || ms == 0 || Instant::now() >= until {
                // A waiting poll returns a short page, so fetch what it left unread.
                return if probe == cursor && page.next == page.observed() {
                    Ok(page)
                } else {
                    lease.poll(id, cursor, 0).await
                };
            }
            // Output wakes a poll, but only an exit or the wait limit ends job_wait.
            probe = page.observed();
            // A continuously writing pipe makes every poll ready at once.
            let resume = until.min(Instant::now() + Duration::from_millis(100));
            tokio::select! {
                () = self.handover.cancelled() => return self.job_lease()?.poll(id, cursor, 0).await,
                () = self.cancellation.cancelled() => return Err(RunError::Cancelled),
                () = tokio::time::sleep_until(resume) => {}
            }
        }
    }
}
