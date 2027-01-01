use std::{fs::File, os::unix::fs::FileExt, sync::Arc, time::Duration};

use patina_execution::{
    CancelReason, LeaseIdentity, MAX_CAPTURE_BYTES, MAX_CHUNK_BYTES, OperationOutcome, OutputChunk,
    box_tools::{
        BASH_PREVIEW_BYTES, Bash, ErrorCode, MIN_PAGE_BYTES, PAGE_BYTES, ToolResult,
        whole_characters,
    },
    deadline_within,
    jobs::{
        JobCursor, JobError, JobId, JobRequest, JobState, JobStatus, JobStream, MAX_LEASE_JOBS,
        MAX_POLL_MS, MAX_RUNNING_JOBS,
    },
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::{oneshot, watch},
    task::JoinSet,
    time::{Instant, sleep_until, timeout_at},
};
use tokio_util::sync::CancellationToken;

use super::{bash, encoded_bytes};
use crate::{
    child::{self, Call},
    results::Results,
    session::{Options, RunnerError},
};

pub(crate) struct Jobs {
    entries: Vec<Job>,
    tasks: JoinSet<Result<(), RunnerError>>,
    saved: Option<(Arc<Results>, LeaseIdentity)>,
    revoked: CancellationToken,
}

enum Launch {
    Background(Option<bash::Process>),
    Promoted(bash::Process, [bash::Capture; 2]),
}

struct Job {
    id: JobId,
    input: Bash,
    started: Instant,
    deadline: Instant,
    stop: Option<oneshot::Sender<CancelReason>>,
    updates: watch::Receiver<Snapshot>,
}

struct Snapshot {
    finished: Option<(JobState, Instant)>,
    streams: [Stream; 2],
}

impl Jobs {
    pub(crate) fn new(
        saved: Option<(Arc<Results>, LeaseIdentity)>,
        revoked: CancellationToken,
    ) -> Self {
        Self {
            entries: Vec::new(),
            tasks: JoinSet::new(),
            saved,
            revoked,
        }
    }

    pub(crate) async fn shutdown(mut self) -> Result<(), RunnerError> {
        self.revoked.cancel();
        let mut failed = false;
        while let Some(result) = self.tasks.join_next().await {
            failed |= !matches!(result, Ok(Ok(())));
        }
        if failed {
            Err(RunnerError::Cleanup)
        } else {
            Ok(())
        }
    }

    pub(crate) async fn execute(
        &mut self,
        options: &Options,
        request: JobRequest,
        call: Call,
        mut stopped: oneshot::Receiver<CancelReason>,
    ) -> Result<OperationOutcome, RunnerError> {
        let budget = call.max_output_bytes.min(PAGE_BYTES);
        let mutation = matches!(request, JobRequest::Start { .. } | JobRequest::Stop { .. });
        if self.revoked.is_cancelled() {
            return Ok(OperationOutcome::Cancelled);
        }
        if let Ok(reason) = stopped.try_recv() {
            return Ok(child::stopped_outcome(reason));
        }
        if Instant::now() >= call.deadline {
            return Ok(OperationOutcome::TimedOut);
        }
        if mutation && budget < MIN_PAGE_BYTES {
            return Ok(OperationOutcome::OutputLimit);
        }
        let result = match request {
            JobRequest::Start { id, bash } => self.start(options, id, bash, call).await?,
            JobRequest::List => ToolResult::Jobs {
                jobs: self.entries.iter().map(Job::status).collect(),
            },
            JobRequest::Stop { id } | JobRequest::Poll { id, .. } => {
                if let Some(job) = self.entries.iter_mut().find(|job| job.id == id) {
                    tokio::select! {
                        biased;
                        () = self.revoked.cancelled() => return Ok(OperationOutcome::Cancelled),
                        reason = &mut stopped => {
                            return Ok(child::stopped_outcome(reason.unwrap_or(CancelReason::Cancelled)));
                        }
                        () = sleep_until(call.deadline) => return Ok(OperationOutcome::TimedOut),
                        result = job.respond(request, budget, call) => match result? {
                            Some(result) => result,
                            None => return Ok(OperationOutcome::OutputLimit),
                        }
                    }
                } else {
                    error(JobError::UnknownJob)
                }
            }
        };
        Ok(if encoded_bytes(&result) > budget {
            OperationOutcome::OutputLimit
        } else if mutation {
            OperationOutcome::Mutation { result }
        } else {
            OperationOutcome::ReadOnly { result }
        })
    }

    async fn start(
        &mut self,
        options: &Options,
        id: JobId,
        input: Bash,
        call: Call,
    ) -> Result<ToolResult, RunnerError> {
        if let Some(job) = self.entries.iter().find(|job| job.id == id) {
            return Ok(if job.input == input {
                ToolResult::Job {
                    status: job.status(),
                }
            } else {
                error(JobError::JobIdConflict)
            });
        }
        if let Some(reason) = self.limit() {
            return Ok(error(reason));
        }
        // A rejected request is not a job, so its id stays free.
        let Some(timeout_ms) = input.timeout_ms else {
            return Ok(ToolResult::Error {
                code: ErrorCode::InvalidTimeout,
            });
        };
        let prepared = match bash::prepare(&options.workspace, options.agent, &input) {
            Ok(prepared) => prepared,
            Err(code) => return Ok(ToolResult::Error { code }),
        };
        let started = Instant::now();
        let deadline = deadline_within(call.lease_deadline, Duration::from_millis(timeout_ms));
        let process = bash::spawn(prepared, call).await?;
        self.register(
            id,
            input,
            started,
            deadline,
            Launch::Background(process),
            call,
        )
    }

    pub(super) fn contains(&self, id: JobId) -> bool {
        self.entries.iter().any(|job| job.id == id)
    }

    pub(super) fn saved(&self) -> Option<(&Results, LeaseIdentity)> {
        self.saved
            .as_ref()
            .map(|(results, lease)| (results.as_ref(), *lease))
    }

    pub(super) fn limit(&self) -> Option<JobError> {
        if self.entries.len() >= MAX_LEASE_JOBS {
            return Some(JobError::LeaseLimit {
                limit: MAX_LEASE_JOBS,
            });
        }
        if self
            .entries
            .iter()
            .filter(|job| job.updates.borrow().finished.is_none())
            .count()
            >= MAX_RUNNING_JOBS
        {
            return Some(JobError::RunningLimit {
                limit: MAX_RUNNING_JOBS,
            });
        }
        None
    }

    pub(super) fn promote(
        &mut self,
        id: JobId,
        input: Bash,
        started: Instant,
        process: bash::Process,
        captures: [bash::Capture; 2],
        call: Call,
    ) -> Result<OperationOutcome, RunnerError> {
        let result = self.register(
            id,
            input,
            started,
            call.deadline,
            Launch::Promoted(process, captures),
            call,
        )?;
        // Never hide a live job behind an output-limit reply.
        if encoded_bytes(&result) > call.max_output_bytes.min(PAGE_BYTES) {
            return Err(patina_execution::WireError::OutputBudget.into());
        }
        Ok(OperationOutcome::Mutation { result })
    }

    fn register(
        &mut self,
        id: JobId,
        input: Bash,
        started: Instant,
        deadline: Instant,
        launch: Launch,
        call: Call,
    ) -> Result<ToolResult, RunnerError> {
        let promoted = matches!(launch, Launch::Promoted(..));
        let (process, streams) = match launch {
            Launch::Background(process) => (process, Default::default()),
            Launch::Promoted(process, captures) => (
                Some(process),
                captures.map(|capture| {
                    Stream::adopt(capture, self.saved().map(|(results, _)| results))
                }),
            ),
        };
        let finished = process
            .is_none()
            .then(|| (JobState::StartFailed, Instant::now()));
        let (tx, updates) = watch::channel(Snapshot { finished, streams });
        let (stop, stopped) = oneshot::channel();
        let job = Job {
            id,
            input,
            started,
            deadline,
            stop: Some(stop),
            updates,
        };
        let result = if promoted {
            job.page(JobCursor::default(), call.max_output_bytes.min(PAGE_BYTES))
        } else {
            Ok(ToolResult::Job {
                status: job.status(),
            })
        };
        if let Some(mut process) = process {
            let saved = self.saved.clone();
            let revoked = self.revoked.clone();
            self.tasks.spawn(async move {
                // Any unconfirmed exit, including a panic, revokes the whole lease.
                let guard = revoked.clone().drop_guard();
                let pipe = |index| Pipe {
                    tx: &tx,
                    index,
                    results: saved.as_ref().map(|(results, _)| results.as_ref()),
                };
                let outcome = bash::supervise(
                    &mut process,
                    Call {
                        deadline: call.lease_deadline,
                        ..call
                    },
                    bash::Wait {
                        deadline,
                        promote: None,
                    },
                    stopped,
                    &revoked,
                    (&mut pipe(0), &mut pipe(1)),
                )
                .await?;
                let bash::End::Complete(outcome) = outcome else {
                    return Err(RunnerError::Cleanup);
                };
                let state = final_state(&outcome)?;
                tx.send_modify(|snapshot| {
                    if let Some((results, lease)) = saved {
                        for (stream, name) in snapshot.streams.iter_mut().zip(["stdout", "stderr"])
                        {
                            stream.save(&results, lease, call.operation_id, name);
                        }
                    }
                    snapshot.finished = Some((state, Instant::now()));
                });
                guard.disarm();
                Ok(())
            });
        }
        self.entries.push(job);
        result
    }
}

fn error(error: JobError) -> ToolResult {
    ToolResult::JobError { error }
}

impl Job {
    fn status(&self) -> JobStatus {
        self.at(&self.updates.borrow())
    }

    fn at(&self, snapshot: &Snapshot) -> JobStatus {
        let (state, end) = snapshot
            .finished
            .unwrap_or_else(|| (JobState::Running, Instant::now()));
        let ms = |time: Duration| u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
        JobStatus {
            id: self.id,
            state,
            elapsed_ms: ms(end.duration_since(self.started)),
            remaining_ms: if snapshot.finished.is_some() {
                0
            } else {
                ms(self.deadline.saturating_duration_since(end))
            },
        }
    }

    fn page(&self, cursor: JobCursor, budget: usize) -> Result<ToolResult, RunnerError> {
        let snapshot = self.updates.borrow();
        let [out, err] = &snapshot.streams;
        // Reserve metadata and base64 padding before advancing either byte cursor.
        let room = budget.saturating_sub(640) / 8 * 3;

        let (stdout, next_out) = out.page(cursor.stdout, room)?;
        let (stderr, next_err) = err.page(cursor.stderr, room)?;
        Ok(ToolResult::JobOutput {
            status: self.at(&snapshot),
            cursor: JobCursor {
                stdout: next_out,
                stderr: next_err,
            },
            stdout,
            stderr,
        })
    }

    async fn respond(
        &mut self,
        request: JobRequest,
        budget: usize,
        call: Call,
    ) -> Result<Option<ToolResult>, RunnerError> {
        if let JobRequest::Poll {
            cursor, wait_ms, ..
        } = request
        {
            let wait = deadline_within(
                call.deadline,
                Duration::from_millis(wait_ms.min(MAX_POLL_MS)),
            );
            let idle = {
                let snapshot = self.updates.borrow_and_update();
                let [out, err] = &snapshot.streams;
                if cursor.stdout > out.observed || cursor.stderr > err.observed {
                    return Ok(Some(error(JobError::InvalidCursor)));
                }
                snapshot.finished.is_none()
                    && cursor.stdout == out.observed
                    && cursor.stderr == err.observed
            };
            if idle
                && wait_ms != 0
                && let Ok(changed) = timeout_at(wait, self.updates.changed()).await
            {
                changed.map_err(|_| RunnerError::Cleanup)?;
            }
            let result = self.page(cursor, budget)?;
            if let ToolResult::JobOutput {
                cursor: next,
                stdout,
                stderr,
                ..
            } = &result
                && *next == cursor
                && (cursor.stdout < stdout.observed_bytes || cursor.stderr < stderr.observed_bytes)
            {
                return Ok(None);
            }
            return Ok(Some(result));
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(CancelReason::Cancelled);
        }
        self.updates
            .wait_for(|snapshot| snapshot.finished.is_some())
            .await
            .map_err(|_| RunnerError::Cleanup)?;
        Ok(Some(ToolResult::Job {
            status: self.status(),
        }))
    }
}

/// The start of a stream, and its most recent bytes once the start is full.
#[derive(Default)]
struct Stream {
    observed: u64,
    bytes: Vec<u8>,
    tail: Vec<u8>,
    saved: Option<(String, File, usize)>,
}

impl Stream {
    fn adopt(capture: bash::Capture, results: Option<&Results>) -> Self {
        // Foreground previews haven't consumed any saved-output allowance yet.
        let mut bytes = capture.head;
        if let Some(results) = results {
            bytes.truncate(results.reserve_output(bytes.len()));
        }
        // Job tails start after the retained prefix, even when the two previews overlap.
        let mut tail = capture.tail;
        let beyond = capture.observed - bytes.len() as u64;
        tail.drain(
            ..tail
                .len()
                .saturating_sub(usize::try_from(beyond).unwrap_or(usize::MAX)),
        );
        Self {
            observed: capture.observed,
            bytes,
            tail,
            saved: None,
        }
    }

    fn save(&mut self, results: &Results, lease: LeaseIdentity, operation: u64, name: &str) {
        if self.observed > self.bytes.len() as u64 {
            self.bytes.truncate(whole_characters(&self.bytes).len());
        }
        if self.bytes.is_empty() {
            return;
        }
        if let Some(path) = results.publish_output(lease, operation, name, &self.bytes)
            && let Ok(file) = results.saved_file(lease, operation, name)
        {
            self.saved = Some((path, file, self.bytes.len()));
            self.bytes = Vec::new();
        }
    }

    fn page(&self, offset: u64, limit: usize) -> Result<(JobStream, u64), RunnerError> {
        let retained = self
            .saved
            .as_ref()
            .map_or(self.bytes.len(), |(_, _, size)| *size);
        let limit = limit.min(MAX_CHUNK_BYTES);
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        let (skipped_bytes, bytes) = if limit == 0 {
            (0, Vec::new())
        } else if start < retained {
            let count = (retained - start).min(limit);
            let bytes = if let Some((_, file, _)) = &self.saved {
                let mut data = vec![0; count];
                file.read_exact_at(&mut data, offset)?;
                data
            } else {
                self.bytes[start..start + count].to_vec()
            };
            (0, bytes)
        } else {
            let first = offset.max(self.observed - self.tail.len() as u64);
            let from = self.tail.len() - usize::try_from(self.observed - first).unwrap_or(0);
            let count = (self.tail.len() - from).min(limit);
            (first - offset, self.tail[from..from + count].to_vec())
        };
        let next = offset + skipped_bytes + bytes.len() as u64;
        let data = if bytes.is_empty() {
            None
        } else {
            Some(OutputChunk::new(bytes)?)
        };
        Ok((
            JobStream {
                data,
                skipped_bytes,
                observed_bytes: self.observed,
                saved_path: self.saved.as_ref().map(|(path, _, _)| path.clone()),
            },
            next,
        ))
    }

    fn append(&mut self, chunk: &[u8], keep: usize) {
        self.bytes.extend_from_slice(&chunk[..keep]);
        self.tail.extend_from_slice(&chunk[keep..]);
        if self.tail.len() > 2 * BASH_PREVIEW_BYTES {
            self.tail.drain(..self.tail.len() - BASH_PREVIEW_BYTES);
        }
        self.observed = self.observed.saturating_add(chunk.len() as u64);
    }
}

struct Pipe<'a> {
    tx: &'a watch::Sender<Snapshot>,
    index: usize,
    results: Option<&'a Results>,
}

impl bash::Sink for Pipe<'_> {
    async fn drain(&mut self, mut pipe: impl AsyncRead + Unpin + Send) -> std::io::Result<()> {
        let mut buffer = [0; 4096];
        loop {
            let count = pipe.read(&mut buffer).await?;
            if count == 0 {
                return Ok(());
            }
            self.tx.send_modify(|snapshot| {
                let stream = &mut snapshot.streams[self.index];
                // Once a gap opens, later bytes cannot be appended to this prefix.
                let keep = if stream.observed == stream.bytes.len() as u64 {
                    count.min(MAX_CAPTURE_BYTES - stream.bytes.len())
                } else {
                    0
                };
                let keep = self
                    .results
                    .map_or(keep, |results| results.reserve_output(keep));
                stream.append(&buffer[..count], keep);
            });
        }
    }
}

fn final_state(outcome: &OperationOutcome) -> Result<JobState, RunnerError> {
    Ok(match *outcome {
        OperationOutcome::Exited { code } => JobState::Exited { code },
        OperationOutcome::Signalled { signal } => JobState::Signalled { signal },
        OperationOutcome::Cancelled => JobState::Stopped,
        OperationOutcome::TimedOut => JobState::TimedOut,
        _ => return Err(RunnerError::Cleanup),
    })
}
