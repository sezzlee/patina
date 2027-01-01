use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncWrite, split},
    sync::{mpsc, oneshot},
    time::{Instant, Interval, sleep_until},
};
use tokio_util::{
    codec::{FramedRead, FramedWrite},
    sync::CancellationToken,
};

use crate::box_tools::{BASH_PREVIEW_BYTES, PAGE_BYTES, ToolResult};
use crate::jobs::{JobCursor, JobError, JobId, JobRequest, JobState};
use crate::{
    CancelReason, ClientMessage, FrameCodec, LeaseIdentity, LeaseToken, Limits, MAX_CAPTURE_BYTES,
    MAX_CHUNK_BYTES, MAX_RESULT_BYTES, MAX_RUN_RESULT_BYTES, Operation, OperationId,
    OperationOutcome, OutputChunk, ServerMessage, WireError, deadline_within, receive, send,
};

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("lease failed before any operation could start")]
    BeforeOperation(#[source] WireError),
    #[error("lease failed after an operation had run")]
    AfterOperation(#[source] WireError),
    #[error("outcome of operation {operation_id} is unknown")]
    UnknownOutcome {
        operation_id: OperationId,
        #[source]
        source: WireError,
    },
    #[error("operation deadline elapsed before dispatch")]
    Deadline,
    #[error("operation cancelled before dispatch")]
    Cancelled,
    #[error("gateway result exceeds the delivery budget")]
    ResultLimit,
    #[error("the session has reached its saved result limit")]
    SessionResultLimit,
}

#[derive(Debug)]
pub struct OperationOutput {
    pub operation_id: OperationId,
    pub outcome: OperationOutcome,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub truncated: bool,
    capture_bytes: usize,
}

pub struct Client {
    lease: LeaseIdentity,
    requests: Option<mpsc::Sender<Request>>,
    lease_deadline: Instant,
    last_result: OperationId,
    run_operation_completed: bool,
    in_flight: Option<OperationId>,
    remaining_output: usize,
    remaining_result_bytes: usize,
}

impl Client {
    pub async fn attach(
        stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
        lease: LeaseIdentity,
        token: LeaseToken,
        lease_deadline: Instant,
        limits: Limits,
        run_output_budget: usize,
    ) -> Result<Self, ClientError> {
        limits.validate().map_err(ClientError::BeforeOperation)?;
        let (read, write) = split(stream);
        let mut reader = FramedRead::new(read, FrameCodec::default());
        let mut writer = FramedWrite::new(write, FrameCodec::default());
        let attach_deadline = deadline_within(lease_deadline, limits.handshake);
        send(
            &mut writer,
            lease,
            ClientMessage::Hello { token },
            attach_deadline,
        )
        .await
        .map_err(ClientError::BeforeOperation)?;
        if !matches!(
            receive(&mut reader, lease, attach_deadline)
                .await
                .map_err(ClientError::BeforeOperation)?,
            ServerMessage::Ready
        ) {
            return Err(ClientError::BeforeOperation(WireError::State));
        }

        let (requests, incoming) = mpsc::channel(1);
        tokio::spawn(
            Session {
                reader,
                writer,
                lease,
                lease_deadline,
                limits,
                peer_deadline: deadline_within(lease_deadline, limits.stall),
                heartbeat: limits.heartbeat_interval(),
            }
            .serve(incoming),
        );
        Ok(Self {
            lease,
            requests: Some(requests),
            lease_deadline,
            last_result: 0,
            run_operation_completed: false,
            in_flight: None,
            remaining_output: run_output_budget,
            remaining_result_bytes: MAX_RUN_RESULT_BYTES,
        })
    }

    #[must_use]
    pub fn remaining_output_budget(&self) -> usize {
        self.remaining_output
    }

    #[must_use]
    pub fn result_path(&self, operation_id: OperationId) -> String {
        format!(
            "{}/{}",
            crate::RESULTS_DIRECTORY,
            crate::result_filename(self.lease, operation_id)
        )
    }

    /// Switches from attachment-local diagnostics to the current run fence's operation range.
    pub fn use_run_operation_ids(&mut self) {
        let base = u64::try_from(self.lease.fence)
            .unwrap_or_default()
            .saturating_mul(crate::RUN_OPERATION_RANGE);
        self.last_result = self.last_result.max(base);
    }

    #[must_use]
    pub fn next_result_name(&self) -> String {
        crate::run_result_filename(
            self.lease.run_id,
            self.last_result.saturating_add(1),
            "json",
        )
    }

    /// Waits for an idle session to lose its transport and reports its last operation state.
    pub async fn wait_for_loss(&self) -> ClientError {
        self.disconnect_signal().await;
        self.lost(WireError::Disconnected)
    }

    /// Waits for the transport to close without borrowing the execution client.
    pub fn disconnect_signal(&self) -> impl Future<Output = ()> + use<> {
        let requests = self.requests.clone();
        async move {
            if let Some(requests) = requests {
                requests.closed().await;
            }
        }
    }

    pub async fn execute(
        &mut self,
        operation: Operation,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<OperationOutput, ClientError> {
        self.execute_bounded(operation, deadline, cancel, MAX_CAPTURE_BYTES)
            .await
    }

    /// Executes an operation with an additional per-call capture limit.
    pub async fn execute_bounded(
        &mut self,
        operation: Operation,
        deadline: Instant,
        cancel: &CancellationToken,
        max_output_bytes: usize,
    ) -> Result<OperationOutput, ClientError> {
        if matches!(
            operation,
            Operation::DeliverResult { .. }
                | Operation::CacheResult { .. }
                | Operation::InstallSkillFile(_)
        ) {
            return Err(ClientError::BeforeOperation(WireError::State));
        }
        let diagnostic = matches!(operation, Operation::Diagnostic);
        let result = self
            .execute_operation(operation, deadline, cancel, max_output_bytes, None)
            .await;
        if diagnostic && result.is_ok() {
            self.run_operation_completed = true;
        }
        result
    }

    /// Runs the side-effect-free readiness diagnostic without recording a run operation on completion.
    pub async fn probe(
        &mut self,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<OperationOutput, ClientError> {
        self.execute_operation(
            Operation::Diagnostic,
            deadline,
            cancel,
            MAX_CAPTURE_BYTES,
            None,
        )
        .await
    }

    /// Delivers a complete result without charging the tool output capture budget.
    ///
    /// # Errors
    /// Rejects results outside the delivery budget or reports a failed execution channel.
    pub async fn deliver_result(
        &mut self,
        bytes: Vec<u8>,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<OperationOutput, ClientError> {
        self.deliver(None, bytes, deadline, cancel).await
    }

    /// Caches a verified object at its canonical run-global result name.
    pub async fn cache_result(
        &mut self,
        name: String,
        bytes: Vec<u8>,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<OperationOutput, ClientError> {
        if crate::parse_result_filename(&name).is_none() {
            return Err(ClientError::BeforeOperation(WireError::State));
        }
        self.deliver(Some(name), bytes, deadline, cancel).await
    }

    /// Installs a pinned file using the result chunk stream.
    ///
    /// # Errors
    /// Returns an invalid descriptor, deadline, cancellation or execution channel error.
    pub async fn install_skill_file(
        &mut self,
        file: crate::skill::SkillFile,
        bytes: Vec<u8>,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<OperationOutput, ClientError> {
        if !file.is_valid() || file.size_bytes != bytes.len() {
            return Err(ClientError::BeforeOperation(WireError::State));
        }
        self.execute_operation(
            Operation::InstallSkillFile(file),
            deadline,
            cancel,
            0,
            Some(bytes),
        )
        .await
    }

    async fn deliver(
        &mut self,
        name: Option<String>,
        bytes: Vec<u8>,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<OperationOutput, ClientError> {
        let size_bytes = bytes.len();
        if size_bytes == 0 || size_bytes > MAX_RESULT_BYTES.min(self.remaining_result_bytes) {
            return Err(ClientError::ResultLimit);
        }
        let sha256 = Sha256::digest(&bytes).into();
        let operation = match name {
            Some(name) => Operation::CacheResult {
                name,
                size_bytes,
                sha256,
            },
            None => Operation::DeliverResult { size_bytes, sha256 },
        };
        let output = self
            .execute_operation(operation, deadline, cancel, 0, Some(bytes))
            .await?;
        if output.outcome == OperationOutcome::ResultDelivered {
            self.remaining_result_bytes -= size_bytes;
        }
        Ok(output)
    }

    async fn execute_operation(
        &mut self,
        operation: Operation,
        deadline: Instant,
        cancel: &CancellationToken,
        max_output_bytes: usize,
        delivery: Option<Vec<u8>>,
    ) -> Result<OperationOutput, ClientError> {
        if cancel.is_cancelled() {
            return Err(ClientError::Cancelled);
        }
        if self.lease_deadline <= Instant::now() {
            return Err(self.lost(WireError::Timeout));
        }
        let deadline = deadline.min(self.lease_deadline);
        if deadline <= Instant::now() {
            return Err(ClientError::Deadline);
        }
        let Some(requests) = self.requests.take() else {
            return Err(self.lost(WireError::Disconnected));
        };
        let operation_id = self
            .last_result
            .checked_add(1)
            .ok_or_else(|| self.lost(WireError::Sequence))?;
        // The worker bounds and paces job replies, and must still be able to stop
        // a job after foreground output has used up the lease's budget.
        let remaining_output = if matches!(operation, Operation::Job(_)) {
            MAX_CAPTURE_BYTES
        } else {
            self.remaining_output.min(MAX_CAPTURE_BYTES)
        };
        let (reply, result) = oneshot::channel();
        let dispatch_started = Arc::new(AtomicBool::new(false));
        requests
            .try_send(Request {
                call: Call {
                    operation_id,
                    operation,
                    delivery,
                    deadline,
                    cancel: cancel.clone(),
                    output_limit: remaining_output.min(max_output_bytes),
                },
                reply,
                dispatch_started: Arc::clone(&dispatch_started),
            })
            .map_err(|_| self.lost(WireError::Disconnected))?;
        // Dropping an in-flight call also drops the request sender and closes the lease.
        self.in_flight = Some(operation_id);
        let Ok(result) = result.await else {
            if !dispatch_started.load(Ordering::Acquire) {
                self.in_flight = None;
            }
            return Err(self.lost(WireError::Disconnected));
        };
        if matches!(
            result,
            Ok(_) | Err(ClientError::Deadline | ClientError::Cancelled)
        ) {
            self.requests = Some(requests);
            self.in_flight = None;
        }
        if let Ok(output) = &result {
            self.last_result = operation_id;
            self.remaining_output -= output.capture_bytes;
        }
        result
    }

    fn lost(&self, source: WireError) -> ClientError {
        if let Some(operation_id) = self.in_flight {
            ClientError::UnknownOutcome {
                operation_id,
                source,
            }
        } else if self.run_operation_completed {
            ClientError::AfterOperation(source)
        } else {
            ClientError::BeforeOperation(source)
        }
    }
}

struct Request {
    call: Call,
    reply: oneshot::Sender<Result<OperationOutput, ClientError>>,
    dispatch_started: Arc<AtomicBool>,
}

struct Call {
    operation_id: OperationId,
    operation: Operation,
    delivery: Option<Vec<u8>>,
    deadline: Instant,
    cancel: CancellationToken,
    output_limit: usize,
}

struct Session<R, W> {
    reader: FramedRead<R, FrameCodec<ServerMessage>>,
    writer: FramedWrite<W, FrameCodec<ClientMessage>>,
    lease: LeaseIdentity,
    lease_deadline: Instant,
    limits: Limits,
    peer_deadline: Instant,
    heartbeat: Interval,
}

impl<R: AsyncRead + Unpin, W: AsyncWrite + Unpin> Session<R, W> {
    async fn serve(mut self, mut incoming: mpsc::Receiver<Request>) {
        loop {
            tokio::select! {
                message = receive(&mut self.reader, self.lease, self.peer_deadline) => {
                    if !matches!(message, Ok(ServerMessage::Heartbeat)) {
                        break;
                    }
                    self.refresh_peer_deadline();
                }
                _ = self.heartbeat.tick() => {
                    if self.send(ClientMessage::Heartbeat, self.lease_deadline).await.is_err() {
                        break;
                    }
                }
                request = incoming.recv() => {
                    let Some(Request { call, mut reply, dispatch_started }) = request else { break };
                    if reply.is_closed() {
                        break;
                    }
                    if call.cancel.is_cancelled() {
                        let _ = reply.send(Err(ClientError::Cancelled));
                        continue;
                    }
                    let timeout_ms = call.deadline.saturating_duration_since(Instant::now()).as_millis();
                    if timeout_ms == 0 {
                        let _ = reply.send(Err(ClientError::Deadline));
                        continue;
                    }
                    let result = tokio::select! {
                        biased;
                        () = reply.closed() => break,
                        result = async {
                            dispatch_started.store(true, Ordering::Release);
                            self.execute(&call, u64::try_from(timeout_ms).unwrap_or(u64::MAX)).await
                        } => result,
                    };
                    let failed = result.is_err();
                    let _ = reply.send(result.map_err(|source| ClientError::UnknownOutcome {
                        operation_id: call.operation_id,
                        source,
                    }));
                    if failed {
                        break;
                    }
                }
            }
        }
    }

    async fn execute(
        &mut self,
        request: &Call,
        timeout_ms: u64,
    ) -> Result<OperationOutput, WireError> {
        let operation_id = request.operation_id;
        self.send(
            ClientMessage::Execute {
                operation_id,
                operation: request.operation.clone(),
                timeout_ms,
                max_output_bytes: request.output_limit,
            },
            request.deadline,
        )
        .await?;
        let cleanup_window = self.limits.kill_grace.saturating_add(self.limits.stall);
        let mut result_deadline = request
            .deadline
            .checked_add(cleanup_window)
            .unwrap_or(self.lease_deadline)
            .min(self.lease_deadline);
        let mut capture = Capture::default();
        let mut stopped = false;
        let mut transfer = request.delivery.as_deref().map(|bytes| (bytes, 0));
        let mut transfer_ended = false;
        loop {
            tokio::select! {
                biased;
                () = request.cancel.cancelled(), if !stopped => {
                    result_deadline = deadline_within(result_deadline, cleanup_window);
                    self.send(ClientMessage::Cancel { operation_id, reason: CancelReason::Cancelled }, result_deadline).await?;
                    stopped = true;
                }
                () = sleep_until(request.deadline), if !stopped => {
                    self.send(ClientMessage::Cancel { operation_id, reason: CancelReason::Deadline }, result_deadline).await?;
                    stopped = true;
                }
                () = sleep_until(result_deadline) => return Err(WireError::Timeout),
                _ = self.heartbeat.tick() => self.send(ClientMessage::Heartbeat, result_deadline).await?,
                message = receive(&mut self.reader, self.lease, self.peer_deadline) => {
                    let message = message?;
                    self.refresh_peer_deadline();
                    if let Some(output) = capture.handle(message, request)? {
                        if output.outcome == OperationOutcome::ResultDelivered && !transfer_ended {
                            return Err(WireError::Sequence);
                        }
                        return Ok(output);
                    }
                }
                () = std::future::ready(()), if !stopped && capture.accepted && transfer.is_some() => {
                    let (bytes, offset) = transfer.take().ok_or(WireError::State)?;
                    let message = if offset == bytes.len() {
                        transfer_ended = true;
                        ClientMessage::ResultEnd { operation_id }
                    } else {
                        let end = (offset + MAX_CHUNK_BYTES).min(bytes.len());
                        transfer = Some((bytes, end));
                        ClientMessage::ResultChunk {
                            operation_id,
                            offset,
                            data: OutputChunk::new(bytes[offset..end].to_vec())?,
                        }
                    };
                    self.send(message, result_deadline).await?;
                }
            }
        }
    }

    fn refresh_peer_deadline(&mut self) {
        self.peer_deadline = deadline_within(self.lease_deadline, self.limits.stall);
    }

    async fn send(&mut self, message: ClientMessage, deadline: Instant) -> Result<(), WireError> {
        send(
            &mut self.writer,
            self.lease,
            message,
            deadline_within(deadline, self.limits.stall),
        )
        .await
    }
}

#[derive(Default)]
struct Capture {
    accepted: bool,
    next_sequence: u64,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

impl Capture {
    fn handle(
        &mut self,
        message: ServerMessage,
        request: &Call,
    ) -> Result<Option<OperationOutput>, WireError> {
        let (operation_id, sequence) = match &message {
            ServerMessage::Heartbeat => return Ok(None),
            ServerMessage::Accepted { operation_id } if !self.accepted => {
                if *operation_id != request.operation_id {
                    return Err(WireError::Sequence);
                }
                self.accepted = true;
                return Ok(None);
            }
            ServerMessage::Stdout {
                operation_id,
                sequence,
                ..
            }
            | ServerMessage::Stderr {
                operation_id,
                sequence,
                ..
            }
            | ServerMessage::SavedOutput {
                operation_id,
                sequence,
                ..
            }
            | ServerMessage::Result {
                operation_id,
                sequence,
                ..
            } if self.accepted => (*operation_id, *sequence),
            _ => return Err(WireError::State),
        };
        if operation_id != request.operation_id || sequence != self.next_sequence {
            return Err(WireError::Sequence);
        }
        let fetch = matches!(request.operation, Operation::FetchResult { .. });
        let limit = if fetch {
            MAX_CAPTURE_BYTES
        } else {
            request.output_limit
        };
        let remaining = limit - self.stdout.len() - self.stderr.len();
        let diagnostic = matches!(request.operation, Operation::Diagnostic);
        match message {
            ServerMessage::Stdout { data, .. } if diagnostic => {
                append(&mut self.stdout, data, remaining)?;
            }
            ServerMessage::Stderr { data, .. } if diagnostic => {
                append(&mut self.stderr, data, remaining)?;
            }
            ServerMessage::SavedOutput { data, sha256, .. } if fetch => {
                if Sha256::digest(data.as_bytes()).as_slice() != sha256 {
                    return Err(WireError::Sequence);
                }
                append(&mut self.stdout, data, remaining)?;
            }
            ServerMessage::Result {
                outcome, truncated, ..
            } => {
                if fetch {
                    match &outcome {
                        OperationOutcome::ResultFetched { sha256 }
                            if Sha256::digest(&self.stdout).as_slice() == sha256 => {}
                        OperationOutcome::ResultFailed if self.stdout.is_empty() => {}
                        OperationOutcome::Cancelled | OperationOutcome::TimedOut => {
                            self.stdout.clear();
                        }
                        _ => return Err(WireError::Sequence),
                    }
                }
                if truncated && (!diagnostic || remaining != 0) {
                    return Err(WireError::OutputBudget);
                }
                let structured = structured_bytes(&request.operation, &outcome)?;
                if structured > remaining.min(PAGE_BYTES) {
                    return Err(WireError::OutputBudget);
                }
                return Ok(Some(OperationOutput {
                    operation_id,
                    outcome,
                    capture_bytes: if fetch || matches!(request.operation, Operation::Job(_)) {
                        0
                    } else {
                        structured + self.stdout.len() + self.stderr.len()
                    },
                    stdout: std::mem::take(&mut self.stdout),
                    stderr: std::mem::take(&mut self.stderr),
                    truncated,
                }));
            }
            _ => return Err(WireError::State),
        }
        self.next_sequence += 1;
        Ok(None)
    }
}

fn structured_bytes(operation: &Operation, outcome: &OperationOutcome) -> Result<usize, WireError> {
    let result = match (operation, outcome) {
        (
            Operation::DeliverResult { .. }
            | Operation::CacheResult { .. }
            | Operation::InstallSkillFile(_),
            OperationOutcome::ResultDelivered
            | OperationOutcome::ResultFailed
            | OperationOutcome::OutputLimit
            | OperationOutcome::Cancelled
            | OperationOutcome::TimedOut,
        )
        | (
            Operation::FetchResult { .. },
            OperationOutcome::ResultFetched { .. }
            | OperationOutcome::ResultFailed
            | OperationOutcome::Cancelled
            | OperationOutcome::TimedOut,
        ) => return Ok(0),
        (
            Operation::DeliverResult { .. }
            | Operation::CacheResult { .. }
            | Operation::FetchResult { .. }
            | Operation::InstallSkillFile(_),
            _,
        )
        | (
            _,
            OperationOutcome::ResultDelivered
            | OperationOutcome::ResultFailed
            | OperationOutcome::ResultFetched { .. },
        ) => {
            return Err(WireError::State);
        }
        (
            Operation::Read(_),
            OperationOutcome::ReadOnly {
                result: result @ (ToolResult::Read { .. } | ToolResult::Error { .. }),
            },
        )
        | (
            Operation::Grep(_),
            OperationOutcome::ReadOnly {
                result: result @ (ToolResult::Grep { .. } | ToolResult::Error { .. }),
            },
        )
        | (
            Operation::Glob(_),
            OperationOutcome::ReadOnly {
                result: result @ (ToolResult::Glob { .. } | ToolResult::Error { .. }),
            },
        )
        | (
            Operation::Write(_),
            OperationOutcome::Mutation {
                result: result @ (ToolResult::Write { .. } | ToolResult::Error { .. }),
            },
        )
        | (
            Operation::Edit(_),
            OperationOutcome::Mutation {
                result: result @ (ToolResult::Edit { .. } | ToolResult::Error { .. }),
            },
        ) => result,
        (
            Operation::Bash(_) | Operation::BashOrJob { .. },
            OperationOutcome::Mutation { result },
        ) => {
            check_bash(operation, result)?;
            result
        }
        (Operation::Job(request), outcome) => return job_bytes(request, outcome),
        (_, OperationOutcome::ReadOnly { .. } | OperationOutcome::Mutation { .. })
        | (Operation::Diagnostic, OperationOutcome::OutputLimit)
        | (
            Operation::Read(_)
            | Operation::Grep(_)
            | Operation::Glob(_)
            | Operation::Write(_)
            | Operation::Edit(_)
            | Operation::Bash(_)
            | Operation::BashOrJob { .. },
            OperationOutcome::Exited { .. } | OperationOutcome::Signalled { .. },
        ) => return Err(WireError::State),
        _ => return Ok(0),
    };
    if let ToolResult::Bash { stdout, stderr, .. } = result
        && stdout.preview.len() + stderr.preview.len() > BASH_PREVIEW_BYTES
    {
        return Err(WireError::OutputBudget);
    }
    serde_json::to_vec(result)
        .map(|bytes| bytes.len())
        .map_err(|_| WireError::Json)
}

fn append(target: &mut Vec<u8>, chunk: OutputChunk, remaining: usize) -> Result<(), WireError> {
    let bytes = chunk.into_bytes();
    if bytes.len() > remaining {
        return Err(WireError::OutputBudget);
    }
    target.extend(bytes);
    Ok(())
}

fn job_bytes(request: &JobRequest, outcome: &OperationOutcome) -> Result<usize, WireError> {
    use OperationOutcome::{Mutation, ReadOnly};
    use ToolResult::{Error, Job, JobError, JobOutput, Jobs};
    let result = match (request, outcome) {
        (
            JobRequest::List,
            ReadOnly {
                result: result @ Jobs { jobs },
            },
        ) if jobs.len() <= crate::jobs::MAX_LEASE_JOBS => result,
        (
            JobRequest::Start { id, .. } | JobRequest::Stop { id },
            Mutation {
                result: result @ Job { status },
            },
        ) if *id == status.id => result,
        (
            JobRequest::Poll {
                id, cursor: before, ..
            },
            ReadOnly {
                result: result @ JobOutput { .. },
            },
        ) => {
            check_page(*id, *before, result)?;
            result
        }
        (
            JobRequest::Start { .. },
            Mutation {
                result: result @ Error { .. },
            },
        )
        | (
            JobRequest::Start { .. } | JobRequest::Stop { .. },
            Mutation {
                result: result @ JobError { .. },
            },
        )
        | (
            JobRequest::Poll { .. },
            ReadOnly {
                result: result @ JobError { .. },
            },
        ) => result,
        (
            _,
            OperationOutcome::Cancelled
            | OperationOutcome::TimedOut
            | OperationOutcome::OutputLimit,
        ) => return Ok(0),
        _ => return Err(WireError::State),
    };
    serde_json::to_vec(result)
        .map(|bytes| bytes.len())
        .map_err(|_| WireError::Json)
}

fn check_bash(operation: &Operation, result: &ToolResult) -> Result<(), WireError> {
    let promotion = match operation {
        Operation::BashOrJob { id, bash, .. } if bash.timeout_ms.is_none() => Some(*id),
        _ => None,
    };
    match result {
        ToolResult::Bash {
            promotion_error: None,
            ..
        }
        | ToolResult::Error { .. } => Ok(()),
        ToolResult::Bash {
            status: crate::box_tools::BashStatus::TimedOut,
            promotion_error:
                Some(
                    JobError::RunningLimit {
                        limit: crate::jobs::MAX_RUNNING_JOBS,
                    }
                    | JobError::LeaseLimit {
                        limit: crate::jobs::MAX_LEASE_JOBS,
                    },
                ),
            ..
        } if promotion.is_some() => Ok(()),
        ToolResult::JobOutput { status, .. } if status.state == JobState::Running => check_page(
            promotion.ok_or(WireError::State)?,
            JobCursor::default(),
            result,
        ),
        _ => Err(WireError::State),
    }
}

fn check_page(id: JobId, before: JobCursor, result: &ToolResult) -> Result<(), WireError> {
    let ToolResult::JobOutput {
        status,
        cursor,
        stdout,
        stderr,
    } = result
    else {
        return Err(WireError::State);
    };
    if status.id != id {
        return Err(WireError::State);
    }
    for (from, to, stream) in [
        (before.stdout, cursor.stdout, stdout),
        (before.stderr, cursor.stderr, stderr),
    ] {
        let bytes = stream
            .data
            .as_ref()
            .map_or(0, |chunk| chunk.as_bytes().len() as u64);
        if from
            .checked_add(bytes)
            .and_then(|n| n.checked_add(stream.skipped_bytes))
            != Some(to)
            || to > stream.observed_bytes
        {
            return Err(WireError::Sequence);
        }
    }
    Ok(())
}
