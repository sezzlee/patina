use std::{path::PathBuf, sync::Arc, time::Duration};

use patina_execution::{
    ClientMessage, FrameCodec, LeaseIdentity, LeaseToken, Limits, MAX_CAPTURE_BYTES,
    MAX_CHUNK_BYTES, MAX_RESULT_BYTES, MAX_RUN_RESULT_BYTES, Operation, OperationOutcome,
    OutputChunk, RUN_OPERATION_RANGE, ServerMessage, WireError, deadline_within,
    parse_result_filename, receive, result_filename, send, skill,
};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    process::Command,
    sync::{mpsc, oneshot},
    time::{Instant, sleep_until, timeout_at},
};
use tokio_util::{
    codec::{FramedRead, FramedWrite},
    sync::CancellationToken,
};

use crate::box_tools::jobs::Jobs;
use crate::{box_tools, child, results::Results, workspace::Agent};

pub(crate) const OUTPUT_BACKLOG: usize = 4;

#[derive(Debug, Error)]
pub enum RunnerError {
    #[error(transparent)]
    Wire(#[from] WireError),
    #[error("child I/O failed")]
    Child(#[from] std::io::Error),
    #[error("could not confirm process group cleanup")]
    Cleanup,
}

#[derive(Clone)]
pub(crate) struct Options {
    pub(crate) limits: Limits,
    pub(crate) diagnostic: fn() -> Command,
    pub(crate) workspace: PathBuf,
    pub(crate) agent: Option<Agent>,
    pub(crate) results_parent: Option<PathBuf>,
}

pub(crate) async fn serve(
    (read, write): (impl AsyncRead + Unpin, impl AsyncWrite + Unpin),
    lease: LeaseIdentity,
    token: &LeaseToken,
    lease_deadline: Instant,
    attach_deadline: Instant,
    options: Options,
) -> Result<(), RunnerError> {
    let limits = options.limits;
    limits.validate()?;
    let mut reader = FramedRead::new(read, FrameCodec::default());
    let mut writer = FramedWrite::new(write, FrameCodec::default());
    match receive(&mut reader, lease, attach_deadline).await? {
        ClientMessage::Hello { token: presented } if token.matches(&presented) => {}
        _ => return Err(WireError::Authentication.into()),
    }
    let results = options
        .results_parent
        .as_deref()
        .map(Results::new)
        .transpose()?
        .map(Arc::new);
    send(&mut writer, lease, ServerMessage::Ready, attach_deadline).await?;
    let (outgoing, frames) = mpsc::channel(OUTPUT_BACKLOG);
    let revoked = CancellationToken::new();
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut session = Session {
        reader,
        lease,
        lease_deadline,
        peer_deadline: deadline_within(lease_deadline, limits.stall),
        limits,
        outgoing,
        options,
        results,
        remaining_result_bytes: MAX_RUN_RESULT_BYTES,
        remaining_skill_bytes: skill::MAX_PACKAGE_BYTES,
    };
    let mut jobs = Jobs::new(
        session.results.clone().map(|results| (results, lease)),
        revoked.clone(),
    );
    let result = {
        let protocol = session.run(&revoked, &mut jobs);
        tokio::pin!(protocol);
        tokio::select! {
            biased;
            result = &mut protocol => result,
            result = async {
                tokio::select! {
                    biased;
                    () = revoked.cancelled() => Ok(()),
                    _ = terminate.recv() => Ok(()),
                    _ = interrupt.recv() => Ok(()),
                    result = write_frames(&mut writer, lease, lease_deadline, limits, frames) => result,
                }
            } => {
                drop(writer);
                revoked.cancel();
                let protocol_result = protocol.await;
                if matches!(protocol_result, Err(RunnerError::Cleanup)) || result.is_ok() {
                    protocol_result
                } else { result }
            }
        }
    };
    jobs.shutdown().await?;
    result
}

struct Session<R> {
    reader: FramedRead<R, FrameCodec<ClientMessage>>,
    lease: LeaseIdentity,
    lease_deadline: Instant,
    peer_deadline: Instant,
    limits: Limits,
    outgoing: mpsc::Sender<ServerMessage>,
    options: Options,
    results: Option<Arc<Results>>,
    remaining_result_bytes: usize,
    remaining_skill_bytes: usize,
}

enum Delivery<'a> {
    Result(&'a str),
    Skill(&'a skill::SkillFile),
}

impl<R: AsyncRead + Unpin> Session<R> {
    async fn run(
        &mut self,
        revoked: &CancellationToken,
        jobs: &mut Jobs,
    ) -> Result<(), RunnerError> {
        let mut last_id = 0;
        loop {
            let message = tokio::select! {
                () = revoked.cancelled() => return Err(WireError::Disconnected.into()),
                message = self.receive() => message?,
            };
            match message {
                ClientMessage::Heartbeat => {}
                ClientMessage::Cancel { operation_id, .. }
                    if last_id != 0 && operation_id == last_id =>
                {
                    // A cancel can cross the result on the wire.
                }
                ClientMessage::Execute {
                    operation_id,
                    operation,
                    timeout_ms,
                    max_output_bytes,
                } => {
                    let run_base = u64::try_from(self.lease.fence)
                        .unwrap_or_default()
                        .saturating_mul(RUN_OPERATION_RANGE);
                    if last_id.checked_add(1) != Some(operation_id)
                        && !(last_id < RUN_OPERATION_RANGE
                            && run_base.checked_add(1) == Some(operation_id))
                    {
                        return Err(WireError::Sequence.into());
                    }
                    if max_output_bytes > MAX_CAPTURE_BYTES {
                        return Err(WireError::OutputBudget.into());
                    }
                    let deadline =
                        deadline_within(self.lease_deadline, Duration::from_millis(timeout_ms));
                    let call = child::Call {
                        operation_id,
                        deadline,
                        max_output_bytes,
                        limits: self.limits,
                        lease_deadline: self.lease_deadline,
                    };
                    match operation {
                        Operation::DeliverResult { size_bytes, sha256 } => {
                            let name = result_filename(self.lease, operation_id);
                            self.deliver_result(
                                call,
                                Delivery::Result(&name),
                                size_bytes,
                                sha256,
                                revoked,
                            )
                            .await?;
                        }
                        Operation::CacheResult {
                            name,
                            size_bytes,
                            sha256,
                        } => {
                            if parse_result_filename(&name).is_none() {
                                return Err(WireError::State.into());
                            }
                            self.deliver_result(
                                call,
                                Delivery::Result(&name),
                                size_bytes,
                                sha256,
                                revoked,
                            )
                            .await?;
                        }
                        Operation::InstallSkillFile(file) => {
                            self.deliver_result(
                                call,
                                Delivery::Skill(&file),
                                file.size_bytes,
                                file.sha256,
                                revoked,
                            )
                            .await?;
                        }
                        operation => self.execute(call, operation, revoked, jobs).await?,
                    }
                    last_id = operation_id;
                }
                ClientMessage::Cancel { .. } => return Err(WireError::Sequence.into()),
                _ => return Err(WireError::State.into()),
            }
        }
    }

    fn stage_delivery(
        &self,
        delivery: &Delivery<'_>,
        size_bytes: usize,
    ) -> (Option<crate::results::Staged>, OperationOutcome) {
        let results = self.results.as_deref();
        let staged = match delivery {
            Delivery::Result(name) => {
                if size_bytes == 0 || size_bytes > MAX_RESULT_BYTES.min(self.remaining_result_bytes)
                {
                    return (None, OperationOutcome::OutputLimit);
                }
                results.and_then(|results| results.stage(name, size_bytes).ok())
            }
            Delivery::Skill(file) => {
                let staged = results.and_then(|results| results.stage_skill(file).ok());
                if size_bytes > self.remaining_skill_bytes
                    && staged
                        .as_ref()
                        .is_some_and(crate::results::Staged::needs_write)
                {
                    return (None, OperationOutcome::OutputLimit);
                }
                staged
            }
        };
        (staged, OperationOutcome::ResultFailed)
    }

    async fn deliver_result(
        &mut self,
        call: child::Call,
        delivery: Delivery<'_>,
        size_bytes: usize,
        sha256: [u8; 32],
        revoked: &CancellationToken,
    ) -> Result<(), RunnerError> {
        let operation_id = call.operation_id;
        let write_deadline = || deadline_within(call.lease_deadline, call.limits.stall);
        let (mut staged, mut failure) = self.stage_delivery(&delivery, size_bytes);
        enqueue(
            &self.outgoing,
            ServerMessage::Accepted { operation_id },
            write_deadline(),
        )
        .await?;
        let mut timed_out = false;
        let outcome = loop {
            let message = tokio::select! {
                biased;
                () = revoked.cancelled() => return Err(WireError::Disconnected.into()),
                () = sleep_until(call.deadline), if !timed_out => {
                    staged = None;
                    failure = OperationOutcome::TimedOut;
                    timed_out = true;
                    continue;
                }
                message = self.receive() => message?,
            };
            match message {
                ClientMessage::Heartbeat => {}
                ClientMessage::Cancel {
                    operation_id: id,
                    reason,
                } if id == operation_id => {
                    break match reason {
                        patina_execution::CancelReason::Cancelled => OperationOutcome::Cancelled,
                        patina_execution::CancelReason::Deadline => OperationOutcome::TimedOut,
                    };
                }
                ClientMessage::ResultChunk {
                    operation_id: id,
                    offset,
                    data,
                } if id == operation_id => {
                    if staged
                        .as_mut()
                        .is_some_and(|file| file.append(offset, &data.into_bytes()).is_err())
                    {
                        staged = None;
                    }
                }
                ClientMessage::ResultEnd { operation_id: id } if id == operation_id => {
                    if let Some(file) = staged.take() {
                        let needs_write = file.needs_write();
                        if file.publish(sha256).is_ok() {
                            if needs_write {
                                let remaining = match delivery {
                                    Delivery::Result(_) => &mut self.remaining_result_bytes,
                                    Delivery::Skill(_) => &mut self.remaining_skill_bytes,
                                };
                                *remaining -= size_bytes;
                            }
                            break OperationOutcome::ResultDelivered;
                        }
                    }
                    break failure;
                }
                _ => return Err(WireError::Sequence.into()),
            }
        };
        drop(staged);
        enqueue(
            &self.outgoing,
            ServerMessage::Result {
                operation_id,
                sequence: 0,
                outcome,
                truncated: false,
            },
            write_deadline(),
        )
        .await?;
        Ok(())
    }

    async fn execute(
        &mut self,
        call: child::Call,
        operation: Operation,
        revoked: &CancellationToken,
        jobs: &mut Jobs,
    ) -> Result<(), RunnerError> {
        let operation_id = call.operation_id;
        let outgoing = self.outgoing.clone();
        let command = self.options.diagnostic;
        let options = self.options.clone();
        let saved = self.results.clone().map(|results| (results, self.lease));
        let (stop, stopped) = oneshot::channel();
        let mut stop = Some(stop);
        let operation = async {
            match operation {
                Operation::Job(request) => {
                    enqueue(
                        &outgoing,
                        ServerMessage::Accepted { operation_id },
                        deadline_within(call.lease_deadline, call.limits.stall),
                    )
                    .await?;
                    let outcome = Box::pin(jobs.execute(&options, request, call, stopped)).await?;
                    box_tools::send_result(outcome, &outgoing, call, revoked).await
                }
                Operation::Diagnostic => {
                    child::run(command(), &outgoing, call, stopped, revoked).await
                }
                Operation::FetchResult { name } => {
                    fetch_result(
                        saved.as_ref().map(|(results, lease)| (&**results, *lease)),
                        &name,
                        &outgoing,
                        call,
                        stopped,
                        revoked,
                    )
                    .await
                }
                operation => {
                    box_tools::run(
                        &options,
                        saved.as_ref().map(|(results, lease)| (&**results, *lease)),
                        operation,
                        &outgoing,
                        call,
                        stopped,
                        revoked,
                    )
                    .await
                }
            }
        };
        tokio::pin!(operation);
        let failure = loop {
            tokio::select! {
                () = revoked.cancelled() => break WireError::Disconnected,
                message = self.receive() => match message {
                    Ok(ClientMessage::Heartbeat) => {}
                    Ok(ClientMessage::Cancel { operation_id: id, reason }) if id == operation_id => {
                        if let Some(stop) = stop.take() {
                            let _ = stop.send(reason);
                        }
                    }
                    Ok(ClientMessage::Cancel { .. }) => break WireError::Sequence,
                    Ok(_) => break WireError::State,
                    Err(error) => break error,
                },
                result = &mut operation => return result,
            }
        };
        revoked.cancel();
        if let Err(RunnerError::Cleanup) = operation.await {
            return Err(RunnerError::Cleanup);
        }
        Err(failure.into())
    }

    async fn receive(&mut self) -> Result<ClientMessage, WireError> {
        let message = receive(&mut self.reader, self.lease, self.peer_deadline).await?;
        self.peer_deadline = deadline_within(self.lease_deadline, self.limits.stall);
        Ok(message)
    }
}

async fn fetch_result(
    saved: Option<(&Results, LeaseIdentity)>,
    name: &str,
    outgoing: &mpsc::Sender<ServerMessage>,
    call: child::Call,
    mut stopped: oneshot::Receiver<patina_execution::CancelReason>,
    revoked: &CancellationToken,
) -> Result<(), RunnerError> {
    let operation_id = call.operation_id;
    let deadline = || deadline_within(call.deadline, call.limits.stall);
    enqueue(
        outgoing,
        ServerMessage::Accepted { operation_id },
        deadline(),
    )
    .await?;
    let mut sequence = 0;
    let mut outcome = OperationOutcome::ResultFailed;
    if let Some(file) = saved.and_then(|(results, lease)| results.open_output(lease, name).ok()) {
        let mut file = tokio::fs::File::from_std(file).take(MAX_CAPTURE_BYTES as u64 + 1);
        let mut buffer = vec![0; MAX_CHUNK_BYTES];
        let mut digest = Sha256::new();
        let mut total = 0;
        loop {
            let size = tokio::select! {
                biased;
                () = revoked.cancelled() => return Err(WireError::Disconnected.into()),
                reason = &mut stopped => {
                    outcome = match reason {
                        Ok(patina_execution::CancelReason::Deadline) => OperationOutcome::TimedOut,
                        _ => OperationOutcome::Cancelled,
                    };
                    break;
                }
                result = timeout_at(deadline(), file.read(&mut buffer)) => {
                    result.map_err(|_| WireError::Timeout)?.map_err(|_| WireError::State)?
                }
            };
            if size == 0 {
                break;
            }
            total += size;
            if total > MAX_CAPTURE_BYTES {
                return Err(WireError::OutputBudget.into());
            }
            let bytes = &buffer[..size];
            digest.update(bytes);
            enqueue(
                outgoing,
                ServerMessage::SavedOutput {
                    operation_id,
                    sequence,
                    data: OutputChunk::new(bytes.to_vec())?,
                    sha256: Sha256::digest(bytes).into(),
                },
                deadline(),
            )
            .await?;
            sequence += 1;
        }
        if outcome == OperationOutcome::ResultFailed {
            outcome = OperationOutcome::ResultFetched {
                sha256: digest.finalize().into(),
            };
        }
    }
    enqueue(
        outgoing,
        ServerMessage::Result {
            operation_id,
            sequence,
            outcome,
            truncated: false,
        },
        deadline(),
    )
    .await?;
    Ok(())
}

async fn write_frames(
    writer: &mut FramedWrite<impl AsyncWrite + Unpin, FrameCodec<ServerMessage>>,
    lease: LeaseIdentity,
    lease_deadline: Instant,
    limits: Limits,
    mut frames: mpsc::Receiver<ServerMessage>,
) -> Result<(), RunnerError> {
    let mut heartbeat = limits.heartbeat_interval();
    loop {
        let frame = tokio::select! {
            biased;
            _ = heartbeat.tick() => ServerMessage::Heartbeat,
            frame = frames.recv() => frame.ok_or(WireError::Disconnected)?,
        };
        send(
            writer,
            lease,
            frame,
            deadline_within(lease_deadline, limits.stall),
        )
        .await?;
    }
}

pub(crate) async fn enqueue(
    outgoing: &mpsc::Sender<ServerMessage>,
    message: ServerMessage,
    deadline: Instant,
) -> Result<(), WireError> {
    timeout_at(deadline, outgoing.send(message))
        .await
        .map_err(|_| WireError::Timeout)?
        .map_err(|_| WireError::Disconnected)
}
