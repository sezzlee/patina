use std::{os::unix::process::ExitStatusExt, path::Path};

use patina_execution::{
    CancelReason, LeaseIdentity, OperationId, OperationOutcome, RESULTS_DIRECTORY,
    box_tools::{BASH_PREVIEW_BYTES, Bash, BashStatus, BashStream, ErrorCode, ToolResult},
    deadline_within,
    jobs::{JobError, JobId},
};
use rustix::{
    io::Errno,
    process::{Pid, WaitId, WaitIdOptions, waitid},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::oneshot,
    time::{Instant, sleep, sleep_until, timeout_at},
};
use tokio_util::sync::CancellationToken;

use super::{encoded_bytes, files::Root, jobs::Jobs};
use crate::{
    child,
    child::Call,
    results::{Results, output_path},
    session::{Options, RunnerError},
    workspace::Agent,
};

const ENVIRONMENT: &[(&str, &str)] = &[
    ("PATH", "/usr/local/bin:/usr/bin:/bin"),
    ("HOME", "/home/run"),
    ("LANG", "C.UTF-8"),
    ("TERM", "dumb"),
];
// Allow for status and coverage metadata even when both byte counters are large.
const RESULT_OVERHEAD: usize = 384;
const SAVED_PATH_FIELD: &str = r#","saved_path":"""#;
const SAVED_STREAM_BYTES: usize = patina_execution::MAX_CAPTURE_BYTES;

pub(super) struct Process {
    child: Child,
    control: Option<tokio::net::UnixStream>,
}

pub(super) struct Prepared {
    command: Command,
    directory: rustix::fd::OwnedFd,
    supervised: bool,
}

pub(super) async fn spawn(prepared: Prepared, call: Call) -> Result<Option<Process>, RunnerError> {
    use rustix::fd::OwnedFd;
    use std::{os::unix::net::UnixStream, process::Stdio};
    let Prepared {
        mut command,
        directory,
        supervised,
    } = prepared;
    if !supervised {
        return Ok(child::spawn(command, ENVIRONMENT)
            .ok()
            .map(|child| Process {
                child,
                control: None,
            }));
    }
    let (parent, supervisor) = UnixStream::pair()?;
    parent.set_nonblocking(true)?;
    let mut control = tokio::net::UnixStream::from_std(parent)?;
    let Ok(mut child) = command
        .env_clear()
        .envs(ENVIRONMENT.iter().copied())
        .stdin(OwnedFd::from(supervisor))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
    else {
        return Ok(None);
    };
    drop(command);
    drop(directory);
    match timeout_at(
        deadline_within(call.lease_deadline, call.limits.stall),
        control.read_u8(),
    )
    .await
    {
        Ok(Ok(1)) => Ok(Some(Process {
            child,
            control: Some(control),
        })),
        Ok(Ok(0)) if child.wait().await.is_ok_and(|status| status.success()) => Ok(None),
        _ => Err(RunnerError::Cleanup),
    }
}

pub(super) fn prepare(
    root: &Path,
    agent: Option<Agent>,
    input: &Bash,
) -> Result<Prepared, ErrorCode> {
    input.validate()?;
    let path = input.cwd.as_path();
    if path.starts_with(RESULTS_DIRECTORY) {
        return Err(ErrorCode::InvalidPath);
    }
    let directory = Root::open(root)?
        .directory(path)
        .map_err(|error| match error {
            ErrorCode::UnsupportedFile => ErrorCode::NotDirectory,
            other => other,
        })?;
    // Linux chdir follows the already validated directory descriptor before exec closes it.
    #[cfg(target_os = "linux")]
    let cwd = {
        use rustix::fd::AsRawFd;
        std::path::PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd()))
    };
    #[cfg(not(target_os = "linux"))]
    let cwd = root.join(path);
    #[cfg(target_os = "linux")]
    let supervised = agent.is_some()
        && rustix::process::child_subreaper()
            .map_err(|_| ErrorCode::Io)?
            .is_some();
    #[cfg(not(target_os = "linux"))]
    let supervised = false;
    let mut command = if let Some(agent) = agent {
        let mut command = if supervised {
            let mut command = Command::new("/proc/self/exe");
            command.arg("--supervise");
            command
        } else {
            Command::new("/usr/bin/setpriv")
        };
        command.args([
            "--no-new-privs",
            "--clear-groups",
            "--reuid",
            &agent.uid.to_string(),
            "--regid",
            &agent.gid.to_string(),
            "--",
            "/bin/bash",
        ]);
        command
    } else {
        Command::new("/bin/bash")
    };
    command.args(["-c", &input.command]).current_dir(cwd);
    Ok(Prepared {
        command,
        directory,
        supervised,
    })
}

pub(super) async fn run(
    options: &Options,
    jobs: &mut Jobs,
    input: &Bash,
    promotion: Option<(JobId, u64)>,
    call: Call,
    mut stopped: oneshot::Receiver<CancelReason>,
    abandoned: &CancellationToken,
) -> Result<OperationOutcome, RunnerError> {
    let start = Instant::now();
    let promotion = promotion.filter(|_| input.timeout_ms.is_none());
    if let Some((id, _)) = promotion
        && jobs.contains(id)
    {
        return Err(patina_execution::WireError::Sequence.into());
    }
    let wait = promotion.map_or_else(
        || input.timeout(),
        |(_, ms)| std::time::Duration::from_millis(ms).min(input.timeout()),
    );
    let deadline = deadline_within(call.deadline, wait);
    let prepared = match prepare(&options.workspace, options.agent, input) {
        Ok(prepared) => prepared,
        Err(code) => return Ok(outcome(ToolResult::Error { code }, call.max_output_bytes)),
    };
    if call.max_output_bytes < RESULT_OVERHEAD {
        return Ok(OperationOutcome::OutputLimit);
    }
    let mut stdout = Capture::empty();
    let mut stderr = Capture::empty();
    let mut promotion_error = None;
    let completion = if abandoned.is_cancelled() {
        OperationOutcome::Cancelled
    } else if let Ok(reason) = stopped.try_recv() {
        child::stopped_outcome(reason)
    } else if Instant::now() >= deadline {
        OperationOutcome::TimedOut
    } else {
        match spawn(prepared, call).await? {
            Some(mut child) => {
                match supervise(
                    &mut child,
                    call,
                    Wait {
                        deadline,
                        promote: promotion.map(|(id, _)| (id, &*jobs)),
                    },
                    stopped,
                    abandoned,
                    (&mut stdout, &mut stderr),
                )
                .await?
                {
                    End::Complete(outcome) => outcome,
                    End::Limited(error) => {
                        promotion_error = Some(error);
                        OperationOutcome::TimedOut
                    }
                    End::Promote(id) => {
                        return jobs.promote(
                            id,
                            input.clone(),
                            start,
                            child,
                            [stdout, stderr],
                            call,
                        );
                    }
                }
            }
            None => OperationOutcome::StartFailed,
        }
    };
    let (status, exit_code, signal) = match completion {
        OperationOutcome::Exited { code } => (BashStatus::Exited, Some(code), None),
        OperationOutcome::Signalled { signal } => (BashStatus::Signalled, None, Some(signal)),
        OperationOutcome::Cancelled => (BashStatus::Cancelled, None, None),
        OperationOutcome::TimedOut => (BashStatus::TimedOut, None, None),
        OperationOutcome::StartFailed => (BashStatus::StartFailed, None, None),
        _ => return Err(RunnerError::Cleanup),
    };
    let budget = (call.max_output_bytes - RESULT_OVERHEAD)
        .saturating_sub(if promotion_error.is_some() { 64 } else { 0 })
        .min(BASH_PREVIEW_BYTES);
    let (stdout, stderr) = streams((&stdout, &stderr), budget, jobs.saved(), call.operation_id);
    let result = ToolResult::Bash {
        status,
        promotion_error,
        exit_code,
        signal,
        duration_ms: u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
        stdout,
        stderr,
    };
    Ok(outcome(result, call.max_output_bytes))
}

fn outcome(result: ToolResult, budget: usize) -> OperationOutcome {
    if encoded_bytes(&result) <= budget {
        OperationOutcome::Mutation { result }
    } else {
        OperationOutcome::OutputLimit
    }
}

pub(super) struct Wait<'a> {
    pub deadline: Instant,
    pub promote: Option<(JobId, &'a Jobs)>,
}

pub(super) enum End {
    Complete(OperationOutcome),
    Limited(JobError),
    Promote(JobId),
}

pub(super) async fn supervise(
    process: &mut Process,
    call: Call,
    wait: Wait<'_>,
    mut stopped: oneshot::Receiver<CancelReason>,
    abandoned: &CancellationToken,
    (stdout, stderr): (&mut impl Sink, &mut impl Sink),
) -> Result<End, RunnerError> {
    let child = &mut process.child;
    let group = child::group(child)?;
    let mut stdout_pipe = child.stdout.take().ok_or(RunnerError::Cleanup)?;
    let mut stderr_pipe = child.stderr.take().ok_or(RunnerError::Cleanup)?;
    let drain = async {
        tokio::try_join!(
            stdout.drain(&mut stdout_pipe),
            stderr.drain(&mut stderr_pipe)
        )?;
        Ok::<_, RunnerError>(())
    };
    let mut drain = Box::pin(drain);
    let mut limited = None;
    let mut drained = false;
    let completion = loop {
        tokio::select! {
            biased;
            () = abandoned.cancelled() => break Ok(Some(CancelReason::Cancelled)),
            reason = &mut stopped => break Ok(Some(reason.unwrap_or(CancelReason::Cancelled))),
            () = sleep_until(wait.deadline), if wait.promote.is_none() => break Ok(Some(CancelReason::Deadline)),
            exited = leader_exited(group, &mut process.control) => break exited.map(|()| None),
            () = sleep_until(wait.deadline), if wait.promote.is_some() => {
                if let Some((id,jobs)) = wait.promote && Instant::now() < call.deadline {
                    limited = jobs.limit();
                    if limited.is_none() {
                        // Reads append before yielding. Return both pipes even if one already reached EOF.
                        drop(drain);
                        child.stdout = Some(stdout_pipe);
                        child.stderr = Some(stderr_pipe);
                        return Ok(End::Promote(id));
                    }
                }
                break Ok(Some(CancelReason::Deadline));
            }
            result = &mut drain, if !drained => {
                drained = true;
                if let Err(error) = result {
                    break Err(error);
                }
            }
        }
    };
    let cleanup_deadline = Instant::now()
        .checked_add(call.limits.kill_grace.saturating_add(call.limits.stall))
        .ok_or(RunnerError::Cleanup)?;
    let stopping = !matches!(completion, Ok(None));
    let grace_end = if stopping {
        call.deadline
    } else {
        Instant::now()
    };
    let cleanup = async {
        let Some(control) = &mut process.control else {
            let status = child::terminate(child, group, call, grace_end).await?;
            confirm_stopped(group, cleanup_deadline).await?;
            return Ok(status);
        };
        if stopping {
            if control.write_u8(1).await.is_ok() {
                sleep_until(deadline_within(grace_end, call.limits.kill_grace)).await;
            }
            let _ = control.shutdown().await;
        }
        let Ok(Ok(status)) = timeout_at(cleanup_deadline, child.wait()).await else {
            return Err(RunnerError::Cleanup);
        };
        if !status.success() {
            return Err(RunnerError::Cleanup);
        }
        if stopping {
            control.read_u8().await.map_err(|_| RunnerError::Cleanup)?;
        }
        Ok(std::process::ExitStatus::from_raw(
            control.read_i32().await.map_err(|_| RunnerError::Cleanup)?,
        ))
    };
    // A TERM handler may write more than a pipe buffer before it can exit.
    tokio::pin!(cleanup);
    let status = tokio::select! {
        result = &mut cleanup => result?,
        result = &mut drain, if !drained => {
            drained = true;
            let status = cleanup.await?;
            result?;
            status
        }
    };
    if !drained {
        timeout_at(cleanup_deadline, drain)
            .await
            .map_err(|_| RunnerError::Cleanup)??;
    }
    Ok(match completion? {
        Some(reason) => limited.map_or_else(
            || End::Complete(child::stopped_outcome(reason)),
            End::Limited,
        ),
        None => End::Complete(child::exit_outcome(status)?),
    })
}

async fn leader_exited(
    group: Pid,
    control: &mut Option<tokio::net::UnixStream>,
) -> Result<(), RunnerError> {
    if let Some(control) = control {
        // Start the cleanup deadline at Bash exit, even if an orphan still owns a pipe.
        return control
            .read_u8()
            .await
            .map(|_| ())
            .map_err(|_| RunnerError::Cleanup);
    }
    // Observe the leader's exit even when descendants still hold the pipes.
    let options = WaitIdOptions::EXITED | WaitIdOptions::NOWAIT | WaitIdOptions::NOHANG;
    loop {
        match waitid(WaitId::Pid(group), options) {
            Ok(Some(_)) => return Ok(()),
            Ok(None) | Err(Errno::INTR) => sleep(child::PROCESS_POLL_INTERVAL).await,
            Err(_) => return Err(RunnerError::Cleanup),
        }
    }
}

async fn confirm_stopped(group: Pid, deadline: Instant) -> Result<(), RunnerError> {
    timeout_at(deadline, async {
        #[cfg(target_os = "linux")]
        loop {
            use rustix::process::{WaitOptions, waitpgid};
            match waitpgid(group, WaitOptions::NOHANG) {
                Err(Errno::CHILD) => break,
                Ok(Some(_)) | Err(Errno::INTR) => tokio::task::yield_now().await,
                Ok(None) => sleep(child::PROCESS_POLL_INTERVAL).await,
                Err(_) => return Err(RunnerError::Cleanup),
            }
        }
        child::wait_group_absent(group).await
    })
    .await
    .map_err(|_| RunnerError::Cleanup)?
}

pub(super) trait Sink: Send {
    fn drain(
        &mut self,
        pipe: impl AsyncRead + Unpin + Send,
    ) -> impl Future<Output = std::io::Result<()>> + Send;
}
impl Sink for Capture {
    async fn drain(&mut self, mut pipe: impl AsyncRead + Unpin) -> std::io::Result<()> {
        self.eof = false;
        let mut buffer = [0; 4096];
        loop {
            let count = pipe.read(&mut buffer).await?;
            if count == 0 {
                self.eof = true;
                return Ok(());
            }
            self.observed = self.observed.saturating_add(count as u64);
            let keep = count.min(SAVED_STREAM_BYTES - self.head.len());
            self.head.extend_from_slice(&buffer[..keep]);
            self.tail.extend_from_slice(&buffer[..count]);
            if self.tail.len() > 2 * BASH_PREVIEW_BYTES {
                self.tail.drain(..self.tail.len() - BASH_PREVIEW_BYTES);
            }
        }
    }
}
pub(super) struct Capture {
    pub head: Vec<u8>,
    pub tail: Vec<u8>,
    pub observed: u64,
    eof: bool,
}

impl Capture {
    fn empty() -> Self {
        Self {
            head: Vec::new(),
            tail: Vec::new(),
            observed: 0,
            eof: true,
        }
    }

    fn complete(&self) -> bool {
        self.eof && self.observed == self.head.len() as u64
    }

    /// The saved prefix of a cut stream ends on a character boundary, so Read and Grep accept it.
    fn saved_bytes(&self) -> &[u8] {
        if self.complete() {
            return &self.head;
        }
        match std::str::from_utf8(&self.head) {
            Err(error) if error.error_len().is_none() => &self.head[..error.valid_up_to()],
            _ => &self.head,
        }
    }

    fn preview(&self, budget: usize, saved_path: Option<&str>) -> (BashStream, usize) {
        let mut stream = BashStream {
            observed_bytes: self.observed,
            saved_path: saved_path.map(str::to_owned),
            ..BashStream::default()
        };
        if self.complete() {
            let size = characters(&self.head).try_fold(0, |size, (ch, _)| {
                Some(size + encoded_len(ch)).filter(|size| *size <= budget)
            });
            if let Some(size) = size {
                stream.preview = String::from_utf8_lossy(&self.head).into_owned();
                stream.stored_bytes = self.head.len();
                stream.capture_complete = true;
                return (stream, size);
            }
        }
        let marker = |omitted: u64| {
            let location = match saved_path {
                Some(path) if self.complete() => {
                    format!(" Full output: {path}; read it with Read or Grep.")
                }
                Some(path) => format!(
                    " The first {} bytes are saved in {path}; the rest was not kept.",
                    self.saved_bytes().len()
                ),
                None => String::new(),
            };
            format!("\n[... {omitted} bytes omitted.{location} ...]\n")
        };
        let reserved = marker(self.observed)
            .chars()
            .map(encoded_len)
            .sum::<usize>();
        if reserved > budget {
            stream.preview_truncated = self.observed > 0;
            return (stream, 0);
        }
        let available = budget - reserved;
        let mut head_budget = available / 2;
        let mut head_bytes = 0;
        for (ch, source_bytes) in characters(&self.head) {
            let encoded = encoded_len(ch);
            if encoded > head_budget {
                break;
            }
            head_budget -= encoded;
            stream.preview.push(ch);
            head_bytes += source_bytes;
        }
        let head_size = available / 2 - head_budget;
        let source = if self.observed == self.head.len() as u64 {
            &self.head[head_bytes.max(self.head.len().saturating_sub(BASH_PREVIEW_BYTES))..]
        } else {
            &self.tail[self.tail.len().saturating_sub(BASH_PREVIEW_BYTES)..]
        };
        let skip = source
            .iter()
            .take(3)
            .take_while(|byte| *byte & 0xc0 == 0x80)
            .count();
        let mut tail_budget = available - head_size;
        let mut tail = Vec::new();
        let mut tail_bytes = 0;
        for (ch, source_bytes) in characters(&source[skip..])
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
        {
            let encoded = encoded_len(ch);
            if encoded > tail_budget {
                break;
            }
            tail_budget -= encoded;
            tail.push(ch);
            tail_bytes += source_bytes;
        }
        let stored = head_bytes + tail_bytes;
        let omitted = self.observed.saturating_sub(stored as u64);
        if omitted > 0 {
            stream.preview.push_str(&marker(omitted));
        }
        stream.preview.extend(tail.into_iter().rev());
        stream.stored_bytes = stored;
        stream.preview_truncated = omitted > 0;
        stream.capture_complete = self.eof && !stream.preview_truncated;
        let used = stream.preview.chars().map(encoded_len).sum();
        (stream, used)
    }
}

/// Saves every stream whose preview is cut. A saved path shrinks the preview budget and can cut
/// the other stream, so this repeats until no stream is newly cut; there are only two streams.
fn streams(
    captures: (&Capture, &Capture),
    budget: usize,
    saved: Option<(&Results, LeaseIdentity)>,
    operation_id: OperationId,
) -> (BashStream, BashStream) {
    let mut paths: [Option<String>; 2] = [None, None];
    let mut attempted = [false; 2];
    loop {
        let path_bytes = paths
            .iter()
            .flatten()
            .map(|path| SAVED_PATH_FIELD.len() + path.len())
            .sum::<usize>();
        let shown = previews(
            captures,
            budget.saturating_sub(path_bytes),
            [paths[0].as_deref(), paths[1].as_deref()],
        );
        let Some((results, lease)) = saved else {
            return shown;
        };
        let cut = [
            (shown.0.preview_truncated, captures.0, "stdout"),
            (shown.1.preview_truncated, captures.1, "stderr"),
        ];
        let mut added = false;
        for (index, (truncated, capture, name)) in cut.into_iter().enumerate() {
            if !truncated || attempted[index] {
                continue;
            }
            attempted[index] = true;
            let field = SAVED_PATH_FIELD.len() + output_path(lease, operation_id, name).len();
            if path_bytes + field > budget {
                continue;
            }
            paths[index] = results.save_output(lease, operation_id, name, capture.saved_bytes());
            added |= paths[index].is_some();
        }
        if !added {
            return shown;
        }
    }
}

fn previews(
    (stdout, stderr): (&Capture, &Capture),
    budget: usize,
    [stdout_path, stderr_path]: [Option<&str>; 2],
) -> (BashStream, BashStream) {
    let (_, stderr_reserve) = stderr.preview(budget / 2, None);
    let (stdout, stdout_size) = stdout.preview(budget.saturating_sub(stderr_reserve), stdout_path);
    let (stderr, _) = stderr.preview(budget.saturating_sub(stdout_size), stderr_path);
    (stdout, stderr)
}

fn characters(bytes: &[u8]) -> impl Iterator<Item = (char, usize)> {
    bytes.utf8_chunks().flat_map(|chunk| {
        chunk
            .valid()
            .chars()
            .map(|ch| (ch, ch.len_utf8()))
            .chain((!chunk.invalid().is_empty()).then_some(('\u{fffd}', chunk.invalid().len())))
    })
}

fn encoded_len(ch: char) -> usize {
    match ch {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
        '\0'..='\u{1f}' => 6,
        _ => ch.len_utf8(),
    }
}
