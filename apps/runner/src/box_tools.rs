mod bash;
mod files;
pub(crate) mod jobs;
mod mutation;
mod read;
mod search;
#[cfg(test)]
mod tests;

use std::path::Path;

use patina_execution::{
    CancelReason, Operation, OperationOutcome, RESULTS_DIRECTORY, ServerMessage,
    box_tools::{CURSOR_BYTES, ErrorCode, PAGE_BYTES, TOOL_TIMEOUT, ToolResult},
    deadline_within, skill,
};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, sleep_until, timeout_at},
};
use tokio_util::sync::CancellationToken;

use crate::{
    child::Call,
    session::{Options, RunnerError, enqueue},
    workspace::Agent,
};

pub(crate) async fn run(
    options: &Options,
    jobs: &mut jobs::Jobs,
    operation: Operation,
    outgoing: &mpsc::Sender<ServerMessage>,
    call: Call,
    mut stopped: oneshot::Receiver<CancelReason>,
    abandoned: &CancellationToken,
) -> std::result::Result<(), RunnerError> {
    let operation_id = call.operation_id;
    let write_deadline = || deadline_within(call.lease_deadline, call.limits.stall);
    enqueue(
        outgoing,
        ServerMessage::Accepted { operation_id },
        write_deadline(),
    )
    .await?;
    let foreground = match &operation {
        Operation::Bash(input) => Some((input, None)),
        Operation::BashOrJob { id, bash, wait_ms } => Some((bash, Some((*id, *wait_ms)))),
        _ => None,
    };
    if let Some((input, promotion)) = foreground {
        let outcome = Box::pin(bash::run(
            options, jobs, input, promotion, call, stopped, abandoned,
        ))
        .await?;
        return send_result(outcome, outgoing, call, abandoned).await;
    }
    let deadline = deadline_within(call.deadline, TOOL_TIMEOUT);
    let cancellation = abandoned.child_token();
    let guard = cancellation.clone().drop_guard();
    let options = options.clone();
    let mut work = tokio::task::spawn_blocking(move || {
        let scan = Scan {
            deadline,
            cancellation,
            page_bytes: call.max_output_bytes.min(PAGE_BYTES),
        };
        let result = scan.execute_in(
            &options.workspace,
            options.results_parent.as_deref(),
            options.agent,
            &operation,
        );
        scan.outcome(
            result,
            matches!(operation, Operation::Write(_) | Operation::Edit(_)),
        )
    });
    let outcome = tokio::select! {
        biased;
        () = abandoned.cancelled() => OperationOutcome::Cancelled,
        reason = &mut stopped => match reason {
            Ok(CancelReason::Deadline) => OperationOutcome::TimedOut,
            _ => OperationOutcome::Cancelled,
        },
        () = sleep_until(deadline) => OperationOutcome::TimedOut,
        result = &mut work => {
            return send_result(result.map_err(|_| RunnerError::Cleanup)?, outgoing, call, abandoned).await;
        }
    };
    drop(guard);
    let completed = timeout_at(
        deadline_within(call.lease_deadline, call.limits.kill_grace),
        work,
    )
    .await
    .map_err(|_| RunnerError::Cleanup)?
    .map_err(|_| RunnerError::Cleanup)?;
    send_result(
        prefer_applied(completed, outcome),
        outgoing,
        call,
        abandoned,
    )
    .await
}

fn prefer_applied(completed: OperationOutcome, stopped: OperationOutcome) -> OperationOutcome {
    if matches!(&completed, OperationOutcome::Mutation { result } if applied(result)) {
        completed
    } else {
        stopped
    }
}

fn applied(result: &ToolResult) -> bool {
    matches!(result, ToolResult::Write { .. } | ToolResult::Edit { .. })
}

pub(crate) async fn send_result(
    outcome: OperationOutcome,
    outgoing: &mpsc::Sender<ServerMessage>,
    call: Call,
    abandoned: &CancellationToken,
) -> std::result::Result<(), RunnerError> {
    tokio::select! {
        biased;
        () = abandoned.cancelled() => Ok(()),
        result = enqueue(outgoing, ServerMessage::Result {
            operation_id: call.operation_id, sequence: 0, outcome, truncated: false,
        }, deadline_within(call.lease_deadline, call.limits.stall)) => Ok(result?),
    }
}

struct Scan {
    deadline: Instant,
    cancellation: CancellationToken,
    page_bytes: usize,
}

type Result<T> = std::result::Result<T, ErrorCode>;

impl Scan {
    fn check(&self) -> Result<()> {
        if self.cancellation.is_cancelled() || Instant::now() >= self.deadline {
            return Err(ErrorCode::ScanLimit);
        }
        Ok(())
    }

    #[cfg(test)]
    fn execute(&self, root: &Path, operation: &Operation) -> Result<ToolResult> {
        self.execute_in(root, None, None, operation)
    }

    fn execute_in(
        &self,
        workspace: &Path,
        results: Option<&Path>,
        agent: Option<Agent>,
        operation: &Operation,
    ) -> Result<ToolResult> {
        self.check()?;
        let (path, writable) = match operation {
            Operation::Read(input) => (&input.path, false),
            Operation::Grep(input) => (&input.path, false),
            Operation::Glob(input) => (&input.path, false),
            Operation::Write(input) => (&input.path, true),
            Operation::Edit(input) => (&input.path, true),
            _ => return Err(ErrorCode::Io),
        };
        let path = path.as_path();
        let root = if let Ok(suffix) = path.strip_prefix(skill::ALIAS) {
            if writable {
                return Err(ErrorCode::InvalidPath);
            }
            match (results, suffix.iter().next()) {
                (Some(parent), Some(name)) => {
                    // A legacy workspace file under an installed skill's name is shadowed.
                    let skill_root = files::Root::open_skills(parent).and_then(|root| {
                        root.directory(&Path::new(skill::ALIAS).join(name))?;
                        Ok(root)
                    });
                    match skill_root {
                        Ok(root) => root,
                        Err(ErrorCode::NotFound) => files::Root::open(workspace)?,
                        Err(error) => return Err(error),
                    }
                }
                _ => files::Root::open(workspace)?,
            }
        } else if path.starts_with(RESULTS_DIRECTORY) {
            if writable {
                return Err(ErrorCode::InvalidPath);
            }
            files::Root::open(results.ok_or(ErrorCode::NotFound)?)?
        } else {
            files::Root::open(workspace)?
        };
        match operation {
            Operation::Read(input) => read::page(self, &root, input),
            Operation::Grep(input) => search::grep(self, &root, input),
            Operation::Glob(input) => search::glob(self, &root, input),
            Operation::Write(input) => {
                mutation::write(self, &root, input, agent).map_err(mutation::error)
            }
            Operation::Edit(input) => {
                mutation::edit(self, &root, input, agent).map_err(mutation::error)
            }
            _ => Err(ErrorCode::Io),
        }
    }

    fn outcome(&self, result: Result<ToolResult>, mutating: bool) -> OperationOutcome {
        let result = match result {
            Ok(result) if applied(&result) => return OperationOutcome::Mutation { result },
            result => result,
        };
        if self.cancellation.is_cancelled() {
            return OperationOutcome::Cancelled;
        }
        if Instant::now() >= self.deadline {
            return OperationOutcome::TimedOut;
        }
        let result = result.unwrap_or_else(|code| ToolResult::Error { code });
        if matches!(
            result,
            ToolResult::Error {
                code: ErrorCode::OutputLimit
            }
        ) || encoded_bytes(&result) > self.page_bytes
        {
            return OperationOutcome::OutputLimit;
        }
        if mutating {
            OperationOutcome::Mutation { result }
        } else {
            OperationOutcome::ReadOnly { result }
        }
    }
}

fn encoded_bytes(value: &impl serde::Serialize) -> usize {
    serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len())
}

fn revision(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

struct Page<T> {
    rows: Vec<T>,
    remaining: usize,
    max_rows: usize,
}

impl<T: serde::Serialize> Page<T> {
    fn new(scan: &Scan, max_rows: usize, empty: &ToolResult) -> Self {
        Self {
            rows: Vec::new(),
            remaining: scan
                .page_bytes
                .saturating_sub(encoded_bytes(empty) + CURSOR_BYTES),
            max_rows,
        }
    }

    fn push(&mut self, row: T) -> bool {
        let bytes = encoded_bytes(&row).saturating_add(1);
        if bytes > self.remaining || self.rows.len() == self.max_rows {
            return false;
        }
        self.remaining -= bytes;
        self.rows.push(row);
        true
    }
}

fn text_preview(text: &str, max_bytes: usize, budget: usize) -> (&str, bool) {
    let end = text.floor_char_boundary(max_bytes.min(text.len()));
    let mut remaining = budget.saturating_sub(2);
    for (offset, character) in text[..end].char_indices() {
        let width = match character {
            '"' | '\\' | '\u{8}' | '\t' | '\n' | '\u{c}' | '\r' => 2,
            '\u{0}'..='\u{1f}' => 6,
            other => other.len_utf8(),
        };
        let Some(next) = remaining.checked_sub(width) else {
            return (&text[..offset], true);
        };
        remaining = next;
    }
    (&text[..end], end < text.len())
}

fn fingerprint(parts: &[&[u8]]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update(part.len().to_le_bytes());
        hash.update(part);
    }
    hex::encode(hash.finalize())
}

fn cursor(key: &str, position: u64) -> String {
    format!("{key}.{position:x}")
}

fn resume(value: Option<&str>, key: &str) -> Result<Option<u64>> {
    value
        .map(|value| {
            let (fingerprint, position) = value.split_once('.').ok_or(ErrorCode::InvalidCursor)?;
            if value.len() > CURSOR_BYTES || fingerprint != key {
                return Err(ErrorCode::InvalidCursor);
            }
            u64::from_str_radix(position, 16).map_err(|_| ErrorCode::InvalidCursor)
        })
        .transpose()
}
