use bytes::Bytes;
use patina_contracts::SessionId;
use patina_execution::{
    Client, ClientError, Operation, OperationOutcome, RESULTS_DIRECTORY, WireError,
    box_tools::{
        BashStatus, BashStream, ErrorCode, MIN_PAGE_BYTES, PAGE_BYTES, ToolResult, WorkspacePath,
    },
    parse_result_filename,
};
use patina_object_store::ObjectStore;
use patina_store::{
    execution::RunFence,
    run_results::{self, FindResult, PublishResult, StageResult},
};
use patina_tools::{
    DispatchContext, DispatchOutcome, Dispatcher, ToolOutput,
    box_tools::{BASH, EDIT, GLOB, GREP, JOB_STATUS, JOB_STOP, JOB_WAIT, READ, WRITE},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio::{sync::Mutex, time::Instant};

pub struct BoxTools<'a> {
    client: Option<(&'a Mutex<Client>, Instant)>,
    durable: Option<DurableResults<'a>>,
    run_results: bool,
    requires_objects: bool,
    cached: Mutex<std::collections::HashSet<String>>,
}

pub struct DurableResults<'a> {
    pub pool: &'a PgPool,
    pub objects: &'a dyn ObjectStore,
    pub run: RunFence,
    pub session: SessionId,
}

impl<'a> BoxTools<'a> {
    #[must_use]
    pub fn new(client: &'a Mutex<Client>, deadline: Instant) -> Self {
        Self {
            client: Some((client, deadline)),
            durable: None,
            run_results: false,
            requires_objects: false,
            cached: Mutex::default(),
        }
    }

    #[must_use]
    pub fn deferred(durable: Option<DurableResults<'a>>) -> Self {
        Self {
            client: None,
            requires_objects: durable.is_none(),
            durable,
            run_results: true,
            cached: Mutex::default(),
        }
    }

    #[must_use]
    pub fn pending(&self) -> bool {
        self.client.is_none()
    }

    #[must_use]
    pub fn with_durable_results(mut self, durable: DurableResults<'a>) -> Self {
        self.durable = Some(durable);
        self.run_results = true;
        self
    }

    #[must_use]
    pub fn without_result_storage(mut self) -> Self {
        self.requires_objects = true;
        self.run_results = true;
        self
    }
}

impl BoxTools<'_> {
    /// # Errors
    /// Returns a validation, deadline, cancellation or execution channel error.
    pub async fn install_skill_file(
        &self,
        file: patina_execution::skill::SkillFile,
        bytes: Vec<u8>,
        deadline: Instant,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<OperationOutcome, ClientError> {
        let (client, lease_end) = self
            .client
            .ok_or(ClientError::BeforeOperation(WireError::State))?;
        let output = client
            .lock()
            .await
            .install_skill_file(file, bytes, deadline.min(lease_end), cancel)
            .await?;
        Ok(output.outcome)
    }

    /// # Errors
    /// Returns a delivery budget, deadline, cancellation or execution channel error.
    pub async fn deliver_result(
        &self,
        data: Bytes,
        context: &DispatchContext<'_>,
    ) -> Result<(String, OperationOutcome), ClientError> {
        if self.requires_objects {
            return Ok((String::new(), OperationOutcome::ResultFailed));
        }
        let Some((client, deadline)) = self.client else {
            let durable = self.durable.as_ref().ok_or(ClientError::ResultLimit)?;
            // Before attachment this fence has no runner. Use its own range for staged results.
            let mut staged = self.cached.lock().await;
            let index = u64::try_from(staged.len()).map_err(|_| ClientError::ResultLimit)? + 1;
            let base = u64::try_from(durable.run.fence).map_err(|_| ClientError::ResultLimit)?
                * patina_execution::RUN_OPERATION_RANGE;
            let name =
                patina_execution::run_result_filename(durable.run.run_id.0, base + index, "json");
            let path = format!("{RESULTS_DIRECTORY}/{name}");
            staged.insert(name.clone());
            return match durable.save(&name, data).await {
                PublishResult::Published => Ok((path, OperationOutcome::ResultDelivered)),
                PublishResult::SessionLimit => Err(ClientError::SessionResultLimit),
                PublishResult::Unavailable => Ok((path, OperationOutcome::ResultFailed)),
            };
        };
        let mut client = client.lock().await;
        if self.run_results {
            client.use_run_operation_ids();
            let name = client.next_result_name();
            let output = client
                .cache_result(
                    name.clone(),
                    data.to_vec(),
                    deadline,
                    context.cancellation(),
                )
                .await?;
            let mut outcome = output.outcome;
            if matches!(outcome, OperationOutcome::ResultDelivered) {
                if let Some(durable) = &self.durable {
                    outcome = match durable.save(&name, data).await {
                        PublishResult::Published => OperationOutcome::ResultDelivered,
                        PublishResult::SessionLimit => return Err(ClientError::SessionResultLimit),
                        PublishResult::Unavailable => OperationOutcome::ResultFailed,
                    };
                }
                if matches!(outcome, OperationOutcome::ResultDelivered) {
                    self.cached.lock().await.insert(name.clone());
                }
            }
            return Ok((format!("{RESULTS_DIRECTORY}/{name}"), outcome));
        }
        let output = client
            .deliver_result(data.to_vec(), deadline, context.cancellation())
            .await?;
        let path = client.result_path(output.operation_id);
        Ok((path, output.outcome))
    }

    /// # Errors
    /// Returns a transport error if the lease cannot confirm the operation.
    pub async fn job(
        &self,
        request: patina_execution::jobs::JobRequest,
        deadline: Instant,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<OperationOutcome, ClientError> {
        let (client, _) = self
            .client
            .ok_or(ClientError::BeforeOperation(WireError::State))?;
        let mut client = client.lock().await;
        client.use_run_operation_ids();
        let budget = if matches!(
            request,
            patina_execution::jobs::JobRequest::Poll { wait_ms: 1.., .. }
        ) {
            2048
        } else {
            PAGE_BYTES
        };
        Ok(client
            .execute_bounded(Operation::Job(request), deadline, cancel, budget)
            .await?
            .outcome)
    }

    #[must_use]
    pub fn job_deadline(&self) -> Option<Instant> {
        self.client.map(|(_, at)| at)
    }

    /// # Errors
    /// Returns the Bash validation error before dispatch.
    pub fn bash(input: &Value) -> Result<patina_execution::box_tools::Bash, ErrorCode> {
        match operation(BASH, input)? {
            Operation::Bash(bash) => Ok(bash),
            _ => Err(ErrorCode::InvalidCommand),
        }
    }

    /// # Errors
    /// A lost lease prevents fetching the saved stream.
    pub async fn publish_job_stream(
        &self,
        path: &str,
        job: patina_execution::jobs::JobId,
        deadline: Instant,
    ) -> Result<Option<usize>, ClientError> {
        let (Some(durable), Some((client, _))) = (&self.durable, self.client) else {
            return Ok(None);
        };
        let name = path
            .strip_prefix("@results/")
            .ok_or(ClientError::AfterOperation(WireError::State))?;
        let output = client
            .lock()
            .await
            .execute(
                Operation::FetchResult {
                    name: name.to_owned(),
                },
                deadline,
                &tokio_util::sync::CancellationToken::new(),
            )
            .await?;
        let size = output.stdout.len();
        if matches!(output.outcome, OperationOutcome::ResultFetched { .. })
            && !output.truncated
            && durable
                .save_output(name, Bytes::from(output.stdout), Some(job))
                .await
                == PublishResult::Published
        {
            self.cached.lock().await.insert(name.to_owned());
            Ok(Some(size))
        } else {
            Ok(None)
        }
    }

    async fn save_bash_results(
        &self,
        durable: &DurableResults<'_>,
        client: &mut Client,
        deadline: Instant,
        result: &mut ToolResult,
        context: &DispatchContext<'_>,
    ) -> Result<[bool; 2], ClientError> {
        let mut session_limited = [false; 2];
        let ToolResult::Bash { stdout, stderr, .. } = result else {
            return Ok(session_limited);
        };
        for (stream, limited) in [stdout, stderr].into_iter().zip(&mut session_limited) {
            let Some(path) = &stream.saved_path else {
                continue;
            };
            let Some(name) = path.strip_prefix("@results/") else {
                return Err(ClientError::AfterOperation(WireError::State));
            };
            let output = client
                .execute(
                    Operation::FetchResult {
                        name: name.to_owned(),
                    },
                    deadline,
                    context.cancellation(),
                )
                .await?;
            let publication = if matches!(output.outcome, OperationOutcome::ResultFetched { .. }) {
                durable.save(name, Bytes::from(output.stdout)).await
            } else {
                PublishResult::Unavailable
            };
            if publication == PublishResult::Published {
                self.cached.lock().await.insert(name.to_owned());
            }
            *limited = apply_bash_publication(stream, &publication);
        }
        Ok(session_limited)
    }

    async fn hydrate(
        &self,
        durable: &DurableResults<'_>,
        client: &mut Client,
        deadline: Instant,
        operation: &Operation,
        context: &DispatchContext<'_>,
    ) -> Result<(), ErrorCode> {
        let path = match operation {
            Operation::Read(read) => read.path.as_path(),
            Operation::Grep(grep) => grep.path.as_path(),
            Operation::Glob(glob) => glob.path.as_path(),
            _ => return Ok(()),
        };
        let Ok(suffix) = path.strip_prefix(RESULTS_DIRECTORY) else {
            return Ok(());
        };
        let name = if suffix.as_os_str().is_empty() {
            None
        } else {
            let name = suffix.to_str().ok_or(ErrorCode::NotFound)?;
            if parse_result_filename(name).is_none() {
                return Ok(()); // Previous-release parked results are restored locally.
            }
            Some(name)
        };
        let records = run_results::find(durable.pool, durable.run, durable.session, name)
            .await
            .map_err(|_| ErrorCode::Io)?;
        let FindResult::Found(records) = records else {
            return if name.is_some() {
                Err(ErrorCode::NotFound)
            } else {
                Ok(())
            };
        };
        if records.len() > 256 {
            return Err(ErrorCode::OutputLimit);
        }
        let mut cached = self.cached.lock().await;
        for record in records {
            if cached.contains(&record.name) {
                continue;
            }
            let bytes = durable
                .objects
                .get(&record.object_key)
                .await
                .map_err(|_| ErrorCode::Io)?
                .ok_or(ErrorCode::NotFound)?;
            if usize::try_from(record.size_bytes).ok() != Some(bytes.len())
                || Sha256::digest(&bytes).as_slice() != record.sha256
            {
                return Err(ErrorCode::Io);
            }
            let output = client
                .cache_result(
                    record.name.clone(),
                    bytes.to_vec(),
                    deadline,
                    context.cancellation(),
                )
                .await
                .map_err(|_| ErrorCode::Io)?;
            if !matches!(output.outcome, OperationOutcome::ResultDelivered) {
                return Err(ErrorCode::Io);
            }
            cached.insert(record.name);
        }
        Ok(())
    }
}

impl DurableResults<'_> {
    async fn save(&self, name: &str, data: Bytes) -> PublishResult {
        self.save_output(name, data, None).await
    }

    async fn save_output(
        &self,
        name: &str,
        data: Bytes,
        job: Option<patina_execution::jobs::JobId>,
    ) -> PublishResult {
        let (Some(_), Ok(size_bytes)) = (parse_result_filename(name), i32::try_from(data.len()))
        else {
            return PublishResult::Unavailable;
        };
        let sha256 = Sha256::digest(&data).into();
        let Ok(StageResult::Staged(key)) = run_results::stage_output(
            self.pool,
            self.run,
            self.session,
            name,
            size_bytes,
            &sha256,
            job,
        )
        .await
        else {
            return PublishResult::Unavailable;
        };
        if self.objects.put(&key, data).await.is_err() {
            return PublishResult::Unavailable;
        }
        run_results::publish_output(self.pool, self.run, self.session, name, job)
            .await
            .unwrap_or(PublishResult::Unavailable)
    }
}

impl Dispatcher for BoxTools<'_> {
    fn needs_box(&self, name: &str, input: &Value) -> bool {
        self.pending()
            && !matches!(name, JOB_STATUS | JOB_WAIT | JOB_STOP)
            && self.permits(name, input)
    }

    fn permits(&self, name: &str, input: &Value) -> bool {
        matches!(name, JOB_STATUS | JOB_WAIT | JOB_STOP)
            || matches!(name, READ | GREP | GLOB | WRITE | EDIT | BASH)
                && (!self.pending() || operation(name, input).is_ok())
    }

    fn min_output_bytes(&self) -> Option<usize> {
        Some(MIN_PAGE_BYTES)
    }

    async fn dispatch(
        &self,
        name: &str,
        input: &Value,
        context: &DispatchContext<'_>,
    ) -> DispatchOutcome {
        if name == BASH && input["run_in_background"] == true {
            // Only the fenced job path can accept a background start.
            return DispatchOutcome::Rejected;
        }
        let operation = match operation(name, input) {
            Ok(operation) => operation,
            Err(code) => return tool_result(&ToolResult::Error { code }),
        };
        match self.dispatch_box(operation, context, None).await {
            BoxReply::Complete(outcome) => outcome,
            BoxReply::Promoted { .. } => DispatchOutcome::Uncertain,
        }
    }
}

pub enum BoxReply {
    Complete(DispatchOutcome),
    Promoted {
        status: patina_execution::jobs::JobStatus,
        cursor: patina_execution::jobs::JobCursor,
        stdout: patina_execution::jobs::JobStream,
        stderr: patina_execution::jobs::JobStream,
    },
}

impl BoxTools<'_> {
    pub async fn foreground(
        &self,
        input: &Value,
        context: &DispatchContext<'_>,
        until: Instant,
    ) -> BoxReply {
        let Some(id) = context.tool_call_id() else {
            return BoxReply::Complete(DispatchOutcome::Rejected);
        };
        let bash = match Self::bash(input) {
            Ok(bash) if bash.timeout_ms.is_none() && input["run_in_background"] != true => bash,
            Ok(_) => return BoxReply::Complete(DispatchOutcome::Rejected),
            Err(code) => return BoxReply::Complete(tool_result(&ToolResult::Error { code })),
        };
        self.dispatch_box(
            Operation::BashOrJob {
                id: patina_execution::jobs::JobId(id),
                bash,
                wait_ms: patina_execution::box_tools::BASH_DEFAULT_TIMEOUT_MS,
            },
            context,
            Some(until),
        )
        .await
    }

    async fn dispatch_box(
        &self,
        mut operation: Operation,
        context: &DispatchContext<'_>,
        until: Option<Instant>,
    ) -> BoxReply {
        let Some((client, deadline)) = self.client else {
            return BoxReply::Complete(DispatchOutcome::Rejected);
        };
        let mut client = client.lock().await;
        if self.run_results {
            client.use_run_operation_ids();
        }
        if let Some(durable) = &self.durable {
            if let Operation::Glob(glob) = &mut operation
                && glob.path.as_path() == std::path::Path::new(".")
                && let Some(pattern) = glob.pattern.strip_prefix("@results/")
            {
                let Ok(path) = WorkspacePath::try_from(RESULTS_DIRECTORY.to_owned()) else {
                    return BoxReply::Complete(tool_result(&ToolResult::Error {
                        code: ErrorCode::InvalidPath,
                    }));
                };
                glob.path = path;
                glob.pattern = pattern.to_owned();
            }
            if let Err(code) = self
                .hydrate(durable, &mut client, deadline, &operation, context)
                .await
            {
                return BoxReply::Complete(tool_result(&ToolResult::Error { code }));
            }
        }
        if !context.mark_sent() {
            return BoxReply::Complete(DispatchOutcome::Rejected);
        }
        let outcome = match client
            .execute_bounded(
                operation,
                until.unwrap_or(deadline).min(deadline),
                context.cancellation(),
                context.output_limit().min(PAGE_BYTES),
            )
            .await
        {
            Ok(output) => match output.outcome {
                OperationOutcome::Mutation {
                    result:
                        ToolResult::JobOutput {
                            status,
                            cursor,
                            stdout,
                            stderr,
                        },
                } => {
                    return BoxReply::Promoted {
                        status,
                        cursor,
                        stdout,
                        stderr,
                    };
                }
                OperationOutcome::ReadOnly { mut result }
                | OperationOutcome::Mutation { mut result } => {
                    if self.requires_objects
                        && let ToolResult::Bash { stdout, stderr, .. } = &mut result
                    {
                        apply_bash_publication(stdout, &PublishResult::Unavailable);
                        apply_bash_publication(stderr, &PublishResult::Unavailable);
                    }
                    let limited = if let Some(durable) = &self.durable {
                        match self
                            .save_bash_results(durable, &mut client, deadline, &mut result, context)
                            .await
                        {
                            Ok(limited) => limited,
                            Err(_) => return BoxReply::Complete(DispatchOutcome::Uncertain),
                        }
                    } else {
                        [false; 2]
                    };
                    tool_result_with_limit(&result, limited)
                }
                OperationOutcome::OutputLimit => failure("output_limit"),
                OperationOutcome::TimedOut => failure("timed_out"),
                OperationOutcome::Cancelled => failure("cancelled"),
                _ => failure("sandbox_failure"),
            },
            Err(ClientError::UnknownOutcome { .. }) => DispatchOutcome::Uncertain,
            Err(ClientError::Cancelled) => DispatchOutcome::Rejected,
            Err(ClientError::Deadline) => failure("timed_out"),
            Err(_) => failure("sandbox_failure"),
        };
        BoxReply::Complete(outcome)
    }
}

fn apply_bash_publication(stream: &mut BashStream, publication: &PublishResult) -> bool {
    if matches!(publication, PublishResult::Published) {
        return false;
    }
    if let Some(path) = stream.saved_path.take() {
        let capped = format!(" bytes are saved in {path}; the rest was not kept. ...]\n");
        let full = format!(" Full output: {path}; read it with Read or Grep. ...]\n");
        stream.preview = stream
            .preview
            .split_inclusive('\n')
            .map(|line| {
                if let Some((omitted, location)) = line.split_once(" bytes omitted.")
                    && omitted
                        .strip_prefix("[... ")
                        .is_some_and(|size| size.parse::<u64>().is_ok())
                    && (location == full
                        || location
                            .strip_prefix(" The first ")
                            .and_then(|text| text.strip_suffix(&capped))
                            .is_some_and(|size| size.parse::<u64>().is_ok()))
                {
                    return format!("{omitted} bytes omitted. ...]\n").into();
                }
                std::borrow::Cow::Borrowed(line)
            })
            .collect();
    }
    matches!(publication, PublishResult::SessionLimit)
}

fn operation(name: &str, input: &Value) -> Result<Operation, ErrorCode> {
    let path_key = if name == BASH { "cwd" } else { "path" };
    if let Some(Value::String(path)) = input.get(path_key) {
        WorkspacePath::try_from(path.clone()).map_err(|_| ErrorCode::InvalidPath)?;
    }
    let operation = match name {
        READ => serde_json::from_value(input.clone()).map(Operation::Read),
        GREP => serde_json::from_value(input.clone()).map(Operation::Grep),
        GLOB => serde_json::from_value(input.clone()).map(Operation::Glob),
        WRITE => serde_json::from_value(input.clone()).map(Operation::Write),
        EDIT => serde_json::from_value(input.clone()).map(Operation::Edit),
        BASH => {
            let mut args = input.clone();
            if let Some(args) = args.as_object_mut() {
                args.remove("run_in_background");
            }
            serde_json::from_value(args).map(Operation::Bash)
        }
        _ => return Err(ErrorCode::InvalidPattern),
    }
    .map_err(|_| ErrorCode::InvalidRange)?;
    match &operation {
        Operation::Write(input) => {
            validate_write_path(&input.path)?;
            input.validate()?;
        }
        Operation::Edit(input) => {
            validate_write_path(&input.path)?;
            input.validate()?;
        }
        Operation::Bash(input) => input.validate()?,
        _ => {}
    }
    Ok(operation)
}

fn validate_write_path(path: &WorkspacePath) -> Result<(), ErrorCode> {
    if path.as_path().starts_with(patina_execution::skill::ALIAS)
        || path.as_path().starts_with(RESULTS_DIRECTORY)
    {
        return Err(ErrorCode::InvalidPath);
    }
    Ok(())
}

fn tool_result(result: &ToolResult) -> DispatchOutcome {
    tool_result_with_limit(result, [false; 2])
}

fn tool_result_with_limit(result: &ToolResult, limited: [bool; 2]) -> DispatchOutcome {
    if let ToolResult::Error { code } = result {
        let message = match code {
            ErrorCode::InvalidPath => {
                "Use a relative workspace path without parent components or symlinks."
            }
            ErrorCode::NotFound => "The workspace path does not exist.",
            ErrorCode::NotDirectory => "Use an existing workspace directory for cwd.",
            ErrorCode::UnsupportedFile | ErrorCode::NotRegularFile => {
                "Use a regular file with no other hard links."
            }
            ErrorCode::NotText => "The file is binary or contains invalid UTF-8.",
            ErrorCode::InvalidPattern => "Correct the regular expression or workspace glob.",
            ErrorCode::InvalidCursor => {
                "Start again without a cursor, then use the cursor from that result."
            }
            ErrorCode::InvalidRange => {
                "Use a valid line range, or pass a cursor without a start line."
            }
            ErrorCode::Exists => "Read the existing file and pass its revision to replace it.",
            ErrorCode::StaleRevision => "Read the file again and use its current revision.",
            ErrorCode::EmptySearch => "Pass a nonempty old_string.",
            ErrorCode::NoMatch => "Read the file and copy the exact text, including line endings.",
            ErrorCode::MultipleMatches => {
                "Include more surrounding text, or set replace_all to change every match."
            }
            ErrorCode::InvalidCommand => "Pass a command of at most 16 KiB without NUL bytes.",
            ErrorCode::InvalidTimeout => "Pass a positive timeout in milliseconds.",
            ErrorCode::TooLarge => {
                "Keep Write text or combined Edit input within 32 KiB and existing or edited files within 32 MiB."
            }
            ErrorCode::ScanLimit => {
                "The input exceeds the scan limit. Use a narrower path where supported."
            }
            ErrorCode::OutputLimit => "The result exceeds the available output budget.",
            ErrorCode::Io => "The runner could not access the workspace data.",
        };
        return DispatchOutcome::Failed(ToolOutput::text(
            json!({"tool": "error", "code": code, "message": message}).to_string(),
            None,
        ));
    }
    let Ok(mut model) = serde_json::to_value(result) else {
        return failure("sandbox_failure");
    };
    for (stream, limited) in ["stdout", "stderr"].into_iter().zip(limited) {
        if limited {
            model[stream]["note"] = json!("Full output not kept. Session limit.");
        }
    }
    let model = model.to_string();
    if let ToolResult::Bash {
        status,
        exit_code,
        signal,
        duration_ms,
        stdout,
        stderr,
        ..
    } = result
    {
        let mut summary = json!({
            "status": status,
            "duration_ms": duration_ms,
            "stdout": {"observed_bytes": stdout.observed_bytes, "stored_bytes": stdout.stored_bytes},
            "stderr": {"observed_bytes": stderr.observed_bytes, "stored_bytes": stderr.stored_bytes},
        });
        if let Some(code) = exit_code {
            summary["exit_code"] = json!(code);
        }
        if let Some(signal) = signal {
            summary["signal"] = json!(signal);
        }
        let output = ToolOutput::text(model, Some(summary.to_string()));
        return if *status == BashStatus::Exited && *exit_code == Some(0) {
            DispatchOutcome::Succeeded(output)
        } else {
            DispatchOutcome::Failed(output)
        };
    }
    DispatchOutcome::Succeeded(ToolOutput::text(model, None))
}

fn failure(code: &str) -> DispatchOutcome {
    DispatchOutcome::Failed(ToolOutput::text(
        json!({"tool": "error", "code": code}).to_string(),
        None,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use patina_execution::box_tools::{BASH_COMMAND_BYTES, MUTATION_TEXT_BYTES};

    #[test]
    fn bash_preview_refers_only_to_published_results() {
        let path = "@results/output.stdout";
        for location in [
            format!("Full output: {path}; read it with Read or Grep."),
            format!("The first 35 bytes are saved in {path}; the rest was not kept."),
        ] {
            for publication in [
                PublishResult::Published,
                PublishResult::SessionLimit,
                PublishResult::Unavailable,
            ] {
                let published = publication == PublishResult::Published;
                let limited = publication == PublishResult::SessionLimit;
                let mut stream = BashStream {
                    preview: format!("head\n[... 50 bytes omitted. {location} ...]\ntail"),
                    preview_truncated: true,
                    saved_path: Some(path.into()),
                    ..BashStream::default()
                };
                assert_eq!(apply_bash_publication(&mut stream, &publication), limited);
                if published {
                    assert_eq!(stream.saved_path.as_deref(), Some(path));
                    assert!(stream.preview.contains(&location));
                } else {
                    assert_eq!(stream.saved_path, None);
                    assert_eq!(stream.preview, "head\n[... 50 bytes omitted. ...]\ntail");
                }
            }
        }
    }

    #[test]
    fn session_limit_preserves_bash_preview_without_saved_path() {
        let result = ToolResult::Bash {
            promotion_error: None,
            status: BashStatus::Exited,
            exit_code: Some(0),
            signal: None,
            duration_ms: 1,
            stdout: BashStream {
                preview: "head\n…\ntail".into(),
                preview_truncated: true,
                ..BashStream::default()
            },
            stderr: BashStream::default(),
        };
        let DispatchOutcome::Succeeded(output) = tool_result_with_limit(&result, [true, false])
        else {
            panic!("expected successful Bash preview");
        };
        let preview: Value = serde_json::from_str(&output.model).unwrap();
        assert_eq!(preview["stdout"]["preview"], "head\n…\ntail");
        assert!(preview["stdout"].get("saved_path").is_none());
        assert_eq!(
            preview["stdout"]["note"],
            "Full output not kept. Session limit."
        );
        assert!(preview["stderr"].get("note").is_none());
    }

    #[test]
    fn box_mutation_inputs_reject_oversize_before_dispatch() {
        let size = MUTATION_TEXT_BYTES / 2 + 1;
        let write = json!({"path": "file", "text": "é".repeat(size)});
        assert!(matches!(operation(WRITE, &write), Err(ErrorCode::TooLarge)));
        let edit = json!({
            "path": "file",
            "old_string": "a".repeat(size),
            "new_string": "b".repeat(size),
            "expected_revision": "opaque",
        });
        assert!(matches!(operation(EDIT, &edit), Err(ErrorCode::TooLarge)));
    }

    #[test]
    fn bash_is_a_mutation_and_validates_inputs() {
        let full = patina_tools::box_tools::catalog().unwrap();
        let bash = full.get(BASH).unwrap();
        assert!(bash.mutates());
        assert!(bash.accepts(&json!({"command": "pwd", "cwd": "src", "timeout_ms": 1000})));
        assert!(!bash.accepts(&json!({"command": "pwd", "timeout_ms": 0})));
        assert!(matches!(
            operation(BASH, &json!({"command":"pwd","cwd":"../outside"})),
            Err(ErrorCode::InvalidPath)
        ));
        assert!(matches!(
            operation(
                BASH,
                &json!({"command":"é".repeat(BASH_COMMAND_BYTES / 2 + 1)})
            ),
            Err(ErrorCode::InvalidCommand)
        ));
    }

    #[test]
    fn bash_completion_summarizes_counts_without_stream_content() {
        let DispatchOutcome::Failed(output) = tool_result(&ToolResult::Bash {
            promotion_error: None,
            status: BashStatus::Signalled,
            exit_code: None,
            signal: Some(15),
            duration_ms: 42,
            stdout: BashStream {
                preview: "private stdout".to_owned(),
                stored_bytes: 14,
                observed_bytes: 20,
                ..BashStream::default()
            },
            stderr: BashStream {
                preview: "private stderr".to_owned(),
                stored_bytes: 14,
                observed_bytes: 14,
                ..BashStream::default()
            },
        }) else {
            panic!("expected failed tool result");
        };
        let model: Value = serde_json::from_str(&output.model).unwrap();
        assert_eq!(model["stdout"]["preview"], "private stdout");
        assert_eq!(model["stderr"]["preview"], "private stderr");
        let full = patina_tools::box_tools::catalog().unwrap();
        let summary = full
            .get(BASH)
            .unwrap()
            .budget()
            .event_text(&output.public_summary.unwrap());
        assert_eq!(
            serde_json::from_str::<Value>(&summary).unwrap(),
            json!({
                "status": "signalled", "signal": 15, "duration_ms": 42,
                "stdout": {"observed_bytes":20, "stored_bytes":14},
                "stderr": {"observed_bytes":14, "stored_bytes":14}
            })
        );
    }
}
