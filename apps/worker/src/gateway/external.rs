use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use chrono::{DateTime, Utc};
use patina_contracts::v1::McpToolSelection;
use patina_execution::MAX_RUN_RESULT_BYTES;
use patina_store::{
    execution::RunFence,
    gateway::{
        catalog::Ceiling,
        credential::{self, Credential},
        external::{self, LiveCredential, LiveExternalServer},
    },
};
use patina_tools::{
    DispatchContext, DispatchOutcome, ParkedCall,
    mcp::{self, CallRound, DiscoveredTool, GatewayError, Session},
};
use serde_json::Value;
use sqlx::PgPool;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, sleep_until, timeout_at},
};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{Gateways, close, fit_result, gateway_failure, tasks::Connect};

mod cache;
mod discovery;
mod inputs;
mod writes;

pub(crate) use cache::ToolLists;

const WORKER_DISCOVERIES: usize = 16;

pub(crate) struct DiscoverySlots(Semaphore);

impl Default for DiscoverySlots {
    fn default() -> Self {
        Self(Semaphore::new(WORKER_DISCOVERIES))
    }
}

enum Reply {
    Text(String),
    Round(CallRound),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ToolKind {
    Call,
    ListResources,
    ReadResource,
    /// A tool not marked read-only, sent only with the end user's approval.
    Write,
}

struct ExternalTool {
    server: Uuid,
    server_name: String,
    connection: Option<Uuid>,
    generation: Option<i32>,
    url: String,
    original_name: String,
    kind: ToolKind,
    definition: DiscoveredTool,
}

/// The tools of the external MCP servers a run selected, discovered for this attempt.
pub(crate) struct ExternalTools<'a> {
    pool: &'a PgPool,
    run: RunFence,
    deadline: Option<Instant>,
    timeout: Duration,
    limits: HashMap<Uuid, Arc<ExternalLimit>>,
    tools: HashMap<String, ExternalTool>,
    lists: Arc<ToolLists>,
    unavailable: BTreeMap<String, &'static str>,
    failures: Mutex<HashMap<Uuid, Failures>>,
    attached: Vec<String>,
    /// A 429 answers one caller's bearer, so its cooldown stays with this run.
    cooldowns: Mutex<HashMap<Uuid, Instant>>,
    connect: Connect,
}

#[derive(Default)]
struct Failures {
    count: u8,
    until: Option<Instant>,
}

impl Failures {
    fn cooling(&self) -> bool {
        self.until.is_some_and(|until| until > Instant::now())
    }

    fn record(&mut self, success: bool) {
        if self.cooling() {
            return;
        }
        if success {
            self.count = 0;
        } else {
            self.count += 1;
            if self.count == 3 {
                self.count = 0;
                self.until = Some(Instant::now() + Duration::from_secs(30));
            }
        }
    }
}

/// One worker's cap on concurrent requests to an external server, shared by every run and
/// resized in place when the operator changes it so no request escapes the current size.
pub(crate) struct ExternalLimit {
    permits: Arc<Semaphore>,
    state: Mutex<LimitState>,
}

struct LimitState {
    size: usize,
    /// Permits still out under an old, larger size; each is retired when it comes back.
    debt: usize,
}

impl ExternalLimit {
    fn new(size: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(size)),
            state: Mutex::new(LimitState { size, debt: 0 }),
        }
    }

    fn resize(&self, size: usize) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if size > state.size {
            let grow = size - state.size;
            let repaid = grow.min(state.debt);
            state.debt -= repaid;
            self.permits.add_permits(grow - repaid);
        } else if size < state.size {
            let shrink = state.size - size;
            let forgotten = self.permits.forget_permits(shrink);
            state.debt += shrink - forgotten;
        }
        state.size = size;
    }

    pub(super) async fn acquire(
        &self,
        deadline: Instant,
    ) -> Result<OwnedSemaphorePermit, GatewayError> {
        loop {
            let permit = timeout_at(deadline, Arc::clone(&self.permits).acquire_owned())
                .await
                .map_err(|_| GatewayError::Transport)?
                .map_err(|_| GatewayError::Transport)?;
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.debt == 0 {
                return Ok(permit);
            }
            state.debt -= 1;
            permit.forget();
        }
    }
}

fn limit_size(server: &LiveExternalServer) -> usize {
    concurrent_calls(server.max_concurrent_calls)
}

pub(super) fn concurrent_calls(max: i16) -> usize {
    usize::try_from(max).unwrap_or(1).max(1)
}

/// The earlier of `deadline` and the moment the credential expires.
fn credential_deadline(expires_at: Option<DateTime<Utc>>, deadline: Instant) -> Instant {
    expires_at.map_or(deadline, |expires| {
        let left = (expires - Utc::now()).to_std().unwrap_or_default();
        deadline.min(Instant::now() + left)
    })
}

impl Gateways {
    pub(super) fn external_limit(&self, server: Uuid, size: usize) -> Arc<ExternalLimit> {
        let limit = Arc::clone(
            self.external
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(server)
                .or_insert_with(|| Arc::new(ExternalLimit::new(size))),
        );
        limit.resize(size);
        limit
    }
}

pub(crate) fn connection(server: &LiveExternalServer) -> Option<Uuid> {
    match &server.credential {
        LiveCredential::Connection(id) => Some(*id),
        LiveCredential::None
        | LiveCredential::Bearer { .. }
        | LiveCredential::SecretHeaders { .. } => None,
    }
}

pub(crate) fn permits(server: &LiveExternalServer, name: &str, write: bool) -> bool {
    server.connected
        && (!write || server.writes)
        && ceiling_allows(&server.tool_ceiling, name)
        && selection_allows(&server.tool_policy, name)
        && !server.blocked.iter().any(|blocked| blocked == name)
}

fn ceiling_allows(ceiling: &Ceiling, name: &str) -> bool {
    match ceiling {
        Ceiling::All => true,
        Ceiling::Allowlist { tools } => tools.iter().any(|tool| tool == name),
    }
}

fn selection_allows(selection: &McpToolSelection, name: &str) -> bool {
    match selection {
        McpToolSelection::All => true,
        McpToolSelection::Allowlist { tools } => tools.iter().any(|tool| tool == name),
    }
}

impl ExternalTools<'_> {
    pub(crate) fn unavailable_servers(&self) -> BTreeMap<String, &'static str> {
        let mut unavailable = self.unavailable.clone();
        let failures = self.failures.lock().unwrap_or_else(PoisonError::into_inner);
        for tool in self.tools.values() {
            if failures.get(&tool.server).is_some_and(Failures::cooling) {
                unavailable
                    .entry(tool.server_name.clone())
                    .or_insert("cooldown");
            }
        }
        unavailable
    }

    fn cooling(&self, server: Uuid) -> bool {
        self.failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&server)
            .is_some_and(Failures::cooling)
    }

    fn record(&self, server: Uuid, error: Option<&GatewayError>) {
        if let Some(GatewayError::RateLimited(Some(retry))) = error {
            self.cool_down(server, *retry);
        }
        if !matches!(error, Some(GatewayError::Policy | GatewayError::Signing)) {
            self.failures
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(server)
                .or_default()
                .record(error.is_none());
        }
    }

    pub(crate) fn permits(&self, name: &str) -> bool {
        self.tools.contains_key(name)
    }

    pub(crate) async fn dispatch(
        &self,
        name: &str,
        input: &Value,
        context: &DispatchContext<'_>,
        workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
    ) -> DispatchOutcome {
        let Some(tool) = self.tools.get(name) else {
            return DispatchOutcome::Rejected;
        };
        let Some(limit) = self.limits.get(&tool.server) else {
            return DispatchOutcome::Rejected;
        };
        if self.cooling(tool.server) {
            return gateway_failure(&GatewayError::RateLimited(None));
        }
        if tool.kind == ToolKind::Write {
            return self
                .dispatch_write(tool, input, context, workspace, limit, None)
                .await;
        }
        let deadline = crate::gateway::call_deadline(self.deadline, self.timeout);
        let call = async {
            let slot = self.acquire(tool.server, limit, deadline).await?;
            // Each round is held to the tool timeout; the end user's answers may take longer.
            timeout_at(
                self.deadline.unwrap_or(deadline),
                self.call(tool, input, context, workspace.is_some(), limit, slot),
            )
            .await
            .map_err(|_| GatewayError::Transport)?
        };
        let result = tokio::select! {
            biased;
            () = context.cancellation().cancelled() => return DispatchOutcome::Rejected,
            result = Box::pin(call) => result,
        };
        self.record(tool.server, result.as_ref().err());
        match result {
            Ok(Called::Text(model)) => fit_result(model, context, workspace).await,
            Ok(Called::Parked(parked)) => DispatchOutcome::Parked(parked),
            Err(error) => gateway_failure(&error),
        }
    }

    /// The model's view of what a parked call's task produced, as `resume` stored it.
    pub(crate) async fn resumed(
        &self,
        name: &str,
        outcome: &str,
        operation: Option<Uuid>,
        context: &DispatchContext<'_>,
        workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
    ) -> DispatchOutcome {
        use super::tasks::TaskOutcome;

        let Some(tool) = self.tools.get(name) else {
            return DispatchOutcome::Rejected;
        };
        let write_op = match (tool.kind == ToolKind::Write, operation) {
            (false, Some(_)) => return DispatchOutcome::Rejected,
            (true, None) => return DispatchOutcome::Uncertain,
            (false, None) => None,
            (true, Some(op)) => Some(op),
        };
        let parsed = serde_json::from_str::<TaskOutcome>(outcome);
        let result = match (write_op, parsed) {
            (None, Ok(TaskOutcome::Completed { result })) => result,
            (None, Ok(TaskOutcome::Failed { message } | TaskOutcome::Ended { message })) => {
                return DispatchOutcome::RejectedWithMessage(message);
            }
            (None, Err(_)) => return gateway_failure(&GatewayError::Protocol),
            (Some(op), Ok(TaskOutcome::Completed { result })) => {
                let ok = result.is_error != Some(true);
                if !self.settle_task_write(op, ok).await {
                    return DispatchOutcome::Uncertain;
                }
                result
            }
            (Some(op), Ok(TaskOutcome::Failed { message })) => {
                if self.settle_task_write(op, false).await {
                    return DispatchOutcome::RejectedWithMessage(message);
                }
                return DispatchOutcome::Uncertain;
            }
            (Some(_), Ok(TaskOutcome::Ended { .. }) | Err(_)) => {
                return DispatchOutcome::Uncertain;
            }
        };
        let rendered =
            mcp::render_result(result, tool.definition.output_schema.as_ref()).and_then(|text| {
                if workspace.is_none() && text.len() > mcp::MODEL_BYTES.min(context.output_limit())
                {
                    Err(GatewayError::Limit)
                } else {
                    Ok(text)
                }
            });
        match rendered {
            Ok(model) => fit_result(model, context, workspace).await,
            Err(error) => gateway_failure(&error),
        }
    }

    async fn settle_task_write(&self, operation: Uuid, succeeded: bool) -> bool {
        matches!(
            patina_store::gateway::writes::settle(self.pool, self.run, operation, succeeded).await,
            Ok(true)
        )
    }

    async fn acquire(
        &self,
        server: Uuid,
        limit: &ExternalLimit,
        deadline: Instant,
    ) -> Result<OwnedSemaphorePermit, GatewayError> {
        let cooldown = self
            .cooldowns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&server)
            .copied();
        if let Some(cooldown) = cooldown {
            if cooldown >= deadline {
                return Err(GatewayError::RateLimited(None));
            }
            sleep_until(cooldown).await;
        }
        let slot = limit.acquire(deadline).await?;
        if self.cooling(server) {
            return Err(GatewayError::RateLimited(None));
        }
        Ok(slot)
    }

    fn cool_down(&self, server: Uuid, retry: Duration) {
        let until = Instant::now() + retry.min(Duration::from_hours(24 * 365));
        let mut cooldowns = self
            .cooldowns
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let cooldown = cooldowns.entry(server).or_insert(until);
        *cooldown = (*cooldown).max(until);
    }

    /// The run's live view of the server and its current credential, refused unless the tool
    /// may still be called at the address it was discovered at.
    async fn authorize(
        &self,
        tool: &ExternalTool,
    ) -> Result<(LiveExternalServer, Credential), GatewayError> {
        let server = self.allowed(tool).await?;
        let credential =
            credential::resolve(self.pool, self.run.application_id, &server.credential)
                .await
                .map_err(|_| GatewayError::Identity)?;
        Ok((server, credential))
    }

    /// The run's live view of the server, refused unless the tool may still be called at the
    /// address it was discovered at. It resolves no credential, so checking again after a
    /// handshake never refreshes a token the open session does not use.
    async fn allowed(&self, tool: &ExternalTool) -> Result<LiveExternalServer, GatewayError> {
        let server = external::live_servers(self.pool, self.run, Some(tool.server))
            .await
            .map_err(|_| GatewayError::Identity)?
            .pop()
            .ok_or(GatewayError::Policy)?;
        if server.url != tool.url
            || server.name != tool.server_name
            || server.grant_generation != tool.generation
            || connection(&server) != tool.connection
            || !permits(&server, &tool.original_name, tool.kind == ToolKind::Write)
        {
            return Err(GatewayError::Policy);
        }
        Ok(server)
    }

    async fn start_round(
        session: &mut Session,
        tool: &ExternalTool,
        input: &Value,
        limit: usize,
        response_limit: usize,
    ) -> Result<Reply, GatewayError> {
        match tool.kind {
            ToolKind::ListResources => {
                let catalog = session.list_resources().await?;
                let rendered =
                    serde_json::to_string(&catalog).map_err(|_| GatewayError::Protocol)?;
                if rendered.len() > limit {
                    Err(GatewayError::Limit)
                } else {
                    Ok(Reply::Text(rendered))
                }
            }
            ToolKind::ReadResource => {
                let uri = input["uri"].as_str().ok_or(GatewayError::Policy)?;
                session.read_resource(uri, limit).await.map(Reply::Text)
            }
            ToolKind::Call | ToolKind::Write => session
                .call_round(
                    &tool.original_name,
                    input,
                    Value::Null,
                    response_limit,
                    None,
                )
                .await
                .map(Reply::Round),
        }
    }

    /// Authorizes before connecting and again just before sending, because the handshake can
    /// outlast the run, the credential, or the operator's policy.
    async fn call(
        &self,
        tool: &ExternalTool,
        input: &Value,
        context: &DispatchContext<'_>,
        boxed: bool,
        limit: &ExternalLimit,
        slot: OwnedSemaphorePermit,
    ) -> Result<Called, GatewayError> {
        let (server, credential) = self.authorize(tool).await?;
        limit.resize(limit_size(&server));
        let expires = credential_deadline(credential.expires_at, Instant::now() + self.timeout);
        let mut session = (self.connect)(&server.url, credential.as_session_auth()).await?;
        self.lists
            .watch(&session, self.run.application_id, tool.server);
        session.hold_until_closed(slot);
        if server.asks {
            session.answer_elicitation();
        }
        // An approved write keeps its own path.
        let tasks = tool.kind == ToolKind::Call;
        if tasks {
            session.enable_tasks();
        }
        let updates = session.progress();
        let response_limit = if boxed {
            MAX_RUN_RESULT_BYTES + mcp::RESULT_BYTES
        } else {
            mcp::RESULT_BYTES
        };
        let first = timeout_at(expires, async {
            session.initialize().await?;
            // The token was read between these two views, so equal generations prove it
            // belongs to the grant the rounds of this call are pinned to.
            if self.allowed(tool).await?.grant_generation != server.grant_generation {
                return Err(GatewayError::Policy);
            }
            if !context.mark_sent() {
                return Err(GatewayError::Transport);
            }
            let limit = if boxed {
                MAX_RUN_RESULT_BYTES + mcp::RESULT_BYTES
            } else {
                context.output_limit()
            };
            let call = Self::start_round(&mut session, tool, input, limit, response_limit);
            super::progress::report(
                self.pool,
                self.run,
                context.tool_call_id(),
                updates,
                timeout_at(expires, call),
            )
            .await
            .map_err(|_| GatewayError::Transport)?
        })
        .await
        .map_err(|_| GatewayError::Transport)
        .flatten();
        finish(session, tool.server).await;
        let result = match first? {
            Reply::Text(text) => return Ok(Called::Text(text)),
            Reply::Round(CallRound::Complete(result)) => result,
            Reply::Round(CallRound::Task(task)) if tasks => {
                return Ok(Called::parked(&server, None, task));
            }
            Reply::Round(CallRound::Task(_)) => return Err(GatewayError::Protocol),
            Reply::Round(response @ CallRound::InputRequired(_)) => {
                let (round, response) = self
                    .advance(
                        tool,
                        input,
                        (context.tool_call_id(), server.grant_generation),
                        response_limit,
                        1,
                        response,
                    )
                    .await?;
                match response {
                    CallRound::Complete(result) => result,
                    CallRound::Task(_) => return Err(GatewayError::Protocol),
                    CallRound::InputRequired(asked) => {
                        return Ok(Called::Parked(Self::ask(
                            tool,
                            server.grant_generation,
                            round,
                            asked,
                            None,
                        )));
                    }
                }
            }
        };
        let rendered = mcp::render_result(result, tool.definition.output_schema.as_ref())?;
        if !boxed && rendered.len() > mcp::MODEL_BYTES.min(context.output_limit()) {
            return Err(GatewayError::Limit);
        }
        Ok(Called::Text(rendered))
    }
}

enum Called {
    Text(String),
    Parked(Box<ParkedCall>),
}

impl Called {
    fn parked(server: &LiveExternalServer, operation_id: Option<Uuid>, task: mcp::Task) -> Self {
        Self::Parked(Box::new(ParkedCall::Task(patina_tools::RemoteTask {
            server_id: server.server_id,
            server_url: server.url.clone(),
            operation_id,
            grant_generation: server.grant_generation,
            ttl: task.ttl_ms.map(Duration::from_millis),
            created_at: task.created_at,
            poll_after: super::tasks::poll_after(task.poll_interval_ms),
            task_id: Zeroizing::new(task.task_id),
        })))
    }
}

async fn finish(session: Session, server: Uuid) {
    let logged = session.logged();
    if !logged.is_empty() {
        tracing::info!(
            server = %server,
            levels = ?logged,
            "an external MCP server sent log messages; only their counts are kept"
        );
    }
    close(session).await;
}

#[cfg(test)]
mod tests;
