// file-length-exemption: Gateway preparation and dispatch share the pinned tools and per-application concurrency limit.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use patina_contracts::{ApplicationId, v1::FailureCode};
use patina_execution::{
    ClientError, MAX_RESULT_BYTES, MAX_RUN_RESULT_BYTES, OperationOutcome, RESULTS_DIRECTORY,
};
use patina_store::{
    execution::RunFence,
    gateway::{
        self,
        catalog::{self, Effect, PinOutcome},
    },
    workflows::ReportProblemOutcome,
};
use patina_tools::{
    Catalog, DispatchContext, DispatchOutcome, Dispatcher, ToolOutput,
    mcp::{
        self, DiscoveredTool, GatewayError, Session,
        user_catalog::{CatalogCache, CatalogScope},
    },
};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::{
    sync::Semaphore,
    time::{Instant, sleep_until, timeout_at},
};
use uuid::Uuid;

use crate::agent::{RunError, failure};

pub(crate) mod external;
pub(crate) mod platform;
pub(crate) mod progress;
pub(crate) mod tasks;
mod writes;

pub(crate) use external::ExternalTools;

#[derive(Default)]
pub(crate) struct Gateways {
    catalogs: Arc<CatalogCache>,
    applications: Mutex<HashMap<ApplicationId, Arc<ServerLimit>>>,
    external: Mutex<HashMap<Uuid, Arc<external::ExternalLimit>>>,
    lists: Arc<external::ToolLists>,
    discoveries: external::DiscoverySlots,
}

struct ServerLimit {
    permits: Semaphore,
    cooldown: Mutex<Instant>,
}

pub(crate) fn call_deadline(run: Option<Instant>, timeout: Duration) -> Instant {
    let end = Instant::now() + timeout;
    run.map_or(end, |at| end.min(at))
}

impl Gateways {
    fn limit(&self, app: ApplicationId) -> Arc<ServerLimit> {
        self.applications
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(app)
            .or_insert_with(|| Arc::new(ServerLimit::new(4)))
            .clone()
    }

    pub(crate) async fn confirmed_tools(
        &self,
        pool: &PgPool,
        run: RunFence,
        grant: &mut gateway::LiveGateway,
        deadline: Option<Instant>,
        timeout: Duration,
    ) -> Result<Vec<BoundTool>, RunError> {
        self.limit(run.application_id)
            .run(
                call_deadline(deadline, timeout),
                confirmed(pool, run, grant, &self.catalogs),
            )
            .await
            .map_err(|e| {
                if matches!(e, GatewayError::CatalogChanged) {
                    contract_changed()
                } else {
                    unavailable()
                }
            })
    }

    pub(crate) async fn prepare<'a>(
        &self,
        pool: &'a PgPool,
        run: RunFence,
        deadline: impl Into<Option<Instant>>,
    ) -> Result<Option<GatewayTools<'a>>, RunError> {
        let deadline = deadline.into();
        let inputs = catalog::inputs(pool, run)
            .await
            .map_err(|_| RunError::Store)?;
        if !inputs.permits_gateway() {
            return Ok(None);
        }
        let mut grant = gateway::live_gateway(pool, run)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        let limit = self.limit(run.application_id);
        let timeout =
            Duration::from_secs(u64::try_from(inputs.timeout_seconds).map_err(|_| unavailable())?);
        let tools = if grant.catalog.is_some() {
            let eligible = self
                .confirmed_tools(pool, run, &mut grant, deadline, timeout)
                .await?;
            user_tools(eligible)?
        } else {
            let pinned = if let Some(tools) = catalog::pinned(pool, run, grant.registration)
                .await
                .map_err(|_| RunError::Store)?
            {
                tools
            } else {
                let tools = catalog::list_tools(pool, run.application_id)
                    .await
                    .map_err(|_| RunError::Store)?
                    .ok_or_else(unavailable)?;
                let names = mcp::model_names(
                    &grant.name,
                    tools
                        .iter()
                        .filter(|tool| tool.present)
                        .map(|tool| tool.original_name.as_str()),
                )
                .map_err(|_| unavailable())?;
                match catalog::pin(pool, run, grant.registration, &names)
                    .await
                    .map_err(|_| RunError::Store)?
                {
                    PinOutcome::Pinned(tools) => tools,
                    PinOutcome::ContractChanged => return Err(contract_changed()),
                    PinOutcome::Unavailable => return Err(unavailable()),
                }
            };
            pinned
                .into_iter()
                .map(|tool| {
                    let name = tool.definition["modelName"]
                        .as_str()
                        .ok_or_else(unavailable)?
                        .to_owned();
                    let definition =
                        serde_json::from_value(tool.definition).map_err(|_| unavailable())?;
                    Ok((
                        name,
                        RemoteTool {
                            user: None,
                            original_name: tool.original_name,
                            effect: tool.effect,
                            definition,
                        },
                    ))
                })
                .collect::<Result<_, RunError>>()?
        };
        let timeout = match inputs.step_timeout_ms {
            Some(ms) => timeout.min(Duration::from_millis(
                u64::try_from(ms).map_err(|_| unavailable())?,
            )),
            None => timeout,
        };
        Ok(Some(GatewayTools {
            catalogs: Arc::clone(&self.catalogs),
            scope: grant.catalog.map(|k| k.scope),
            server: grant.name,
            tenant: grant.tenant_id,
            actor: grant.actor_id,
            registration: grant.registration,
            pool,
            run,
            deadline,
            limit,
            tools,
            timeout,
        }))
    }
}

impl ServerLimit {
    fn new(size: usize) -> Self {
        Self {
            permits: Semaphore::new(size),
            cooldown: Mutex::new(Instant::now()),
        }
    }

    async fn run<T>(
        &self,
        deadline: Instant,
        work: impl Future<Output = Result<T, GatewayError>>,
    ) -> Result<T, GatewayError> {
        timeout_at(deadline, async {
            let _permit = self
                .permits
                .acquire()
                .await
                .map_err(|_| GatewayError::Transport)?;
            loop {
                let now = Instant::now();
                let cooldown = *self.cooldown.lock().unwrap_or_else(PoisonError::into_inner);
                if cooldown >= deadline {
                    return Err(GatewayError::RateLimited(None));
                }
                if cooldown <= now {
                    break;
                }
                sleep_until(cooldown).await;
            }
            let result = work.await;
            if let Err(GatewayError::RateLimited(Some(retry))) = &result {
                let until = Instant::now() + (*retry).min(Duration::from_hours(24 * 365));
                let mut cooldown = self.cooldown.lock().unwrap_or_else(PoisonError::into_inner);
                *cooldown = (*cooldown).max(until);
            }
            result
        })
        .await
        .map_err(|_| GatewayError::Transport)?
    }
}

pub(crate) fn unavailable() -> RunError {
    RunError::Failed(failure(
        FailureCode::ToolGatewayUnavailable,
        "The application tool gateway is unavailable.",
    ))
}

pub(crate) fn contract_changed() -> RunError {
    RunError::Failed(failure(
        FailureCode::ToolContractChanged,
        "The gateway tool contract changed.",
    ))
}

use gateway::user_catalog::{self, BoundTool};

async fn confirmed(
    pool: &PgPool,
    run: RunFence,
    grant: &mut gateway::LiveGateway,
    cache: &CatalogCache,
) -> Result<Vec<BoundTool>, GatewayError> {
    grant.confirm_catalog(cache).await?;
    let tools = user_catalog::eligible(pool, run, grant)
        .await
        .map_err(|_| GatewayError::Policy)?
        .ok_or(GatewayError::Policy)?;
    tracing::debug!(count = tools.len(), "confirmed gateway tools");
    Ok(tools)
}

struct UserTool {
    reference: String,
    source: String,
    connection: String,
    revision: String,
    digest: String,
}

fn user_tools(eligible: Vec<BoundTool>) -> Result<HashMap<String, RemoteTool>, RunError> {
    let mut tools = HashMap::new();
    for BoundTool {
        tool,
        reference,
        digest,
    } in eligible
    {
        let read_only = tool.effect == patina_contracts::v1::GatewayEffect::Read;
        // This name also reaches evidence and intent records. Keep it opaque.
        let name = format!("mcp_user_{}", &reference[..54]);
        let remote = RemoteTool {
            original_name: tool.name,
            user: Some(UserTool {
                reference,
                source: tool.source_id,
                connection: tool.connection_id,
                revision: tool.authorization_revision,
                digest,
            }),
            effect: if read_only {
                Effect::Read
            } else {
                Effect::Write
            },
            definition: DiscoveredTool {
                description: if tool.description.trim().is_empty() {
                    "Application gateway tool".into()
                } else {
                    tool.description
                },
                input_schema: tool.input_schema,
                output_schema: tool.output_schema.map(Value::Object),
                read_only,
            },
        };
        if tools.insert(name, remote).is_some() {
            return Err(contract_changed());
        }
    }
    Ok(tools)
}

struct RemoteTool {
    user: Option<UserTool>,
    original_name: String,
    effect: Effect,
    definition: DiscoveredTool,
}

impl RemoteTool {
    fn identifier(&self) -> &str {
        self.user
            .as_ref()
            .map_or(&self.original_name, |u| &u.reference)
    }
}

pub(crate) struct GatewayTools<'a> {
    catalogs: Arc<CatalogCache>,
    scope: Option<CatalogScope>,
    server: String,
    tenant: String,
    actor: String,
    registration: i64,
    pool: &'a PgPool,
    run: RunFence,
    deadline: Option<Instant>,
    limit: Arc<ServerLimit>,
    timeout: Duration,
    tools: HashMap<String, RemoteTool>,
}

impl GatewayTools<'_> {
    #[cfg(test)]
    pub(crate) fn mixed_effects(pool: &PgPool, run: RunFence) -> GatewayTools<'_> {
        let tools = [
            ("mcp_fixture_write", Effect::Write),
            ("mcp_fixture_read", Effect::Read),
        ]
        .into_iter()
        .map(|(name, effect)| {
            (name.to_owned(), RemoteTool {
                user:None, original_name: name.to_owned(), effect,
                definition: serde_json::from_value(json!({
                    "description":"Access record","inputSchema":{"type":"object"},"readOnly":true
                })).unwrap(),
            })
        })
        .collect();
        GatewayTools {
            catalogs: Arc::default(),
            scope: None,
            server: "fixture".into(),
            tenant: "tenant".into(),
            actor: "actor".into(),
            registration: 1,
            pool,
            run,
            tools,
            deadline: Some(Instant::now()),
            timeout: Duration::ZERO,
            limit: Arc::new(ServerLimit::new(1)),
        }
    }

    pub(crate) fn catalog(&self) -> Result<Catalog, RunError> {
        self.filtered_catalog(false)
    }

    pub(crate) fn read_catalog(&self) -> Result<Catalog, RunError> {
        self.filtered_catalog(true)
    }

    fn filtered_catalog(&self, reads_only: bool) -> Result<Catalog, RunError> {
        let definitions = self
            .tools
            .iter()
            .filter(|(_, tool)| !reads_only || tool.effect == Effect::Read)
            .map(|(name, tool)| {
                if let Some(user) = &tool.user {
                    let scope = self.scope.ok_or(patina_tools::CatalogError::Schema)?;
                    return tool.definition.deferred(
                        name.clone(),
                        tool.effect == Effect::Write,
                        self.run.application_id,
                        mcp::discovery::Source::UserGateway {
                            scope,
                            reference: user.reference.clone(),
                        },
                        &user.source,
                        &tool.original_name,
                    );
                }
                tool.definition.deferred(
                    name.clone(),
                    tool.effect == Effect::Write,
                    self.run.application_id,
                    mcp::discovery::Source::Gateway {
                        registration: self.registration,
                        tenant: self.tenant.clone(),
                        actor: self.actor.clone(),
                    },
                    &self.server,
                    &tool.original_name,
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| unavailable())?;
        Catalog::new(definitions).map_err(|_| unavailable())
    }

    async fn call(
        &self,
        tool: &RemoteTool,
        input: &Value,
        context: &DispatchContext<'_>,
        boxed: bool,
    ) -> Result<String, GatewayError> {
        let mut initial = gateway::live_gateway(self.pool, self.run)
            .await
            .map_err(|_| GatewayError::Identity)?
            .ok_or(GatewayError::Identity)?;
        let mut session = initial.connect(&self.catalogs).await?;
        let (grant, operation) = gateway::authorize_read(
            self.pool,
            self.run,
            tool.identifier(),
            Uuid::now_v7(),
            &initial,
        )
        .await
        .map_err(|_| GatewayError::Identity)?
        .ok_or(GatewayError::Policy)?;
        if initial.authority.grant_generation != grant.authority.grant_generation
            || initial.registration != grant.registration
        {
            return Err(GatewayError::Policy);
        }
        let metadata = self.metadata(&initial, operation, tool);
        if !context.mark_sent() {
            return Err(GatewayError::Transport);
        }
        let result = if context.workflow_schema().is_some() {
            session
                .call_result(
                    &tool.original_name,
                    input,
                    metadata,
                    tool.definition.output_schema.as_ref(),
                    mcp::RESULT_BYTES + context.output_limit(),
                )
                .await
                .and_then(|model| validate_direct_result(model, context))
        } else {
            let transport_limit = if boxed {
                MAX_RUN_RESULT_BYTES + mcp::RESULT_BYTES
            } else {
                mcp::RESULT_BYTES
            };
            session
                .call_result(
                    &tool.original_name,
                    input,
                    metadata,
                    tool.definition.output_schema.as_ref(),
                    transport_limit,
                )
                .await
        };
        close(session).await;
        if grant.catalog.is_some()
            && !gateway::complete_read(self.pool, self.run, operation, result.is_ok())
                .await
                .map_err(|_| GatewayError::Identity)?
        {
            return Err(GatewayError::Identity);
        }
        result
    }

    fn metadata(&self, grant: &gateway::LiveGateway, operation: Uuid, tool: &RemoteTool) -> Value {
        let authority = &grant.authority;
        let mut metadata = json!({
            "applicationId": self.run.application_id.0, "tenantId": grant.tenant_id, "actorId": grant.actor_id,
            "runId": authority.run_id, "attemptId": authority.attempt_id,
            "routerFence": authority.router_fence, "productFence": authority.product_fence,
            "grantGeneration": authority.grant_generation, "operationId": operation,
        });
        if let (Some(user), Some(key)) = (&tool.user, &grant.catalog) {
            metadata["registrationGeneration"] = json!(key.registration);
            match key.scope {
                CatalogScope::Session(id) => metadata["sessionId"] = json!(id),
                CatalogScope::Workflow(id) => metadata["gatewayScopeId"] = json!(id),
            }
            metadata["catalogDigest"] = json!(grant.confirmed_digest());
            metadata["sourceId"] = json!(user.source);
            metadata["connectionId"] = json!(user.connection);
            metadata["authorizationRevision"] = json!(user.revision);
            metadata["definitionDigest"] = json!(user.digest);
            metadata["effect"] = json!(tool.effect);
        }
        if let Some(workflow) = authority.workflow_id {
            metadata["workflowId"] = json!(workflow);
        }
        metadata
    }
}

async fn close(session: Session) {
    let _ = tokio::time::timeout(Duration::from_millis(100), session.close()).await;
}

impl GatewayTools<'_> {
    pub(crate) fn direct_name(&self, contract: &Value) -> Option<&str> {
        self.tools.iter().find_map(|(name, t)| {
            let effect = if t.effect == Effect::Write {
                "write"
            } else {
                "read"
            };
            (contract["sourceId"] == t.user.as_ref()?.source
                && contract["name"] == t.original_name
                && contract["effect"] == effect
                && contract["inputSchema"].as_object() == Some(&t.definition.input_schema))
            .then_some(name.as_str())
        })
    }
    fn permits(&self, name: &str) -> bool {
        self.tools.contains_key(name)
    }

    async fn dispatch(
        &self,
        name: &str,
        input: &Value,
        context: &DispatchContext<'_>,
        workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
    ) -> DispatchOutcome {
        let Some(tool) = self.tools.get(name) else {
            return DispatchOutcome::Rejected;
        };
        if tool.effect == Effect::Write {
            return self
                .dispatch_write(tool, input, context, workspace, None)
                .await;
        }
        let deadline = call_deadline(self.deadline, self.timeout);
        let result = tokio::select! {
            biased;
            () = context.cancellation().cancelled() => return DispatchOutcome::Rejected,
            result = Box::pin(self.limit.run(deadline, self.call(tool, input, context, workspace.is_some()))) => result,
        };
        match result {
            Ok(model) => fit_result(model, context, workspace).await,
            Err(error) => dispatch_failure(&error, context, tool),
        }
    }
}

fn validate_direct_result(
    model: String,
    context: &DispatchContext<'_>,
) -> Result<String, GatewayError> {
    if let Some(schema) = context.workflow_schema() {
        if model.len() > context.output_limit() {
            return Err(GatewayError::Limit);
        }
        patina_runtime::workflow::read_workflow_invocation_output(&model, Some(schema))
            .map_err(|_| GatewayError::Schema)?;
    }
    Ok(model)
}

fn dispatch_failure(
    error: &GatewayError,
    context: &DispatchContext<'_>,
    tool: &RemoteTool,
) -> DispatchOutcome {
    if context.workflow_schema().is_some()
        && !context.was_sent()
        && matches!(
            error,
            GatewayError::Policy | GatewayError::Identity | GatewayError::CatalogChanged
        )
    {
        return DispatchOutcome::Rejected;
    }
    if tool.user.is_some() && !context.was_sent() && matches!(error, GatewayError::Policy) {
        return DispatchOutcome::RejectedWithMessage(crate::agent::UNAVAILABLE.into());
    }
    if context.workflow_schema().is_some()
        && matches!(error, GatewayError::Schema | GatewayError::Limit)
    {
        return DispatchOutcome::InvalidOutput;
    }
    gateway_failure(error)
}

fn gateway_failure(error: &GatewayError) -> DispatchOutcome {
    if matches!(
        error,
        GatewayError::Policy | GatewayError::Signing | GatewayError::CatalogChanged
    ) {
        return DispatchOutcome::RejectedWithMessage(error.to_string());
    }
    DispatchOutcome::Failed(ToolOutput::text(error.to_string(), None))
}

pub(crate) async fn fit_result(
    model: String,
    context: &DispatchContext<'_>,
    workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
) -> DispatchOutcome {
    let limit = mcp::MODEL_BYTES.min(context.output_limit());
    if context.workflow_schema().is_some() || model.len() <= limit {
        return DispatchOutcome::Succeeded(ToolOutput::text(model, None));
    }
    if let Some(workspace) = workspace {
        deliver(workspace, model, context).await
    } else {
        DispatchOutcome::Failed(ToolOutput::text(
            format!(
                "The response exceeds the {limit}-byte limit. A smaller page or narrower request is needed."
            ),
            None,
        ))
    }
}

async fn deliver(
    workspace: &patina_worker::box_tools::BoxTools<'_>,
    result: String,
    context: &DispatchContext<'_>,
) -> DispatchOutcome {
    let size = result.len();
    let limit = mcp::MODEL_BYTES.min(context.output_limit());
    let longest_path = format!("{RESULTS_DIRECTORY}/{}-{}.json", Uuid::nil(), u64::MAX);
    if size > MAX_RESULT_BYTES || result_reference(&longest_path, size, None).len() > limit {
        return delivery_limit(size);
    }
    let preview = serde_json::from_str::<Value>(&result)
        .ok()
        .map(|value| preview(&value, 0));
    match workspace
        .deliver_result(result.into_bytes().into(), context)
        .await
    {
        Ok((path, OperationOutcome::ResultDelivered)) if !context.cancellation().is_cancelled() => {
            let mut model = result_reference(&path, size, preview);
            if model.len() > limit {
                model = result_reference(&path, size, None);
            }
            DispatchOutcome::Succeeded(ToolOutput::text(
                model,
                Some(if workspace.pending() {
                    format!("Gateway result saved ({size} bytes).")
                } else {
                    format!("Gateway result delivered to box ({size} bytes).")
                }),
            ))
        }
        Ok((_, OperationOutcome::OutputLimit)) | Err(ClientError::ResultLimit) => {
            delivery_limit(size)
        }
        Err(ClientError::SessionResultLimit) => {
            let note = "Full output not kept. Session limit.";
            let model = preview
                .map(|preview| json!({"message": note, "preview": preview}).to_string())
                .filter(|model| model.len() <= limit)
                .unwrap_or_else(|| json!({"message": note}).to_string());
            DispatchOutcome::Succeeded(ToolOutput::text(model, None))
        }
        Ok((_, OperationOutcome::Cancelled | OperationOutcome::ResultDelivered))
        | Err(ClientError::Cancelled) => DispatchOutcome::Rejected,
        Err(ClientError::UnknownOutcome { .. }) => DispatchOutcome::Uncertain,
        Ok(_) | Err(_) => DispatchOutcome::Failed(ToolOutput::text(
            "Could not deliver the gateway result to the box.".into(),
            Some(format!("Gateway result delivery failed ({size} bytes).")),
        )),
    }
}

fn delivery_limit(size: usize) -> DispatchOutcome {
    DispatchOutcome::Failed(ToolOutput::text(
        GatewayError::Limit.to_string(),
        Some(format!(
            "Gateway result exceeds the delivery budget ({size} bytes)."
        )),
    ))
}

fn result_reference(path: &str, size: usize, preview: Option<Value>) -> String {
    let mut result = json!({
        "path": path,
        "size_bytes": size,
    });
    if let Some(preview) = preview {
        result["preview"] = preview;
        result["message"] = "Open the full result with Read or Grep.".into();
    }
    result.to_string()
}

fn preview(value: &Value, depth: usize) -> Value {
    const ITEMS: usize = 3;
    const CHARS: usize = 80;
    match value {
        Value::Array(values) => json!({
            "type": "array",
            "items": values.len(),
            "first_items": values.iter().take(if depth < 2 { ITEMS } else { 0 })
                .map(|value| preview(value, depth + 1)).collect::<Vec<_>>(),
        }),
        Value::Object(fields) => json!({
            "type": "object",
            "fields": fields.len(),
            "first_fields": fields.iter().take(if depth < 3 { ITEMS } else { 0 })
                .map(|(key, value)| (key.chars().take(CHARS).collect::<String>(), preview(value, depth + 1)))
                .collect::<serde_json::Map<_, _>>(),
        }),
        Value::String(value) => json!({
            "type": "string",
            "size_bytes": value.len(),
            "prefix": value.chars().take(CHARS).collect::<String>(),
        }),
        value => value.clone(),
    }
}

pub(crate) struct RunTools<'a> {
    pub(crate) reporting: Option<(&'a PgPool, RunFence)>,
    pub(crate) workspace: Option<&'a patina_worker::box_tools::BoxTools<'a>>,
    pub(crate) gateway: Option<&'a GatewayTools<'a>>,
    pub(crate) external: Option<&'a ExternalTools<'a>>,
    pub(crate) platform: Option<&'a platform::PlatformTools<'a>>,
    pub(crate) skills: Option<&'a crate::skills::SkillTools<'a>>,
    pub(crate) delivery: Option<&'a patina_worker::box_tools::BoxTools<'a>>,
}

impl Dispatcher for RunTools<'_> {
    fn needs_box(&self, name: &str, input: &Value) -> bool {
        self.workspace
            .is_some_and(|tools| tools.needs_box(name, input))
    }

    fn attached(&self) -> Option<String> {
        self.external.and_then(ExternalTools::attached)
    }

    fn unavailable_servers(&self) -> std::collections::BTreeMap<String, &'static str> {
        self.external
            .map(ExternalTools::unavailable_servers)
            .unwrap_or_default()
    }

    fn skill_listing(&self) -> Option<String> {
        self.skills.map(crate::skills::SkillTools::pinned_listing)
    }

    fn permits(&self, name: &str, input: &Value) -> bool {
        if name == patina_tools::ask_user::NAME {
            return patina_tools::ask_user::parse(input).is_some();
        }
        if name == patina_tools::problem::NAME {
            return self.reporting.is_some() && patina_tools::problem::parse(input).is_some();
        }
        // Without a backend these calls can only return the local error below.
        if name == crate::skills::TOOL_NAME {
            self.skills.is_none_or(|skills| skills.permits(name, input))
        } else if name == platform::MODEL_TOOL_NAME {
            self.platform
                .is_none_or(|platform| platform.permits(name, input))
        } else if name.starts_with("mcp_") {
            self.gateway.is_some_and(|gateway| gateway.permits(name))
                || self.external.is_some_and(|external| external.permits(name))
        } else {
            self.workspace
                .is_some_and(|workspace| workspace.permits(name, input))
        }
    }

    fn min_output_bytes(&self) -> Option<usize> {
        self.workspace
            .and_then(Dispatcher::min_output_bytes)
            .or((self.gateway.is_some()
                || self.external.is_some()
                || self.platform.is_some()
                || self.skills.is_some())
            .then_some(128))
    }

    async fn dispatch(
        &self,
        name: &str,
        input: &Value,
        context: &DispatchContext<'_>,
    ) -> DispatchOutcome {
        if name == patina_tools::ask_user::NAME {
            return patina_tools::ask_user::parse(input).map_or(
                DispatchOutcome::Rejected,
                |questions| {
                    DispatchOutcome::Parked(Box::new(patina_tools::ParkedCall::Input(
                        patina_tools::InputWait::Questions(questions),
                    )))
                },
            );
        }
        if name == patina_tools::problem::NAME {
            let (Some((pool, run)), Some(report), Some(path)) = (
                self.reporting,
                patina_tools::problem::parse(input),
                context.model_call_path(),
            ) else {
                return DispatchOutcome::Rejected;
            };
            if !context.mark_sent() {
                return DispatchOutcome::Rejected;
            }
            return match patina_store::workflows::report_problem(
                pool,
                run,
                path,
                report.category,
                report.message,
            )
            .await
            {
                Ok(ReportProblemOutcome::Recorded) => {
                    DispatchOutcome::Succeeded(ToolOutput::text("Problem reported.".into(), None))
                }
                Ok(ReportProblemOutcome::Unavailable) | Err(_) => DispatchOutcome::Failed(
                    ToolOutput::text("Problem could not be recorded.".into(), None),
                ),
            };
        }
        if name == crate::skills::TOOL_NAME {
            let Some(skills) = self.skills else {
                return DispatchOutcome::RejectedWithMessage(crate::skills::NO_SKILLS.into());
            };
            return skills.dispatch(name, input, context, self.delivery).await;
        }
        if name == platform::MODEL_TOOL_NAME {
            let Some(platform) = self.platform else {
                return DispatchOutcome::RejectedWithMessage("Web fetch unavailable.".into());
            };
            return platform.dispatch(name, input, context, self.delivery).await;
        }
        if name.starts_with("mcp_") {
            if let Some(gateway) = self.gateway.filter(|gateway| gateway.permits(name)) {
                return gateway.dispatch(name, input, context, self.delivery).await;
            }
            if let Some(external) = self.external.filter(|external| external.permits(name)) {
                return external.dispatch(name, input, context, self.delivery).await;
            }
        } else if let Some(workspace) = self.workspace {
            return workspace.dispatch(name, input, context).await;
        }
        DispatchOutcome::Rejected
    }

    async fn resume(
        &self,
        name: &str,
        input: &Value,
        outcome: &str,
        operation: Option<Uuid>,
        context: &DispatchContext<'_>,
    ) -> DispatchOutcome {
        use patina_tools::InputResult;
        if let Ok(result) = serde_json::from_str::<InputResult>(outcome) {
            match result {
                InputResult::Questions { answers } if name == patina_tools::ask_user::NAME => {
                    return DispatchOutcome::Succeeded(ToolOutput::text(
                        json!({"answers":answers}).to_string(),
                        None,
                    ));
                }
                InputResult::Write {
                    approved: false, ..
                } => {
                    return DispatchOutcome::RejectedWithMessage(
                        "Write not approved: declined or timed out.".into(),
                    );
                }
                InputResult::Write {
                    input: input_id,
                    operation,
                    approved: true,
                } => {
                    let pending = Some(patina_store::gateway::writes::PendingWrite {
                        input_id: Some(input_id),
                        operation_id: operation,
                    });
                    if let Some(gateway) = self.gateway.filter(|gateway| gateway.permits(name)) {
                        return gateway
                            .dispatch_write(
                                &gateway.tools[name],
                                input,
                                context,
                                self.delivery,
                                pending,
                            )
                            .await;
                    }
                    if let Some(external) = self.external {
                        return external
                            .approved(name, input, context, self.delivery, pending)
                            .await;
                    }
                }
                InputResult::Elicitation { .. } => {
                    if let Some(external) = self.external {
                        return external
                            .continue_input(name, input, result, operation, context, self.delivery)
                            .await;
                    }
                    if operation.is_some() {
                        return DispatchOutcome::Uncertain;
                    }
                }
                _ => {}
            }
            return DispatchOutcome::Rejected;
        }
        match self.external.filter(|external| external.permits(name)) {
            Some(external) => {
                external
                    .resumed(name, outcome, operation, context, self.delivery)
                    .await
            }
            None => DispatchOutcome::Failed(ToolOutput::text(
                "The tool is no longer available to this run.".to_owned(),
                Some("The resumed tool is no longer available.".to_owned()),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn gateway_delivery_respects_the_model_budget_and_preview_bounds() {
        let cancel = tokio_util::sync::CancellationToken::new();
        let context = DispatchContext::new(&cancel).with_output_limit(512);
        let record = json!({"orders":[
            {"text":"a".repeat(10_000)},
            {"id":"two"},
            {"id":"three"},
            {"id":"do-not-preview"},
        ]});
        let compact = result_reference("@results/test.json", 10_000, Some(preview(&record, 0)));
        let output: Value = serde_json::from_str(&compact).unwrap();
        assert_eq!(output["preview"]["first_fields"]["orders"]["items"], 4);
        assert_eq!(output["size_bytes"], 10_000);
        assert!(compact.len() < 1_024);
        assert!(!compact.contains("do-not-preview"));
        assert!(matches!(
            fit_result(record.to_string(), &context, None).await,
            DispatchOutcome::Failed(output) if output.model == "The response exceeds the 512-byte limit. A smaller page or narrower request is needed."
        ));
        assert!(matches!(
            fit_result("[]".to_owned(), &context, None).await,
            DispatchOutcome::Succeeded(output) if output.model == "[]"
        ));
    }

    #[tokio::test]
    async fn gateway_write_is_rejected_before_acquiring_a_permit_or_contacting_the_store() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://test:test@127.0.0.1:1/test")
            .unwrap();
        let app = ApplicationId(Uuid::new_v4());
        let limit = Gateways::default().limit(app);
        let _held = limit.permits.acquire_many(4).await.unwrap();
        let name = "mcp_fixture_write";
        let gateway = GatewayTools {
            catalogs: Arc::default(),
            scope:None, server: "fixture".into(),
            tenant: "tenant".into(),
            actor: "actor".into(),
            registration: 1,
            pool: &pool,
            run: RunFence { application_id: app, run_id: patina_contracts::RunId(Uuid::new_v4()), fence: 1 },
            deadline: Some(Instant::now()),
            limit: Arc::clone(&limit),
            timeout: Duration::ZERO,
            tools: HashMap::from([(name.to_owned(), RemoteTool {
                user:None, original_name: "Write".into(),
                effect: Effect::Write,
                definition: serde_json::from_value(json!({
                    "description":"Write a record","inputSchema":{"type":"object"},"readOnly":false,
                })).unwrap(),
            })]),
        };
        let cancellation = tokio_util::sync::CancellationToken::new();
        let context = DispatchContext::new(&cancellation);
        assert!(
            matches!(gateway.dispatch(name, &json!({}), &context, None).await,
            DispatchOutcome::RejectedWithMessage(message) if message.contains("Gateway write"))
        );
        assert!(!context.was_sent());
    }

    #[tokio::test]
    async fn gateway_server_limit_releases_dropped_requests_and_observes_retry_after() {
        let gateways = Gateways::default();
        let limit = gateways.limit(ApplicationId(Uuid::new_v4()));
        let deadline = Instant::now() + Duration::from_secs(1);
        let hold = || limit.run(deadline, std::future::pending::<Result<(), GatewayError>>());
        let mut active = [
            Box::pin(hold()),
            Box::pin(hold()),
            Box::pin(hold()),
            Box::pin(hold()),
            Box::pin(hold()),
        ];
        for request in &mut active {
            let state =
                std::future::poll_fn(|cx| std::task::Poll::Ready(request.as_mut().poll(cx))).await;
            assert!(state.is_pending());
        }
        assert_eq!(limit.permits.available_permits(), 0);
        drop(active);
        assert_eq!(limit.permits.available_permits(), 4);
        assert!(matches!(
            limit
                .run(deadline, async {
                    Err::<(), _>(GatewayError::RateLimited(Some(Duration::from_secs(2))))
                })
                .await,
            Err(GatewayError::RateLimited(Some(_)))
        ));
        assert!(matches!(
            limit.run(deadline, async { Ok(()) }).await,
            Err(GatewayError::RateLimited(None))
        ));
    }
}
