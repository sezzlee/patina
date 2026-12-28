// file-length-exemption: The agent loop builds provider requests and records replay history from the same turn state.
use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use futures_util::StreamExt;
use oi_kit_provider_types::{
    base::{MessageStream, Provider},
    conversation::{
        escape_run_context_tags,
        message::{InferenceMetadata, Message, MessageContentBlock, MessageMetadata, ToolResponse},
        token_usage::{ProviderUsage, Usage, observe_counters, observe_stream_usage},
    },
    errors::ProviderError,
    formats::{anthropic, google},
    model::{ModelConfig, WebSearchMode, WebSearchParam},
    thinking::ThinkingEffort,
};
use patina_contracts::{
    admin::{ModelCallUsage, ProviderFailureDetail, SandboxMode},
    v1::{
        ContextCompactionPhase, ContextTrimmed, FailureCode, FailureReason, LimitReason,
        RunFailure, RunResult, WebCitation,
    },
};
use patina_store::{
    StoreError,
    costs::{Completion, ModelCallId, Purpose},
    execution::{
        ADAPTER, ClaimedRun, EffectiveSearchMode, EffectiveWebSearch, Finished, LeaseState,
        MIN_OUTPUT_TOKENS, append_run_event,
    },
    provider_capacity::{CooldownReason, ModelAdmission, model_admission, record_run_cooldown},
    run_control::{ControlKind, request_controls},
    run_messages::{self, CloseOutcome},
    session_history::{HistoryTurn, SessionHistory, load_history},
};
#[cfg(test)]
use patina_tools::NoTools;
use patina_tools::{Catalog, Definition, DispatchContext, DispatchOutcome, Dispatcher};
use rmcp::model::{ContentBlock, ImageContent, MetaObject, Role, Tool};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::parked_results::{ParkedResults, SavedResult};

use crate::subscriptions::SubscriptionSource;

mod attempts;
mod compaction;
mod context;
mod control;
mod delegation;
mod discovery;
pub(crate) use discovery::UNAVAILABLE;
mod evidence;
mod interruption;
pub(crate) use interruption::Interrupted;
mod ledger;
mod manifest;
mod operator_cost;
mod plans;
pub(crate) mod resources;
mod text_stream;
mod tool_calls;

use text_stream::TextPart;

const MAX_TEXT_BYTES: usize = 16 * 1024 * 1024;
const HISTORY_VERSION: u32 = 1;
const HISTORY_TOOL_IMAGE_OMITTED: &str = "[page image omitted from saved session history; call web_fetch again if you need to re-inspect the page]";

pub(crate) async fn save_prefix(
    pool: &PgPool,
    call: ModelCallId,
    prefix: Option<patina_providers::prefix::Prefix>,
) -> Result<(), RunError> {
    if let Some(prefix) = prefix {
        patina_store::costs::record_prefix(
            pool,
            call,
            patina_store::costs::PrefixEvidence {
                sha256: prefix.sha256,
                bytes: prefix.bytes,
                prior_length_sha256: prefix.prior_length_sha256,
                tools_sha256: prefix.tools_sha256,
                settings_sha256: prefix.settings_sha256,
                transport_retries: prefix.transport_retries,
            },
        )
        .await?;
    }
    Ok(())
}

pub(crate) struct ModelRequest<'a> {
    context_remaining: Option<usize>,
    generation: patina_store::costs::Generation,
    input_estimate: usize,
    pub config: &'a ModelConfig,
    pub instructions: &'a str,
    pub messages: &'a [Message],
    pub tools: &'a [Tool],
}

pub(crate) enum RunError {
    Handover,
    Cancelled,
    BoxMutationUncertain,
    FenceLost,
    Store,
    Failed(RunFailure),
    ProviderFailed(RunFailure, Box<ProviderFailureDetail>),
    RequestRejected(RunFailure, Box<ProviderFailureDetail>),
    Limit(LimitReason, Option<chrono::DateTime<chrono::Utc>>),
    RateLimited(Option<Duration>, Box<ProviderFailureDetail>),
    ContextLengthExceeded(Option<Box<ProviderFailureDetail>>),
    /// A call became an external task: the worker saves the run's workspace, then parks it.
    Park(Box<PendingPark>),
    /// The run parked on an external task and gave back its lease; a later claim resumes it.
    Parked,
}

/// A run's saved turn and the external task it waits on, not yet parked.
pub(crate) struct PendingPark {
    tool_call_id: uuid::Uuid,
    call: Box<patina_tools::ParkedCall>,
    checkpoint: String,
}

impl PendingPark {
    #[cfg(test)]
    pub(crate) fn fixture(server_id: uuid::Uuid) -> Self {
        Self {
            tool_call_id: uuid::Uuid::now_v7(),
            call: Box::new(patina_tools::ParkedCall::Task(patina_tools::RemoteTask {
                server_id,
                server_url: "https://mcp.example/mcp".to_owned(),
                operation_id: None,
                grant_generation: None,
                task_id: zeroize::Zeroizing::new("t-1".to_owned()),
                ttl: None,
                created_at: String::new(),
                poll_after: Duration::ZERO,
            })),
            checkpoint: "{}".to_owned(),
        }
    }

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

impl RunError {
    pub(super) fn park_result(
        parked: &Result<patina_store::mcp_tasks::Parked, StoreError>,
    ) -> Self {
        use patina_store::mcp_tasks::Parked;
        match parked {
            Ok(Parked::Parked) => RunError::Parked,
            Ok(Parked::FenceLost) => RunError::FenceLost,
            Ok(Parked::CancelRequested) => RunError::Cancelled,
            Ok(Parked::DeadlineExceeded) => deadline_exceeded(),
            Ok(Parked::ServerUnavailable) => RunError::Failed(failure(
                FailureCode::ToolGatewayUnavailable,
                "The MCP server for the task was deleted.",
            )),
            Ok(Parked::Refused) => RunError::Failed(failure(
                FailureCode::Internal,
                "The run could not wait for its external task.",
            )),
            // Empty joins finish inline before the worker releases the turn.
            Ok(Parked::Immediate(_) | Parked::WorkflowRefused(_)) | Err(_) => RunError::Store,
        }
    }
}

pub(crate) const SANDBOX_LOST: &str = "The run lost its sandbox.";
pub(crate) const SANDBOX_LEASE_EXPIRED: &str = "The run's sandbox lease expired.";

impl RunError {
    pub(crate) fn sandbox_stopped(mutation_pending: bool, message: &str) -> Self {
        if mutation_pending {
            Self::BoxMutationUncertain
        } else {
            Self::Failed(failure(FailureCode::Internal, message))
        }
    }
}

impl From<StoreError> for RunError {
    fn from(_: StoreError) -> Self {
        Self::Store
    }
}

fn profile_revoked() -> RunError {
    RunError::Failed(failure(
        FailureCode::UnsupportedCapability,
        "The application no longer has access to this profile.",
    ))
}

fn model_call_limit_exceeded() -> RunError {
    RunError::Limit(LimitReason::ModelCalls, None)
}

fn deadline_exceeded() -> RunError {
    RunError::Failed(failure(
        FailureCode::DeadlineExceeded,
        "The run exceeded its deadline.",
    ))
}

pub(crate) fn failure(code: FailureCode, message: &str) -> RunFailure {
    RunFailure {
        message: message.to_owned(),
        reason: match code {
            FailureCode::DeadlineExceeded => Some(FailureReason::Deadline),
            FailureCode::ModelCallLimitExceeded => Some(FailureReason::ModelCalls),
            _ => None,
        },
        code,
    }
}

fn output_limit(message: &str) -> RunError {
    RunError::Failed(RunFailure {
        reason: Some(FailureReason::OutputLimit),
        ..failure(FailureCode::ProviderError, message)
    })
}

impl RunError {
    pub(crate) fn from_provider(error: ProviderError, provider: &str, model: &str) -> Self {
        let (error, http_status, error_type, error_code, detail_message) = match error {
            ProviderError::Http {
                status,
                error_type,
                error_code,
                message,
                source,
            } => (
                *source,
                Some(status.as_u16()),
                error_type,
                error_code,
                message,
            ),
            error => (error, None, None, None, None),
        };
        if let Some((reason, delay)) = patina_providers::refusal(&error) {
            let reset = delay
                .and_then(|delta| chrono::TimeDelta::from_std(delta).ok())
                .and_then(|delta| chrono::Utc::now().checked_add_signed(delta));
            return Self::Limit(reason, reset);
        }
        // Billing also treats auth, quota and configuration errors as pre-generation
        // failures. Only bad input warrants discarding history. Some adapters report
        // invalid images without an HTTP envelope.
        let rejected = matches!(http_status, None | Some(400 | 413 | 415 | 422))
            && matches!(
                error,
                ProviderError::RequestFailed(_)
                    | ProviderError::InvalidValue(_)
                    | ProviderError::Refusal { .. }
            );
        let detail = Box::new(ProviderFailureDetail {
            provider: provider.chars().take(100).collect(),
            model: model.chars().take(200).collect(),
            http_status,
            error_type,
            error_code,
            message: detail_message,
        });
        let (code, message) = match error {
            ProviderError::RateLimitExceeded { retry_delay, .. } => {
                return Self::RateLimited(retry_delay, detail);
            }
            ProviderError::ContextLengthExceeded(_) => {
                return Self::ContextLengthExceeded(Some(detail));
            }
            ProviderError::Authentication(_) | ProviderError::NotConfigured => (
                FailureCode::ProviderAuthExpired,
                "The model provider did not accept the credential.",
            ),
            ProviderError::ServerError(_) | ProviderError::NetworkError(_) => (
                FailureCode::ProviderUnavailable,
                "The model provider could not be reached.",
            ),
            ProviderError::Refusal { .. } => {
                (FailureCode::ProviderError, "The model refused the request.")
            }
            _ => (
                FailureCode::ProviderError,
                "The model provider could not complete the request.",
            ),
        };
        if rejected {
            Self::RequestRejected(failure(code, message), detail)
        } else {
            Self::ProviderFailed(failure(code, message), detail)
        }
    }
}

pub(super) fn rate_limited_failure() -> RunFailure {
    failure(
        FailureCode::ProviderRateLimited,
        "The model provider is rate limiting requests.",
    )
}

pub(super) fn context_length_failure() -> RunFailure {
    failure(
        FailureCode::ProviderError,
        "The conversation is too long for the model's context window.",
    )
}

#[derive(Deserialize)]
struct Input<'a> {
    text: &'a str,
    images: Option<Vec<Image<'a>>>,
}

impl Input<'_> {
    fn user_message(value: &Value, provider: &str) -> Result<Message, RunError> {
        let input = Input::deserialize(value).map_err(|_| {
            RunError::Failed(failure(
                FailureCode::Internal,
                "The stored run input is invalid.",
            ))
        })?;
        let mut message = Message::user().with_text(escape_run_context_tags(input.text));
        for image in input.images.unwrap_or_default() {
            let (mut image, url, detail) = match image {
                Image::Inline {
                    data,
                    media_type,
                    detail,
                } => (ImageContent::new(data, media_type), None, detail),
                Image::Url { url, detail } => {
                    if !supports_image_urls(provider) {
                        return Err(RunError::Failed(failure(
                            FailureCode::ImageUrlUnsupported,
                            "The model provider does not accept image URLs.",
                        )));
                    }
                    (ImageContent::new("", ""), Some(url), detail)
                }
            };
            if url.is_some() || detail.is_some() {
                let mut meta = serde_json::Map::new();
                if let Some(url) = url {
                    meta.insert("patinaImageUrl".into(), json!(url));
                }
                if let Some(detail) = detail {
                    meta.insert("patinaImageDetail".into(), json!(detail));
                }
                image.meta = Some(MetaObject(meta));
            }
            message = message.with_content(MessageContentBlock::Image(image));
        }
        Ok(message)
    }
}

#[derive(Deserialize)]
#[serde(untagged, rename_all_fields = "camelCase")]
enum Image<'a> {
    Inline {
        data: &'a str,
        media_type: &'a str,
        detail: Option<patina_contracts::v1::ImageDetail>,
    },
    Url {
        url: &'a str,
        detail: Option<patina_contracts::v1::ImageDetail>,
    },
}

fn supports_image_urls(provider: &str) -> bool {
    matches!(provider, "openai" | "chatgpt_codex")
}

pub(crate) struct AgentRun<'a> {
    pub(crate) gateways: &'a crate::gateway::Gateways,
    pub(crate) handover: &'a CancellationToken,
    pub(crate) ready: Option<&'a patina_worker::launcher::capacity::ReadyBox>,
    pub pool: &'a PgPool,
    pub run: &'a ClaimedRun,
    pub tool_cancel_grace: Duration,
    pub cancellation: CancellationToken,
    pub box_mutation: BoxMutation,
    pub deadline: Option<Instant>,
    pub context_trimming: ContextTrimming,
    pub interrupted: Interrupted,
    pub objects: Option<&'a dyn patina_object_store::ObjectStore>,
    #[cfg(test)]
    pub test_context_limit: Option<usize>,
}

#[derive(Clone, Default)]
pub(crate) struct BoxMutation(Arc<AtomicBool>);

impl BoxMutation {
    pub(crate) fn track<'a>(
        &'a self,
        definition: &Definition,
        context: DispatchContext<'a>,
    ) -> DispatchContext<'a> {
        if definition.mutates() {
            context.with_send_marker(&self.0)
        } else {
            context
        }
    }

    fn settle(&self, outcome: &DispatchOutcome) {
        if !matches!(outcome, DispatchOutcome::Uncertain) {
            self.0.store(false, Ordering::Release);
        }
    }

    pub(crate) fn pending(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[derive(Clone, Default)]
pub(crate) struct ContextTrimming(Arc<Mutex<ContextTrimmed>>);

impl ContextTrimming {
    fn record(&self, turns_dropped: usize) {
        let mut totals = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        totals.turns_dropped = totals.turns_dropped.saturating_add(turns_dropped);
    }

    pub(crate) fn snapshot(&self) -> ContextTrimmed {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(crate) enum ModelSource<'a> {
    ApiKey(&'a dyn Provider),
    Subscription(SubscriptionSource<'a>),
}

/// Tools that live outside the box: the application's gateway, external MCP servers,
/// and the platform Firecrawl scrape tool.
#[derive(Clone, Copy, Default)]
pub(crate) struct RemoteTools<'a> {
    pub(crate) gateway: Option<&'a crate::gateway::GatewayTools<'a>>,
    pub(crate) external: Option<&'a crate::gateway::ExternalTools<'a>>,
    pub(crate) platform: Option<&'a crate::gateway::platform::PlatformTools<'a>>,
}

impl RemoteTools<'_> {
    fn is_empty(self) -> bool {
        self.gateway.is_none() && self.external.is_none() && self.platform.is_none()
    }
}

fn is_child_catalog(message: &Message) -> bool {
    message.role == Role::User
        && message.metadata.operation_note("patina", "child_catalog") == Some(&Value::Bool(true))
}

fn child_catalog_update(
    agents: &[patina_contracts::v1::ChildAgent],
    history: &[Vec<Message>],
) -> Option<Message> {
    use std::fmt::Write as _;
    let mut agents: Vec<_> = agents.iter().collect();
    agents.sort_unstable_by_key(|a| &a.name);
    let mut list = String::from("Available child agents (application configuration)");
    for agent in agents {
        let _ = write!(list, "\n- {} — {}", agent.name, agent.purpose);
    }
    let mut metadata = MessageMetadata::agent_only();
    metadata.set_operation_note("patina", "child_catalog", Value::Bool(true));
    let message = Message::user()
        .with_text(escape_run_context_tags(&list))
        .with_metadata(metadata);
    let previous = history.iter().flatten().rev().find(|m| is_child_catalog(m));
    previous
        .is_none_or(|m| m.content != message.content)
        .then_some(message)
}

fn workflow_note(turn: &patina_store::workflows::WorkflowTurn, time: Duration) -> String {
    format!(
        "Workflow attempt {}/{}; time remaining: {} ms.",
        turn.attempt,
        turn.max_attempts,
        time.as_millis()
    )
}

impl AgentRun<'_> {
    fn can_ask(&self) -> bool {
        self.run.settings.get("askUser").and_then(Value::as_bool) == Some(true)
    }

    async fn builtins(&self) -> Result<Vec<patina_tools::Definition>, RunError> {
        let member = patina_store::teams::is_member(self.pool, self.run.fence).await?;
        let planning = self.run.planning.is_some();
        let children = planning
            || !self.run.child_agents.is_empty()
                && patina_store::execution::split_fleet_ready(self.pool).await?;
        [
            self.run.reporting.then(patina_tools::problem::definition),
            (self.run.settings.get("delegate").and_then(Value::as_bool) == Some(true))
                .then(patina_tools::delegate::definition),
            self.can_ask().then(patina_tools::ask_user::definition),
            member.then(patina_tools::team::definition),
            children.then(patina_tools::children::definition),
            planning.then(patina_tools::plans::read),
            planning.then(patina_tools::plans::amend),
            planning.then(patina_tools::plans::start),
            Some(resources::definition()),
        ]
        .into_iter()
        .flatten()
        .collect::<Result<_, _>>()
        .map_err(|_| {
            RunError::Failed(failure(
                FailureCode::Internal,
                "The run tool catalog is unavailable.",
            ))
        })
    }

    fn deferred_box(&self, unattached: bool) -> Option<patina_worker::box_tools::BoxTools<'_>> {
        (unattached && self.run.effective_sandbox == SandboxMode::OnDemand).then(|| {
            patina_worker::box_tools::BoxTools::deferred(self.objects.map(|objects| {
                patina_worker::box_tools::DurableResults {
                    pool: self.pool,
                    objects,
                    run: self.run.fence,
                    session: self.run.session_id,
                }
            }))
        })
    }

    pub(crate) async fn execute_for_box(
        &self,
        source: ModelSource<'_>,
        tools: Option<&patina_worker::box_tools::BoxTools<'_>>,
        remote: RemoteTools<'_>,
    ) -> Result<Finished, RunError> {
        let RemoteTools {
            gateway,
            external,
            platform,
        } = remote;
        let enabled =
            self.run.box_tools.enabled() && self.run.effective_sandbox != SandboxMode::Off;
        let tools = tools.filter(|_| enabled);
        let deferred = self.deferred_box(enabled && tools.is_none());
        let workspace = tools.or(deferred.as_ref());
        let reporting = self.run.reporting;
        let mut skills = self.skills(workspace.is_some()).await?;
        if let (Some(skills), Some(tools)) = (&mut skills, tools) {
            skills
                .install(tools, self.deadline, &self.cancellation)
                .await;
        }
        let invalid_catalog = || {
            RunError::Failed(failure(
                FailureCode::Internal,
                "The run tool catalog is unavailable.",
            ))
        };
        let delivery =
            workspace.filter(|_| !remote.is_empty() || skills.is_some() || platform.is_some());
        let local = if enabled {
            patina_tools::box_tools::catalog().map_err(|_| invalid_catalog())?
        } else {
            Catalog::default()
        };
        let application = gateway
            .map(crate::gateway::GatewayTools::catalog)
            .transpose()?
            .unwrap_or_default();
        let selected = external
            .map(crate::gateway::ExternalTools::catalog)
            .transpose()?
            .unwrap_or_default();
        let fetch = matches!(
            self.run.web_search,
            EffectiveWebSearch::Enabled {
                mode: EffectiveSearchMode::Live,
                ..
            }
        )
        .then(crate::gateway::platform::definition)
        .transpose()
        .map_err(|_| invalid_catalog())?;
        // All agent profiles accept per-run skills and MCP selections. Only
        // the backend bindings and permissions depend on this run's selection.
        let skill_catalog = crate::skills::SkillTools::catalog().map_err(|_| invalid_catalog())?;
        let builtins = self.builtins().await?;
        let catalog = Catalog::new(
            local
                .into_definitions()
                .chain(builtins)
                .chain(self.workflow_tools().await?)
                .chain(application.into_definitions())
                .chain(selected.into_definitions())
                .chain(fetch)
                .chain(skill_catalog.into_definitions()),
        )
        .and_then(|registry| registry.with_discovery(true))
        .map_err(|_| {
            RunError::Failed(failure(
                FailureCode::ToolGatewayUnavailable,
                "Tool names collide across the application gateway, external MCP servers, and platform tools.",
            ))
        })?;
        let results = tools
            .zip(self.objects)
            .map(|(tools, objects)| ParkedResults {
                tools,
                objects,
                cancellation: &self.cancellation,
            });
        Box::pin(self.execute_turns(
            source,
            &catalog,
            &crate::gateway::RunTools {
                reporting: reporting.then_some((self.pool, self.run.fence)),
                workspace,
                gateway,
                external,
                platform,
                skills: skills.as_ref(),
                delivery,
            },
            results.as_ref(),
            gateway,
        ))
        .await
    }

    async fn skills(
        &self,
        has_box: bool,
    ) -> Result<Option<crate::skills::SkillTools<'_>>, RunError> {
        if self.objects.is_none() && !has_box {
            return Ok(None);
        }
        let fence = &self.run.fence;
        let pinned =
            patina_store::skills::run_skills(self.pool, fence.application_id, fence.run_id)
                .await
                .map_err(|_| {
                    RunError::Failed(failure(
                        FailureCode::Internal,
                        "The run's skills are unavailable.",
                    ))
                })?;
        Ok(crate::skills::SkillTools::new(
            self.pool,
            self.objects,
            fence.application_id,
            fence.run_id,
            pinned,
            &self.run.harness,
        ))
    }

    #[cfg(test)]
    pub(crate) async fn execute(&self, source: ModelSource<'_>) -> Result<Finished, RunError> {
        self.execute_with_tools(source, &Catalog::default(), &NoTools)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn execute_with_tools(
        &self,
        source: ModelSource<'_>,
        catalog: &Catalog,
        dispatcher: &impl Dispatcher,
    ) -> Result<Finished, RunError> {
        Box::pin(self.execute_turns(source, catalog, dispatcher, None, None)).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep turn completion and history commit together"
    )]
    async fn execute_turns(
        &self,
        source: ModelSource<'_>,
        catalog: &Catalog,
        dispatcher: &impl Dispatcher,
        results: Option<&ParkedResults<'_>>,
        gateway: Option<&crate::gateway::GatewayTools<'_>>,
    ) -> Result<Finished, RunError> {
        let provider = match &source {
            ModelSource::ApiKey(provider) => provider.get_name(),
            ModelSource::Subscription(source) => source.provider_name(),
        };
        let skill_listing = dispatcher.skill_listing();
        let mut provider_tools =
            provider_tools(self.run, provider, catalog, skill_listing.is_some());
        let codex_filters = match &source {
            ModelSource::Subscription(source) => source.backends.codex_domain_filters,
            ModelSource::ApiKey(_) => true,
        };
        let (mut config, validator) = model_config(
            self.run,
            provider,
            !provider_tools.is_empty(),
            codex_filters,
        )?;
        if self
            .run
            .pinned
            .as_ref()
            .is_none_or(|model| model.variants.is_empty())
            && let ModelSource::Subscription(source) = &source
        {
            config.model_name = source
                .resolve_model(&config.model_name, requested_effort(self.run))
                .await?;
        }
        let mut user = Input::user_message(&self.run.input, provider)?;
        if let Some(attached) = dispatcher.attached() {
            user = user.with_text(attached);
        }
        let instructions = provider_instructions(self.run);

        let model = &config.model_name;
        let mut budget = context::Budget::for_run(self.run, provider, &config);
        #[cfg(test)]
        if let Some(limit) = self.test_context_limit {
            budget = context::Budget::from_limit(limit, self.run.max_output_tokens);
        }
        let history = load_history(
            self.pool,
            self.run.fence.application_id,
            self.run.session_id,
        )
        .await?
        .ok_or(RunError::Store)?;
        let base_seq = history.head_seq;
        let turns_omitted = history.turns_omitted;
        let history = request_history(history, provider, model)?;
        crate::skills::announce(&mut user, &history, skill_listing.as_deref());
        self.announce_files(&mut user, &history).await?;
        if let Some(limits) = self.harness_limits() {
            user = user.with_text(limits);
        }
        let ledger_history = history.clone();
        if turns_omitted > 0 {
            tracing::info!(turns_omitted, "session history exceeded the load bound");
        }
        let mut conversation = compaction::Conversation::new(history);
        conversation.anthropic_thinking = matches!(provider, "anthropic" | "claude");
        conversation.history_omitted = turns_omitted > 0;
        let mut messages = vec![user];
        if let Some(context) = &self.run.context {
            messages.push(
                Message::user()
                    .with_text(context)
                    .with_metadata(MessageMetadata::agent_only().with_run_context()),
            );
        }
        if catalog.get(patina_tools::children::NAME).is_some()
            && let Some(update) =
                child_catalog_update(&self.run.child_agents, &conversation.history)
        {
            messages.push(update);
        }
        let mut usage = UsageTotals::default();
        let mut seen_calls = HashSet::new();
        let mut paused_citations = Vec::new();
        let mut seen_citations = HashSet::new();
        let mut first_step = 1;
        let mut resumed = None;
        let mut legacy_park = false;
        let mut replay = if self.run.resumed {
            self.replay().await?
        } else {
            ledger::Replay::default()
        };
        if self.run.resumed
            && replay.request.is_none()
            && let Some(resume) = Box::pin(patina_store::mcp_tasks::take_resume(
                self.pool,
                self.run.fence,
            ))
            .await?
        {
            let mut checkpoint: Checkpoint = serde_json::from_str(&resume.checkpoint)
                .map_err(|_| unresumable("the parked turn could not be read"))?;
            checkpoint.parked.workflow = resume.workflow;
            if resume.box_call != checkpoint.parked.box_call
                || ((resume.box_call || resume.workflow.is_some())
                    && resume.tool_call_id != checkpoint.parked.event_id)
            {
                return Err(unresumable("the parked call does not match its binding"));
            }
            legacy_park = checkpoint.version == 1;
            if !matches!(checkpoint.version, 1 | CHECKPOINT_VERSION) {
                return Err(unresumable(
                    "the parked turn has another checkpoint version",
                ));
            }
            if checkpoint.base_seq != base_seq {
                return Err(unresumable(
                    "the session history moved while the run was parked",
                ));
            }
            let mut saved = checkpoint.messages;
            let mut compacted = checkpoint.compacted;
            let mut removed_results = checkpoint.removed_results;
            if !checkpoint.results.is_empty() {
                let paths = results
                    .ok_or_else(crate::parked_results::unavailable)?
                    .restore(&checkpoint.results)
                    .await?;
                for item in saved
                    .iter_mut()
                    .chain(compacted.iter_mut().flat_map(|c| &mut c.prefix))
                {
                    if let Some(message) = item.get_mut("message") {
                        crate::parked_results::rewrite_paths(message, &paths);
                    }
                }
                for (_, _, response) in &mut removed_results {
                    let mut wrapped = json!({
                        "content": [MessageContentBlock::ToolResponse(response.clone())],
                    });
                    crate::parked_results::rewrite_paths(&mut wrapped, &paths);
                    let block = serde_json::from_value(wrapped["content"][0].take());
                    let Ok(MessageContentBlock::ToolResponse(restored)) = block else {
                        return Err(unresumable("the parked tool result could not be read"));
                    };
                    *response = restored;
                }
            }
            messages = saved
                .into_iter()
                .map(|item| {
                    serde_json::from_value::<StoredMessage>(item).map(|stored| stored.message)
                })
                .collect::<Result<_, _>>()
                .map_err(|_| unresumable("the parked turn could not be read"))?;
            if let Some(snapshot) = checkpoint.snapshot {
                conversation =
                    snapshot.restore(ledger_history.clone(), conversation.anthropic_thinking)?;
                removed_results = std::mem::take(&mut conversation.removed_results);
            } else if let Some(compacted) = compacted {
                if !(1..=messages.len()).contains(&compacted.current_start) {
                    return Err(unresumable("the parked compaction could not be read"));
                }
                let prefix = compacted
                    .prefix
                    .into_iter()
                    .map(|item| {
                        serde_json::from_value::<StoredMessage>(item).map(|stored| stored.message)
                    })
                    .collect::<Result<_, _>>()
                    .map_err(|_| unresumable("the parked compaction could not be read"))?;
                conversation.compacted = Some(compaction::Compacted {
                    current_start: compacted.current_start,
                    prefix,
                });
                conversation.history.clear();
                conversation.history_omitted = false;
            } else if checkpoint.history_dropped > 0 {
                if checkpoint.history_dropped > conversation.history.len() {
                    return Err(unresumable("the parked history boundary moved"));
                }
                conversation.history.drain(..checkpoint.history_dropped);
                conversation
                    .history_edits
                    .push(compaction::HistoryEdit::Drop(checkpoint.history_dropped));
                conversation.history_omitted = true;
                conversation.history_dropped = checkpoint.history_dropped;
            }
            conversation.overflow_retried = checkpoint.overflow_retried;
            conversation.observation = checkpoint.context_observation;
            if let Some(input) = checkpoint.input_budget {
                budget.input = budget.input.min(input);
            }
            conversation.restore_cleared_results(&messages, removed_results)?;
            usage = checkpoint.usage;
            seen_calls = checkpoint.seen;
            first_step = checkpoint.step;
            resumed = Some((checkpoint.parked, resume.outcome, resume.operation_id));
        }
        if legacy_park || (resumed.is_none() && conversation.history_omitted) {
            // A resumed request may have reloaded history that was cleared before parking.
            conversation.strip_thinking_after(&mut messages, 0);
        }
        let mut text_part = TextPart::default();
        let mut replay_phase = Some(ContextCompactionPhase::BeforeCall);
        let mut restore_preparation = false;
        let mut suffix_len = 0;
        let mut request_cursor = ledger::RequestCursor::default();
        if let Some(mut saved) = replay.request.take() {
            if saved.provider != provider || &saved.model != model {
                return Err(unresumable("the model changed during recovery"));
            }
            if saved.base_seq != base_seq {
                return Err(unresumable("the session history moved during recovery"));
            }
            first_step = saved.step;
            (conversation, messages) =
                saved.restore(ledger_history.clone(), conversation.anthropic_thinking)?;
            usage = saved.usage;
            budget.input = saved.input_budget;
            seen_citations = saved.continuation.citation_keys();
            seen_calls = saved.continuation.seen;
            paused_citations = saved.continuation.citations;
            text_part.paused = saved.continuation.paused_text;
            request_cursor = ledger::RequestCursor::resumed(
                messages.len(),
                ledger::ContinuationRef {
                    seen: &seen_calls,
                    citations: &paused_citations,
                    paused_text: &text_part.paused,
                },
            );
            replay_phase = saved.phase;
            suffix_len = saved.suffix_len;
            restore_preparation = replay_phase.is_some();
        }
        let turn = HistoryTurn {
            session_id: self.run.session_id,
            base_seq,
            provider: provider.into(),
            model: model.clone(),
            items: Vec::new(),
            compaction: None,
        };
        let mut capture = interruption::Capture {
            destination: &self.interrupted,
            buffers: Some(Box::new(interruption::Buffers {
                turn,
                conversation,
                messages,
                response: replay.response.take(),
                tools: tool_calls::Progress::new(replay.tools),
            })),
        };
        let interruption::Buffers {
            conversation,
            messages,
            response,
            tools,
            ..
        } = capture.buffers.as_deref_mut().ok_or(RunError::Store)?;
        if let Some((parked, _, _)) = &resumed {
            tools.resume(messages, parked)?;
        }
        if self.run.resumed {
            text_part
                .recover(
                    self,
                    first_step,
                    response
                        .as_ref()
                        .map(|response| response.turn.text.as_str()),
                )
                .await?;
        }
        let mut next_step = first_step;
        loop {
            let step = next_step;
            next_step = step.checked_add(1).ok_or(RunError::Store)?;
            text_part.step = step;
            let controls = request_controls(self.pool, self.run.fence, i64::from(step)).await?;
            let output_recovery = controls.recover_output;
            let notes = self.control_notes(&controls)?;
            // A rollback can begin between model calls. Never introduce a
            // new declaration into an already running attempt.
            if self.run.planning.is_none()
                && provider_tools
                    .iter()
                    .any(|t| t.name.as_ref() == patina_tools::children::NAME)
                && !patina_store::execution::split_fleet_ready(self.pool).await?
            {
                provider_tools.retain(|t| t.name.as_ref() != patina_tools::children::NAME);
            }
            let settings = context::Request {
                observation: None,
                instructions: &instructions,
                output_schema: self.run.output_schema.as_ref(),
                history: &[],
                history_omitted: false,
                prefix: &[],
                current: &[],
                tools: &provider_tools,
            };
            if let Some((parked, outcome, operation)) = resumed.take() {
                self.restore_delegated_usage(catalog, &mut usage).await?;
                let mut tool_turn = tool_calls::ToolTurn {
                    parent: delegation::Parent {
                        source: &source,
                        gateway,
                        usage: &mut usage,
                    },
                    catalog,
                    dispatcher,
                    seen: &mut seen_calls,
                    next_input_budget: budget.input,
                    context: conversation.tool_request(settings),
                    current_start: conversation.current_start(),
                    progress: tools,
                };
                let pending = self
                    .resume_tool_turn(messages, &mut tool_turn, &parked, &outcome, operation)
                    .await?;
                if let Some(pending) = pending {
                    return Err(pending_park(
                        step,
                        base_seq,
                        messages,
                        conversation,
                        &ledger_history,
                        budget.input,
                        &usage,
                        &seen_calls,
                        pending,
                    ));
                }
                self.observe_tools(step, catalog, messages).await?;
                continue;
            }
            if controls.stopped_at.is_some() {
                return Err(self.finish_loop());
            }
            let replayed = response.is_some();
            let turn = if let Some(response) = response.as_mut() {
                conversation.observation = response.observation;
                &mut response.turn
            } else {
                let continuation = ledger::ContinuationRef {
                    seen: &seen_calls,
                    citations: &paused_citations,
                    paused_text: &text_part.paused.clone(),
                };
                let step_result = self
                    .complete_step(
                        &source,
                        &config,
                        settings,
                        conversation,
                        messages,
                        &mut budget,
                        &mut usage,
                        &mut text_part,
                        base_seq,
                        provider,
                        continuation,
                        replay_phase,
                        catalog,
                        controls.call_limit_reached,
                        output_recovery,
                        notes,
                        suffix_len,
                        restore_preparation,
                        &mut replay.summaries,
                        &mut request_cursor,
                        &ledger_history,
                    )
                    .await;
                let turn = self.finish_context_usage(step_result, &usage).await?;
                let saved = response.insert(ledger::Response {
                    turn,
                    observation: conversation.observation,
                });
                self.record_step(patina_store::run_steps::StepKind::ModelResponse, saved)
                    .await?;
                &mut saved.turn
            };
            replay_phase = Some(ContextCompactionPhase::BeforeCall);
            suffix_len = 0;
            restore_preparation = false;
            usage.record(turn.usage.as_ref().map(|report| &report.usage));
            if replayed {
                // Responses checkpointed by older workers have no inference stamp.
                turn.stamp(provider, model);
                self.restore_delegated_usage(catalog, &mut usage).await?;
            }
            let has_tools = turn
                .assistant
                .content
                .iter()
                .any(|block| matches!(block, MessageContentBlock::ToolRequest(_)));
            let paused = !has_tools && turn.paused() && !turn.incomplete();
            let output_exhausted = turn.output_exhausted() && !turn.interrupted();
            let recover_output = output_exhausted
                && !output_recovery
                && !matches!(
                    self.run.harness.truncation_recovery,
                    Some(patina_contracts::admin::TruncationRecovery::Off)
                );
            let continue_for_messages = if !has_tools && !paused && !turn.incomplete() {
                match run_messages::close(self.pool, self.run.fence).await? {
                    CloseOutcome::Closed => false,
                    CloseOutcome::Pending => true,
                    CloseOutcome::CancelRequested => return Err(RunError::Cancelled),
                    CloseOutcome::FenceLost => return Err(RunError::FenceLost),
                }
            } else {
                false
            };
            let final_step = ((!has_tools && !paused) || turn.incomplete())
                && !recover_output
                && !continue_for_messages;
            self.emit("usage.reported", &usage.event(final_step))
                .await?;
            if turn.incomplete() {
                text_part.finish(self, &turn.text).await?;
                if recover_output {
                    let payload = control::recovery(&turn.text, &turn.assistant);
                    self.record_control(
                        ControlKind::OutputRecovery,
                        i64::from(next_step),
                        &payload,
                    )
                    .await?;
                    text_part.paused.clear();
                    *response = None;
                    continue;
                }
                if output_exhausted {
                    self.record_control(
                        ControlKind::OutputLimitExhausted,
                        i64::from(step),
                        &Value::Null,
                    )
                    .await?;
                    return Err(output_limit(
                        "The provider reached its output limit. No recovery attempts remain.",
                    ));
                }
                return Err(RunError::Failed(failure(
                    FailureCode::ProviderError,
                    "The model did not complete the generation.",
                )));
            }
            if paused {
                text_part.pause(self, &turn.text).await?;
                collect_citations(
                    &turn.assistant.content,
                    &mut seen_citations,
                    &mut paused_citations,
                );
                messages.push(response.take().ok_or(RunError::Store)?.turn.assistant);
                continue;
            }
            if !has_tools && !continue_for_messages {
                text_part.pause(self, &turn.text).await?;
                let part_id = text_part.finish(self, "").await?;
                collect_citations(
                    &turn.assistant.content,
                    &mut seen_citations,
                    &mut paused_citations,
                );
                messages.push(response.take().ok_or(RunError::Store)?.turn.assistant);
                let result = self
                    .finish_text(
                        text_part.paused,
                        paused_citations,
                        validator.as_ref(),
                        &part_id,
                    )
                    .await?;
                let mut saved = capture.buffers.take().ok_or(RunError::Store)?;
                interruption::encode_turn(
                    &mut saved.turn,
                    &mut saved.conversation,
                    saved.messages,
                )?;
                return Ok(Finished::SucceededWithHistory(result, saved.turn));
            }
            text_part.finish(self, &turn.text).await?;
            text_part.paused.clear();
            paused_citations.clear();
            seen_citations.clear();
            messages.push(response.take().ok_or(RunError::Store)?.turn.assistant);
            if continue_for_messages {
                continue;
            }
            let mut tool_turn = tool_calls::ToolTurn {
                parent: delegation::Parent {
                    source: &source,
                    gateway,
                    usage: &mut usage,
                },
                catalog,
                dispatcher,
                seen: &mut seen_calls,
                next_input_budget: budget.input,
                context: conversation.tool_request(settings),
                current_start: conversation.current_start(),
                progress: tools,
            };
            if let Some(pending) = self.complete_tool_turn(messages, &mut tool_turn).await? {
                return Err(pending_park(
                    step,
                    base_seq,
                    messages,
                    conversation,
                    &ledger_history,
                    budget.input,
                    &usage,
                    &seen_calls,
                    pending,
                ));
            }
            self.observe_tools(step, catalog, messages).await?;
        }
    }

    #[expect(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        reason = "One step updates context, usage, and answer streaming"
    )]
    async fn complete_step(
        &self,
        source: &ModelSource<'_>,
        config: &ModelConfig,
        settings: context::Request<'_>,
        conversation: &mut compaction::Conversation,
        messages: &mut Vec<Message>,
        budget: &mut context::Budget,
        usage: &mut UsageTotals,
        text_part: &mut TextPart,
        base_seq: i64,
        provider: &str,
        continuation: ledger::ContinuationRef<'_>,
        mut phase: Option<ContextCompactionPhase>,
        catalog: &Catalog,
        call_limit_reached: bool,
        output_recovery: bool,
        notes: Vec<Message>,
        mut suffix_len: usize,
        mut restore_preparation: bool,
        summaries: &mut HashMap<usize, Turn>,
        request_cursor: &mut ledger::RequestCursor,
        ledger_history: &[Vec<Message>],
    ) -> Result<Turn, RunError> {
        let mut retries = 0_u32;
        let revision = conversation.revision;
        let mut overflow_detail = None;
        let mut fresh = matches!(phase, Some(ContextCompactionPhase::BeforeCall));
        let mut notes = notes;
        let workflow_turn = if fresh && self.run.workflow_id.is_some() {
            // Join the checkpointed suffix so retries and forks share the same
            // limits, and later steps can append updates without rewriting them.
            Some(
                patina_store::workflows::workflow_turn(self.pool, self.run.fence)
                    .await
                    .map_err(|_| RunError::Store)?,
            )
        } else {
            None
        };
        let presentation = resources::Presentation::for_run(
            self.run,
            catalog,
            settings.tools,
            workflow_turn.as_ref(),
        );
        if let Some(turn) = workflow_turn
            && !matches!(presentation, resources::Presentation::Delegation { .. })
        {
            let mut note = Message::user().with_text(workflow_note(
                &turn,
                self.deadline
                    .ok_or(RunError::Store)?
                    .saturating_duration_since(Instant::now()),
            ));
            note.metadata.turn_context = true;
            notes.push(note);
        }
        loop {
            if let Some(phase) = phase.take() {
                // An absent monthly note must not move the compaction threshold.
                let observation = match fresh.then_some(presentation) {
                    Some(resources::Presentation::Monthly)
                        if !patina_store::applications::has_monthly_budget(
                            self.pool,
                            self.run.fence.application_id,
                        )
                        .await? =>
                    {
                        None
                    }
                    other => other,
                };
                if !std::mem::take(&mut restore_preparation) {
                    self.check_handover()?;
                    request_cursor
                        .record(
                            self,
                            patina_store::run_steps::StepKind::ContextPreparation,
                            ledger::RequestRef {
                                suffix_len,
                                batch: None,
                                step: text_part.step,
                                provider,
                                model: &config.model_name,
                                base_seq,
                                conversation,
                                messages,
                                usage,
                                input_budget: budget.input,
                                continuation,
                                phase: Some(phase),
                            },
                            ledger_history,
                        )
                        .await?;
                }
                // The checkpoint includes completed tool results, even on the
                // last allowed call. Resume starts before the next request.
                if call_limit_reached {
                    return Err(model_call_limit_exceeded());
                }
                let mut batch = if fresh {
                    run_messages::pending(self.pool, self.run.fence).await?
                } else {
                    Vec::new()
                };
                let suffix = messages.split_off(
                    messages
                        .len()
                        .checked_sub(suffix_len)
                        .ok_or(RunError::Store)?,
                );
                let mut additions = if fresh {
                    instruction_suffix(&notes, &batch)
                } else {
                    suffix
                };
                let reserved = context::messages_tokens(&additions)
                    .saturating_add(observation.map_or(0, resources::Presentation::reserve))
                    .saturating_add(if observation.is_some() && self.run.planning.is_some() {
                        384
                    } else {
                        0
                    });
                budget.input = budget
                    .input
                    .checked_sub(reserved)
                    .ok_or_else(|| RunError::ContextLengthExceeded(overflow_detail.take()))?;
                Box::pin(self.maintain_context(
                    source,
                    config,
                    settings,
                    conversation,
                    messages,
                    budget,
                    usage,
                    phase,
                    text_part.step,
                    summaries,
                ))
                .await
                .map_err(|error| match error {
                    // If the tighter window cannot fit the retry, the original
                    // provider rejection still ended this step.
                    RunError::ContextLengthExceeded(None) => {
                        RunError::ContextLengthExceeded(overflow_detail.take())
                    }
                    other => other,
                })?;
                budget.input += reserved;
                let start = messages.len();
                loop {
                    messages.append(&mut additions);
                    if let Some(presentation) = observation {
                        // Only sample after summaries and cooldowns. A committed
                        // request (including an overflow retry) reuses its suffix.
                        self.await_model_admission().await?;
                        if let Some(note) = self
                            .resource_note(
                                presentation,
                                provider,
                                config,
                                budget.input.saturating_sub(
                                    conversation.request(settings, messages).pressure(),
                                ),
                            )
                            .await?
                        {
                            messages.push(note);
                        }
                    }
                    suffix_len = messages.len() - start;
                    let request = conversation.request(settings, messages);
                    if suffix_len > 0 && request.pressure() > budget.input {
                        return Err(RunError::ContextLengthExceeded(overflow_detail));
                    }
                    if observation.is_none() {
                        self.await_model_admission().await?;
                    }
                    self.check_handover()?;
                    if request_cursor
                        .record(
                            self,
                            patina_store::run_steps::StepKind::ModelRequest,
                            ledger::RequestRef {
                                suffix_len,
                                batch: fresh.then_some(&batch),
                                step: text_part.step,
                                provider,
                                model: &config.model_name,
                                base_seq,
                                conversation,
                                messages,
                                usage,
                                input_budget: budget.input,
                                continuation,
                                phase: None,
                            },
                            ledger_history,
                        )
                        .await?
                    {
                        break;
                    }
                    messages.truncate(start);
                    batch = run_messages::pending(self.pool, self.run.fence).await?;
                    additions = instruction_suffix(&notes, &batch);
                }
                fresh = false;
            } else {
                if call_limit_reached {
                    return Err(model_call_limit_exceeded());
                }
                self.await_model_admission().await?;
                self.check_handover()?;
            }
            let request = conversation.request(settings, messages);
            let estimated = request.estimate();
            let input = request.messages_after_dropping(0);
            match self
                .request_step(
                    source,
                    &ModelRequest {
                        context_remaining: Some(budget.input.saturating_sub(request.pressure())),
                        generation: {
                            let purpose = if output_recovery {
                                Purpose::TruncationRecovery
                            } else if self.run.workflow_id.is_some() {
                                Purpose::WorkflowStep
                            } else if self.run.team_root_id.is_some() {
                                Purpose::TeamTurn
                            } else {
                                Purpose::Main
                            };
                            let step = i64::from(text_part.step) - i64::from(output_recovery);
                            let scope =
                                match (conversation.overflow_retried, conversation.repaired()) {
                                    (true, true) => "overflow-repaired",
                                    (false, true) => "repaired",
                                    (true, false) => "overflow",
                                    (false, false) => "",
                                };
                            let mut generation = purpose.generation(self.run.fence, step, scope);
                            generation.compacted = revision != conversation.revision;
                            generation
                        },
                        input_estimate: estimated,
                        config,
                        instructions: request.instructions,
                        messages: &input,
                        tools: request.tools,
                    },
                    usage,
                    Some(text_part),
                )
                .await
            {
                Err(error @ RunError::RequestRejected(..)) => {
                    if messages.iter().any(|m| m.role == Role::Assistant)
                        || !conversation.repair()?
                        || conversation.request(settings, messages).pressure() > budget.input
                    {
                        return Err(error);
                    }
                    // Checkpoint before admission can park the run. Keep the
                    // committed input and steering suffix byte-for-byte.
                    self.check_handover()?;
                    request_cursor
                        .record(
                            self,
                            patina_store::run_steps::StepKind::ModelRequest,
                            ledger::RequestRef {
                                suffix_len,
                                batch: None,
                                step: text_part.step,
                                provider,
                                model: &config.model_name,
                                base_seq,
                                conversation,
                                messages,
                                usage,
                                input_budget: budget.input,
                                continuation,
                                phase: None,
                            },
                            ledger_history,
                        )
                        .await?;
                }
                Err(RunError::ContextLengthExceeded(detail)) if !conversation.overflow_retried => {
                    overflow_detail = detail;
                    conversation.overflow_retried = true;
                    phase = Some(ContextCompactionPhase::Overflow);
                }
                Err(RunError::RateLimited(retry_delay, _)) => {
                    let delay = retry_delay.unwrap_or_else(|| backoff(retries));
                    retries = retries.saturating_add(1);
                    let until = self.provider_cooldown(delay).await?;
                    if request_controls(self.pool, self.run.fence, i64::from(text_part.step))
                        .await?
                        .call_limit_reached
                    {
                        return Err(attempts::exhausted(
                            patina_store::ledger::Dimension::ModelAttempts,
                        ));
                    }
                    self.wait_for_provider(until).await?;
                }
                Ok(turn) => {
                    conversation.observe(
                        estimated,
                        turn.usage
                            .as_ref()
                            .and_then(|report| report.usage.input_tokens),
                    );
                    return Ok(turn);
                }
                result => return result,
            }
        }
    }

    async fn cooling_until(&self) -> Result<Option<chrono::DateTime<chrono::Utc>>, RunError> {
        match model_admission(self.pool, self.run.fence).await? {
            ModelAdmission::Credit(reset) => {
                Err(RunError::Limit(LimitReason::ProviderCredit, reset))
            }
            ModelAdmission::Window(until, subscription) => Err(RunError::Limit(
                if subscription {
                    LimitReason::SubscriptionWindow
                } else {
                    LimitReason::RateLimit
                },
                Some(until),
            )),
            ModelAdmission::CoolingUntil(until) => Ok(Some(until)),
            ModelAdmission::Ready => Ok(None),
            ModelAdmission::CancelRequested => Err(RunError::Cancelled),
            ModelAdmission::FenceLost => Err(RunError::FenceLost),
        }
    }

    async fn await_model_admission(&self) -> Result<(), RunError> {
        while let Some(until) = self.cooling_until().await? {
            self.wait_for_provider(until).await?;
        }
        Ok(())
    }

    async fn provider_cooldown(
        &self,
        delay: Duration,
    ) -> Result<chrono::DateTime<chrono::Utc>, RunError> {
        let until = chrono::Utc::now()
            .checked_add_signed(
                chrono::TimeDelta::from_std(delay).unwrap_or(chrono::TimeDelta::MAX),
            )
            .unwrap_or(chrono::DateTime::<chrono::Utc>::MAX_UTC);
        record_run_cooldown(self.pool, self.run.fence, until, CooldownReason::Transient)
            .await?
            .ok_or(RunError::FenceLost)
    }

    async fn wait_for_provider(
        &self,
        until: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), RunError> {
        tracing::debug!(
            reason = "provider_cooldown",
            "running model request deferred"
        );
        let delay = (until - chrono::Utc::now()).to_std().unwrap_or_default();
        let now = Instant::now();
        let wake = now + delay.min(Duration::from_mins(1));
        let wake = self.deadline.map_or(wake, |at| wake.min(at));
        let cancelled = tokio::select! {
            biased;
            () = self.cancellation.cancelled() => true,
            () = tokio::time::sleep_until(wake) => false,
        };
        if self.deadline.is_some_and(|at| Instant::now() >= at) {
            Err(RunError::Failed(RunFailure {
                reason: Some(FailureReason::Deadline),
                ..rate_limited_failure()
            }))
        } else if cancelled {
            Err(RunError::Cancelled)
        } else {
            Ok(())
        }
    }

    async fn request_step(
        &self,
        source: &ModelSource<'_>,
        request: &ModelRequest<'_>,
        totals: &mut UsageTotals,
        text_part: Option<&mut TextPart>,
    ) -> Result<Turn, RunError> {
        use patina_store::run_anomalies::CallClose;
        let step = text_part.as_ref().map(|part| part.step);
        let result = self
            .stream_step(source, request, totals, text_part, None)
            .await;
        if let Err(RunError::Limit(
            reason @ (LimitReason::SubscriptionWindow | LimitReason::RateLimit),
            Some(until),
        )) = &result
        {
            let cooldown = if *reason == LimitReason::SubscriptionWindow {
                CooldownReason::SubscriptionWindow
            } else {
                CooldownReason::RateLimited
            };
            let reset = record_run_cooldown(self.pool, self.run.fence, *until, cooldown)
                .await?
                .ok_or(RunError::FenceLost)?;
            // Count timed throttles across leases before deciding to park.
            // The shared cooldown still applies when an anomaly stops this run.
            if *reason == LimitReason::RateLimit
                && let Some(step) = step
                && self.stop_after_call(CallClose::RateLimited(step)).await?
            {
                return Err(control::anomaly_stop());
            }
            let calls = request_controls(
                self.pool,
                self.run.fence,
                i64::from(step.unwrap_or_default()),
            )
            .await?;
            return Err(RunError::Limit(
                if calls.call_limit_reached {
                    LimitReason::ModelCalls
                } else {
                    *reason
                },
                Some(reset),
            ));
        }
        let close = match (step, &result) {
            (Some(step), Err(RunError::RateLimited(..))) => CallClose::RateLimited(step),
            (
                Some(step),
                Ok(_)
                | Err(
                    RunError::ProviderFailed(..)
                    | RunError::RequestRejected(..)
                    | RunError::ContextLengthExceeded(_),
                ),
            ) => CallClose::Completed(step),
            (None, _) => CallClose::Auxiliary,
            _ => return result,
        };
        let closing = self.interrupted.closing(step.and(result.as_ref().ok()));
        if self.stop_after_call(close).await? {
            if let Err(RunError::RateLimited(delay, _)) = &result {
                self.provider_cooldown(delay.unwrap_or_else(|| backoff(0)))
                    .await?;
            }
            return Err(control::anomaly_stop());
        }
        closing.recorded();
        result
    }

    async fn stop_after_call(
        &self,
        close: patina_store::run_anomalies::CallClose,
    ) -> Result<bool, RunError> {
        let action = self
            .policies()
            .retry_storm
            .unwrap_or(patina_contracts::v1::AnomalyAction::Report);
        Ok(
            patina_store::run_anomalies::model_closed(self.pool, self.run.fence, close, action)
                .await?,
        )
    }

    async fn provider_error(
        &self,
        mut error: ProviderError,
        provider: &str,
        model: &str,
        disclosed: bool,
    ) -> RunError {
        use patina_store::provider_capacity::{CreditSignal, observe_credit};
        if patina_providers::shared_credit_exhausted(&error)
            && let Err(e) =
                observe_credit(self.pool, self.run.fence, CreditSignal::StructuredRefusal).await
        {
            return e.into();
        }
        if disclosed
            && let ProviderError::Http {
                error_type,
                error_code,
                message,
                ..
            } = &mut error
        {
            *error_type = None;
            *error_code = None;
            *message = None;
        }
        RunError::from_provider(error, provider, model)
    }

    async fn stream_step(
        &self,
        source: &ModelSource<'_>,
        request: &ModelRequest<'_>,
        totals: &mut UsageTotals,
        mut text_part: Option<&mut TextPart>,
        delegation: Option<uuid::Uuid>,
    ) -> Result<Turn, RunError> {
        let (stream, receipt, disclosed) =
            match Box::pin(self.ledger_request(source, request, delegation)).await? {
                attempts::Started::Replay(turn) => return Ok(*turn),
                attempts::Started::Stream(receipt, stream, disclosed) => {
                    (stream, receipt, disclosed)
                }
            };
        let mut turn = Turn {
            text: String::new(),
            assistant: Message::assistant(),
            usage: None,
        };
        let provider = match source {
            ModelSource::ApiKey(provider) => provider.get_name(),
            ModelSource::Subscription(source) => source.provider_name(),
        };
        let (result, buffered) = observe_stream_usage(Box::pin(self.read_model_stream(
            stream,
            &mut turn,
            text_part.as_deref_mut(),
            provider,
            &request.config.model_name,
            disclosed,
        )))
        .await;
        let interrupted = matches!(result, Err(RunError::Cancelled));
        if interrupted {
            turn.keep_interrupted_usage(&request.config.model_name, buffered);
        }
        if result.is_ok() {
            turn.stamp(provider, &request.config.model_name);
        }
        let closing = self
            .interrupted
            .closing((text_part.is_some() && result.is_ok()).then_some(&turn));
        turn.record_call(self.pool, receipt, result.is_err(), interrupted)
            .await?;
        if interrupted {
            totals.record(turn.usage.as_ref().map(|report| &report.usage));
            // Normal emission stops on cancellation. The fenced usage write
            // can still close accounting before the supervisor ends the run.
            append_run_event(
                self.pool,
                self.run.fence,
                "usage.reported",
                &totals.event(true),
            )
            .await?;
            return Err(RunError::Cancelled);
        }
        if result.is_err()
            && !matches!(&result, Err(RunError::FenceLost))
            && let Some(text_part) = text_part.as_deref_mut()
        {
            text_part.discard_turn(self).await?;
        }
        if (matches!(&result, Err(RunError::ContextLengthExceeded(_)))
            || result.is_err() && text_part.is_none())
            && let Some(report) = &turn.usage
            && report.usage != Usage::default()
        {
            totals.record(Some(&report.usage));
            self.emit("usage.reported", &totals.event(false)).await?;
        }
        result?;
        // Replays return before reading the stream. Empty or interrupted
        // streams do not establish that the provider accepted the call.
        if !turn.interrupted() && (turn.usage.is_some() || !turn.assistant.content.is_empty()) {
            patina_store::provider_capacity::observe_credit(
                self.pool,
                self.run.fence,
                patina_store::provider_capacity::CreditSignal::SuccessfulCall,
            )
            .await?;
        }
        closing.recorded();
        Ok(turn)
    }

    async fn read_model_stream(
        &self,
        mut stream: MessageStream,
        turn: &mut Turn,
        mut text_part: Option<&mut TextPart>,
        provider: &str,
        model: &str,
        disclosed: bool,
    ) -> Result<(), RunError> {
        loop {
            let flush_at = text_part
                .as_deref_mut()
                .and_then(|part| part.flush_at(&turn.text));
            let item = tokio::select! {
                biased;
                () = self.cancellation.cancelled() => return Err(RunError::Cancelled),
                () = text_stream::wait_to_flush(flush_at) => {
                    if let Some(part) = text_part.as_deref_mut() {
                        part.flush(self, &turn.text).await?;
                    }
                    continue;
                },
                item = stream.next() => item,
            };
            let Some(item) = item else { return Ok(()) };
            let (message, usage) = match item {
                Ok(item) => item,
                Err(error) => {
                    return Err(self.provider_error(error, provider, model, disclosed).await);
                }
            };
            if let Some(report) = usage {
                observe_counters(report.usage);
                turn.usage = Some(report);
            }
            if let Some(message) = message {
                let sent = text_part.as_deref().map_or(0, TextPart::sent_in_turn);
                let previous = (sent > 0 && message.metadata.responses_finalized.is_some())
                    .then(|| std::mem::take(&mut turn.text));
                turn.append(message)?;
                if let Some(previous) = previous
                    && !turn.text.starts_with(&previous[..sent])
                    && let Some(text_part) = text_part.as_deref_mut()
                {
                    // Already delivered deltas are immutable. The finalized text starts a new part.
                    text_part.close(self).await?;
                }
            }
        }
    }

    async fn finish_text(
        &self,
        text: String,
        citations: Vec<WebCitation>,
        validator: Option<&jsonschema::Validator>,
        part_id: &str,
    ) -> Result<RunResult, RunError> {
        if text.is_empty() && validator.is_none() {
            return Err(RunError::Failed(failure(
                FailureCode::ProviderError,
                "The generation contained no text.",
            )));
        }
        if let Some(validator) = validator
            && !serde_json::from_str(&text).is_ok_and(|value| validator.is_valid(&value))
        {
            return Err(RunError::Failed(RunFailure {
                code: FailureCode::ProviderError,
                message: "The final answer did not match the output schema.".into(),
                reason: Some(FailureReason::OutputSchemaMismatch),
            }));
        }
        self.emit_citations(&citations, part_id).await?;
        Ok(RunResult::Text { text, citations })
    }

    async fn emit_citations(
        &self,
        citations: &[WebCitation],
        part_id: &str,
    ) -> Result<(), RunError> {
        for (index, citation) in citations.iter().enumerate() {
            let mut payload = serde_json::Map::from_iter([
                ("partId".to_owned(), json!(part_id)),
                ("sourceId".to_owned(), json!(format!("src-{}", index + 1))),
                ("url".to_owned(), json!(citation.url)),
            ]);
            if let Some(title) = &citation.title {
                payload.insert("title".to_owned(), json!(title));
            }
            if let Some(cited_text) = &citation.cited_text {
                payload.insert("citedText".to_owned(), json!(cited_text));
            }
            self.emit("citation", &Value::Object(payload)).await?;
        }
        Ok(())
    }

    async fn finish_context_usage(
        &self,
        result: Result<Turn, RunError>,
        usage: &UsageTotals,
    ) -> Result<Turn, RunError> {
        if matches!(&result, Err(RunError::ContextLengthExceeded(_))) && usage.calls > 0 {
            self.emit("usage.reported", &usage.event(true)).await?;
        }
        result
    }

    async fn emit(&self, event_type: &str, payload: &Value) -> Result<(), RunError> {
        if self.cancellation.is_cancelled() {
            return Err(RunError::Cancelled);
        }
        match append_run_event(self.pool, self.run.fence, event_type, payload).await? {
            LeaseState::Active => Ok(()),
            LeaseState::CancelRequested => Err(RunError::Cancelled),
            LeaseState::FenceLost => Err(RunError::FenceLost),
        }
    }
}

fn backoff(retries: u32) -> Duration {
    let upper_ms = 1_000_u64 << retries.min(5);
    Duration::from_millis(rand::random_range(upper_ms / 2..=upper_ms))
}

fn provider_instructions(run: &ClaimedRun) -> String {
    // The provider port has one instruction channel, so preserve both instruction texts in order.
    ["system", "developer"]
        .into_iter()
        .filter_map(|role| run.instructions.as_ref()?.get(role)?.as_str())
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn provider_tools(
    run: &ClaimedRun,
    provider: &str,
    catalog: &Catalog,
    has_skills: bool,
) -> Vec<Tool> {
    use patina_tools::mcp::discovery::{CALL, SEARCH};

    let mut provider_tools = catalog.provider_tools();
    if run.output_schema.is_some()
        && is_gemini_provider(provider)
        && patina_store::profiles::effective_model(&run.settings, run.model.as_deref())
            .is_some_and(is_gemini_25_or_older)
    {
        // Gemini 2.x cannot combine a schema and function tools. Omit
        // automatic declarations, retaining the rejection for requested tools.
        let explicit_discovery =
            run.gateway_requested || run.external_servers > 0 || discovery::has_workflows(catalog);
        provider_tools.retain(|tool| match tool.name.as_ref() {
            crate::gateway::platform::MODEL_TOOL_NAME | patina_tools::problem::NAME => false,
            crate::skills::TOOL_NAME => has_skills,
            SEARCH | CALL => explicit_discovery,
            _ => true,
        });
    }
    provider_tools
}

fn cache_config(config: ModelConfig, run: &ClaimedRun, provider: &str) -> ModelConfig {
    use sha2::{Digest, Sha256};
    match provider {
        "anthropic" | "claude" => config.with_cache_ttl("1h"),
        "openai" | "chatgpt_codex" | "antigravity" => {
            // Fixed-width UUID bytes keep the tenant and session boundaries unambiguous.
            let digest = Sha256::new()
                .chain_update(run.fence.application_id.0.as_bytes())
                .chain_update(run.session_id.0.as_bytes())
                .finalize();
            let mut key = String::with_capacity(64);
            for byte in digest {
                use std::fmt::Write as _;
                let _ = write!(key, "{byte:02x}");
            }
            config.with_merged_request_params(HashMap::from([(
                "prompt_cache_key".into(),
                json!(key),
            )]))
        }
        _ => config,
    }
}

fn requested_effort(run: &ClaimedRun) -> Option<&str> {
    run.reasoning_effort
        .as_deref()
        .or_else(|| run.settings.get("effort").and_then(Value::as_str))
}

fn base_model(run: &ClaimedRun, provider: &str, model: &str) -> Result<ModelConfig, RunError> {
    use oi_kit_provider_types::{canonical::ThinkingMode, model::ThinkingOverride};
    use patina_contracts::admin::ModelThinkingMode;

    let mut config = ModelConfig::new(model).with_default_max_tokens(Some(run.max_output_tokens));
    let Some(pinned) = &run.pinned else {
        return Ok(config);
    };
    let caps = &pinned.capabilities;
    if provider != "chatgpt_codex" {
        config.max_tokens = Some(pinned.output_limit(run.max_output_tokens));
    }
    if provider == "antigravity" && !pinned.variants.is_empty() {
        config.model_name = patina_providers::antigravity::resolve_variant(
            model,
            &pinned.variants,
            requested_effort(run),
        )
        .map_err(|_| {
            RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The model does not offer this reasoningEffort.",
            ))
        })?;
    }
    let thinking = if matches!(provider, "anthropic" | "claude") {
        caps.thinking_supported.map(|supported| ThinkingOverride {
            supported,
            mode: match caps.thinking_mode {
                Some(ModelThinkingMode::Adaptive) => Some(ThinkingMode::Adaptive),
                Some(ModelThinkingMode::AlwaysOnAdaptive) => Some(ThinkingMode::AlwaysOnAdaptive),
                Some(ModelThinkingMode::Budget) => Some(ThinkingMode::Enabled),
                _ => None,
            },
        })
    } else if is_gemini_provider(provider) {
        pinned.google_thinking.map(|supported| ThinkingOverride {
            supported,
            mode: None,
        })
    } else {
        None
    };
    if let Some(thinking) = thinking {
        config = config.with_thinking_override(thinking);
    }
    Ok(config)
}

fn model_config(
    run: &ClaimedRun,
    provider: &str,
    has_function_tools: bool,
    codex_filters: bool,
) -> Result<(ModelConfig, Option<jsonschema::Validator>), RunError> {
    let model = patina_store::profiles::effective_model(&run.settings, run.model.as_deref())
        .filter(|model| !model.is_empty())
        .ok_or_else(|| {
            RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The profile has no configured model.",
            ))
        })?;
    let config = base_model(run, provider, model)?;
    if config.max_output_tokens() < MIN_OUTPUT_TOKENS {
        return Err(RunError::Failed(failure(
            FailureCode::UnsupportedCapability,
            "The profile cannot enforce maxOutputTokens.",
        )));
    }
    if !patina_store::profiles::allows_reasoning_effort(
        &run.settings,
        Some(model),
        run.reasoning_effort.as_deref(),
    ) {
        return Err(RunError::Failed(failure(
            FailureCode::UnsupportedCapability,
            "The profile revision does not allow this reasoningEffort.",
        )));
    }
    let mut params = HashMap::from([
        ("store".to_owned(), json!(false)),
        ("truncation".to_owned(), json!("disabled")),
        ("service_tier".to_owned(), json!("default")),
    ]);
    let effort = requested_effort(run);
    let uses_native_thinking =
        matches!(provider, "anthropic" | "claude") || is_gemini_provider(provider);
    if let Some(effort) = effort.filter(|_| !uses_native_thinking) {
        params.insert("reasoning_effort".to_owned(), json!(effort));
    }
    let validator = if let Some(schema) = &run.output_schema {
        let supports_schema = match provider {
            "anthropic" | "claude" => anthropic::supports_json_response_schema(model),
            _ if is_gemini_provider(provider) => google::supports_json_response_schema(model),
            _ => true,
        };
        if !supports_schema {
            return Err(RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The model does not support outputSchema.",
            )));
        }
        if has_function_tools && is_gemini_provider(provider) && is_gemini_25_or_older(model) {
            return Err(RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The model cannot combine outputSchema with tools.",
            )));
        }
        params.insert(
            "response_format".to_owned(),
            json!({
                "type": "json_schema",
                "json_schema": { "name": "router_output", "strict": true, "schema": schema }
            }),
        );
        Some(jsonschema::validator_for(schema).map_err(|_| {
            RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The output schema is not supported.",
            ))
        })?)
    } else {
        None
    };
    let mut config = config.with_merged_request_params(params);
    if uses_native_thinking {
        let effort = match effort {
            Some("minimal") => Some(ThinkingEffort::Low),
            Some(effort) => effort.parse().ok(),
            None => None,
        };
        if let Some(effort) = effort {
            config = config.with_thinking_effort(effort);
        }
    }
    // Apply formatter restrictions before the same config reaches provider dispatch.
    let schema_excludes_search = run.output_schema.is_some()
        && (matches!(provider, "anthropic" | "claude")
            || (is_gemini_provider(provider) && is_gemini_25_or_older(model)));
    let filters_unavailable = provider == "chatgpt_codex"
        && !codex_filters
        && matches!(&run.web_search, EffectiveWebSearch::Enabled { domains, .. } if !domains.is_empty());
    if !schema_excludes_search
        && !filters_unavailable
        && let Some(web_search) =
            native_web_search_param(&run.web_search, provider, model, has_function_tools)
    {
        config = config.with_web_search(web_search);
    }
    // The session's profile revision decided which images were accepted, so it decides what the formatter sends.
    config.supports_vision = Some(run.image_input);
    Ok((cache_config(config, run, provider), validator))
}

fn native_web_search_param(
    web_search: &EffectiveWebSearch,
    provider: &str,
    model: &str,
    has_function_tools: bool,
) -> Option<WebSearchParam> {
    let EffectiveWebSearch::Enabled { mode, domains } = web_search else {
        return None;
    };
    // `cached` means no live fetch. Only the OpenAI search tool has such a mode; the
    // others would turn it into a live search and breach the application's cap.
    if *mode == EffectiveSearchMode::Cached && !matches!(provider, "openai" | "chatgpt_codex") {
        return None;
    }
    if is_gemini_provider(provider)
        && (!domains.is_empty() || (has_function_tools && is_gemini_25_or_older(model)))
    {
        return None;
    }
    let mode = match mode {
        EffectiveSearchMode::Cached => WebSearchMode::Cached,
        EffectiveSearchMode::Live => WebSearchMode::Live,
    };
    Some(WebSearchParam {
        mode,
        allowed_domains: domains.clone(),
        // One paid search per response, even when metering changes mid-session.
        max_uses: (provider == "anthropic").then_some(1),
    })
}

fn is_gemini_provider(provider: &str) -> bool {
    matches!(provider, "google" | "gemini" | "antigravity")
}

fn is_gemini_25_or_older(model: &str) -> bool {
    let lower = model.to_ascii_lowercase();
    let name = lower.rsplit('/').next().unwrap_or(&lower);
    let Some(rest) = name.strip_prefix("gemini-") else {
        return false;
    };
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    !digits.parse::<u32>().is_ok_and(|major| major >= 3)
}

fn instruction_suffix(notes: &[Message], batch: &[run_messages::PendingMessage]) -> Vec<Message> {
    notes
        .iter()
        .cloned()
        .chain(batch.iter().map(|row| {
            let mut message = Message::user().with_content(MessageContentBlock::text(&row.body));
            if row.from_agent {
                message.metadata.user_visible = false;
            }
            message
        }))
        .collect()
}

fn append_response_text(target: &mut String, chunk: &str) -> Result<(), RunError> {
    if chunk.len() > MAX_TEXT_BYTES - target.len() {
        return Err(output_limit(
            "The generation exceeded the response size limit.",
        ));
    }
    target.push_str(chunk);
    Ok(())
}

type CitationKey = (String, Option<String>, Option<String>);

fn collect_citations(
    content: &[MessageContentBlock],
    seen: &mut HashSet<CitationKey>,
    out: &mut Vec<WebCitation>,
) {
    for block in content {
        let MessageContentBlock::WebCitation(citation) = block else {
            continue;
        };
        if citation.url.is_empty() {
            continue;
        }
        let key = (
            citation.url.clone(),
            citation.title.clone(),
            citation.cited_text.clone(),
        );
        if seen.insert(key) {
            out.push(WebCitation {
                url: citation.url.clone(),
                title: citation.title.clone(),
                cited_text: citation.cited_text.clone(),
            });
        }
    }
}

#[derive(Deserialize, Serialize)]
struct StoredMessage {
    version: u32,
    #[serde(with = "HistoryMessage")]
    message: Message,
}

#[derive(Deserialize, Serialize)]
#[serde(remote = "Message", rename_all = "camelCase")]
struct HistoryMessage {
    id: Option<String>,
    role: Role,
    created: i64,
    // The oi-kit Message deserializer can sanitize and log content on read.
    content: Vec<MessageContentBlock>,
    metadata: MessageMetadata,
}

// Tool-result images stay live during the run, but committing multi-megabyte base64
// blobs to session_history would exhaust HISTORY_LOAD_MAX_BYTES and waste vision tokens
// on every later turn. Top-level user images and parked mid-turn checkpoints stay intact.
fn strip_tool_images_for_history(messages: &mut [Message]) {
    for message in messages {
        for block in &mut message.content {
            let MessageContentBlock::ToolResponse(response) = block else {
                continue;
            };
            let Ok(result) = &mut response.tool_result else {
                continue;
            };
            for item in &mut result.content {
                if matches!(item, ContentBlock::Image(_)) {
                    *item = ContentBlock::text(HISTORY_TOOL_IMAGE_OMITTED);
                }
            }
        }
    }
}

fn encode_session_history(mut messages: Vec<Message>) -> Result<Vec<Value>, RunError> {
    // Workflow limits belong to this run and its recovery checkpoints.
    messages.retain(|message| message.role != Role::User || !message.is_turn_context());
    strip_tool_images_for_history(&mut messages);
    encode_history(messages.into_iter())
}

fn encode_history(messages: impl Iterator<Item = Message>) -> Result<Vec<Value>, RunError> {
    messages
        .map(|message| {
            serde_json::to_value(StoredMessage {
                version: HISTORY_VERSION,
                message,
            })
        })
        .collect::<Result<_, _>>()
        .map_err(|_| RunError::Store)
}

fn request_history(
    history: SessionHistory,
    provider: &str,
    model: &str,
) -> Result<Vec<Vec<Message>>, RunError> {
    let mut turns: Vec<Vec<Message>> = Vec::new();
    let mut turn_start = None;
    for item in history.items {
        let StoredMessage {
            version,
            mut message,
        } = serde_json::from_value(item.item).map_err(|_| RunError::Store)?;
        if version != HISTORY_VERSION {
            return Err(RunError::Store);
        }
        if item.provider != provider || item.model != model {
            message.id = None;
            message.metadata.inference = None;
            message.metadata.responses_output = None;
            message.content.retain_mut(|block| match block {
                MessageContentBlock::Thinking(_)
                | MessageContentBlock::RedactedThinking(_)
                | MessageContentBlock::Reasoning(_)
                | MessageContentBlock::ConversationCompacted(_)
                | MessageContentBlock::ServerToolUse(_)
                | MessageContentBlock::ServerToolResult(_)
                | MessageContentBlock::WebCitation(_) => false,
                MessageContentBlock::ToolRequest(call) => {
                    call.metadata = None;
                    call.tool_meta = None;
                    true
                }
                MessageContentBlock::ToolResponse(result) => {
                    result.metadata = None;
                    true
                }
                MessageContentBlock::Text(text) => {
                    text.meta = None;
                    true
                }
                MessageContentBlock::Image(image)
                    if !supports_image_urls(provider)
                        && image
                            .meta
                            .as_ref()
                            .is_some_and(|meta| meta.0.contains_key("patinaImageUrl")) =>
                {
                    false
                }
                MessageContentBlock::Image(image) => {
                    if let Some(meta) = &mut image.meta {
                        meta.0.retain(|key, _| {
                            supports_image_urls(provider)
                                && matches!(key.as_str(), "patinaImageUrl" | "patinaImageDetail")
                        });
                        if meta.0.is_empty() {
                            image.meta = None;
                        }
                    }
                    true
                }
                _ => true,
            });
        }
        if !message.content.is_empty() || message.metadata.responses_output.is_some() {
            if turn_start != Some(item.turn_first_seq) {
                turn_start = Some(item.turn_first_seq);
                turns.push(Vec::new());
            }
            turns.last_mut().ok_or(RunError::Store)?.push(message);
        }
    }
    patina_store::session_history::retain_interrupted_tail(&mut turns);
    Ok(turns)
}

#[derive(Deserialize, Serialize)]
struct Turn {
    text: String,
    #[serde(with = "HistoryMessage")]
    assistant: Message,
    usage: Option<ProviderUsage>,
}

impl Turn {
    async fn record_call(
        &self,
        pool: &PgPool,
        receipt: patina_store::ledger::provider::Receipt,
        failed: bool,
        interrupted: bool,
    ) -> Result<(), RunError> {
        let (call_usage, web_search) = operator_cost::usage(self.usage.as_ref());
        let estimated_output = (call_usage.output_tokens.is_none()
            && !self.assistant.content.is_empty())
        .then(|| i64::try_from(context::message_tokens(&self.assistant)).unwrap_or(i64::MAX));
        let completion = Completion {
            reasons: operator_cost::reasons(self.usage.as_ref()),
            stop: Some(if interrupted {
                "interrupted"
            } else if failed {
                "stream_error"
            } else if self.output_exhausted() {
                "output_limit"
            } else if self.paused() {
                "paused"
            } else if self.interrupted() {
                "interrupted"
            } else {
                "completed"
            }),
            truncated: (!interrupted).then(|| self.output_exhausted()),
        };
        let response = if failed {
            None
        } else {
            Some(serde_json::to_vec(self).map_err(|_| RunError::Store)?)
        };
        attempts::finish(
            pool,
            receipt,
            patina_store::ledger::provider::Observation::Usage {
                usage: &call_usage,
                search: web_search,
                estimated_output,
                completion,
                response: response.as_deref(),
            },
        )
        .await?;
        Ok(())
    }

    fn keep_interrupted_usage(&mut self, model: &str, buffered: Usage) {
        if buffered != Usage::default() {
            self.usage
                .get_or_insert_with(|| ProviderUsage::new(model.to_owned(), buffered))
                .usage = buffered;
        }
    }

    fn stamp(&mut self, provider: &str, model: &str) {
        self.assistant
            .metadata
            .inference
            .get_or_insert_with(|| InferenceMetadata {
                provider: provider.into(),
                requested_model: model.into(),
                resolved_model: None,
                provider_session_id: None,
            });
    }

    fn append(&mut self, message: Message) -> Result<(), RunError> {
        let metadata = &mut self.assistant.metadata;
        let incoming = message.metadata;
        metadata.output_token_limit_reached |= incoming.output_token_limit_reached;
        metadata.user_visible &= incoming.user_visible;
        metadata.agent_visible &= incoming.agent_visible;
        metadata.steer |= incoming.steer;
        metadata.turn_context |= incoming.turn_context;
        metadata.compaction_summary |= incoming.compaction_summary;
        metadata.hide_response |= incoming.hide_response;
        metadata.inference = incoming.inference.or(metadata.inference.take());
        metadata.usage = incoming.usage.or(metadata.usage.take());
        metadata.operation_logs.extend(incoming.operation_logs);
        if let Some(operations) = incoming.operations {
            metadata
                .operations
                .get_or_insert_with(Default::default)
                .extend(*operations);
        }
        self.assistant.id = message.id.or(self.assistant.id.take());
        let finalized = incoming.responses_finalized;
        if finalized.is_some() {
            self.text.clear();
            self.assistant.content.clear();
        }
        let preserve_boundaries = finalized.is_some() || incoming.responses_output.is_some();
        let mut opens_text_block = incoming.text_block_start;
        if incoming.responses_output.is_some() {
            metadata.responses_output = incoming.responses_output;
        }
        for block in finalized.unwrap_or(message.content) {
            if let Some(text) = block.as_text() {
                append_response_text(&mut self.text, text)?;
            }
            let opens_block = matches!(block, MessageContentBlock::Text(_))
                && std::mem::take(&mut opens_text_block);
            if !preserve_boundaries
                && !opens_block
                && let MessageContentBlock::Text(text) = &block
                && let Some(MessageContentBlock::Text(previous)) = self.assistant.content.last_mut()
                && text.meta.is_none()
                && text.annotations.is_none()
                && previous.meta.is_none()
                && previous.annotations.is_none()
            {
                previous.text.push_str(&text.text);
                continue;
            }
            self.assistant.content.push(block);
        }
        Ok(())
    }

    fn paused(&self) -> bool {
        self.usage.as_ref().is_some_and(|report| {
            report
                .finish_reasons
                .as_ref()
                .is_some_and(|reasons| reasons.iter().any(|reason| reason == "pause_turn"))
        })
    }

    fn has_finish_reason(&self, matches: impl Fn(&str) -> bool) -> bool {
        self.usage
            .as_ref()
            .and_then(|report| report.finish_reasons.as_ref())
            .is_some_and(|reasons| reasons.iter().any(|reason| matches(reason)))
    }

    fn output_exhausted(&self) -> bool {
        self.assistant.metadata.output_token_limit_reached
            || self.has_finish_reason(|reason| {
                matches!(
                    reason,
                    "length" | "max_tokens" | "MAX_TOKENS" | "max_output_tokens"
                )
            })
    }

    fn interrupted(&self) -> bool {
        // Gemini emits STOP for complete text and function calls alike. EOF
        // and other terminal reasons cannot authorize dispatch or a commit.
        if self
            .assistant
            .metadata
            .inference
            .as_ref()
            .is_some_and(|m| is_gemini_provider(&m.provider))
        {
            return !self.output_exhausted()
                && !self.has_finish_reason(|reason| reason.eq_ignore_ascii_case("stop"));
        }
        self.has_finish_reason(|reason| matches!(reason, "content_filter" | "cancelled"))
            || (!self.output_exhausted() && self.has_finish_reason(|reason| reason == "incomplete"))
    }

    fn incomplete(&self) -> bool {
        self.output_exhausted() || self.interrupted()
    }
}

#[cfg(test)]
mod replay_fixtures;

#[cfg(test)]
mod tests;

#[expect(
    clippy::too_many_arguments,
    reason = "The checkpoint captures the complete interrupted turn"
)]
fn pending_park(
    step: u32,
    base_seq: i64,
    messages: &[Message],
    conversation: &compaction::Conversation,
    ledger_history: &[Vec<Message>],
    input_budget: usize,
    usage: &UsageTotals,
    seen: &HashSet<String>,
    pending: tool_calls::Pending,
) -> RunError {
    let Ok(messages) = encode_history(messages.iter().cloned()) else {
        return RunError::Store;
    };
    let Ok(snapshot) = ledger::Snapshot::capture(conversation, ledger_history) else {
        return RunError::Store;
    };
    let Ok(checkpoint) = serde_json::to_string(&CheckpointRef {
        version: CHECKPOINT_VERSION,
        step,
        base_seq,
        messages: &messages,
        snapshot,
        overflow_retried: conversation.overflow_retried,
        input_budget,
        context_observation: conversation.observation,
        usage,
        seen,
        parked: &pending.at,
    }) else {
        return RunError::Store;
    };
    RunError::Park(Box::new(PendingPark {
        tool_call_id: pending.at.event_id,
        call: pending.call,
        checkpoint,
    }))
}

const CHECKPOINT_VERSION: u32 = 2;

fn unresumable(reason: &'static str) -> RunError {
    tracing::warn!(reason, "a parked run could not resume");
    RunError::Store
}

/// The turn of a run parked on an external task, which the resumed run continues.
#[derive(Deserialize)]
struct Checkpoint {
    version: u32,
    step: u32,
    base_seq: i64,
    messages: Vec<Value>,
    #[serde(default)]
    compacted: Option<ParkedCompaction>,
    #[serde(default)]
    snapshot: Option<ledger::Snapshot>,
    #[serde(default)]
    overflow_retried: bool,
    #[serde(default)]
    input_budget: Option<usize>,
    #[serde(default)]
    context_observation: Option<(usize, usize)>,
    #[serde(default)]
    history_dropped: usize,
    #[serde(default)]
    removed_results: Vec<(usize, usize, ToolResponse)>,
    usage: UsageTotals,
    seen: HashSet<String>,
    parked: tool_calls::Parked,
    #[serde(default)]
    results: Vec<SavedResult>,
}

#[derive(Serialize)]
struct CheckpointRef<'a> {
    version: u32,
    step: u32,
    base_seq: i64,
    messages: &'a [Value],
    snapshot: ledger::Snapshot,
    overflow_retried: bool,
    input_budget: usize,
    context_observation: Option<(usize, usize)>,
    usage: &'a UsageTotals,
    seen: &'a HashSet<String>,
    parked: &'a tool_calls::Parked,
}

#[derive(Deserialize, Serialize)]
struct ParkedCompaction {
    prefix: Vec<Value>,
    current_start: usize,
}

#[derive(Default, Deserialize, Serialize)]
struct UsageTotals {
    calls: u64,
    incomplete: bool,
    input: Option<i32>,
    output: Option<i32>,
    cache_read: Option<i32>,
    cache_write: Option<i32>,
}

impl UsageTotals {
    fn record(&mut self, usage: Option<&Usage>) {
        let usage = usage.copied().unwrap_or_default();
        let input = token_count(usage.input_tokens);
        let output = token_count(usage.output_tokens);
        let next_input = add_tokens(self.input, input);
        let next_output = add_tokens(self.output, output);
        self.incomplete |= next_input.is_none() || next_output.is_none();
        self.input = next_input.or(self.input);
        self.output = next_output.or(self.output);
        self.cache_read = self.cache_total(self.cache_read, usage.cache_read_input_tokens);
        self.cache_write = self.cache_total(self.cache_write, usage.cache_write_input_tokens);
        self.calls += 1;
    }

    fn cache_total(&self, previous: Option<i32>, reported: Option<i64>) -> Option<i32> {
        if self.calls > 0 && previous.is_none() {
            return None;
        }
        add_tokens(previous, token_count(reported))
    }

    fn event(&self, final_step: bool) -> Value {
        let mut observation = json!({
            "source": { "adapterId": ADAPTER, "protocolRevision": "1" },
            "basis": "run_cumulative", "epoch": 0, "sourceSequence": self.calls,
            "finality": if final_step { "final" } else { "interim" },
        });
        if self
            .input
            .or(self.output)
            .or(self.cache_read)
            .or(self.cache_write)
            .is_some()
        {
            let (cache_read, cache_write) = (self.cache_read, self.cache_write);
            let impossible_cache_total = self.input.is_some_and(|input| {
                i64::from(cache_read.unwrap_or(0)) + i64::from(cache_write.unwrap_or(0))
                    > i64::from(input)
            });
            let (cache_read, cache_write) = if impossible_cache_total {
                (None, None)
            } else {
                (cache_read, cache_write)
            };
            let uncached = self
                .input
                .zip(cache_read)
                .zip(cache_write)
                .map(|((input, read), write)| input - read - write);
            observation["type"] = json!("measured");
            observation["coverage"] = json!(if self.incomplete {
                "partial"
            } else {
                "complete"
            });
            observation["inputTotalTokens"] = json!(self.input);
            observation["inputUncachedTokens"] = json!(uncached);
            observation["cacheReadTokens"] = json!(cache_read);
            observation["cacheWriteTokens"] = json!(cache_write);
            observation["outputTotalTokens"] = json!(self.output);
            observation["reasoningTokens"] = Value::Null;
        } else {
            observation["type"] = json!("unavailable");
            observation["coverage"] = json!("unknown");
            observation["reason"] = json!("provider_did_not_report_usage");
        }
        json!({ "usage": { "inputTokens": self.input, "outputTokens": self.output, "observation": observation } })
    }
}

fn token_count(reported: Option<i64>) -> Option<i32> {
    i32::try_from(reported?).ok().filter(|value| *value >= 0)
}

fn add_tokens(previous: Option<i32>, reported: Option<i32>) -> Option<i32> {
    previous.unwrap_or(0).checked_add(reported?)
}
