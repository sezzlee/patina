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
    costs::{
        CallCreditEstimate, Completion, ModelCall, ModelCallId, Purpose, finish_model_call,
        finish_observed_call, reserve_recovery_cost,
    },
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
mod evidence;
mod interruption;
pub(crate) use interruption::Interrupted;
mod ledger;
mod manifest;
mod operator_cost;
mod plans;
pub(crate) mod resources;
pub(crate) use operator_cost::rejected_before_generation;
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
    CreditAllowanceExhausted(RunFailure),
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
    let budget = turn
        .remaining
        .map(|credits| format!("; root budget remaining: {credits} credits"))
        .unwrap_or_default();
    format!(
        "Workflow attempt {}/{}; time remaining: {} ms{budget}.",
        turn.attempt,
        turn.max_attempts,
        time.as_millis()
    )
}

pub(crate) struct SubscriptionCall<'a, 'r> {
    pub(crate) agent: &'a AgentRun<'r>,
    request: &'a ModelRequest<'a>,
    delegation: Option<uuid::Uuid>,
}

impl SubscriptionCall<'_, '_> {
    pub(crate) async fn authorize(&self) -> Result<(ModelCallId, bool), RunError> {
        let estimate = CallCreditEstimate {
            input_tokens: i64::try_from(self.request.input_estimate).unwrap_or(i64::MAX),
            output_tokens: i64::from(self.request.config.max_output_tokens()),
            search_microusd: 0,
        };
        self.agent
            .authorize_call(
                &self.request.config.model_name,
                estimate,
                true,
                self.delegation,
                self.request,
            )
            .await
    }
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
            (patina_store::execution::is_ledger(&self.run.execution_policy_version))
                .then(resources::definition),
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
        let skill_catalog = crate::skills::SkillTools::catalog(self.run.harness.is_some())
            .map_err(|_| invalid_catalog())?;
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
            self.run.harness.as_ref(),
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
        if let ModelSource::Subscription(source) = &source {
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
        let mut budget = context::Budget::new(provider, model, self.run.max_output_tokens);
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
            let notes = self.control_notes(&controls, validator.is_some())?;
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
            if let Some(reason) = controls.stopped_at {
                return Err(self
                    .finish_loop(
                        reason,
                        &source,
                        &config,
                        conversation.request(settings, messages),
                        budget.input,
                        &mut usage,
                    )
                    .await?);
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
                    self.run
                        .harness
                        .as_ref()
                        .and_then(|h| h.truncation_recovery),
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
                    let payload = if self.run.harness.is_some() {
                        control::recovery(&turn.text, &turn.assistant)
                    } else {
                        Value::Null
                    };
                    self.record_control(
                        ControlKind::OutputRecovery,
                        i64::from(next_step),
                        &payload,
                    )
                    .await?;
                    text_part.paused.clear();
                    if self.run.harness.is_none()
                        && validator.is_none()
                        && !turn.text.is_empty()
                        && !is_gemini_provider(provider)
                    {
                        let draft: String = turn.text.chars().take(4000).collect();
                        messages.push(Message::user().with_text(format!(
                            "Incomplete draft from the last response:\n{draft}"
                        )));
                    }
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
                    return Err(output_limit(if self.run.harness.is_some() {
                        "The provider reached its output limit. No recovery attempts remain."
                    } else {
                        "The model hit its output limit again after a shorter retry. Review the streamed text and any saved results, or request a smaller answer."
                    }));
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
            && !matches!(
                presentation,
                Some(resources::Presentation::Delegation { .. })
            )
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
                let observation = match presentation.filter(|_| fresh) {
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
                    instruction_suffix(&notes, &batch, self.run.harness.is_some())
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
                    additions = instruction_suffix(&notes, &batch, self.run.harness.is_some());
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
                            let scope = match (
                                patina_store::execution::is_ledger(
                                    &self.run.execution_policy_version,
                                ),
                                conversation.overflow_retried,
                                conversation.repaired(),
                            ) {
                                (true, true, true) => "overflow-repaired",
                                (true, false, true) => "repaired",
                                (true, true, false) => "overflow",
                                _ => "",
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
                        if patina_store::execution::is_ledger(&self.run.execution_policy_version) {
                            return Err(attempts::exhausted(
                                patina_store::ledger::Dimension::ModelAttempts,
                            ));
                        }
                        return Err(model_call_limit_exceeded());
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
        if !self.run.is_standalone() && self.run.harness.is_none() {
            return Ok(false);
        }
        let action = self
            .policies()
            .retry_storm
            .unwrap_or(patina_contracts::v1::AnomalyAction::Report);
        Ok(
            patina_store::run_anomalies::model_closed(self.pool, self.run.fence, close, action)
                .await?,
        )
    }

    pub(crate) async fn provider_error(
        &self,
        error: ProviderError,
        provider: &str,
        model: &str,
    ) -> RunError {
        use patina_store::provider_capacity::{CreditSignal, observe_credit};
        if patina_providers::shared_credit_exhausted(&error)
            && let Err(e) =
                observe_credit(self.pool, self.run.fence, CreditSignal::StructuredRefusal).await
        {
            return e.into();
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
        let (call, stream, receipt) =
            if patina_store::execution::is_ledger(&self.run.execution_policy_version) {
                match Box::pin(self.ledger_request(source, request, delegation)).await? {
                    attempts::Started::Replay(turn) => return Ok(*turn),
                    attempts::Started::Stream(receipt, stream) => {
                        (receipt.operator_call(), stream, Some(receipt))
                    }
                }
            } else {
                let (call, stream) = match source {
                    ModelSource::ApiKey(provider) => {
                        self.costed_api_request(*provider, request, delegation)
                            .await?
                    }
                    ModelSource::Subscription(source) => {
                        let next = SubscriptionCall {
                            agent: self,
                            request,
                            delegation,
                        };
                        source
                            .stream(request, &self.cancellation, self.deadline, &next)
                            .await?
                    }
                };
                (call, stream, None)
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
        turn.record_call(self.pool, call, receipt, interrupted, result.is_err())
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

    async fn credit_exhaustion_message(
        &self,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<String, RunError> {
        if self.run.workflow_id.is_some()
            && patina_store::workflows::workflow_turn(self.pool, self.run.fence)
                .await
                .map_err(|_| RunError::Store)?
                .remaining
                .is_some()
        {
            return Ok(
                "The workflow credit allowance cannot cover the next model request.".to_owned(),
            );
        }
        Ok(format!(
            "The tenant credit allowance cannot cover the next model request. It resets at {}. Review any saved results before retrying.",
            at.to_rfc3339()
        ))
    }

    pub(crate) async fn authorize_call(
        &self,
        model: &str,
        estimate: CallCreditEstimate,
        subscription: bool,
        delegation: Option<uuid::Uuid>,
        request: &ModelRequest<'_>,
    ) -> Result<(ModelCallId, bool), RunError> {
        let mut deferred = false;
        let mut delay = Duration::from_millis(50);
        let call = loop {
            let outcome = patina_store::costs::authorize_call(
                self.pool,
                self.run.fence,
                model,
                estimate,
                subscription,
                delegation,
                request.generation,
            )
            .await?;
            match outcome {
                ModelCall::LimitExceeded => return Err(model_call_limit_exceeded()),
                ModelCall::ProfileRevoked => return Err(profile_revoked()),
                ModelCall::CreditDeferred => {
                    deferred = true;
                    tokio::select! {
                        biased;
                        () = self.cancellation.cancelled() => return Err(RunError::Cancelled),
                        () = crate::worker::wait_for_deadline(self.deadline) => return Err(deadline_exceeded()),
                        () = tokio::time::sleep(delay) => {}
                    }
                    delay = (delay * 2).min(Duration::from_secs(1));
                    self.await_model_admission().await?;
                }
                ModelCall::Started(call) => break call,
                ModelCall::CancelRequested => return Err(RunError::Cancelled),
                ModelCall::FenceLost => return Err(RunError::FenceLost),
                ModelCall::DeadlineExceeded => return Err(deadline_exceeded()),
                ModelCall::SearchUnpriced => {
                    return Err(RunError::Failed(failure(
                        FailureCode::UnsupportedCapability,
                        "Native search cannot be charged to this tenant allowance without an output price for the selected model.",
                    )));
                }
                ModelCall::CreditExhausted(at) => {
                    if delegation.is_some() {
                        return Err(RunError::CreditAllowanceExhausted(failure(
                            FailureCode::ResourceExhausted,
                            "Insufficient delegated credit.",
                        )));
                    }
                    let message = self.credit_exhaustion_message(at).await?;
                    self.record_control(
                        ControlKind::CreditAllowanceExhausted,
                        i64::from(self.run.fence.fence),
                        &json!(message),
                    )
                    .await?;
                    return Err(RunError::Limit(LimitReason::Usd, None));
                }
            }
        };
        reserve_recovery_cost(
            self.pool,
            call,
            i64::try_from(request.input_estimate).unwrap_or(i64::MAX),
        )
        .await?;
        Ok((call, deferred))
    }

    async fn costed_api_request(
        &self,
        provider: &dyn Provider,
        request: &ModelRequest<'_>,
        delegation: Option<uuid::Uuid>,
    ) -> Result<(ModelCallId, MessageStream), RunError> {
        let (config, search_microusd) =
            operator_cost::metered_search(request.config.clone(), provider.get_name());
        let estimate = CallCreditEstimate {
            input_tokens: i64::try_from(request.input_estimate).unwrap_or(i64::MAX),
            output_tokens: i64::from(config.max_output_tokens()),
            search_microusd,
        };
        let (call, _) = self
            .authorize_call(&config.model_name, estimate, false, delegation, request)
            .await?;
        let mut config = if call.credit_metered() {
            config
        } else {
            request.config.clone()
        };
        if provider.get_name() == "openai" {
            config = config.with_merged_request_params(HashMap::from([(
                "patina_single_attempt".to_owned(),
                json!(true),
            )]));
        }
        let mut not_charged = true;
        let (stream, prefix) = patina_providers::prefix::observe(call.previous_prefix_bytes, async { tokio::select! {
            biased;
            () = self.cancellation.cancelled() => Err(RunError::Cancelled),
            result = async {
                not_charged = false;
                provider.stream(&config, request.instructions, request.messages, request.tools).await
            } => {
                match result {
                    Ok(stream) => Ok(stream),
                    Err(error) => {
                        not_charged = operator_cost::rejected_before_generation(&error);
                        Err(self.provider_error(error, provider.get_name(), &request.config.model_name).await)
                    }
                }
            },
        }}).await;
        save_prefix(self.pool, call, prefix).await?;
        match stream {
            Ok(stream) => Ok((call, stream)),
            Err(RunError::Cancelled) => {
                patina_store::costs::interrupt_model_call(self.pool, call).await?;
                Err(RunError::Cancelled)
            }
            Err(error) => {
                let usage = if not_charged {
                    ModelCallUsage {
                        input_tokens: Some(0),
                        output_tokens: Some(0),
                        ..ModelCallUsage::default()
                    }
                } else {
                    ModelCallUsage::default()
                };
                finish_model_call(self.pool, call, &usage).await?;
                Err(error)
            }
        }
    }

    async fn read_model_stream(
        &self,
        mut stream: MessageStream,
        turn: &mut Turn,
        mut text_part: Option<&mut TextPart>,
        provider: &str,
        model: &str,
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
                Err(error) => return Err(self.provider_error(error, provider, model).await),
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
        if matches!(
            &result,
            Err(RunError::ContextLengthExceeded(_) | RunError::CreditAllowanceExhausted(_))
        ) && usage.calls > 0
        {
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

fn model_config(
    run: &ClaimedRun,
    provider: &str,
    has_function_tools: bool,
    codex_filters: bool,
) -> Result<(ModelConfig, Option<jsonschema::Validator>), RunError> {
    if run.max_output_tokens < MIN_OUTPUT_TOKENS {
        return Err(RunError::Failed(failure(
            FailureCode::UnsupportedCapability,
            "The profile cannot enforce maxOutputTokens.",
        )));
    }
    let model = patina_store::profiles::effective_model(&run.settings, run.model.as_deref())
        .filter(|model| !model.is_empty())
        .ok_or_else(|| {
            RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The profile has no configured model.",
            ))
        })?;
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
    let mut config = ModelConfig::new(model)
        .with_default_max_tokens(Some(run.max_output_tokens))
        .with_merged_request_params(params);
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
    // Apply formatter restrictions before the same config reaches credit admission.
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

fn instruction_suffix(
    notes: &[Message],
    batch: &[run_messages::PendingMessage],
    neutral: bool,
) -> Vec<Message> {
    notes
        .iter()
        .cloned()
        .chain(batch.iter().map(|row| {
            let mut message = Message::user().with_content(MessageContentBlock::text(&row.body));
            if neutral && row.from_agent {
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
        call: ModelCallId,
        receipt: Option<patina_store::ledger::provider::Receipt>,
        interrupted: bool,
        failed: bool,
    ) -> Result<(), RunError> {
        let (call_usage, web_search) = operator_cost::usage(self.usage.as_ref());
        let estimated_output = ((call.credit_metered() || interrupted || self.interrupted())
            && call_usage.output_tokens.is_none()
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
        if let Some(receipt) = receipt {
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
        } else {
            finish_observed_call(
                pool,
                call,
                &call_usage,
                web_search,
                estimated_output,
                completion,
            )
            .await?;
        }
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
mod provider_request_tests {
    use oi_kit_provider_types::formats::openai_responses::create_responses_request;
    use patina_store::execution::{BoxToolAccess, RunFence};

    use super::*;

    #[test]
    fn response_size_failure_identifies_output_exhaustion() {
        let mut text = String::new();
        let Err(RunError::Failed(failure)) =
            append_response_text(&mut text, &"x".repeat(MAX_TEXT_BYTES + 1))
        else {
            panic!("expected a size failure");
        };
        assert_eq!(json!(failure)["reason"], "output_limit");
    }

    pub(super) fn schema_run(model: &str, effort: &str) -> ClaimedRun {
        let id = uuid::Uuid::nil();
        ClaimedRun {
            planning: None,
            child_agents: vec![],
            split_owner_node_id: None,
            effective_deadline: None,
            harness: None,
            reporting: true,
            execution_policy_version: patina_store::execution::LEGACY.into(),
            team_root_id: None,
            workflow_id: None,
            reasoning_effort: Some(effort.into()),
            gateway_requested: false,
            external_servers: 0,
            fence: RunFence {
                application_id: id.into(),
                run_id: id.into(),
                fence: 1,
            },
            session_id: id.into(),
            input: json!({"kind": "text", "text": "Classify"}),
            context: None,
            instructions: None,
            output_schema: Some(json!({
                "type": "object",
                "properties": {"label": {"type": "string"}},
                "required": ["label"],
                "additionalProperties": false
            })),
            deadline_ms: Some(60_000),
            resumed: false,
            access: patina_store::execution::ClaimAccess::Execute,
            max_output_tokens: 4096,
            model: None,
            settings: json!({"model": model, "allowedReasoningEfforts": [effort]}),
            effective_sandbox: patina_contracts::admin::SandboxMode::Off,
            box_tools: BoxToolAccess::None,
            web_search: EffectiveWebSearch::Off,
            credential_ref: None,
            image_input: false,
        }
    }

    #[test]
    fn legacy_provider_request_bytes() {
        use base64::Engine as _;
        use sha2::{Digest, Sha256};
        let mut run = schema_run("gpt-5.2", "medium");
        run.output_schema = None;
        run.instructions =
            Some(json!({"system":"Application role","developer":"Application instructions"}));
        let catalog = crate::skills::SkillTools::catalog(run.harness.is_some()).unwrap();
        let mut messages = vec![Message::user().with_text("Review")];
        messages.extend(control::notes(true, true, false));
        messages.extend(control::notes(false, true, true));
        messages.push(Message::user().with_text(include_str!("agent/compaction_request.md")));
        let mut digests = Vec::new();
        for provider in [
            "openai",
            "chatgpt_codex",
            "anthropic",
            "claude",
            "google",
            "antigravity",
        ] {
            let tools = provider_tools(&run, provider, &catalog, true);
            let config = cache_config(ModelConfig::new("fixture"), &run, provider);
            let system = provider_instructions(&run);
            let system = system.as_str();
            let body = match provider {
                "anthropic" | "claude" => anthropic::create_request(
                    "anthropic",
                    &config,
                    system,
                    &messages,
                    &tools,
                    anthropic::AnthropicFormatOptions::default(),
                )
                .unwrap(),
                "google" | "antigravity" => {
                    google::create_request(&config, system, &messages, &tools).unwrap()
                }
                _ => create_responses_request(&config, system, &messages, &tools).unwrap(),
            };
            digests.push(
                base64::engine::general_purpose::STANDARD
                    .encode(Sha256::digest(serde_json::to_vec(&body).unwrap())),
            );
        }
        // Full formatter payloads captured on d95a3f6 with fixed session and application ids.
        let responses = "Z32ejP5177G0HfMqW1vV9JRjuvWkDBf5jcCJfHJMxh0=";
        let messages = "O9PSGC9e406JIK/MT6jKPiJWpApS5JA+MPJTWzrINPs=";
        let contents = "+eu5SsgU799rks2vyuTWrOXkj20UP2NhbBRapy9Sdhk=";
        assert_eq!(
            digests,
            [responses, responses, messages, messages, contents, contents]
        );
    }

    #[test]
    fn cache_identity_is_stable_and_scoped_to_application_and_session() {
        let mut run = schema_run("gpt-5.2", "medium");
        run.output_schema = None;
        let key = |run: &ClaimedRun, provider| {
            let (config, _) = model_config(run, provider, false, true).ok().unwrap();
            let body =
                create_responses_request(&config, "", &[Message::user().with_text("hello")], &[])
                    .unwrap();
            body["prompt_cache_key"].as_str().unwrap().to_owned()
        };
        let first = key(&run, "openai");
        assert_eq!(first.len(), 64);
        assert!(!first.contains(&run.session_id.0.simple().to_string()));
        run.fence.run_id = uuid::Uuid::now_v7().into();
        for provider in ["openai", "chatgpt_codex", "antigravity"] {
            assert_eq!(first, key(&run, provider));
        }
        run.session_id = uuid::Uuid::now_v7().into();
        let next = key(&run, "openai");
        assert_ne!(first, next);
        run.fence.application_id = uuid::Uuid::now_v7().into();
        assert_ne!(next, key(&run, "openai"));
    }

    #[test]
    fn provider_request_anthropic_preserves_effort_and_schema() {
        let mut run = schema_run("claude-sonnet-4-6", "medium");
        run.web_search = EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Live,
            domains: Vec::new(),
        };
        let messages = [Message::user().with_text("Classify")];
        for provider in ["anthropic", "claude"] {
            let (config, validator) = model_config(&run, provider, false, true).ok().unwrap();
            let body = anthropic::create_request(
                "anthropic",
                &config,
                "",
                &messages,
                &[],
                anthropic::AnthropicFormatOptions::default(),
            )
            .unwrap();
            assert_eq!(
                body["messages"][0]["content"][0]["cache_control"]["ttl"],
                "1h"
            );
            assert_eq!(body["thinking"]["type"], "adaptive");
            assert!(body.get("tools").is_none());
            assert_eq!(
                body["output_config"],
                json!({
                    "effort": "medium",
                    "format": {"type": "json_schema", "schema": run.output_schema}
                })
            );
            assert!(!validator.unwrap().is_valid(&json!({"label": 1})));
        }
    }

    #[test]
    fn provider_request_gemini_sends_schema_with_thinking_disabled() {
        let mut run = schema_run("gemini-2.5-flash", "none");
        run.web_search = EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Live,
            domains: Vec::new(),
        };
        let (config, _) = model_config(&run, "google", false, true).ok().unwrap();
        let messages = [Message::user().with_text("Classify")];
        let body = google::create_request(&config, "", &messages, &[]).unwrap();
        assert!(body.get("tools").is_none());
        assert_eq!(
            body["generationConfig"],
            json!({
                "maxOutputTokens": 4096,
                "responseMimeType": "application/json",
                "responseJsonSchema": run.output_schema,
                "thinkingConfig": {"thinkingBudget": 0}
            })
        );
    }

    #[test]
    fn provider_request_gemini_uses_the_requested_budget() {
        let mut run = schema_run("gemini-2.5-flash", "high");
        run.reasoning_effort = None;
        run.settings["effort"] = json!("high");
        let (config, _) = model_config(&run, "google", false, true).ok().unwrap();
        let messages = [Message::user().with_text("Classify")];
        let body = google::create_request(&config, "", &messages, &[]).unwrap();
        assert_eq!(
            body["generationConfig"]["thinkingConfig"],
            json!({
                "thinkingBudget": 16384,
                "includeThoughts": true
            })
        );
    }

    #[test]
    fn provider_request_openai_preserves_schema_and_effort() {
        let run = schema_run("gpt-5.2", "medium");
        let (config, _) = model_config(&run, "openai", false, true).ok().unwrap();
        let messages = [Message::user().with_text("Classify")];
        let body = create_responses_request(&config, "", &messages, &[]).unwrap();
        assert_eq!(body["reasoning"]["effort"], "medium");
        assert_eq!(
            body["text"]["format"],
            json!({
                "type": "json_schema",
                "name": "router_output",
                "strict": true,
                "schema": run.output_schema
            })
        );
    }

    #[test]
    fn provider_request_rejects_models_without_native_schema_support() {
        for (provider, model) in [
            ("anthropic", "claude-sonnet-4-20250514"),
            ("google", "gemini-3-pro-image-preview"),
            ("antigravity", "claude-sonnet-4-6"),
        ] {
            let run = schema_run(model, "none");
            assert!(matches!(
                model_config(&run, provider, false, true),
                Err(RunError::Failed(RunFailure {
                    code: FailureCode::UnsupportedCapability,
                    ..
                }))
            ));
        }
    }

    #[test]
    fn provider_request_rejects_gemini_2_with_schema_and_function_tools() {
        let mut run = schema_run("gemini-2.5-flash", "none");
        let skills = crate::skills::SkillTools::catalog(run.harness.is_some()).unwrap();
        let catalog = Catalog::new(
            skills
                .into_definitions()
                .chain([patina_tools::problem::definition().unwrap()]),
        )
        .unwrap()
        .with_discovery(true)
        .unwrap();
        for (skills, gateway, external) in [
            (false, false, 0),
            (true, false, 0),
            (false, true, 0),
            (false, false, 1),
        ] {
            run.gateway_requested = gateway;
            run.external_servers = external;
            let tools = provider_tools(&run, "google", &catalog, skills);
            let result = model_config(&run, "google", !tools.is_empty(), true);
            if skills || gateway || external > 0 {
                assert!(matches!(
                    result,
                    Err(RunError::Failed(RunFailure {
                        code: FailureCode::UnsupportedCapability,
                        ..
                    }))
                ));
            } else {
                assert!(tools.is_empty() && result.is_ok());
            }
        }
    }
}

#[cfg(test)]
mod history_tests {
    use oi_kit_provider_types::conversation::message::{
        ServerToolResultContent, ServerToolUseContent, WebCitationContent,
    };
    use patina_store::session_history::HistoryItem;
    use rmcp::model::{CallToolRequestParams, CallToolResult};

    use super::*;

    #[test]
    fn single_step_forwards_image_urls_and_detail_on_responses() {
        use oi_kit_provider_types::formats::openai_responses::create_responses_request;

        let input = json!({"kind":"text", "text":"classify", "images":[
            {"url":"https://cdn.example.com/image.png", "detail":"high"},
            {"mediaType":"image/png", "data":"iVBORw0KGgo=", "detail":"low"}
        ]});
        let mut config = ModelConfig::new("gpt-5.2").with_default_max_tokens(Some(256));
        config.supports_vision = Some(true);
        let message = Input::user_message(&input, "openai")
            .ok()
            .expect("valid input");
        let body = create_responses_request(&config, "", &[message], &[]).expect("valid request");
        assert_eq!(
            body["input"][0]["content"][1],
            json!({"type":"input_image","image_url":"https://cdn.example.com/image.png","detail":"high"})
        );
        assert_eq!(
            body["input"][0]["content"][2],
            json!({"type":"input_image","image_url":"data:image/png;base64,iVBORw0KGgo=","detail":"low"})
        );
        assert_eq!(body["max_output_tokens"], 256);
        assert!(matches!(
            Input::user_message(&input, "claude"),
            Err(RunError::Failed(RunFailure {
                code: FailureCode::ImageUrlUnsupported,
                ..
            }))
        ));
    }

    fn search_assistant_message() -> Message {
        let mut assistant = Message::assistant()
            .with_content(MessageContentBlock::ServerToolUse(ServerToolUseContent {
                id: "srvtoolu_1".to_owned(),
                name: "web_search".to_owned(),
                input: json!({ "query": "rust release" }),
                raw: Some(json!({
                    "type": "server_tool_use",
                    "id": "srvtoolu_1",
                    "name": "web_search",
                    "input": { "query": "rust release" }
                })),
            }))
            .with_content(MessageContentBlock::ServerToolResult(
                ServerToolResultContent {
                    tool_use_id: "srvtoolu_1".to_owned(),
                    name: "web_search".to_owned(),
                    is_error: false,
                    raw: json!({
                        "type": "web_search_tool_result",
                        "tool_use_id": "srvtoolu_1",
                        "content": [{
                            "type": "web_search_result",
                            "url": "https://example.com/rust",
                            "title": "Rust Release",
                            "encrypted_content": "opaque-encrypted-blob"
                        }]
                    }),
                },
            ))
            .with_text("Rust shipped.")
            .with_content(MessageContentBlock::WebCitation(WebCitationContent {
                url: "https://example.com/rust".to_owned(),
                title: Some("Rust Release".to_owned()),
                cited_text: Some("Rust shipped.".to_owned()),
                start_index: None,
                end_index: None,
                encrypted_index: Some("enc-index-1".to_owned()),
            }));
        assistant.id = Some("msg_search_1".to_owned());
        assistant.metadata.inference = Some(InferenceMetadata {
            provider: "claude".to_owned(),
            requested_model: "claude-sonnet-4-5".to_owned(),
            resolved_model: None,
            provider_session_id: None,
        });
        assistant
    }

    #[tokio::test]
    async fn interrupted_formats_preserve_only_counters_seen_before_the_stream_stalled() {
        use futures_util::{FutureExt, stream};
        let anthropic = stream::iter([Ok(r#"data: {"type":"message_start","message":{"usage":{"input_tokens":11,"cache_read_input_tokens":4}}}"#.to_owned())]).chain(stream::pending());
        let google = stream::iter([Ok(
            r#"data: {"usageMetadata":{"promptTokenCount":9}}"#.to_owned()
        )])
        .chain(stream::pending());
        for (mut stream, expected) in [
            (
                Box::pin(anthropic::response_to_streaming_message(anthropic))
                    as std::pin::Pin<Box<dyn futures_util::Stream<Item = _>>>,
                15,
            ),
            (Box::pin(google::response_to_streaming_message(google)), 9),
        ] {
            let ((), seen) = observe_stream_usage(async {
                assert!(stream.next().now_or_never().is_none());
            })
            .await;
            assert_eq!(seen.input_tokens, Some(expected));
            assert_eq!(seen.output_tokens, None);
        }
        let lines = stream::iter([
            Ok(r#"data: {"type":"message_start","message":{"usage":{"input_tokens":8,"output_tokens":1}}}"#.to_owned()),
            Ok(r#"data: {"type":"message_delta","delta":{},"usage":{"output_tokens":7}}"#.to_owned()),
        ]).chain(stream::pending());
        let ((), seen) = observe_stream_usage(async {
            let mut response = Box::pin(anthropic::response_to_streaming_message(lines));
            assert!(response.next().now_or_never().is_none());
        })
        .await;
        assert_eq!((seen.input_tokens, seen.output_tokens), (Some(8), Some(7)));
    }

    // Anthropic attaches a citation to one text block. Joining an uncited block to
    // the cited one would widen the citation when the turn is replayed.
    #[tokio::test]
    async fn anthropic_citation_stays_with_the_text_block_it_cites() {
        let events = [
            r#"data: {"type":"message_start","message":{"id":"msg_1","role":"assistant","content":[],"model":"claude-sonnet-5-5","usage":{"input_tokens":10,"output_tokens":0}}}"#,
            r#"data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
            r#"data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"My guess is yes. "}}"#,
            r#"data: {"type":"content_block_stop","index":0}"#,
            r#"data: {"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}"#,
            r#"data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Shannon was born "}}"#,
            r#"data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"in 1916."}}"#,
            r#"data: {"type":"content_block_delta","index":1,"delta":{"type":"citations_delta","citation":{"type":"web_search_result_location","url":"https://en.wikipedia.org/wiki/Claude_Shannon","title":"Claude Shannon","cited_text":"born April 30, 1916","encrypted_index":"Eo8B"}}}"#,
            r#"data: {"type":"content_block_stop","index":1}"#,
            r#"data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":12}}"#,
            r#"data: {"type":"message_stop"}"#,
        ];
        let lines = futures_util::stream::iter(events.map(|line| Ok(line.to_owned())));
        let mut messages = std::pin::pin!(
            oi_kit_provider_types::formats::anthropic::response_to_streaming_message(lines)
        );
        let mut turn = Turn {
            assistant: Message::assistant(),
            text: String::new(),
            usage: None,
        };
        while let Some(item) = messages.next().await {
            if let (Some(message), _) = item.unwrap() {
                assert!(turn.append(message).is_ok());
            }
        }

        let content = &turn.assistant.content;
        let texts: Vec<&str> = content
            .iter()
            .filter_map(MessageContentBlock::as_text)
            .collect();
        assert_eq!(texts, ["My guess is yes. ", "Shannon was born in 1916."]);
        assert!(
            matches!(content.get(2), Some(MessageContentBlock::WebCitation(_))),
            "the citation follows the block it cites"
        );
    }

    #[test]
    fn replay_preserves_order_and_only_keeps_opaque_blocks_for_the_source_model() {
        let mut turn = Turn {
            assistant: Message::assistant(),
            text: String::new(),
            usage: None,
        };
        let mut first = Message::assistant().with_text("before");
        first.id = Some("response-id".into());
        first.metadata.inference = Some(InferenceMetadata {
            provider: "source".into(),
            requested_model: "model".into(),
            resolved_model: Some("model".into()),
            provider_session_id: Some("native-session".into()),
        });
        assert!(turn.append(first).is_ok());

        let mut second = Message::assistant()
            .with_thinking("reasoning", "opaque")
            .with_tool_request("call", Ok(CallToolRequestParams::new("example")))
            .with_text("after");
        let MessageContentBlock::ToolRequest(call) = &mut second.content[1] else {
            panic!("expected tool request");
        };
        call.metadata = Some(serde_json::Map::from_iter([(
            "thoughtSignature".into(),
            json!("signed-call"),
        )]));
        let MessageContentBlock::Text(text) = &mut second.content[2] else {
            panic!("expected text");
        };
        text.meta =
            Some(serde_json::from_value(json!({"thoughtSignature": "signed-text"})).unwrap());
        assert!(turn.append(second).is_ok());
        assert_eq!(turn.text, "beforeafter");
        let item = serde_json::to_value(StoredMessage {
            version: HISTORY_VERSION,
            message: turn.assistant.clone(),
        })
        .unwrap();
        let snapshot = || SessionHistory {
            head_seq: 1,
            turns_omitted: 0,
            items: vec![HistoryItem {
                turn_first_seq: 1,
                provider: "source".into(),
                model: "model".into(),
                item: item.clone(),
            }],
        };
        let Ok(same) = request_history(snapshot(), "source", "model") else {
            panic!("could not replay the same model");
        };
        assert_eq!(same[0][0], turn.assistant);
        for (provider, model) in [("another", "model"), ("source", "another")] {
            let Ok(switched) = request_history(snapshot(), provider, model) else {
                panic!("could not replay after switching models");
            };
            let assistant = &switched[0][0];
            assert!(assistant.id.is_none());
            assert!(assistant.metadata.inference.is_none());
            assert_eq!(assistant.content.len(), 3);
            assert_eq!(assistant.content[0].as_text(), Some("before"));
            let MessageContentBlock::ToolRequest(call) = &assistant.content[1] else {
                panic!("expected tool request");
            };
            assert_eq!(call.id, "call");
            assert!(call.metadata.is_none());
            let MessageContentBlock::Text(text) = &assistant.content[2] else {
                panic!("expected text");
            };
            assert_eq!(text.text, "after");
            assert!(text.meta.is_none());
        }
    }

    #[test]
    fn same_model_replay_preserves_encrypted_search_blocks() {
        let assistant = search_assistant_message();
        let Ok(encoded) = encode_history([assistant.clone()].into_iter()) else {
            panic!("failed to encode search history");
        };
        let snapshot = SessionHistory {
            head_seq: 1,
            turns_omitted: 0,
            items: vec![HistoryItem {
                turn_first_seq: 1,
                provider: "claude".to_owned(),
                model: "claude-sonnet-4-5".to_owned(),
                item: encoded[0].clone(),
            }],
        };
        let Ok(replayed) = request_history(snapshot, "claude", "claude-sonnet-4-5") else {
            panic!("same model replay failed");
        };
        assert_eq!(replayed[0][0], assistant);
    }

    #[test]
    fn model_switch_strips_server_search_and_citations() {
        let assistant = search_assistant_message();
        let search_only = Message::assistant().with_content(MessageContentBlock::ServerToolUse(
            ServerToolUseContent {
                id: "srvtoolu_paused".to_owned(),
                name: "web_search".to_owned(),
                input: json!({ "query": "paused" }),
                raw: None,
            },
        ));
        let Ok(encoded) = encode_history([search_only, assistant].into_iter()) else {
            panic!("failed to encode switched history");
        };
        let snapshot = || SessionHistory {
            head_seq: 2,
            turns_omitted: 0,
            items: encoded
                .iter()
                .cloned()
                .map(|item| HistoryItem {
                    turn_first_seq: 1,
                    provider: "claude".to_owned(),
                    model: "claude-sonnet-4-5".to_owned(),
                    item,
                })
                .collect(),
        };
        for (provider, model) in [("openai", "gpt-5.4"), ("claude", "claude-opus-4-6")] {
            let Ok(replayed) = request_history(snapshot(), provider, model) else {
                panic!("switched model replay failed");
            };
            assert_eq!(replayed.len(), 1);
            assert_eq!(replayed[0].len(), 1);
            let message = &replayed[0][0];
            assert!(message.id.is_none());
            assert!(message.metadata.inference.is_none());
            assert_eq!(message.content.len(), 1);
            assert_eq!(message.content[0].as_text(), Some("Rust shipped."));
        }
    }

    #[test]
    fn model_switch_keeps_router_url_image_metadata() {
        let mut message = Input::user_message(
            &json!({"text":"inspect","images":[{"url":"https://example.com/a.png","detail":"low"}]}),
            "openai",
        )
        .unwrap_or_else(|_| panic!("expected valid URL image"));
        let MessageContentBlock::Image(image) = &mut message.content[1] else {
            panic!("expected URL image");
        };
        image
            .meta
            .as_mut()
            .expect("image metadata")
            .0
            .insert("providerOpaque".into(), json!("keep private"));
        let snapshot = || SessionHistory {
            head_seq: 1,
            turns_omitted: 0,
            items: vec![HistoryItem {
                turn_first_seq: 1,
                provider: "openai".into(),
                model: "gpt-4.1".into(),
                item: encode_history([message.clone()].into_iter())
                    .unwrap_or_else(|_| panic!("could not encode history item"))
                    .remove(0),
            }],
        };
        let Ok(supported) = request_history(snapshot(), "openai", "gpt-5") else {
            panic!("could not replay to OpenAI");
        };
        let MessageContentBlock::Image(image) = &supported[0][0].content[1] else {
            panic!("expected replayed URL image");
        };
        assert_eq!(
            image.meta.as_ref().expect("image metadata").0,
            json!({
                "patinaImageUrl":"https://example.com/a.png","patinaImageDetail":"low"
            })
            .as_object()
            .expect("object")
            .clone()
        );
        let Ok(unsupported) = request_history(snapshot(), "anthropic", "claude") else {
            panic!("could not replay to Anthropic");
        };
        assert_eq!(unsupported[0][0].content.len(), 1);
    }

    #[test]
    fn encode_history_keeps_tool_images_for_parked_checkpoints() {
        let user_with_image = Message::user()
            .with_text("inspect")
            .with_image("USER_IMG_B64", "image/png");
        let tool_response = Message::user().with_tool_response(
            "call-1",
            Ok(CallToolResult::success(vec![
                ContentBlock::text("caption"),
                ContentBlock::image("TOOL_IMG_B64", "image/jpeg"),
            ])),
        );
        let Ok(encoded) = encode_history([user_with_image, tool_response].into_iter()) else {
            panic!("failed to encode checkpoint messages");
        };
        let restored: Vec<Message> = encoded
            .into_iter()
            .map(|item| {
                serde_json::from_value::<StoredMessage>(item)
                    .unwrap()
                    .message
            })
            .collect();
        assert!(matches!(
            &restored[0].content[1],
            MessageContentBlock::Image(image) if image.data == "USER_IMG_B64"
        ));
        let MessageContentBlock::ToolResponse(response) = &restored[1].content[0] else {
            panic!("expected tool response");
        };
        let result = response.tool_result.as_ref().unwrap();
        assert!(matches!(
            &result.content[1],
            ContentBlock::Image(image) if image.data == "TOOL_IMG_B64" && image.mime_type == "image/jpeg"
        ));
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    mod children;
    mod delegation;
    mod harness_golden;
    mod ledger_delegates;
    mod ledger_provider;
    mod ledger_teams;
    mod manifest;
    mod resources;
    mod skill_announcements;
    mod teams;
    mod workflow_calls;

    use async_trait::async_trait;
    use futures_util::stream;
    use oi_kit_provider_types::conversation::message::{
        ServerToolResultContent, ServerToolUseContent, WebCitationContent,
    };
    use patina_contracts::v1::RunEvent;
    use rmcp::model::CallToolRequestParams;

    use crate::{
        gateway::{
            GatewayTools,
            platform::{PlatformMcpConfig, PlatformServer},
        },
        tests::{Fixture, TestResult},
    };

    use super::*;

    #[test]
    fn workflow_note_shows_only_applicable_limits() {
        let mut turn = patina_store::workflows::WorkflowTurn {
            attempt: 2,
            max_attempts: 4,
            remaining: None,
        };
        assert_eq!(
            workflow_note(&turn, Duration::ZERO),
            "Workflow attempt 2/4; time remaining: 0 ms."
        );
        turn.remaining = Some(0);
        assert_eq!(
            workflow_note(&turn, Duration::from_millis(35)),
            "Workflow attempt 2/4; time remaining: 35 ms; root budget remaining: 0 credits."
        );
    }

    #[test]
    fn provider_rejection_keeps_the_existing_application_failure() {
        use hyper::StatusCode;

        for (status, source, expected) in [
            (
                StatusCode::BAD_REQUEST,
                ProviderError::RequestFailed(String::new()),
                failure(
                    FailureCode::ProviderError,
                    "The model provider could not complete the request.",
                ),
            ),
            (
                StatusCode::UNAUTHORIZED,
                ProviderError::Authentication(String::new()),
                failure(
                    FailureCode::ProviderAuthExpired,
                    "The model provider did not accept the credential.",
                ),
            ),
            (
                StatusCode::NOT_FOUND,
                ProviderError::RequestFailed(String::new()),
                failure(
                    FailureCode::ProviderError,
                    "The model provider could not complete the request.",
                ),
            ),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                ProviderError::ServerError(String::new()),
                failure(
                    FailureCode::ProviderUnavailable,
                    "The model provider could not be reached.",
                ),
            ),
        ] {
            let error = ProviderError::Http {
                status,
                error_type: None,
                error_code: None,
                message: Some("provider-only detail".into()),
                source: Box::new(source),
            };
            let error = RunError::from_provider(error, "openai", "gpt-5.4-mini");
            assert_eq!(
                matches!(error, RunError::RequestRejected(..)),
                status == StatusCode::BAD_REQUEST
            );
            let (RunError::ProviderFailed(failure, detail)
            | RunError::RequestRejected(failure, detail)) = error
            else {
                panic!("expected a provider failure");
            };
            assert_eq!(json!(failure), json!(expected));
            assert_eq!(detail.http_status, Some(status.as_u16()));
            assert_eq!(detail.message.as_deref(), Some("provider-only detail"));
        }
    }

    struct RecordedRequest {
        wire: Vec<u8>,
        config: ModelConfig,
        messages: Vec<Message>,
        tools: Vec<String>,
    }

    impl RecordedRequest {
        fn last_content(&self) -> Option<&Message> {
            self.messages
                .iter()
                .rev()
                .find(|m| !super::resources::is_observation(m))
        }
    }

    struct RecordingProvider {
        name: &'static str,
        pending: Option<tokio::sync::Notify>,
        responses: Mutex<VecDeque<(Vec<Message>, Option<ProviderUsage>)>>,
        requests: Mutex<Vec<RecordedRequest>>,
    }

    impl RecordingProvider {
        fn new(
            name: &'static str,
            responses: impl IntoIterator<Item = (Vec<Message>, Option<ProviderUsage>)>,
        ) -> Self {
            Self {
                name,
                responses: Mutex::new(responses.into_iter().collect()),
                pending: None,
                requests: Mutex::new(Vec::new()),
            }
        }

        fn recorded(&self) -> Vec<RecordedRequest> {
            std::mem::take(&mut *self.requests.lock().unwrap())
        }
    }

    #[async_trait]
    impl Provider for RecordingProvider {
        fn get_name(&self) -> &'static str {
            self.name
        }

        async fn stream(
            &self,
            model: &ModelConfig,
            system: &str,
            messages: &[Message],
            tools: &[Tool],
        ) -> Result<MessageStream, ProviderError> {
            self.requests.lock().unwrap().push(RecordedRequest {
                wire: crate::tests::wire_prompt(self.name, model, system, messages, tools),
                config: model.clone(),
                messages: messages.to_vec(),
                tools: tools.iter().map(|tool| tool.name.to_string()).collect(),
            });
            let Some((chunks, usage)) = self.responses.lock().unwrap().pop_front() else {
                self.pending
                    .as_ref()
                    .expect("unscripted model request")
                    .notify_one();
                return Ok(Box::pin(stream::pending()));
            };
            let mut items: Vec<Result<(Option<Message>, Option<ProviderUsage>), ProviderError>> =
                chunks
                    .into_iter()
                    .map(|msg| Ok((Some(msg), None)))
                    .collect();
            if let Some(usage) = usage.or_else(|| {
                tools
                    .iter()
                    .any(|t| t.name == "resources")
                    .then(|| usage_with_finish(None))
            }) {
                items.push(Ok((None, Some(usage))));
            }
            Ok(Box::pin(stream::iter(items)))
        }
    }

    #[tokio::test]
    async fn one_hour_anthropic_cache_writes_use_double_input_price() -> TestResult {
        for (model, tokens, expected) in [
            ("claude-sonnet-4-5-20250929", 10_000, "0.06"),
            ("claude-sonnet-4-6", 100_000, "0.6"),
        ] {
            let f = Fixture::new(None).await?;
            sqlx::query("UPDATE provider_key SET provider='anthropic' WHERE name=$1")
                .bind(&f.profile.0)
                .execute(&f.pool)
                .await?;
            sqlx::query("UPDATE profile_revision SET settings=jsonb_build_object('model',$2::text) WHERE profile_id=$1")
                .bind(&f.profile.0).bind(model).execute(&f.pool).await?;
            f.enqueue(60_000).await?;
            let run = f.claim().await?;
            let mut usage = usage_with_finish(Some("stop"));
            usage.model = model.into();
            usage.usage = Usage::new(Some(tokens), Some(0), Some(tokens))
                .with_cache_tokens(Some(0), Some(tokens));
            let provider = RecordingProvider::new(
                "anthropic",
                [(vec![Message::assistant().with_text("done")], Some(usage))],
            );
            run_with_platform(&f.worker(), &run, None, &provider, false).await;
            // RecordingProvider checks the one-hour markers on the serialized request.
            assert_eq!(provider.recorded().len(), 1);
            let report = patina_store::costs::run_cost_report(&f.pool, run.fence.run_id)
                .await?
                .ok_or("missing costs")?;
            assert_eq!(report.calls[0].cost_usd.as_deref(), Some(expected));
        }
        Ok(())
    }

    async fn price_scripted(f: &Fixture) -> TestResult {
        sqlx::query("INSERT INTO operator_model_price(provider,model,effective_from,uncached_input,cache_read,cache_write,output)
            VALUES ('openai','scripted-usd','2000-01-01',1000000,1000000,1000000,1000000)
            ON CONFLICT (provider,model,effective_from) DO NOTHING").execute(&f.pool).await?;
        sqlx::query("UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1 AND revision=1").bind(&f.profile.0).bind(json!({"model":"scripted-usd","callModels":["scripted-usd"]})).execute(&f.pool).await?;
        Ok(())
    }

    fn usage_with_finish(reason: Option<&str>) -> ProviderUsage {
        let mut usage = ProviderUsage::new(
            "scripted".to_owned(),
            Usage::new(Some(8), Some(4), Some(12)),
        );
        usage.finish_reasons = reason.map(|value| vec![value.to_owned()]);
        usage
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "Exercise the same run across model calls, commit, and next-run replay"
    )]
    async fn context_compaction_retries_with_parent_prefix_and_commits_sanitized_replay()
    -> TestResult {
        let fixture = Fixture::new(None).await?;
        fixture.neutral(json!({})).await?;
        fixture.enqueue(60_000).await?;
        let old = fixture
            .claim()
            .await
            .map_err(|_| "could not claim summary test seed run")?;
        let session = old.session_id;
        let mut retained = Message::assistant().with_text("recent work from another model");
        retained.metadata.responses_output = Some(vec![json!({"encrypted_content": "old opaque"})]);
        let ledger = HistoryTurn {
            session_id: session,
            base_seq: 0,
            provider: "anthropic".into(),
            model: "another-model".into(),
            items: encode_history(
                [
                    Message::user().with_text("older context".repeat(23_000)),
                    retained,
                ]
                .into_iter(),
            )
            .map_err(|_| "encode test history")?,
            compaction: None,
        };
        let finished = patina_store::execution::finish_run(
            &fixture.pool,
            old.fence,
            Finished::SucceededWithHistory(
                RunResult::Text {
                    text: "recent work".into(),
                    citations: Vec::new(),
                },
                ledger,
            ),
        )
        .await?;
        assert_eq!(finished, patina_store::execution::FinishState::Finished);
        assert!(matches!(
            fixture
                .submit_input(session, 60_000, "compaction", "follow up")
                .await?,
            patina_store::runs::AcceptRunOutcome::Accepted(_)
        ));
        let claim = fixture
            .claim()
            .await
            .map_err(|_| "could not claim summary test compaction run")?;
        let provider = RecordingProvider::new(
            "openai",
            [
                (
                    vec![
                        Message::assistant().with_tool_request(
                            "unused",
                            Ok(CallToolRequestParams::new("web_fetch")),
                        ),
                    ],
                    Some(usage_with_finish(Some("tool_calls"))),
                ),
                (
                    vec![
                        Message::assistant()
                            .with_text("Source A, price cap 10, uncertain tax, outstanding quote"),
                    ],
                    Some(usage_with_finish(Some("stop"))),
                ),
                (
                    vec![Message::assistant().with_text("answer after compaction")],
                    Some(usage_with_finish(Some("stop"))),
                ),
            ],
        );
        let worker = fixture.worker();
        let schema = serde_json::Map::from_iter([("type".into(), json!("object"))]);
        let definition = Definition::new(
            "test_tool".into(),
            "A tool for the test".into(),
            schema,
            false,
            patina_tools::ResultBudget::new(1_024, 1_024)?,
        )?;
        let catalog = Catalog::new([definition])?;
        worker
            .supervise(&claim, &CancellationToken::new(), |mut agent| {
                let provider = &provider;
                let catalog = &catalog;
                async move {
                    agent.test_context_limit = Some(70_000);
                    agent
                        .execute_with_tools(ModelSource::ApiKey(provider), catalog, &NoTools)
                        .await
                }
            })
            .await;
        let row = fixture.snapshot(claim.fence.run_id).await?;
        assert_eq!(row.status, "succeeded");
        assert_eq!((row.input_tokens, row.output_tokens), (Some(24), Some(12)));
        let requests = provider.recorded();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].tools, ["test_tool"]);
        assert!(requests[1].wire.starts_with(&requests[0].wire));
        assert!(!requests[2].wire.starts_with(&requests[0].wire));
        assert_eq!(requests[2].tools, ["test_tool"]);
        assert!(requests[2].messages[0].metadata.compaction_summary);
        let request = requests[0].messages.last().unwrap().content[0]
            .as_text()
            .unwrap();
        for fact in ["sources", "constraints", "uncertainty", "outstanding"] {
            assert!(request.contains(fact));
        }
        assert!(
            requests[2].messages[0].content[0]
                .as_text()
                .unwrap()
                .contains("Source A, price cap 10, uncertain tax, outstanding quote")
        );
        assert_eq!(
            requests[2].messages[1].content[0].as_text(),
            Some("recent work from another model")
        );
        let last = requests[2].messages.last().unwrap();
        assert_eq!(last.role, rmcp::model::Role::User);
        assert_eq!(last.content[0].as_text(), Some("follow up"));
        let events = fixture.events(claim.fence.run_id).await?;
        assert!(!events.iter().any(|(_, kind, _)| kind.starts_with("tool.")));
        assert!(
            events
                .iter()
                .any(|(_, kind, payload)| kind == "context.compacted"
                    && payload["strategy"] == "summarized")
        );
        let deltas: String = events
            .iter()
            .filter(|(_, kind, _)| kind == "text.delta")
            .filter_map(|(_, _, payload)| payload["delta"].as_str())
            .collect();
        assert_eq!(deltas, "answer after compaction");
        let history = load_history(&fixture.pool, fixture.app, session)
            .await?
            .unwrap();
        assert_eq!(history.head_seq, 4);
        assert_eq!(history.items.len(), 4);
        assert_eq!(
            history.items[0].item["message"]["metadata"]["compactionSummary"],
            true
        );
        assert!(
            history.items[1].item["message"]["metadata"]
                .get("responsesOutput")
                .is_none()
        );

        assert!(matches!(
            fixture
                .submit_input(session, 60_000, "compaction-replay", "continue")
                .await?,
            patina_store::runs::AcceptRunOutcome::Accepted(_)
        ));
        let next = fixture
            .claim()
            .await
            .map_err(|_| "could not claim summary test replay run")?;
        let follow_up = RecordingProvider::new(
            "openai",
            [(vec![Message::assistant().with_text("continued")], None)],
        );
        worker
            .supervise(&next, &CancellationToken::new(), |agent| {
                let provider = &follow_up;
                let tools = &catalog;
                async move {
                    agent
                        .execute_with_tools(ModelSource::ApiKey(provider), tools, &NoTools)
                        .await
                }
            })
            .await;
        let replay = follow_up.recorded();
        assert!(replay[0].wire.starts_with(&requests[2].wire));
        assert_eq!(replay[0].messages.len(), 5);
        assert!(replay[0].messages[0].metadata.compaction_summary);
        assert_eq!(
            replay[0].messages[3].content[0].as_text(),
            Some("answer after compaction")
        );
        Ok(())
    }

    fn web_search_policy(web_search: &Value) -> Value {
        json!({
            "version": 1,
            "tools": {
                "native": "none",
                "gateway": { "mode": "allowlist", "tools": [] },
                "webSearch": web_search,
            }
        })
    }

    #[test]
    fn native_search_skip_rules() {
        let live = EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Live,
            domains: Vec::new(),
        };
        let cached_domains = EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Cached,
            domains: vec!["example.com".to_owned()],
        };

        assert_eq!(
            native_web_search_param(&EffectiveWebSearch::Off, "openai", "gpt-5.4", false),
            None
        );
        assert_eq!(
            native_web_search_param(&cached_domains, "openai", "gpt-5.4", true),
            Some(WebSearchParam {
                mode: WebSearchMode::Cached,
                allowed_domains: vec!["example.com".to_owned()],
                max_uses: None,
            })
        );
        assert!(
            native_web_search_param(&cached_domains, "chatgpt_codex", "gpt-5.4", false).is_some()
        );
        for provider in ["anthropic", "claude", "google", "gemini", "antigravity"] {
            assert_eq!(
                native_web_search_param(&cached_domains, provider, "any-model", false),
                None,
                "{provider} has no cached search, so a cached cap turns native search off"
            );
        }
        assert!(native_web_search_param(&live, "claude", "claude-sonnet-4-5", true).is_some());

        for provider in ["google", "gemini", "antigravity"] {
            assert_eq!(
                native_web_search_param(&cached_domains, provider, "gemini-3-pro", false),
                None
            );
            assert!(native_web_search_param(&live, provider, "gemini-2.5-pro", false).is_some());
            assert_eq!(
                native_web_search_param(&live, provider, "gemini-2.5-pro", true),
                None
            );
            assert_eq!(
                native_web_search_param(&live, provider, "models/gemini-2.5-flash", true),
                None
            );
            assert_eq!(
                native_web_search_param(&live, provider, "gemini-2.0-flash", true),
                None
            );
            assert!(native_web_search_param(&live, provider, "gemini-3-pro", true).is_some());
            assert!(native_web_search_param(&live, provider, "gemini-4-pro", true).is_some());
        }
    }

    async fn run_agent(
        worker: &crate::worker::Worker,
        claim: &ClaimedRun,
        provider: &RecordingProvider,
    ) {
        worker
            .supervise(claim, &CancellationToken::new(), |agent| async move {
                agent.execute(ModelSource::ApiKey(provider)).await
            })
            .await;
    }

    async fn run_with_platform(
        worker: &crate::worker::Worker,
        claim: &ClaimedRun,
        gateway: Option<&GatewayTools<'_>>,
        provider: &dyn Provider,
        expect_platform: bool,
    ) {
        worker
            .supervise(claim, &CancellationToken::new(), |agent| async move {
                let platform = worker.prepare_platform(claim, &agent).await?;
                assert_eq!(platform.is_some(), expect_platform);
                agent
                    .execute_for_box(
                        ModelSource::ApiKey(provider),
                        None,
                        RemoteTools {
                            gateway,
                            external: None,
                            platform: platform.as_ref(),
                        },
                    )
                    .await
            })
            .await;
    }

    async fn publish_invoice_skill(
        fixture: &Fixture,
        objects: &crate::tests::MemoryObjects,
        body: &'static str,
    ) -> TestResult<uuid::Uuid> {
        use patina_object_store::ObjectStore as _;
        use patina_store::skills::{
            NewSkillFile, NewSkillVersion, SkillOwner, record_skill_version, skill_object_key,
        };
        use sha2::Digest as _;

        let owner = SkillOwner::Application(fixture.app);
        let digest: [u8; 32] = sha2::Sha256::digest(body.as_bytes()).into();
        let skill = patina_store::skills::ensure_skill(&fixture.pool, owner, "invoice")
            .await?
            .ok_or("application missing")?;
        objects
            .put(&skill_object_key(skill, &digest), bytes::Bytes::from(body))
            .await?;
        record_skill_version(
            &fixture.pool,
            owner,
            &NewSkillVersion {
                name: "invoice",
                description: "Read invoices.",
                manifest: &json!({ "name": "invoice" }),
                source: &json!({ "kind": "upload" }),
                sha256: digest,
                files: &[NewSkillFile {
                    path: "SKILL.md",
                    sha256: digest,
                    size_bytes: i32::try_from(body.len())?,
                }],
                make_default: true,
            },
        )
        .await?;
        Ok(skill)
    }

    #[tokio::test]
    async fn skill_load_is_recorded_and_compaction_recalls_the_current_pin() -> TestResult {
        use patina_store::skills::{SkillOwner, skill_usage};

        let fixture = Fixture::new(None).await?;
        let objects = std::sync::Arc::new(crate::tests::MemoryObjects::default());
        let skill = publish_invoice_skill(
            &fixture,
            &objects,
            "---\nname: invoice\ndescription: Read invoices.\n---\nCheck the VAT line first.",
        )
        .await?;
        let session = fixture.session().await?;
        let prompt = "Please review these invoices. ".repeat(600);
        assert!(matches!(
            fixture
                .submit_input(session, 60_000, "load", &prompt)
                .await?,
            patina_store::runs::AcceptRunOutcome::Accepted(_)
        ));
        let claim = fixture.claim().await?;

        let load = |path: Option<&str>| {
            let mut call = CallToolRequestParams::new("skill");
            let mut arguments = json!({ "name": "invoice" });
            if let Some(path) = path {
                arguments["path"] = json!(path);
            }
            call.arguments = arguments.as_object().cloned();
            call
        };
        let provider = RecordingProvider::new(
            "openai",
            [
                (
                    vec![
                        Message::assistant()
                            .with_tool_request("call-1", Ok(load(None)))
                            .with_tool_request("call-2", Ok(load(Some("references/missing.md")))),
                    ],
                    Some(usage_with_finish(Some("tool_calls"))),
                ),
                (
                    vec![Message::assistant().with_text("followed the skill")],
                    Some(usage_with_finish(Some("stop"))),
                ),
            ],
        );
        let worker = fixture.worker().with_object_store(Some(
            objects.clone() as patina_object_store::SharedObjectStore
        ));
        run_with_platform(&worker, &claim, None, &provider, false).await;

        assert_eq!(
            fixture.snapshot(claim.fence.run_id).await?.status,
            "succeeded"
        );
        let recorded = provider.recorded();
        assert!(recorded[0].tools.iter().any(|name| name == "skill"));
        let fed_back = format!("{:?}", recorded[1].messages);
        assert!(fed_back.contains("Check the VAT line first."));
        assert!(fed_back.contains("has no file references/missing.md"));

        let versions = skill_usage(&fixture.pool, SkillOwner::Application(fixture.app), skill)
            .await?
            .ok_or("missing skill usage")?;
        assert_eq!(versions[0].loaded_runs, 1);
        assert!(versions[0].last_loaded_at.is_some());

        publish_invoice_skill(
            &fixture,
            &objects,
            "---\nname: invoice\ndescription: Read invoices.\n---\nCheck the total first.",
        )
        .await?;
        assert!(matches!(
            fixture
                .submit_input(session, 60_000, "compact", "Continue")
                .await?,
            patina_store::runs::AcceptRunOutcome::Accepted(_)
        ));
        let next = fixture.claim().await?;
        let provider = compact_invoice_history(&worker, &next).await;
        assert_eq!(
            fixture.snapshot(next.fence.run_id).await?.status,
            "succeeded"
        );
        let requests = provider.recorded();
        // Ledger summaries omit transient resource observations.
        let retained: Vec<_> = recorded[1]
            .messages
            .iter()
            .filter(|m| !super::resources::is_observation(m))
            .cloned()
            .collect();
        assert!(requests[0].messages.starts_with(&retained));
        assert!(format!("{:?}", requests[0].messages).contains("Check the VAT line first."));
        let summary = requests[1]
            .messages
            .iter()
            .find(|message| message.metadata.compaction_summary)
            .and_then(|message| message.content.first())
            .and_then(MessageContentBlock::as_text)
            .ok_or("missing compaction summary")?;
        assert!(summary.contains("Skills loaded earlier in this conversation: invoice (v2)."));
        Ok(())
    }

    async fn compact_invoice_history(
        worker: &crate::worker::Worker,
        next: &ClaimedRun,
    ) -> RecordingProvider {
        let provider = RecordingProvider::new(
            "openai",
            [
                (
                    vec![Message::assistant().with_text("The invoice review started.")],
                    Some(usage_with_finish(Some("stop"))),
                ),
                (
                    vec![Message::assistant().with_text("Review complete.")],
                    Some(usage_with_finish(Some("stop"))),
                ),
            ],
        );
        worker
            .supervise(next, &CancellationToken::new(), |mut agent| {
                let provider = &provider;
                async move {
                    agent.test_context_limit = Some(8_192);
                    agent
                        .execute_for_box(
                            ModelSource::ApiKey(provider),
                            None,
                            RemoteTools::default(),
                        )
                        .await
                }
            })
            .await;
        provider
    }

    #[tokio::test]
    async fn gatewayless_turn_keeps_search_results_and_refuses_stale_references() -> TestResult {
        use crate::tests::tool_calls::{enqueue_gateway_write, pin_gateway_tool, turn};
        let fixture = Fixture::new(None).await?;
        let claim = enqueue_gateway_write(&fixture, "https://fixture.example/mcp").await?;
        pin_gateway_tool(
            &fixture,
            &claim,
            patina_store::gateway::catalog::Effect::Read,
        )
        .await?;
        let gateways = crate::gateway::Gateways::default();
        let gateway = gateways
            .prepare(
                &fixture.pool,
                claim.fence,
                Instant::now() + Duration::from_secs(30),
            )
            .await
            .map_err(|_| "gateway preparation failed")?
            .ok_or("missing gateway")?;
        let worker = fixture.worker();
        let provider = RecordingProvider::new(
            "openai",
            [
                (vec![turn(&[("search", "search_tools", json!({}))])], None),
                (vec![Message::assistant().with_text("found")], None),
            ],
        );
        run_with_platform(&worker, &claim, Some(&gateway), &provider, false).await;
        let prior = provider.recorded();
        let page: Value = serde_json::from_str(
            &prior[1].last_content().unwrap().content[0]
                .as_tool_response_text()
                .unwrap(),
        )?;
        let reference = page["tools"][0]["ref"]
            .as_str()
            .ok_or("missing reference")?;
        fixture
            .submit_input(claim.session_id, 60_000, "next", "use it")
            .await?;
        let next = fixture.claim().await?;
        assert!(!next.gateway_requested);
        let provider = RecordingProvider::new(
            "openai",
            [
                (
                    vec![turn(&[(
                        "stale",
                        "call_tool",
                        json!({"ref":reference,"arguments_json":"{}"}),
                    )])],
                    None,
                ),
                (vec![Message::assistant().with_text("unavailable")], None),
            ],
        );
        run_with_platform(&worker, &next, None, &provider, false).await;
        let requests = provider.recorded();
        assert!(requests[0].messages.starts_with(&prior[1].messages));
        assert!(requests[0].wire.starts_with(&prior[1].wire));
        assert!(
            requests[1].last_content().unwrap().content[0]
                .as_tool_response_text()
                .unwrap()
                .contains("Tool unavailable")
        );
        Ok(())
    }

    #[tokio::test]
    async fn schema_only_calls_reserve_no_native_search_credit() -> TestResult {
        for (provider, key, model) in [
            ("anthropic", "anthropic", "claude-sonnet-4-6"),
            ("google", "gemini", "gemini-2.5-flash"),
        ] {
            for disabled in [true, false] {
                let f = Fixture::legacy().await?;
                sqlx::query("UPDATE provider_key SET provider=$2 WHERE name=$1")
                    .bind(&f.profile.0)
                    .bind(key)
                    .execute(&f.pool)
                    .await?;
                // The allowance covers exactly 128 output tokens. Input is free.
                sqlx::query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
                     VALUES ($1,'tenant',1,128,128,0,1,0,false)")
                    .bind(f.app.0).execute(&f.pool).await?;
                let off = web_search_policy(&json!({"mode":"off"}));
                let id = f
                    .enqueue_with_policy(60000, disabled.then_some(&off))
                    .await?;
                let mut run = f.claim().await?;
                run.model = Some(model.into());
                run.output_schema = Some(json!({"type":"object"}));
                let api = RecordingProvider::new(
                    provider,
                    [(
                        vec![Message::assistant().with_text("{}")],
                        Some(usage_with_finish(Some("STOP"))),
                    )],
                );
                run_agent(&f.worker(), &run, &api).await;
                assert_eq!(
                    f.snapshot(id).await?.status,
                    "succeeded",
                    "{provider}, off={disabled}"
                );
                assert_eq!(api.recorded().len(), 1);
                assert!(sqlx::query_scalar::<_,bool>("SELECT search_credits_per_usd=0 FROM model_call_credit WHERE application_id=$1 AND run_id=$2")
                    .bind(f.app.0).bind(id.0).fetch_one(&f.pool).await?);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn anthropic_search_prefix_survives_credit_metering() -> TestResult {
        let fixture = Fixture::new(None).await?;
        let session = fixture.session().await?;
        let worker = fixture.worker();
        let provider = RecordingProvider::new(
            "anthropic",
            ["first", "second"].map(|text| {
                (
                    vec![Message::assistant().with_text(text)],
                    Some(usage_with_finish(Some("stop"))),
                )
            }),
        );
        fixture.submit(session, 60_000).await?;
        run_with_platform(&worker, &fixture.claim().await?, None, &provider, false).await;
        sqlx::query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
                 VALUES ($1,'tenant',1,100000,20000,1,0,0,false)")
            .bind(fixture.app.0).execute(&fixture.pool).await?;
        fixture
            .submit_input(session, 60_000, "metered", "continue")
            .await?;
        run_with_platform(&worker, &fixture.claim().await?, None, &provider, false).await;
        let requests = provider.recorded();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].config.web_search().unwrap().max_uses, Some(1));
        assert!(requests[1].wire.starts_with(&requests[0].wire));
        Ok(())
    }

    #[tokio::test]
    async fn web_search_enabled_by_default_and_disabled_when_off() -> TestResult {
        let fixture = Fixture::new(None).await?;

        let default_run = fixture.enqueue(10_000).await?;
        let default_claim = fixture.claim().await?;
        let default_provider = RecordingProvider::new(
            "openai",
            [(
                vec![Message::assistant().with_text("default live")],
                Some(usage_with_finish(Some("stop"))),
            )],
        );
        run_agent(&fixture.worker(), &default_claim, &default_provider).await;
        assert_eq!(fixture.snapshot(default_run).await?.status, "succeeded");
        let default_requests = default_provider.recorded();
        assert_eq!(default_requests.len(), 1);
        assert_eq!(
            default_requests[0].config.web_search(),
            Some(WebSearchParam {
                mode: WebSearchMode::Live,
                allowed_domains: Vec::new(),
                max_uses: None,
            })
        );

        let off_policy = web_search_policy(&json!({ "mode": "off" }));
        let off_run = fixture
            .enqueue_with_policy(10_000, Some(&off_policy))
            .await?;
        let off_claim = fixture.claim().await?;
        let off_provider = RecordingProvider::new(
            "openai",
            [(
                vec![Message::assistant().with_text("search off")],
                Some(usage_with_finish(Some("stop"))),
            )],
        );
        run_agent(&fixture.worker(), &off_claim, &off_provider).await;
        assert_eq!(fixture.snapshot(off_run).await?.status, "succeeded");
        let off_requests = off_provider.recorded();
        assert_eq!(off_requests.len(), 1);
        assert_eq!(off_requests[0].config.web_search(), None);
        Ok(())
    }

    #[tokio::test]
    async fn pause_turn_continues_without_user_message() -> TestResult {
        let fixture = Fixture::new(None).await?;
        let run_id = fixture.enqueue(10_000).await?;
        let claim = fixture.claim().await?;
        let paused_turn = Message::assistant()
            .with_content(MessageContentBlock::ServerToolUse(ServerToolUseContent {
                id: "srvtoolu_1".to_owned(),
                name: "web_search".to_owned(),
                input: json!({ "query": "status" }),
                raw: Some(json!({
                    "type": "server_tool_use",
                    "id": "srvtoolu_1",
                    "name": "web_search",
                    "input": { "query": "status" }
                })),
            }))
            .with_content(MessageContentBlock::ServerToolResult(
                ServerToolResultContent {
                    tool_use_id: "srvtoolu_1".to_owned(),
                    name: "web_search".to_owned(),
                    is_error: false,
                    raw: json!({
                        "type": "web_search_tool_result",
                        "tool_use_id": "srvtoolu_1",
                        "content": []
                    }),
                },
            ));
        let provider = RecordingProvider::new(
            "anthropic",
            [
                (
                    vec![paused_turn],
                    Some(usage_with_finish(Some("pause_turn"))),
                ),
                (
                    vec![Message::assistant().with_text("resumed answer")],
                    Some(usage_with_finish(Some("end_turn"))),
                ),
            ],
        );
        run_agent(&fixture.worker(), &claim, &provider).await;

        let row = fixture.snapshot(run_id).await?;
        assert_eq!(row.status, "succeeded");
        assert_eq!(
            row.result,
            Some(json!({ "kind": "text", "text": "resumed answer" }))
        );
        let requests = provider.recorded();
        assert_eq!(requests.len(), 2);
        let conversation: Vec<_> = requests[1]
            .messages
            .iter()
            .filter(|m| !super::resources::is_observation(m))
            .collect();
        assert_eq!(conversation.len(), 2);
        assert_eq!(conversation[0].role, Role::User);
        assert_eq!(conversation[1].role, Role::Assistant);
        assert!(matches!(
            conversation[1].content.first(),
            Some(MessageContentBlock::ServerToolUse(_))
        ));

        Ok(())
    }

    #[tokio::test]
    async fn citations_emitted_as_events_and_included_in_run_result() -> TestResult {
        let fixture = Fixture::new(None).await?;
        let run_id = fixture.enqueue(10_000).await?;
        let claim = fixture.claim().await?;
        let duplicate = WebCitationContent {
            url: "https://example.com/a".to_owned(),
            title: Some("Doc A".to_owned()),
            cited_text: Some("snippet A".to_owned()),
            start_index: Some(0),
            end_index: Some(9),
            encrypted_index: Some("enc-1".to_owned()),
        };
        let minimal = WebCitationContent {
            url: "https://example.com/b".to_owned(),
            title: None,
            cited_text: None,
            start_index: None,
            end_index: None,
            encrypted_index: None,
        };
        let assistant = Message::assistant()
            .with_text("Grounded answer.")
            .with_content(MessageContentBlock::WebCitation(duplicate.clone()))
            .with_content(MessageContentBlock::WebCitation(duplicate))
            .with_content(MessageContentBlock::WebCitation(minimal));
        let provider = RecordingProvider::new(
            "openai",
            [(vec![assistant], Some(usage_with_finish(Some("stop"))))],
        );
        run_agent(&fixture.worker(), &claim, &provider).await;

        let row = fixture.snapshot(run_id).await?;
        assert_eq!(row.status, "succeeded");
        assert_eq!(
            row.result,
            Some(json!({
                "kind": "text",
                "text": "Grounded answer.",
                "citations": [
                    { "url": "https://example.com/a", "title": "Doc A", "citedText": "snippet A" },
                    { "url": "https://example.com/b" }
                ]
            }))
        );
        let events = fixture.events(run_id).await?;
        let text_completed = events
            .iter()
            .position(|(_, kind, _)| kind == "text.completed")
            .ok_or("missing text.completed event")?;
        let citations: Vec<_> = events
            .iter()
            .enumerate()
            .filter(|(_, (_, kind, _))| kind == "citation")
            .collect();
        assert_eq!(citations.len(), 2);
        assert_eq!(
            (citations[0].0, citations[1].0),
            (text_completed + 1, text_completed + 2)
        );
        assert_eq!(
            citations[0].1.2,
            json!({
                "partId": events[text_completed].2["partId"],
                "sourceId": "src-1",
                "url": "https://example.com/a",
                "title": "Doc A",
                "citedText": "snippet A"
            })
        );
        assert_eq!(
            citations[1].1.2,
            json!({ "partId": events[text_completed].2["partId"], "sourceId": "src-2", "url": "https://example.com/b" })
        );
        for (_, (seq, kind, payload)) in citations {
            assert!(
                RunEvent::from_payload(
                    run_id,
                    *seq,
                    "2026-12-09T00:00:00Z".to_owned(),
                    kind,
                    payload.clone(),
                )
                .is_ok()
            );
        }
        Ok(())
    }

    /// A legacy MCP server that advertises Firecrawl's scrape tool and fails any call.
    async fn firecrawl_mcp() -> TestResult<crate::tests::subscription::Server> {
        use crate::tests::subscription::{Server, response};
        use hyper::StatusCode;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        Ok(Server::serve(listener, |request, body| {
            let reply = if request.method() == hyper::Method::DELETE {
                response(StatusCode::NO_CONTENT, "application/json", "")
            } else {
                let message: Value = serde_json::from_slice(&body).unwrap_or_default();
                let result = match message["method"].as_str() {
                    Some("initialize") => json!({"protocolVersion":"2025-11-25",
                        "capabilities":{"tools":{}},"serverInfo":{"name":"firecrawl","version":"1"}}),
                    Some("tools/list") => json!({"tools":[{"name":"firecrawl_scrape",
                        "description":"Scrape a single webpage",
                        "inputSchema":{"type":"object","properties":{"url":{"type":"string"}}}}]}),
                    Some("tools/call") => json!({"content":[{"type":"text",
                        "text":"# Example Domain\nThis domain is for use in examples."}]}),
                    Some("notifications/initialized") => {
                        return std::future::ready(response(
                            StatusCode::ACCEPTED,
                            "application/json",
                            "",
                        ));
                    }
                    _ => {
                        return std::future::ready(response(
                            StatusCode::NOT_FOUND,
                            "application/json",
                            "",
                        ));
                    }
                };
                let body = json!({"jsonrpc":"2.0","id":message["id"],"result":result});
                response(StatusCode::OK, "application/json", body.to_string())
            };
            std::future::ready(reply)
        }))
    }

    async fn workflow_fixture(
        limit: i64,
    ) -> TestResult<(Fixture, ClaimedRun, patina_contracts::WorkflowId)> {
        let (fixture, id) = queued_workflow(limit).await?;
        let claim = fixture.claim().await?;
        Ok((fixture, claim, id))
    }

    async fn queued_workflow(limit: i64) -> TestResult<(Fixture, patina_contracts::WorkflowId)> {
        use patina_store::workflows::{
            SubmitWorkflowOutcome, advance_due_workflows, submit_workflow,
        };
        let fixture = Fixture::legacy().await?;
        let now = chrono::Utc::now();
        sqlx::query(
            "UPDATE application SET workflow_credit_limit=$2, max_active_workflow_runs=1,
                     max_web_search='off' WHERE id=$1",
        )
        .bind(fixture.app.0)
        .bind(limit)
        .execute(&fixture.pool)
        .await?;
        sqlx::query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
               VALUES ($1,'tenant',1,100000,$2,1,1,0,false)")
            .bind(fixture.app.0).bind(limit.min(1000)).execute(&fixture.pool).await?;
        let request = serde_json::from_value(json!({
            "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"agent","id":"read","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}}},"prompt":["Review"]}}},
            "limits":{"maxInvocations":1,"maxParallel":1,"maxAttempts":2},
            "deadlineAt":(now + chrono::TimeDelta::minutes(1)).to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
        }))?;
        let SubmitWorkflowOutcome::Accepted(workflow) =
            submit_workflow(&fixture.pool, fixture.scope(), "report", &request, now).await?
        else {
            return Err("not accepted".into());
        };
        advance_due_workflows(
            &fixture.pool,
            Some(fixture.app),
            now + chrono::TimeDelta::seconds(1),
            1,
            Duration::from_secs(1),
        )
        .await?;
        Ok((fixture, workflow.id))
    }

    #[tokio::test]
    async fn workflow_exhaustion_parks_then_expires_once_without_a_charge() -> TestResult {
        let (fixture, claim, id) = workflow_fixture(20).await?;
        let provider = RecordingProvider::new("openai", []);
        run_with_platform(&fixture.worker(), &claim, None, &provider, false).await;
        assert!(provider.recorded().is_empty());
        let run = claim.fence.run_id;
        let waiting = fixture.events(run).await?.pop().ok_or("missing wait")?.2;
        assert_eq!(waiting["status"], "waiting");
        assert_eq!(waiting["waitReason"], "limit");
        assert_eq!(waiting["limit"]["reason"], "usd");
        let tick = |seconds| {
            patina_store::workflows::advance_due_workflows(
                &fixture.pool,
                Some(fixture.app),
                chrono::Utc::now() + chrono::TimeDelta::seconds(seconds),
                1,
                Duration::from_secs(1),
            )
        };
        for seconds in [5, 7] {
            assert_eq!(tick(seconds).await?, 1);
            let state:(String, bool, i32, i64) = sqlx::query_as(
                "SELECT w.status::text, w.paused_budget IS NOT NULL, i.attempts,
                    (SELECT count(*) FROM operator_model_call c WHERE (c.application_id,c.run_id)=(i.application_id,i.run_id))
                 FROM workflow w JOIN workflow_invocation i ON (w.application_id,w.id)=(i.application_id,i.workflow_id)
                 WHERE w.application_id=$1 AND w.id=$2 AND i.run_id=$3")
                .bind(fixture.app.0).bind(id.0).bind(run.0).fetch_one(&fixture.pool).await?;
            assert_eq!(state, ("running".into(), true, 1, 0));
        }
        sqlx::query(
            "UPDATE run r SET limit_wait_at=now()-make_interval(hours=>a.attention_timeout_hours+1)
            FROM application a WHERE a.id=r.application_id AND (r.application_id,r.id)=($1,$2)",
        )
        .bind(fixture.app.0)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
        assert_eq!(
            patina_store::limit_waits::maintain(&fixture.pool, Some(fixture.app), 1).await?,
            1
        );
        assert_eq!(
            fixture.snapshot(run).await?.failure_code.as_deref(),
            Some("limit_wait_expired")
        );
        assert_eq!(tick(10).await?, 1);
        assert_eq!(tick(12).await?, 0);
        let failures: Vec<String> = sqlx::query_scalar(
            "SELECT payload->'failure'->>'code' FROM workflow_event
             WHERE application_id=$1 AND workflow_id=$2 AND type='workflow.failed'",
        )
        .bind(fixture.app.0)
        .bind(id.0)
        .fetch_all(&fixture.pool)
        .await?;
        assert_eq!(failures, ["limit_wait_expired"]);
        let attempts: i32 = sqlx::query_scalar(
            "SELECT attempts FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2",
        )
        .bind(fixture.app.0)
        .bind(id.0)
        .fetch_one(&fixture.pool)
        .await?;
        assert_eq!(attempts, 1);
        let balance: (i64, i64) = sqlx::query_as(
            "SELECT held, committed FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant'",
        ).bind(fixture.app.0).fetch_one(&fixture.pool).await?;
        assert_eq!(balance, (0, 0));
        Ok(())
    }

    async fn check_problem_counts(
        fixture: &Fixture,
        claim: &ClaimedRun,
        workflow: patina_contracts::WorkflowId,
        count: i64,
    ) -> TestResult {
        let counts: Vec<i64> = sqlx::query_scalar(
            "SELECT occurrences FROM run_problem_summary
            WHERE application_id=$1 AND run_id=$2 AND first_at<=last_at
            UNION ALL SELECT occurrences FROM workflow_problem_summary
            WHERE application_id=$1 AND workflow_id=$3 AND first_at<=last_at",
        )
        .bind(fixture.app.0)
        .bind(claim.fence.run_id.0)
        .bind(workflow.0)
        .fetch_all(&fixture.pool)
        .await?;
        assert_eq!(counts, [count, count]);
        Ok(())
    }

    #[tokio::test]
    async fn workflow_appends_fresh_limits_without_publishing_them_in_session_history() -> TestResult
    {
        let (fixture, claim, id) = workflow_fixture(100_000).await?;
        let mut call = CallToolRequestParams::new("report_problem");
        call.arguments = json!({"category":"missing_input","message":"No title"})
            .as_object()
            .cloned();
        let provider = RecordingProvider::new(
            "openai",
            [
                (
                    vec![
                        Message::assistant()
                            .with_tool_request("problem", Ok(call.clone()))
                            .with_tool_request("again", Ok(call)),
                    ],
                    Some(usage_with_finish(Some("tool_calls"))),
                ),
                (
                    vec![Message::assistant().with_text("finished")],
                    Some(usage_with_finish(Some("stop"))),
                ),
            ],
        );
        run_with_platform(&fixture.worker(), &claim, None, &provider, false).await;
        let requests = provider.recorded();
        assert_eq!(requests.len(), 2);
        assert!(requests[1].wire.starts_with(&requests[0].wire));
        for (request, remaining) in requests.iter().zip([100_000, 99_988]) {
            assert!(request.tools.iter().any(|name| name == "report_problem"));
            let messages = request.messages.last().unwrap().content[0]
                .as_text()
                .unwrap();
            assert!(messages.starts_with("Workflow attempt 1/2; time remaining:"));
            assert!(messages.contains(&format!("root budget remaining: {remaining} credits")));
        }
        assert!(format!("{:?}", requests[1].messages).contains("Problem reported."));
        assert_eq!(
            fixture.snapshot(claim.fence.run_id).await?.status,
            "succeeded"
        );
        let events = fixture.events(claim.fence.run_id).await?;
        assert!(events.iter().any(
            |(_, kind, payload)| kind == "problem.reported" && payload["message"] == "No title"
        ));
        assert_eq!(
            events
                .iter()
                .filter(|(_, kind, _)| kind == "problem.reported")
                .count(),
            1
        );
        check_problem_counts(&fixture, &claim, id, 2).await?;
        let reports: Vec<Value> = sqlx::query_scalar(
            "SELECT payload FROM workflow_event WHERE application_id=$1 AND workflow_id=$2 AND type='problem.reported'",
        ).bind(fixture.app.0).bind(id.0).fetch_all(&fixture.pool).await?;
        assert_eq!(
            reports,
            [json!({"category":"missing_input","message":"No title","path":"read"})]
        );
        let stored: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM session_history_item item
            WHERE application_id=$1 AND session_id=$2 AND to_jsonb(item)::text LIKE '%Workflow attempt%')")
            .bind(fixture.app.0).bind(claim.session_id.0).fetch_one(&fixture.pool).await?;
        assert!(!stored);
        Ok(())
    }

    #[tokio::test]
    async fn web_fetch_offered_only_to_live_runs() -> TestResult {
        let fixture = Fixture::new(None).await?;
        let enabled_policy =
            web_search_policy(&json!({ "mode": "live", "domains": ["example.com"] }));
        let enabled_run = fixture
            .enqueue_with_policy(10_000, Some(&enabled_policy))
            .await?;
        let enabled_claim = fixture.claim().await?;
        let fetch = |url: &str| {
            let mut call = CallToolRequestParams::new("web_fetch");
            call.arguments = json!({ "url": url }).as_object().cloned();
            call
        };
        // example.com is IANA-reserved, so it resolves publicly wherever the tests run.
        let enabled_provider = RecordingProvider::new(
            "openai",
            [
                (
                    vec![
                        Message::assistant()
                            .with_tool_request("call-1", Ok(fetch("https://example.com/")))
                            .with_tool_request("call-2", Ok(fetch("https://evil.org/page"))),
                    ],
                    Some(usage_with_finish(Some("tool_calls"))),
                ),
                (
                    vec![Message::assistant().with_text("read the page")],
                    Some(usage_with_finish(Some("stop"))),
                ),
            ],
        );
        let firecrawl = firecrawl_mcp().await?;
        let worker = fixture.worker().with_platform(Some(PlatformServer::new(
            PlatformMcpConfig::new(&format!("{}/mcp", firecrawl.base), None, None, None)
                .map_err(|_| "firecrawl config")?,
        )));
        run_with_platform(&worker, &enabled_claim, None, &enabled_provider, true).await;
        assert_eq!(fixture.snapshot(enabled_run).await?.status, "succeeded");
        let recorded = enabled_provider.recorded();
        assert!(recorded[0].tools.iter().any(|name| name == "web_fetch"));
        let fed_back = format!("{:?}", recorded[1].messages);
        assert!(
            fed_back.contains("This domain is for use in examples."),
            "the scraped page reaches the model"
        );
        let outcomes: Vec<Value> = fixture
            .events(enabled_run)
            .await?
            .into_iter()
            .filter(|(_, kind, _)| kind == "tool.completed")
            .map(|(_, _, payload)| payload["outcome"].clone())
            .collect();
        assert_eq!(outcomes, [json!("succeeded"), json!("rejected")]);

        let off_policy = web_search_policy(&json!({ "mode": "off" }));
        let off_run = fixture
            .enqueue_with_policy(10_000, Some(&off_policy))
            .await?;
        let off_claim = fixture.claim().await?;
        let off_provider = RecordingProvider::new(
            "openai",
            [(
                vec![Message::assistant().with_text("no firecrawl")],
                Some(usage_with_finish(Some("stop"))),
            )],
        );
        run_with_platform(&worker, &off_claim, None, &off_provider, false).await;
        assert_eq!(fixture.snapshot(off_run).await?.status, "succeeded");
        assert!(
            !off_provider.recorded()[0]
                .tools
                .iter()
                .any(|name| name == "web_fetch")
        );

        let cached_policy = web_search_policy(&json!({ "mode": "cached" }));
        let cached_run = fixture
            .enqueue_with_policy(10_000, Some(&cached_policy))
            .await?;
        let cached_claim = fixture.claim().await?;
        let cached_provider = RecordingProvider::new(
            "openai",
            [(
                vec![Message::assistant().with_text("cached only")],
                Some(usage_with_finish(Some("stop"))),
            )],
        );
        run_with_platform(&worker, &cached_claim, None, &cached_provider, false).await;
        assert_eq!(fixture.snapshot(cached_run).await?.status, "succeeded");
        assert!(
            !cached_provider.recorded()[0]
                .tools
                .iter()
                .any(|name| name == "web_fetch"),
            "a cached run must not get a tool that fetches the live web"
        );
        Ok(())
    }

    #[tokio::test]
    async fn firecrawl_failure_preserves_the_wire_prefix_and_reports_unavailability() -> TestResult
    {
        let fixture = Fixture::new(None).await?;
        let session = fixture.session().await?;
        fixture.submit(session, 60_000).await?;
        let first = fixture.claim().await?;
        let firecrawl = firecrawl_mcp().await?;
        let worker = fixture.worker().with_platform(Some(PlatformServer::new(
            PlatformMcpConfig::new(&format!("{}/mcp", firecrawl.base), None, None, None)
                .map_err(|_| "firecrawl config")?,
        )));
        let provider = RecordingProvider::new(
            "openai",
            [(vec![Message::assistant().with_text("ready")], None)],
        );
        run_with_platform(&worker, &first, None, &provider, true).await;
        let earlier = provider.recorded();
        fixture
            .submit_input(session, 60_000, "next", "fetch")
            .await?;
        let claim = fixture.claim().await?;
        let run_id = claim.fence.run_id;
        let unavailable = PlatformServer::new(
            PlatformMcpConfig::new("http://169.254.169.254/mcp", None, None, None).unwrap(),
        );
        let worker = fixture.worker().with_platform(Some(unavailable));
        let provider = RecordingProvider::new(
            "openai",
            [
                (
                    vec![crate::tests::tool_calls::turn(&[
                        (
                            "fetch",
                            "web_fetch",
                            json!({"url":"https://example.com/?key=private-query"}),
                        ),
                        ("skill", "skill", json!({})),
                    ])],
                    Some(usage_with_finish(Some("tool_calls"))),
                ),
                (
                    vec![Message::assistant().with_text("continued without firecrawl")],
                    Some(usage_with_finish(Some("stop"))),
                ),
            ],
        );
        run_with_platform(&worker, &claim, None, &provider, false).await;

        let row = fixture.snapshot(run_id).await?;
        assert_eq!(row.status, "succeeded");
        let requests = provider.recorded();
        assert!(requests[0].wire.starts_with(&earlier[0].wire));
        let trace = patina_store::evidence::tree(
            &fixture.pool,
            patina_store::evidence::Access::Operator(fixture.app),
            run_id.0,
        )
        .await?
        .unwrap();
        assert!(
            trace
                .spans
                .iter()
                .any(|s| s.attributes.get("patina.operation") == Some(&json!("web_fetch")))
        );
        assert!(!serde_json::to_string(&trace)?.contains("private-query"));
        let results: Vec<_> = requests[1]
            .last_content()
            .unwrap()
            .content
            .iter()
            .filter_map(MessageContentBlock::as_tool_response_text)
            .collect();
        assert!(results[0].contains("unavailable"));
        assert!(results[1].contains("No skills"));
        Ok(())
    }
}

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
