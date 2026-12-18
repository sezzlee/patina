use std::time::{Duration, SystemTime};

use crate::agent::{ModelRequest, RunError, SubscriptionCall, failure, rejected_before_generation};
use oi_kit_provider_types::{base::MessageStream, errors::ProviderError};
use patina_contracts::{
    admin::{ModelCallUsage, SubscriptionProvider},
    v1::{FailureCode, FailureReason},
};
use patina_providers::{
    antigravity::{AntigravityAccess, AntigravityBackend, AntigravityProvider, resolve_variant},
    chatgpt::{ChatGptAccess, ChatGptBackend, ChatGptProvider},
    claude::{ClaudeAccess, ClaudeBackend, ClaudeProvider},
};
use patina_store::{
    StoreError,
    costs::{ModelCallId, finish_model_call},
    execution::RunFence,
    subscriptions::{
        SealedSignIn, read_subscription_sign_in, request_subscription_refresh,
        subscription_model_efforts,
    },
};
use patina_worker::SubscriptionKey;
use sqlx::PgPool;
use thiserror::Error;
use tokio::{
    select,
    time::{Instant, sleep, timeout_at},
};
use tokio_util::sync::CancellationToken;

const REFRESH_SOON: Duration = Duration::from_secs(60);
const RUN_WAIT: Duration = Duration::from_secs(90);

#[derive(Debug, Error)]
enum AccessError {
    #[error("subscription sign-in is unavailable")]
    Unavailable,
    #[error(transparent)]
    Store(#[from] StoreError),
}

pub(crate) struct SubscriptionSource<'a> {
    pub pool: &'a PgPool,
    pub key: &'a SubscriptionKey,
    pub fence: RunFence,
    pub provider: SubscriptionProvider,
    pub account: &'a str,
    pub backends: &'a SubscriptionBackends,
}

/// The model endpoints a worker reaches subscriptions through.
#[derive(Clone)]
pub(crate) struct SubscriptionBackends {
    pub chatgpt: ChatGptBackend,
    pub codex_domain_filters: bool,
    pub antigravity: AntigravityBackend,
    pub claude: ClaudeBackend,
}

enum Access {
    Chatgpt(ChatGptAccess),
    Antigravity(AntigravityAccess, SystemTime),
    Claude(ClaudeAccess, SystemTime),
}

impl Access {
    fn token(&self) -> &str {
        match self {
            Self::Chatgpt(access) => &access.access_token,
            Self::Antigravity(access, _) => access.access_token.as_str(),
            Self::Claude(access, _) => access.access_token.as_str(),
        }
    }

    fn expires_at(&self) -> SystemTime {
        match self {
            Self::Chatgpt(access) => access.expires_at,
            Self::Antigravity(_, expires_at) | Self::Claude(_, expires_at) => *expires_at,
        }
    }
}

pub(crate) enum Live {
    Chatgpt(ChatGptProvider),
    Antigravity(AntigravityProvider, String),
    Claude(ClaudeProvider, String),
}

impl Live {
    fn token(&self) -> &str {
        match self {
            Self::Chatgpt(provider) => &provider.access().access_token,
            Self::Antigravity(_, token) | Self::Claude(_, token) => token,
        }
    }

    pub(crate) async fn stream(
        &self,
        request: &ModelRequest<'_>,
    ) -> Result<MessageStream, ProviderError> {
        let (config, system, messages, tools) = (
            request.config,
            request.instructions,
            request.messages,
            request.tools,
        );
        match self {
            Self::Chatgpt(provider) => provider
                .stream(config, system, messages, tools)
                .await
                .map_err(ProviderError::from),
            Self::Antigravity(provider, _) => provider
                .stream(config, system, messages, tools)
                .await
                .map_err(ProviderError::from),
            Self::Claude(provider, _) => provider
                .stream(config, system, messages, tools)
                .await
                .map_err(ProviderError::from),
        }
    }
}

impl SubscriptionSource<'_> {
    pub(crate) const fn provider_name(&self) -> &'static str {
        match self.provider {
            SubscriptionProvider::Chatgpt => "chatgpt_codex",
            SubscriptionProvider::Antigravity => "antigravity",
            SubscriptionProvider::Claude => "claude",
        }
    }

    /// The concrete model a run calls. Antigravity sells each reasoning effort of a model family
    /// as its own model, so a family id and the run's effort name one of them. The catalog is read
    /// once, before the first request, which fixes the id for the whole run.
    pub(crate) async fn resolve_model(
        &self,
        model: &str,
        effort: Option<&str>,
    ) -> Result<String, RunError> {
        if self.provider != SubscriptionProvider::Antigravity {
            return Ok(model.to_owned());
        }
        let family = subscription_model_efforts(self.pool, self.provider, self.account, model)
            .await?
            .filter(|offered| !offered.is_empty());
        let Some(offered) = family else {
            return Ok(model.to_owned());
        };
        resolve_variant(model, &offered, effort).map_err(|_| {
            RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The model does not offer this reasoningEffort.",
            ))
        })
    }

    pub(crate) async fn ready_provider(
        &self,
        rejected: Option<&Live>,
        cancellation: &CancellationToken,
        deadline: Option<Instant>,
    ) -> Result<Live, RunError> {
        let access = self
            .access(rejected.map(Live::token), cancellation, deadline)
            .await?;
        Ok(self.provider(access))
    }

    pub(crate) async fn stream(
        &self,
        request: &ModelRequest<'_>,
        cancellation: &CancellationToken,
        deadline: Option<Instant>,
        next: &SubscriptionCall<'_, '_>,
    ) -> Result<(ModelCallId, MessageStream), RunError> {
        let mut rejected: Option<Live> = None;
        loop {
            // Wait for ordinary refreshes before reserving credit. A sibling
            // may then keep us waiting through a rotation or expiry.
            let mut access = self
                .access(rejected.as_ref().map(Live::token), cancellation, deadline)
                .await?;
            let (call, deferred) = next.authorize().await?;
            if deferred || !usable(&access) {
                access = match self
                    .access(rejected.as_ref().map(Live::token), cancellation, deadline)
                    .await
                {
                    Ok(fresh) => fresh,
                    Err(error) => {
                        finish_model_call(self.pool, call, &zero_usage()).await?;
                        return Err(error);
                    }
                };
            }
            let provider = self.provider(access);
            match self
                .start_request(&provider, request, cancellation, call)
                .await?
            {
                Ok(stream) => return Ok(stream),
                Err(ProviderError::Http { source, .. })
                    if rejected.is_none()
                        && matches!(source.as_ref(), ProviderError::Authentication(_)) =>
                {
                    rejected = Some(provider);
                }
                Err(error) => {
                    return Err(next
                        .agent
                        .provider_error(error, self.provider_name(), &request.config.model_name)
                        .await);
                }
            }
        }
    }

    async fn start_request(
        &self,
        provider: &Live,
        request: &ModelRequest<'_>,
        cancellation: &CancellationToken,
        call: ModelCallId,
    ) -> Result<Result<(ModelCallId, MessageStream), ProviderError>, RunError> {
        let (result, prefix) =
            patina_providers::prefix::observe(call.previous_prefix_bytes, async {
                select! {
                    biased;
                    () = cancellation.cancelled() => None,
                    result = provider.stream(request) => Some(result),
                }
            })
            .await;
        crate::agent::save_prefix(self.pool, call, prefix).await?;
        match result {
            Some(Ok(stream)) => Ok(Ok((call, stream))),
            None => {
                patina_store::costs::interrupt_model_call(self.pool, call).await?;
                Err(RunError::Cancelled)
            }
            Some(Err(error)) => {
                let usage = if rejected_before_generation(&error) {
                    zero_usage()
                } else {
                    ModelCallUsage::default()
                };
                finish_model_call(self.pool, call, &usage).await?;
                Ok(Err(error))
            }
        }
    }

    async fn access(
        &self,
        rejected_token: Option<&str>,
        cancellation: &CancellationToken,
        deadline: Option<Instant>,
    ) -> Result<Access, RunError> {
        let unavailable = || {
            let mut error = subscription_unavailable();
            if deadline.is_some_and(|at| Instant::now() >= at)
                && let RunError::Failed(failure) = &mut error
            {
                failure.reason = Some(FailureReason::Deadline);
            }
            error
        };
        let access = select! {
            biased;
            () = cancellation.cancelled() => {
                return Err(if deadline.is_some_and(|at| Instant::now() >= at) {
                    unavailable()
                } else {
                    RunError::Cancelled
                });
            }
            access = subscription_access(
                self.pool,
                self.key,
                self.fence,
                self.provider,
                self.account,
                rejected_token,
                deadline.unwrap_or_else(|| Instant::now() + RUN_WAIT),
            ) => access,
        };
        access.map_err(|error| match error {
            AccessError::Unavailable => unavailable(),
            AccessError::Store(error) => error.into(),
        })
    }

    fn provider(&self, access: Access) -> Live {
        match access {
            Access::Chatgpt(access) => Live::Chatgpt(ChatGptProvider::from_backend(
                access,
                self.backends.chatgpt.clone(),
            )),
            Access::Antigravity(access, _) => {
                let token = access.access_token.as_str().to_owned();
                Live::Antigravity(
                    AntigravityProvider::new(access, self.backends.antigravity.clone()),
                    token,
                )
            }
            Access::Claude(access, _) => {
                let token = access.access_token.as_str().to_owned();
                Live::Claude(
                    ClaudeProvider::new(access, self.backends.claude.clone()),
                    token,
                )
            }
        }
    }
}

fn zero_usage() -> ModelCallUsage {
    ModelCallUsage {
        input_tokens: Some(0),
        output_tokens: Some(0),
        ..ModelCallUsage::default()
    }
}

pub(crate) fn subscription_unavailable() -> RunError {
    RunError::Failed(failure(
        FailureCode::ProviderAuthExpired,
        "The configured subscription is unavailable.",
    ))
}

async fn subscription_access(
    pool: &PgPool,
    key: &SubscriptionKey,
    fence: RunFence,
    provider: SubscriptionProvider,
    account: &str,
    rejected_token: Option<&str>,
    deadline: Instant,
) -> Result<Access, AccessError> {
    timeout_at(deadline.min(Instant::now() + RUN_WAIT), async {
        let (stored, access) = current_access(pool, key, fence, provider, account).await?;
        if usable(&access) && rejected_token != Some(access.token()) {
            return Ok(access);
        }
        let mut requested_token = access.token().to_owned();
        let refused = rejected_token.map_or_else(|| requested_token.clone(), str::to_owned);
        request_subscription_refresh(pool, fence, provider, account, &stored).await?;
        loop {
            let (latest, access) = current_access(pool, key, fence, provider, account).await?;
            if usable(&access) && access.token() != refused {
                return Ok(access);
            }
            if access.token() != requested_token {
                request_subscription_refresh(pool, fence, provider, account, &latest).await?;
                requested_token = access.token().to_owned();
            }
            sleep(Duration::from_secs(1)).await;
        }
    })
    .await
    .map_err(|_| AccessError::Unavailable)?
}

async fn current_access(
    pool: &PgPool,
    key: &SubscriptionKey,
    fence: RunFence,
    provider: SubscriptionProvider,
    account: &str,
) -> Result<(SealedSignIn, Access), AccessError> {
    let stored = read_subscription_sign_in(pool, fence, provider, account)
        .await?
        .ok_or(AccessError::Unavailable)?;
    let access = match provider {
        SubscriptionProvider::Chatgpt => key.read_access(account, &stored).map(Access::Chatgpt),
        SubscriptionProvider::Antigravity => key
            .read_antigravity_access(account, &stored)
            .map(|(access, expires_at)| Access::Antigravity(access, expires_at)),
        SubscriptionProvider::Claude => key
            .read_claude_access(account, &stored)
            .map(|(access, expires_at)| Access::Claude(access, expires_at)),
    }
    .map_err(|_| AccessError::Unavailable)?;
    Ok((stored, access))
}

fn usable(access: &Access) -> bool {
    access.expires_at() > SystemTime::now() + REFRESH_SOON
}
