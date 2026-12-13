use std::time::{Duration, SystemTime};

use crate::agent::{ModelRequest, RunError, SubscriptionCall, failure, rejected_before_generation};
use oi_kit_provider_types::{base::MessageStream, errors::ProviderError};
use patina_contracts::{
    admin::{ModelCallUsage, SubscriptionProvider},
    v1::FailureCode,
};
use patina_providers::{
    antigravity::{AntigravityAccess, AntigravityBackend, AntigravityProvider},
    chatgpt::{ChatGptAccess, ChatGptBackend, ChatGptProvider},
    claude::{ClaudeAccess, ClaudeBackend, ClaudeProvider},
};
use patina_store::{
    StoreError,
    costs::{ModelCallId, finish_model_call},
    execution::RunFence,
    subscriptions::{SealedSignIn, read_subscription_sign_in, request_subscription_refresh},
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

enum Live {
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

    async fn stream(&self, request: &ModelRequest<'_>) -> Result<MessageStream, ProviderError> {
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

    pub(crate) async fn stream(
        &self,
        request: &ModelRequest<'_>,
        cancellation: &CancellationToken,
        deadline: Instant,
        next: &SubscriptionCall<'_, '_>,
    ) -> Result<(ModelCallId, MessageStream), RunError> {
        let run_error = |error| {
            RunError::from_provider(error, self.provider_name(), &request.config.model_name)
        };
        let provider = self.provider(None, cancellation, deadline).await?;
        match self
            .start_request(&provider, request, cancellation, next)
            .await?
        {
            Ok(stream) => return Ok(stream),
            Err(ProviderError::Http { source, .. })
                if matches!(source.as_ref(), ProviderError::Authentication(_)) => {}
            Err(error) => return Err(run_error(error)),
        }
        let replacement = self
            .provider(Some(provider.token()), cancellation, deadline)
            .await?;
        self.start_request(&replacement, request, cancellation, next)
            .await?
            .map_err(run_error)
    }

    async fn start_request(
        &self,
        provider: &Live,
        request: &ModelRequest<'_>,
        cancellation: &CancellationToken,
        next: &SubscriptionCall<'_, '_>,
    ) -> Result<Result<(ModelCallId, MessageStream), ProviderError>, RunError> {
        let call = next.authorize().await?;
        let result = select! {
            biased;
            () = cancellation.cancelled() => None,
            result = provider.stream(request) => Some(result),
        };
        match result {
            Some(Ok(stream)) => Ok(Ok((call, stream))),
            failure => {
                let usage = match &failure {
                    Some(Err(error)) if rejected_before_generation(error) => ModelCallUsage {
                        input_tokens: Some(0),
                        output_tokens: Some(0),
                        ..ModelCallUsage::default()
                    },
                    _ => ModelCallUsage::default(),
                };
                finish_model_call(self.pool, call, &usage).await?;
                failure
                    .map(|result| result.map(|stream| (call, stream)))
                    .ok_or(RunError::Cancelled)
            }
        }
    }

    async fn provider(
        &self,
        rejected_token: Option<&str>,
        cancellation: &CancellationToken,
        deadline: Instant,
    ) -> Result<Live, RunError> {
        let access = select! {
            biased;
            () = cancellation.cancelled() => {
                return Err(if Instant::now() >= deadline {
                    subscription_unavailable()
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
                deadline,
            ) => access,
        };
        match access {
            Ok(Access::Chatgpt(access)) => Ok(Live::Chatgpt(ChatGptProvider::from_backend(
                access,
                self.backends.chatgpt.clone(),
            ))),
            Ok(Access::Antigravity(access, _)) => {
                let token = access.access_token.as_str().to_owned();
                Ok(Live::Antigravity(
                    AntigravityProvider::new(access, self.backends.antigravity.clone()),
                    token,
                ))
            }
            Ok(Access::Claude(access, _)) => {
                let token = access.access_token.as_str().to_owned();
                Ok(Live::Claude(
                    ClaudeProvider::new(access, self.backends.claude.clone()),
                    token,
                ))
            }
            Err(AccessError::Unavailable) => Err(subscription_unavailable()),
            Err(AccessError::Store(error)) => Err(error.into()),
        }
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
