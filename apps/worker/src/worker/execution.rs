use std::{sync::Arc, time::Duration};

use oi_kit_provider_types::base::Provider;
use patina_contracts::{
    admin::{ProviderKeyProvider, SubscriptionProvider},
    v1::FailureCode,
};
use patina_providers::{
    ApiKey, ApiKeyProvider, build_worker_api_key_provider, build_worker_openai_compatible_provider,
};
use patina_store::{
    box_capacity::BoxCandidate,
    execution::{ClaimedRun, EffectiveSearchMode, EffectiveWebSearch, Finished, find_provider_key},
};
use patina_worker::launcher::capacity::ReadyBox;
use tokio::time::timeout_at;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use super::{Worker, watch_box};
use crate::{
    agent::{AgentRun, ModelSource, RemoteTools},
    gateway::platform::{PlatformPreparation, PlatformTools},
    run_error::{RunError, failure},
    subscriptions::{SubscriptionSource, subscription_unavailable},
};

impl Worker {
    pub(super) async fn process_in_box(
        &self,
        run: &ClaimedRun,
        interrupt: &CancellationToken,
        ready: &ReadyBox,
        candidate: &BoxCandidate,
    ) {
        let session = candidate.session_box.as_deref();
        if !ready.capped {
            return self.process(run, interrupt, Some(ready), session).await;
        }
        // Heartbeats cannot extend the hard lease. Leave time to checkpoint
        // and release the box before the launcher revokes it.
        let handover = interrupt.child_token();
        let process = self.process(run, &handover, Some(ready), session);
        tokio::pin!(process);
        let renew_by = ready.deadline
            - self.timing.abort_grace
            - Duration::from_millis(patina_execution::launcher::LEASE_CLEANUP_MARGIN_MS);
        if timeout_at(renew_by, &mut process).await.is_err() {
            handover.cancel();
            process.await;
        }
    }

    pub(super) async fn process(
        &self,
        run: &ClaimedRun,
        interrupt: &CancellationToken,
        ready: Option<&ReadyBox>,
        session_box: Option<&patina_store::session_boxes::Reservation>,
    ) {
        self.supervise_run(run, interrupt, ready, session_box, |agent| async move {
            let mutation = agent.box_mutation.clone();
            let execute = Box::pin(self.execute_model(run, agent, ready));
            let Some(ready) = ready else {
                return execute.await;
            };
            watch_box(ready.wait_for_loss(), ready.deadline, &mutation, execute).await
        })
        .await;
    }

    async fn execute_model(
        &self,
        run: &ClaimedRun,
        agent: AgentRun<'_>,
        ready: Option<&ReadyBox>,
    ) -> Result<Finished, RunError> {
        let tools = ready.map(|ready| {
            let tools = ready.tools(agent.deadline.unwrap_or(ready.deadline));
            if let Some(objects) = self.objects.as_deref() {
                tools.with_durable_results(patina_worker::box_tools::DurableResults {
                    pool: &self.pool,
                    objects,
                    run: run.fence,
                    session: run.session_id,
                })
            } else {
                tools.without_result_storage()
            }
        });
        let gateway = if run.gateway_requested {
            tokio::select! {
                biased;
                () = agent.cancellation.cancelled() => return Err(RunError::Cancelled),
                gateway = Box::pin(self.gateways.prepare(&self.pool, run.fence, agent.deadline)) => gateway?,
            }
        } else {
            None
        };
        if run.workflow_id.is_some() && run.input["kind"] == "gateway" {
            return agent.execute_gateway(gateway.as_ref()).await;
        }
        let external = if run.external_servers > 0 {
            tokio::select! {
                biased;
                () = agent.cancellation.cancelled() => return Err(RunError::Cancelled),
                external = Box::pin(self.gateways.prepare_external(&self.pool, run.fence, run.external_servers, agent.deadline)) => external?,
            }
        } else {
            None
        };
        let platform = self.prepare_platform(run, &agent).await?;
        let remote = RemoteTools {
            gateway: gateway.as_ref(),
            external: external.as_ref(),
            platform: platform.as_ref(),
        };
        if let Some((provider, account)) = run
            .credential_ref
            .as_deref()
            .and_then(SubscriptionProvider::parse_credential_ref)
        {
            let (key, backends) = self
                .subscription
                .as_ref()
                .ok_or_else(subscription_unavailable)?;
            let source = SubscriptionSource {
                pool: &self.pool,
                key,
                backends,
                fence: run.fence,
                provider,
                account,
            };
            agent
                .execute_for_box(ModelSource::Subscription(source), tools.as_ref(), remote)
                .await
        } else {
            let provider = self.api_key_provider(run).await?;
            agent
                .execute_for_box(
                    ModelSource::ApiKey(provider.as_ref()),
                    tools.as_ref(),
                    remote,
                )
                .await
        }
    }

    pub(crate) async fn prepare_platform<'a>(
        &'a self,
        run: &'a ClaimedRun,
        agent: &AgentRun<'_>,
    ) -> Result<Option<PlatformTools<'a>>, RunError> {
        // A cached run must not reach the live web, and Firecrawl always fetches live.
        let (
            Some(server),
            EffectiveWebSearch::Enabled {
                mode: EffectiveSearchMode::Live,
                domains,
            },
        ) = (&self.platform, &run.web_search)
        else {
            return Ok(None);
        };
        let prepared = tokio::select! {
            biased;
            () = agent.cancellation.cancelled() => return Err(RunError::Cancelled),
            prepared = Box::pin(server.prepare(domains, agent.deadline, run.image_input)) => prepared,
        };
        match prepared {
            PlatformPreparation::Ready(tools) => Ok(Some(tools)),
            PlatformPreparation::Unavailable(reason) => {
                warn!(reason = %reason, "platform firecrawl tool unavailable");
                Ok(None)
            }
        }
    }

    async fn api_key_provider(&self, run: &ClaimedRun) -> Result<Arc<dyn Provider>, RunError> {
        let auth_failure = || {
            RunError::Failed(failure(
                FailureCode::ProviderAuthExpired,
                "The configured API key is unavailable to this worker.",
            ))
        };
        let reference = run.credential_ref.as_deref().ok_or_else(auth_failure)?;
        let name = reference
            .strip_prefix("apikey:")
            .filter(|name| !name.is_empty())
            .ok_or_else(auth_failure)?;
        let private_key = self.private_key.as_ref().ok_or_else(auth_failure)?;
        let sealed = find_provider_key(&self.pool, run.fence, name)
            .await?
            .ok_or_else(auth_failure)?;
        let provider = ProviderKeyProvider::from_storage(&sealed.provider).ok_or_else(|| {
            RunError::Failed(failure(
                FailureCode::UnsupportedCapability,
                "The provider key uses an unsupported provider.",
            ))
        })?;
        let plaintext = private_key
            .open_provider_key(name, &sealed.key_id, &sealed.sealed_secret)
            .ok_or_else(auth_failure)?;
        let provider = match provider {
            ProviderKeyProvider::OpenAi => ApiKeyProvider::OpenAi,
            ProviderKeyProvider::Anthropic => ApiKeyProvider::Anthropic,
            ProviderKeyProvider::Gemini => ApiKeyProvider::Google,
            ProviderKeyProvider::OpenAiCompatible => {
                let base_url = sealed.base_url.as_deref().ok_or_else(auth_failure)?;
                return build_worker_openai_compatible_provider(
                    base_url,
                    ApiKey::new(plaintext.as_str()),
                )
                .map_err(|_| auth_failure());
            }
        };
        #[cfg(any(test, feature = "eval-fixture"))]
        if let Some(host) = &self.api_key_host {
            return patina_providers::build_worker_api_key_provider_at(
                provider,
                host,
                ApiKey::new(plaintext.as_str()),
            )
            .map_err(|_| auth_failure());
        }
        build_worker_api_key_provider(provider, ApiKey::new(plaintext.as_str()))
            .map_err(|_| auth_failure())
    }
}
