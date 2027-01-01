use super::{
    AgentRun, Completion, FailureCode, HashMap, MessageStream, ModelCallUsage, ModelRequest,
    ModelSource, PgPool, ProviderError, RunError, Turn, failure, json, operator_cost, save_prefix,
};
use patina_providers::OPENAI_COMPATIBLE_PROVIDER_NAME;
use patina_store::ledger::{
    Dimension, Outcome,
    provider::{self, Checkpoint, Decision, Observation, Receipt, Request},
};

pub(super) enum Started {
    Replay(Box<Turn>),
    Stream(Receipt, MessageStream, bool),
}

pub(super) fn exhausted(dimension: Dimension) -> RunError {
    use patina_contracts::v1::LimitReason;
    match dimension {
        Dimension::ModelAttempts | Dimension::ModelTurns => {
            RunError::Limit(LimitReason::ModelCalls, None)
        }
        Dimension::Usd => RunError::Limit(LimitReason::Usd, None),
        Dimension::ApplicationBudget => RunError::Limit(LimitReason::ApplicationBudget, None),
        _ => RunError::Store,
    }
}

pub(super) fn accepted<T>(outcome: Outcome<T>) -> Result<T, RunError> {
    match outcome {
        Outcome::Applied(value) | Outcome::Replayed(value) => Ok(value),
        Outcome::FenceLost | Outcome::NotFound | Outcome::Busy => Err(RunError::FenceLost),
        Outcome::Stopped => Err(RunError::Failed(failure(
            FailureCode::ExecutionStopped,
            "The execution has stopped.",
        ))),
        Outcome::AllocationExceeded(dimension) => Err(exhausted(dimension)),
        Outcome::UnpricedModel => Err(RunError::Failed(failure(
            FailureCode::UnpricedModel,
            "The API key model has no operator or catalog price for USD budget enforcement.",
        ))),
        Outcome::Unavailable | Outcome::Unconfigured => Err(RunError::Failed(failure(
            FailureCode::ProviderUnavailable,
            "The provider pricing required for this request is unavailable.",
        ))),
        Outcome::Conflict => Err(RunError::Failed(failure(
            FailureCode::Internal,
            "idempotency_conflict",
        ))),
        _ => Err(RunError::Store),
    }
}

pub(super) async fn finish(
    pool: &PgPool,
    receipt: Receipt,
    observation: Observation<'_>,
) -> Result<(), RunError> {
    accepted(provider::settle_for_worker(pool, receipt, observation).await?)?;
    Ok(())
}

impl AgentRun<'_> {
    async fn permission(&self, decision: &Decision) -> Result<Receipt, RunError> {
        if self.cancellation.is_cancelled() {
            return Err(RunError::Cancelled);
        }
        let receipt = accepted(provider::authorize(self.pool, decision).await?)?;
        match provider::dispatch(self.pool, self.run.fence, receipt).await? {
            Outcome::Applied(()) => Ok(receipt),
            Outcome::Replayed(()) => Err(RunError::FenceLost),
            refusal => {
                accepted(refusal)?;
                Err(RunError::Store)
            }
        }
    }

    async fn send(
        &self,
        source: &ModelSource<'_>,
        live: Option<&crate::subscriptions::Live>,
        request: &ModelRequest<'_>,
    ) -> Option<Result<MessageStream, ProviderError>> {
        tokio::select! {
            biased;
            () = self.cancellation.cancelled() => None,
            result = async {
                match (source, live) {
                    (ModelSource::ApiKey(p), _) => p.stream(request.config, request.instructions, request.messages, request.tools).await,
                    (_, Some(p)) => p.stream(request).await,
                    _ => Err(ProviderError::NotConfigured),
                }
            } => Some(result)
        }
    }

    async fn checkpoint(&self, input: Request<'_>) -> Result<Checkpoint, RunError> {
        let run = self.run.fence;
        let mut checkpoint = provider::checkpoint(self.pool, run, input).await?;
        if matches!(checkpoint, Outcome::Busy)
            && provider::recover_abandoned(self.pool, run.application_id, run.run_id).await? > 0
        {
            checkpoint = provider::checkpoint(self.pool, run, input).await?;
        }
        accepted(checkpoint)
    }

    async fn retry(
        &self,
        prior: Receipt,
        input: Request<'_>,
        pages: Option<(&[super::Message], &[super::Message])>,
    ) -> Result<Receipt, Option<RunError>> {
        finish(self.pool, prior, Observation::Rejected).await?;
        self.await_model_admission().await?;
        let Checkpoint::Pending(decision) = accepted(
            provider::checkpoint(self.pool, self.run.fence, input)
                .await
                .map_err(RunError::from)?,
        )?
        else {
            return Err(Some(RunError::FenceLost));
        };
        // Only the opaque page is checkpointed. Drop the suspended adapter
        // and rebuild from that checkpoint if its outgoing bytes are stale.
        if let Some((stored, sent)) = pages
            && Box::pin(self.disclose(stored, input.delegation.is_some()))
                .await?
                .0
                .as_ref()
                != sent
        {
            return Err(None);
        }
        self.permission(&decision).await.map_err(Some)
    }

    pub(super) async fn ledger_request(
        &self,
        source: &ModelSource<'_>,
        request: &ModelRequest<'_>,
        delegation: Option<uuid::Uuid>,
    ) -> Result<Started, RunError> {
        let (config, name) = prepare(source, request);
        let bytes = snapshot(name, &config, request)?;
        let subscription = matches!(source, ModelSource::Subscription(_));
        let input = Request {
            generation: request.generation,
            delegation,
            // The grant names the family. The checkpoint above binds its exact
            // provider-resolved variant, including the requested effort.
            model: if name == "antigravity" && subscription {
                patina_store::profiles::effective_model(
                    &self.run.settings,
                    self.run.model.as_deref(),
                )
                .ok_or(RunError::Store)?
            } else {
                &config.model_name
            },
            subscription,
            checkpoint: &bytes,
            context_remaining: request
                .context_remaining
                .and_then(|n| i64::try_from(n).ok()),
            recovery_input: i64::try_from(request.input_estimate).ok(),
        };
        let mut rejected = None;
        let mut replay = std::borrow::Cow::Borrowed(request.messages);
        loop {
            let decision = match self.checkpoint(input).await? {
                Checkpoint::Completed(bytes) => {
                    return Ok(Started::Replay(
                        serde_json::from_slice(&bytes).map_err(|_| RunError::Store)?,
                    ));
                }
                Checkpoint::Pending(d) => d,
            };
            self.await_model_admission().await?;
            let live = match source {
                ModelSource::Subscription(s) => Some(
                    s.ready_provider(rejected.as_ref(), &self.cancellation, self.deadline)
                        .await?,
                ),
                ModelSource::ApiKey(_) => None,
            };
            let (messages, disclosed) =
                Box::pin(self.disclose(&replay, delegation.is_some())).await?;
            let pages = matches!(messages, std::borrow::Cow::Owned(_))
                .then_some((replay.as_ref(), messages.as_ref()));
            let request = &ModelRequest {
                config: &config,
                messages: &messages,
                ..*request
            };
            let first = self.permission(&decision).await?;
            let send = self.send(source, live.as_ref(), request);
            let (guarded, prefix) = Box::pin(patina_providers::prefix::observe(
                first.operator_call().previous_prefix_bytes,
                patina_providers::fallback::guard(send, first, |prior| {
                    self.retry(prior, input, pages)
                }),
            ))
            .await;
            let (receipt, result) = match guarded {
                Ok(response) => response,
                Err(None) => {
                    // The Responses adapters retry only after rejecting encrypted reasoning.
                    if is_responses_provider(name) {
                        for message in replay.to_mut() {
                            if let Some(output) = &mut message.metadata.responses_output {
                                output.retain(|item| item["type"] != "reasoning");
                            }
                            message.content.retain(|block| {
                                !matches!(block, super::MessageContentBlock::Thinking(_))
                            });
                        }
                    }
                    continue;
                }
                Err(Some(error)) => return Err(error),
            };
            save_prefix(self.pool, receipt.operator_call(), prefix).await?;
            if let Some(Ok(stream)) = result {
                return Ok(Started::Stream(receipt, stream, disclosed));
            }
            let error = result.and_then(Result::err);
            finish_error(self.pool, receipt, name, error.as_ref()).await?;
            let Some(error) = error else {
                return Err(RunError::Cancelled);
            };
            if live.is_some()
                && rejected.is_none()
                && matches!(&error,ProviderError::Http{source,..}
                if matches!(source.as_ref(),ProviderError::Authentication(_)))
            {
                rejected = live;
                continue;
            }
            return Err(self
                .provider_error(error, name, &config.model_name, disclosed)
                .await);
        }
    }
}

fn is_responses_provider(name: &str) -> bool {
    matches!(
        name,
        "openai" | "chatgpt_codex" | OPENAI_COMPATIBLE_PROVIDER_NAME
    )
}

fn prepare<'a>(
    source: &'a ModelSource<'_>,
    request: &ModelRequest<'_>,
) -> (super::ModelConfig, &'a str) {
    match source {
        ModelSource::ApiKey(p) => {
            let mut config = operator_cost::metered_search(request.config.clone(), p.get_name());
            if matches!(p.get_name(), "openai" | OPENAI_COMPATIBLE_PROVIDER_NAME) {
                config = config.with_merged_request_params(HashMap::from([(
                    "patina_single_attempt".into(),
                    json!(true),
                )]));
            }
            (config, p.get_name())
        }
        ModelSource::Subscription(s) => (request.config.clone(), s.provider_name()),
    }
}

async fn finish_error(
    pool: &PgPool,
    receipt: Receipt,
    name: &str,
    error: Option<&ProviderError>,
) -> Result<(), RunError> {
    let empty = ModelCallUsage::default();
    let observation = if error.is_some_and(operator_cost::rejected_before_generation)
        || name == "antigravity"
            && matches!(error,Some(ProviderError::Http{status,..}) if status.as_u16()==503)
    {
        Observation::Rejected
    } else {
        Observation::Usage {
            usage: &empty,
            search: patina_store::costs::WebSearchUsage::default(),
            estimated_output: None,
            completion: Completion::default(),
            response: None,
        }
    };
    finish(pool, receipt, observation).await
}

// Reconstructing a message after a crash assigns a new local creation time.
// It is not part of the provider request or its idempotency identity.
fn snapshot(
    name: &str,
    config: &super::ModelConfig,
    request: &ModelRequest<'_>,
) -> Result<Vec<u8>, RunError> {
    let mut snapshot = serde_json::to_value((
        name,
        config,
        request.instructions,
        request.messages,
        request.tools,
    ))
    .map_err(|_| RunError::Store)?;
    for message in snapshot[3].as_array_mut().ok_or(RunError::Store)? {
        message
            .as_object_mut()
            .ok_or(RunError::Store)?
            .remove("created");
    }
    snapshot.sort_all_objects();
    serde_json::to_vec(&snapshot).map_err(|_| RunError::Store)
}
