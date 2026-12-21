use super::{
    AgentRun, CallCreditEstimate, Completion, FailureCode, HashMap, MessageStream, ModelCallUsage,
    ModelRequest, ModelSource, PgPool, ProviderError, RunError, Turn, failure, json, operator_cost,
    save_prefix,
};
use patina_store::ledger::{
    Dimension, Outcome,
    provider::{self, Checkpoint, Decision, Observation, Receipt, Request},
};

pub(super) enum Started {
    Replay(Box<Turn>),
    Stream(Receipt, MessageStream),
}

pub(super) fn exhausted(dimension: Dimension) -> RunError {
    use patina_contracts::v1::LimitReason;
    match dimension {
        Dimension::ModelAttempts | Dimension::ModelTurns => {
            RunError::Limit(LimitReason::ModelCalls, None)
        }
        Dimension::Usd | Dimension::Credit => RunError::Limit(LimitReason::Usd, None),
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
        Outcome::AllowanceExhausted => Err(exhausted(Dimension::Credit)),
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

#[derive(Clone, Copy)]
struct LegacyEstimate<'a> {
    request: &'a ModelRequest<'a>,
    config: &'a super::ModelConfig,
    search_microusd: i64,
}

impl TryFrom<LegacyEstimate<'_>> for CallCreditEstimate {
    type Error = std::num::TryFromIntError;

    fn try_from(input: LegacyEstimate<'_>) -> Result<Self, Self::Error> {
        Ok(Self {
            input_tokens: i64::try_from(input.request.input_estimate)?,
            output_tokens: i64::from(input.config.max_output_tokens()),
            search_microusd: input.search_microusd,
        })
    }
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

    async fn retry(
        &self,
        prior: Receipt,
        input: Request<'_, LegacyEstimate<'_>>,
    ) -> Result<Receipt, RunError> {
        finish(self.pool, prior, Observation::Rejected).await?;
        self.await_model_admission().await?;
        let Checkpoint::Pending(decision) =
            accepted(provider::checkpoint(self.pool, self.run.fence, input).await?)?
        else {
            return Err(RunError::FenceLost);
        };
        self.permission(&decision).await
    }

    pub(super) async fn ledger_request(
        &self,
        source: &ModelSource<'_>,
        request: &ModelRequest<'_>,
        delegation: Option<uuid::Uuid>,
    ) -> Result<Started, RunError> {
        let (config, search_microusd, name) = prepare(source, request);
        let bytes = snapshot(name, &config, request)?;
        let input = Request {
            generation: request.generation,
            delegation,
            // The grant names the family. The checkpoint above binds its exact
            // provider-resolved variant, including the requested effort.
            model: if name == "antigravity"
                && matches!(source, ModelSource::Subscription(_))
                && delegation.is_none()
            {
                patina_store::profiles::effective_model(
                    &self.run.settings,
                    self.run.model.as_deref(),
                )
                .ok_or(RunError::Store)?
            } else {
                &config.model_name
            },
            subscription: matches!(source, ModelSource::Subscription(_)),
            checkpoint: &bytes,
            context_remaining: request
                .context_remaining
                .and_then(|n| i64::try_from(n).ok()),
            estimate: LegacyEstimate {
                request,
                config: &config,
                search_microusd,
            },
        };
        let run = self.run.fence;
        let mut rejected = None;
        loop {
            let mut checkpoint = provider::checkpoint(self.pool, run, input).await?;
            if matches!(checkpoint, Outcome::Busy)
                && provider::recover_abandoned(self.pool, run.application_id, run.run_id).await? > 0
            {
                checkpoint = provider::checkpoint(self.pool, run, input).await?;
            }
            let decision = match accepted(checkpoint)? {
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
            let first = self.permission(&decision).await?;
            let send = async {
                tokio::select! {
                    biased;
                    ()=self.cancellation.cancelled()=>None,
                    result=async{
                        match (source,&live){
                            (ModelSource::ApiKey(p),_)=>p.stream(&config,request.instructions,request.messages,request.tools).await,
                            (_,Some(p))=>p.stream(request).await,
                            _=>Err(ProviderError::NotConfigured),
                        }
                    }=>Some(result)
                }
            };
            let (guarded, prefix) = Box::pin(patina_providers::prefix::observe(
                first.operator_call().previous_prefix_bytes,
                patina_providers::fallback::guard(send, first, |prior| self.retry(prior, input)),
            ))
            .await;
            let (receipt, result) = guarded?;
            save_prefix(self.pool, receipt.operator_call(), prefix).await?;
            if let Some(Ok(stream)) = result {
                return Ok(Started::Stream(receipt, stream));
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
            return Err(self.provider_error(error, name, &config.model_name).await);
        }
    }
}

fn prepare<'a>(
    source: &'a ModelSource<'_>,
    request: &ModelRequest<'_>,
) -> (super::ModelConfig, i64, &'a str) {
    match source {
        ModelSource::ApiKey(p) => {
            let (mut config, search) =
                operator_cost::metered_search(request.config.clone(), p.get_name());
            if p.get_name() == "openai" {
                config = config.with_merged_request_params(HashMap::from([(
                    "patina_single_attempt".into(),
                    json!(true),
                )]));
            }
            (config, search, p.get_name())
        }
        ModelSource::Subscription(s) => (request.config.clone(), 0, s.provider_name()),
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
