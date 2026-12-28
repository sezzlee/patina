use futures_util::StreamExt;
use oi_kit_provider_types::{
    base::MessageStream,
    conversation::{
        message::Message,
        token_usage::{Usage, observe_counters, observe_stream_usage},
    },
    errors::ProviderError,
};
use patina_contracts::v1::LimitReason;
use patina_store::{
    costs::ModelCallId,
    execution::append_run_event,
    provider_capacity::{CooldownReason, record_run_cooldown},
    run_control::request_controls,
};
use sqlx::PgPool;

use super::{
    AgentRun, ModelSource, RunError, TextPart, Turn, UsageTotals, attempts, backoff, control,
    text_stream,
};
use crate::model_request::ModelRequest;

pub(super) async fn save_prefix(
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

impl AgentRun<'_> {
    pub(super) async fn request_step(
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

    pub(super) async fn provider_error(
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

    pub(super) async fn stream_step(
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
}
