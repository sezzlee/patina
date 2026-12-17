use std::collections::HashMap;

use oi_kit_provider_types::{
    conversation::message::{Message, MessageContentBlock},
    model::ModelConfig,
};
use patina_contracts::v1::{AnomalyAction as Action, FailureCode};
use patina_runtime::anomalies::{Signature, repeated_request, repetitions};
use patina_store::run_control::{self, ControlKind, ControlWrite};
use patina_tools::Catalog;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{AgentRun, ModelRequest, ModelSource, RunError, UsageTotals, context, failure};

const DETECTOR_VERSION: u8 = 1;
const WINDOW: usize = 24;
const TOOL_WARNING: &str = "The same tool requests returned unchanged results repeatedly. Try a materially different approach, or give a concise summary of your progress and what is blocking you.";
const TEXT_RECOVERY: &str = "The last response hit its output limit. Complete the task briefly, giving the full answer in a shorter response.";
const STRUCTURED_RECOVERY: &str = "The last response hit its output limit. Produce a fresh, smaller response that satisfies the output schema.";
const SUMMARY: &str = "Tool execution has stopped. In a few sentences, summarize what you completed, what files or results are available, and what is blocking further progress. Do not request tools.";

pub(super) fn anomaly_stop() -> RunError {
    RunError::Failed(failure(
        FailureCode::AnomalyDetected,
        "The run reached a configured anomaly threshold.",
    ))
}

fn notice(text: &str) -> Message {
    let mut message = Message::user().with_text(format!("Platform notice. {text}"));
    message.metadata.user_visible = false;
    message
}

pub(super) fn recovery(text: &str, assistant: &Message) -> Value {
    let calls = assistant
        .content
        .iter()
        .filter(|b| matches!(b, MessageContentBlock::ToolRequest(_)))
        .count();
    json!(format!(
        "The provider ended the response at its output limit. {} text characters and {calls} tool requests were discarded. No tools ran from that response. This is the only recovery attempt for this response.",
        text.chars().count()
    ))
}

impl AgentRun<'_> {
    pub(super) fn policies(&self) -> patina_contracts::admin::AnomalyPolicies {
        self.run
            .harness
            .as_ref()
            .and_then(|h| h.anomalies)
            .unwrap_or_default()
    }

    pub(super) fn harness_limits(&self) -> Option<String> {
        let settings = self.run.harness.as_ref()?;
        let policies = self.policies();
        let mut limits = Vec::new();
        if matches!(
            settings.truncation_recovery,
            Some(patina_contracts::admin::TruncationRecovery::Off)
        ) {
            limits.push("a truncated response");
        }
        for (action, threshold) in [
            (
                policies.unchanged_round,
                "three repetitions of a tool request or pair with unchanged results",
            ),
            (
                policies.repeated_request,
                "the same tool request in three consecutive steps",
            ),
            (
                policies.retry_storm,
                "three retries of a rate-limited model request",
            ),
            (
                policies.cost_outlier,
                "model cost above five times the historical median",
            ),
            (
                policies.duration_outlier,
                "active time above five times the historical median",
            ),
            (
                policies.budget_burn_rate,
                "credit use per active minute above five times the historical median after 60 active seconds and three completed calls",
            ),
        ] {
            if matches!(action, Some(Action::Stop)) {
                limits.push(threshold);
            }
        }
        (!limits.is_empty()).then(|| {
            format!(
                "Platform notice. This run stops on {}.",
                limits.join(" or ")
            )
        })
    }

    pub(super) fn control_notes(
        &self,
        controls: &run_control::RequestControls,
        structured: bool,
    ) -> Result<Vec<Message>, RunError> {
        if self.run.harness.is_none() {
            return Ok(notes(
                controls.warning.is_some(),
                controls.recover_output,
                structured,
            ));
        }
        if controls.stopped {
            return Err(anomaly_stop());
        }
        let mut messages = Vec::new();
        if let Some(evidence) = &controls.warning {
            let evidence: Evidence =
                serde_json::from_value(evidence.0.clone()).map_err(|_| RunError::Store)?;
            let mut text = match evidence.pattern {
                Pattern::Repeated => format!(
                    "The last {} observations of the same tool request returned identical results.",
                    evidence.observations
                ),
                Pattern::Alternating => format!(
                    "The last {} tool observations alternate between two requests with identical results for each.",
                    evidence.observations
                ),
            };
            if self.policies().unchanged_round.is_none() {
                text.push_str(" Two more matching observations without a change stop the run.");
            }
            messages.push(notice(&text));
        }
        for kind in &controls.warnings {
            messages.push(notice(match kind.as_str() {
                "repeated_request" => "The same tool request occurred in three consecutive turns.",
                "retry_storm" => "The provider rate-limited repeated attempts at the same step.",
                "duration_outlier" => "Active time exceeded five times the historical median.",
                "cost_outlier" => "Model cost exceeded five times the historical median.",
                "budget_burn_rate" => {
                    "Credit use per unit of active time exceeded five times the historical median."
                }
                _ => return Err(RunError::Store),
            }));
        }
        if let Some(text) = &controls.recovery_notice {
            messages.push(notice(text));
        }
        Ok(messages)
    }
}

pub(super) fn notes(warn: bool, recover: bool, structured: bool) -> Vec<Message> {
    [
        warn.then_some(TOOL_WARNING),
        recover.then_some(if structured {
            STRUCTURED_RECOVERY
        } else {
            TEXT_RECOVERY
        }),
    ]
    .into_iter()
    .flatten()
    .map(|text| Message::user().with_text(text))
    .collect()
}

#[derive(Serialize, Deserialize)]
struct Observation {
    #[serde(default)]
    requests: Vec<[u8; 32]>,
    tools: Vec<Option<Signature>>,
    prose: Option<[u8; 32]>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Pattern {
    Repeated,
    Alternating,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Evidence {
    detector_version: u8,
    pattern: Pattern,
    first_observation: i64,
    last_observation: i64,
    request_boundary: i64,
    observations: usize,
    repeated_prose: bool,
}

fn hash(value: &Value) -> Result<[u8; 32], RunError> {
    let bytes = serde_json::to_vec(value).map_err(|_| RunError::Store)?;
    Ok(Sha256::digest(bytes).into())
}

fn canonical(value: &mut Value) {
    value.sort_all_objects();
}

fn stable_result(value: &mut Value) {
    if let Some(envelope) = value.as_object_mut() {
        for key in [
            "_meta",
            "requestId",
            "request_id",
            "durationMs",
            "elapsedMs",
            "timestamp",
        ] {
            envelope.remove(key);
        }
    }
    if let Some(content) = value.get_mut("content").and_then(Value::as_array_mut) {
        for block in content {
            if let Some(block) = block.as_object_mut() {
                block.remove("_meta");
            }
        }
    }
    canonical(value);
}

fn result_signature(
    result: &rmcp::model::CallToolResult,
    mutates: bool,
) -> Result<Option<[u8; 32]>, RunError> {
    let mut result = serde_json::to_value(result).map_err(|_| RunError::Store)?;
    let outcome = result
        .pointer("/_meta/patinaOutcome")
        .and_then(Value::as_str)
        .unwrap_or_else(|| {
            if result.get("isError").and_then(Value::as_bool) == Some(true) {
                "failed"
            } else {
                "succeeded"
            }
        })
        .to_owned();
    if outcome == "uncertain" || (outcome != "rejected" && mutates) {
        // An unchanged write response does not establish an unchanged effect.
        return Ok(None);
    }
    stable_result(&mut result);
    hash(&json!([outcome, result])).map(Some)
}

fn signatures(catalog: &Catalog, messages: &[Message]) -> Result<Observation, RunError> {
    let [.., assistant, results] = messages else {
        return Err(RunError::Store);
    };
    let calls = assistant.content.iter().filter_map(|block| match block {
        MessageContentBlock::ToolRequest(call) => Some(call),
        _ => None,
    });
    let mut requests = Vec::new();
    let mut seen = HashMap::new();
    let mut observations = Vec::new();
    for (call, block) in calls.zip(&results.content) {
        let (Ok(params), MessageContentBlock::ToolResponse(response)) = (&call.tool_call, block)
        else {
            observations.push(None);
            continue;
        };
        let mut args = params
            .arguments
            .clone()
            .map_or_else(|| json!({}), Value::Object);
        let mut definition = catalog.get(&params.name);
        // The pinned reference binds the operation and its effect. Decode only
        // our copy for comparison, leaving the provider's argument bytes intact.
        if params.name == patina_tools::mcp::discovery::CALL
            && let Some(reference) = args["ref"].as_str()
            && let Some((target, _)) = catalog.deferred().find(|(_, t)| t.reference == reference)
            && let Some(decoded) = args["arguments_json"]
                .as_str()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        {
            definition = Some(target);
            args["arguments_json"] = decoded;
        }
        canonical(&mut args);
        if let Some(target) = definition {
            if let Some(remote) = target.remote() {
                let input = if params.name == patina_tools::mcp::discovery::CALL {
                    &args["arguments_json"]
                } else {
                    &args
                };
                requests.push(hash(&json!([remote.reference, input]))?);
            } else if params.name != patina_tools::mcp::discovery::CALL {
                requests.push(hash(&json!([params.name, args]))?);
            }
        }
        let call = hash(&json!([params.name, args]))?;
        let mutates = definition.is_some_and(patina_tools::Definition::mutates);
        let result = response
            .tool_result
            .as_ref()
            .ok()
            .map(|result| result_signature(result, mutates))
            .transpose()?
            .flatten();
        let observation = result.map(|result| Signature { call, result });
        if let Some(&prior) = seen.get(&call) {
            if observations[prior] != observation {
                observations[prior] = None;
            }
        } else {
            seen.insert(call, observations.len());
            observations.push(observation);
        }
    }
    let text = assistant
        .content
        .iter()
        .filter_map(MessageContentBlock::as_text)
        .collect::<Vec<_>>()
        .join("\n");
    let mut fenced = false;
    let prose = text
        .lines()
        .filter(|line| {
            if line.trim_start().starts_with("```") {
                fenced = !fenced;
                return false;
            }
            !fenced
        })
        .flat_map(str::split_whitespace)
        .collect::<Vec<_>>()
        .join(" ");
    let prose = if prose.len() >= 80 && !prose.starts_with(['{', '[']) {
        Some(hash(&json!(prose))?)
    } else {
        None
    };
    Ok(Observation {
        requests,
        tools: observations,
        prose,
    })
}

// Input is newest first. Deduplication within a turn happens at collection.
fn evidence(window: &[(i64, Option<Signature>)], period: usize) -> Option<Evidence> {
    let (oldest, count) = repetitions(window, period)?;
    Some(Evidence {
        detector_version: DETECTOR_VERSION,
        pattern: if period == 1 {
            Pattern::Repeated
        } else {
            Pattern::Alternating
        },
        first_observation: oldest,
        last_observation: window[0].0,
        request_boundary: window[0].0 + 1,
        observations: count,
        repeated_prose: false,
    })
}

fn value<T: Serialize>(value: T) -> Result<Value, RunError> {
    serde_json::to_value(value).map_err(|_| RunError::Store)
}

pub(super) enum StopReason {
    Loop(i64),
    CallLimit,
}

impl AgentRun<'_> {
    pub(super) async fn record_control(
        &self,
        kind: ControlKind,
        boundary: i64,
        payload: &Value,
    ) -> Result<bool, RunError> {
        match run_control::record(self.pool, self.run.fence, kind, boundary, payload).await? {
            ControlWrite::Recorded => Ok(true),
            ControlWrite::AlreadyRecorded => Ok(false),
            ControlWrite::CancelRequested => Err(RunError::Cancelled),
            ControlWrite::FenceLost => Err(RunError::FenceLost),
        }
    }

    async fn observations(&self) -> Result<Vec<(i64, Observation)>, RunError> {
        run_control::recent(
            self.pool,
            self.run.fence,
            ControlKind::Observation {
                repeated: None,
                unchanged: false,
            },
            24,
        )
        .await?
        .into_iter()
        .map(|row| {
            serde_json::from_value::<Observation>(row.payload.0)
                .map(|batch| (row.boundary, batch))
                .map_err(|_| RunError::Store)
        })
        .collect()
    }

    pub(super) async fn observe_tools(
        &self,
        step: u32,
        catalog: &Catalog,
        messages: &[Message],
    ) -> Result<(), RunError> {
        let step = i64::from(step);
        let observation = signatures(catalog, messages)?;
        let mut observations = self.observations().await?;
        let mut pending = None;
        if observations
            .first()
            .is_none_or(|(boundary, _)| *boundary < step)
        {
            let repeated = (self.run.is_standalone() || self.run.harness.is_some())
                && matches!(observations.as_slice(), [(last, a), (earlier, b), ..]
                if *last == step - 1 && *earlier == step - 2 && repeated_request(&observation.requests, &a.requests, &b.requests));
            pending = Some((
                repeated.then(|| self.policies().repeated_request.unwrap_or(Action::Report)),
                value(&observation)?,
            ));
            observations.insert(0, (step, observation));
        }
        let mut window = Vec::new();
        let mut prose = Vec::new();
        for (boundary, batch) in observations {
            if prose.len() < 8 {
                prose.push(batch.prose);
            }
            window.extend(
                batch
                    .tools
                    .into_iter()
                    .rev()
                    .take(WINDOW.saturating_sub(window.len()))
                    .map(|signature| (boundary, signature)),
            );
            if window.len() == WINDOW && prose.len() == 8 {
                break;
            }
        }
        let current = evidence(&window, 1).or_else(|| evidence(&window, 2));
        let policy = self.policies().unchanged_round;
        let report = matches!(policy, Some(Action::Report));
        if let Some((repeated, payload)) = pending {
            self.record_control(
                ControlKind::Observation {
                    repeated,
                    unchanged: report && current.is_some(),
                },
                step,
                &payload,
            )
            .await?;
        }
        let Some(mut current) = current.filter(|_| !report) else {
            return Ok(());
        };
        current.repeated_prose = prose.first().is_some_and(|last| {
            last.is_some() && prose.iter().filter(|candidate| *candidate == last).count() >= 3
        });
        let prior = self.latest_control(ControlKind::LoopWarned).await?;
        let prior = prior
            .map(|row| serde_json::from_value::<Evidence>(row.payload.0))
            .transpose()
            .map_err(|_| RunError::Store)?;
        // Re-observing a committed tool batch after handover must not produce
        // another decision at the same request boundary.
        if prior
            .as_ref()
            .is_some_and(|prior| prior.request_boundary == current.request_boundary)
        {
            return Ok(());
        }
        let same_episode = prior.as_ref().filter(|prior| {
            prior.pattern == current.pattern
                && prior.detector_version == DETECTOR_VERSION
                && prior.last_observation >= current.first_observation
        });
        let kind = match same_episode {
            _ if matches!(policy, Some(Action::Stop)) => ControlKind::LoopStopped,
            Some(_) if matches!(policy, Some(Action::Warn)) => return Ok(()),
            Some(prior)
                if window
                    .iter()
                    .take(2)
                    .all(|(step, _)| *step >= prior.request_boundary) =>
            {
                ControlKind::LoopStopped
            }
            Some(_) => return Ok(()),
            None => ControlKind::LoopWarned,
        };
        self.record_control(kind, current.request_boundary, &value(current)?)
            .await?;
        Ok(())
    }

    pub(super) async fn latest_control(
        &self,
        kind: ControlKind,
    ) -> Result<Option<run_control::ControlRow>, RunError> {
        Ok(run_control::recent(self.pool, self.run.fence, kind, 1)
            .await?
            .pop())
    }

    pub(super) async fn finish_loop(
        &self,
        reason: StopReason,
        source: &ModelSource<'_>,
        config: &ModelConfig,
        request: context::Request<'_>,
        budget: usize,
        usage: &mut UsageTotals,
    ) -> Result<RunError, RunError> {
        let (boundary, code, cause) = match reason {
            StopReason::Loop(boundary) => (
                boundary,
                if self.run.is_standalone() {
                    FailureCode::AnomalyDetected
                } else {
                    FailureCode::Internal
                },
                "The agent stopped after repeating tool requests with unchanged results.",
            ),
            // A single key across attempts, even when the next step changes.
            StopReason::CallLimit => (
                1,
                FailureCode::ModelCallLimitExceeded,
                "The run reached its model call limit.",
            ),
        };
        if self.run.harness.is_some() {
            return Ok(RunError::Failed(failure(code, cause)));
        }
        let summary = if let Some(row) = self.latest_control(ControlKind::LoopSummary).await? {
            row.payload.0.as_str().map(str::to_owned)
        } else {
            self.check_handover()?;
            let ready = if self.run.is_standalone() || matches!(reason, StopReason::CallLimit) {
                self.cooling_until().await?.is_none()
            } else {
                self.await_model_admission().await?;
                true
            };
            let note = Message::user().with_text(SUMMARY);
            let estimate = request.pressure_for(
                request
                    .estimate()
                    .saturating_add(context::message_tokens(&note)),
            );
            if ready
                && estimate <= budget
                && self
                    .record_control(ControlKind::LoopSummaryRequested, boundary, &json!(SUMMARY))
                    .await?
            {
                let mut messages = request.messages_after_dropping(0).into_owned();
                messages.push(note);
                let model_request = ModelRequest {
                    context_remaining: None,
                    generation: if matches!(reason, StopReason::CallLimit) {
                        super::Purpose::LimitSummary
                    } else {
                        super::Purpose::LoopSummary
                    }
                    .generation(self.run.fence, boundary, ""),
                    input_estimate: estimate,
                    config,
                    instructions: request.instructions,
                    messages: &messages,
                    tools: request.tools,
                };
                match self.request_step(source, &model_request, usage, None).await {
                    Ok(turn) => {
                        usage.record(turn.usage.as_ref().map(|report| &report.usage));
                        self.emit("usage.reported", &usage.event(true)).await?;
                        let summary: String = turn.text.chars().take(1800).collect();
                        self.record_control(ControlKind::LoopSummary, boundary, &json!(summary))
                            .await?;
                        Some(summary)
                    }
                    Err(RunError::Cancelled) => return Err(RunError::Cancelled),
                    Err(RunError::FenceLost) => return Err(RunError::FenceLost),
                    Err(error @ RunError::CreditAllowanceExhausted(_))
                        if !self.run.is_standalone() && matches!(reason, StopReason::Loop(_)) =>
                    {
                        return Ok(error);
                    }
                    Err(RunError::RateLimited(delay, _)) => {
                        self.provider_cooldown(delay.unwrap_or_else(|| super::backoff(0)))
                            .await?;
                        None
                    }
                    Err(_) => None,
                }
            } else {
                None
            }
        };
        let message = match summary.as_deref().filter(|s| !s.trim().is_empty()) {
            Some(summary) => format!("{cause} {summary}"),
            None => format!("{cause} Review any saved results before trying a different approach."),
        };
        Ok(RunError::Failed(failure(code, &message)))
    }
}
