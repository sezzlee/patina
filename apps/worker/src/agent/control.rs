use std::{borrow::Cow, collections::HashMap};

use oi_kit_provider_types::{
    conversation::message::{Message, MessageContentBlock},
    model::ModelConfig,
};
use patina_contracts::v1::FailureCode;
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

pub(super) fn instructions(
    base: &str,
    warn: bool,
    recover: bool,
    structured: bool,
) -> Cow<'_, str> {
    let warning = if warn { TOOL_WARNING } else { "" };
    let recovery = match (recover, structured) {
        (true, true) => STRUCTURED_RECOVERY,
        (true, false) => TEXT_RECOVERY,
        (false, _) => "",
    };
    if warn || recover {
        Cow::Owned(
            [base, warning, recovery]
                .into_iter()
                .filter(|text| !text.is_empty())
                .collect::<Vec<_>>()
                .join("\n\n"),
        )
    } else {
        Cow::Borrowed(base)
    }
}

fn summary_input(request: context::Request<'_>, budget: usize) -> (Cow<'_, [Message]>, usize) {
    if let Ok(prepared) = request.prepare(budget) {
        return (
            request.messages_after_dropping(prepared.turns_dropped),
            prepared.estimated_tokens,
        );
    }
    let excerpts = request
        .current
        .iter()
        .filter(|message| {
            message
                .content
                .iter()
                .all(|block| block.as_text().is_some())
        })
        .rev()
        .take(4)
        .collect::<Vec<_>>();
    let excerpts = excerpts
        .into_iter()
        .rev()
        .map(|message| {
            message
                .content
                .iter()
                .filter_map(MessageContentBlock::as_text)
                .flat_map(str::chars)
                .take(1000)
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n");
    let messages = vec![Message::user().with_text(format!(
        "Recent conversation for the progress summary:\n{excerpts}"
    ))];
    let estimate = context::messages_tokens(&messages).saturating_add(SUMMARY.len());
    (Cow::Owned(messages), estimate)
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Signature {
    call: [u8; 32],
    result: [u8; 32],
}

#[derive(Serialize, Deserialize)]
struct Observation {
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
    catalog: &Catalog,
    name: &str,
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
    if outcome == "uncertain"
        || (outcome != "rejected"
            && catalog
                .get(name)
                .is_some_and(patina_tools::Definition::mutates))
    {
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
        canonical(&mut args);
        let call = hash(&json!([params.name, args]))?;
        let result = response
            .tool_result
            .as_ref()
            .ok()
            .map(|result| result_signature(result, catalog, &params.name))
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
        tools: observations,
        prose,
    })
}

// Input is newest first. Deduplication within a turn happens at collection.
fn evidence(window: &[(i64, Option<Signature>)], period: usize) -> Option<Evidence> {
    let prefix = window.get(..period)?;
    if prefix.iter().any(|(_, signature)| signature.is_none()) {
        return None;
    }
    if period == 2 {
        let first = prefix[0].1.as_ref()?;
        let second = prefix[1].1.as_ref()?;
        if first.call == second.call {
            return None;
        }
    }
    let mut count = 0;
    let mut oldest = prefix[0].0;
    for (index, (step, signature)) in window.iter().enumerate() {
        if *signature != prefix[index % period].1 {
            break;
        }
        oldest = *step;
        count += 1;
    }
    if count < period * 3 || oldest == prefix[0].0 {
        return None;
    }
    Some(Evidence {
        detector_version: DETECTOR_VERSION,
        pattern: if period == 1 {
            Pattern::Repeated
        } else {
            Pattern::Alternating
        },
        first_observation: oldest,
        last_observation: prefix[0].0,
        request_boundary: prefix[0].0 + 1,
        observations: count,
        repeated_prose: false,
    })
}

fn value<T: Serialize>(value: T) -> Result<Value, RunError> {
    serde_json::to_value(value).map_err(|_| RunError::Store)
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

    pub(super) async fn observe_tools(
        &self,
        step: u32,
        catalog: &Catalog,
        messages: &[Message],
    ) -> Result<(), RunError> {
        self.record_control(
            ControlKind::Observation,
            i64::from(step),
            &value(signatures(catalog, messages)?)?,
        )
        .await?;
        let observations =
            run_control::recent(self.pool, self.run.fence, ControlKind::Observation, 24).await?;
        let mut window = Vec::new();
        let mut prose = Vec::new();
        for row in observations {
            let batch: Observation =
                serde_json::from_value(row.payload.0).map_err(|_| RunError::Store)?;
            if prose.len() < 8 {
                prose.push(batch.prose);
            }
            window.extend(
                batch
                    .tools
                    .into_iter()
                    .rev()
                    .take(WINDOW.saturating_sub(window.len()))
                    .map(|signature| (row.boundary, signature)),
            );
            if window.len() == WINDOW && prose.len() == 8 {
                break;
            }
        }
        let Some(mut current) = evidence(&window, 1).or_else(|| evidence(&window, 2)) else {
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
        boundary: i64,
        source: &ModelSource<'_>,
        config: &ModelConfig,
        request: context::Request<'_>,
        budget: usize,
        usage: &mut UsageTotals,
    ) -> Result<RunError, RunError> {
        let summary = if let Some(row) = self.latest_control(ControlKind::LoopSummary).await? {
            row.payload.0.as_str().map(str::to_owned)
        } else {
            self.check_handover()?;
            self.await_model_admission().await?;
            if self
                .record_control(ControlKind::LoopSummaryRequested, boundary, &Value::Null)
                .await?
            {
                let summary_context = context::Request {
                    instructions: SUMMARY,
                    output_schema: None,
                    tools: &[],
                    ..request
                };
                let (messages, input_estimate) = summary_input(summary_context, budget);
                let config = ModelConfig::new(config.model_name.clone()).with_max_tokens(Some(512));
                let model_request = ModelRequest {
                    input_estimate,
                    config: &config,
                    instructions: SUMMARY,
                    messages: &messages,
                    tools: &[],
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
                    Err(error @ RunError::CreditAllowanceExhausted(_)) => return Ok(error),
                    Err(_) => None,
                }
            } else {
                None
            }
        };
        let message = match summary.as_deref().filter(|s| !s.trim().is_empty()) {
            Some(summary) => format!("The agent stopped after repeating tool requests with unchanged results. {summary}"),
            None => "The agent stopped after repeating tool requests with unchanged results. Review any saved results before trying a different approach.".to_owned(),
        };
        Ok(RunError::Failed(failure(FailureCode::Internal, &message)))
    }
}
