use serde::{Deserialize, Deserializer, Serialize, de};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use crate::{ProfileId, RunId};

use super::{RunFailure, RunResult, UsageObservation};

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunEvent {
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 1))]
    v: u8,
    run_id: RunId,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    seq: i32,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    context_trimmed: Option<ContextTrimmed>,
    #[serde(flatten)]
    profile: ProfileAttribution,
    #[serde(flatten)]
    body: EventBody,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ContextTrimmed {
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub turns_dropped: usize,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub tool_results_shortened: usize,
}

impl ContextTrimmed {
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.turns_dropped == 0 && self.tool_results_shortened == 0
    }
}

#[derive(Debug, Error)]
#[error("stored run event does not match the v1 contract")]
pub struct InvalidRunEvent;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ContextCompactionPhase {
    BeforeCall,
    Overflow,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ContextCompactionStrategy {
    Cleared,
    Summarized,
    Dropped,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ContextCompaction {
    pub phase: ContextCompactionPhase,
    pub strategy: ContextCompactionStrategy,
    pub estimated_tokens_before: usize,
    pub estimated_tokens_after: usize,
    pub tool_results_cleared: usize,
}

impl RunEvent {
    pub fn from_payload(
        run_id: RunId,
        seq: i32,
        at: String,
        event_type: &str,
        payload: Value,
    ) -> Result<Self, InvalidRunEvent> {
        if seq <= 0 {
            return Err(InvalidRunEvent);
        }
        let mut payload = if payload.is_object() {
            payload
        } else {
            Value::Object(serde_json::Map::new())
        };
        let profile = if matches!(event_type, "run.started" | "usage.reported") {
            ProfileAttribution::deserialize(&payload).map_err(|_| InvalidRunEvent)?
        } else {
            ProfileAttribution::default()
        };
        let context_trimmed =
            if matches!(event_type, "run.succeeded" | "run.failed" | "run.cancelled") {
                payload
                    .get("contextTrimmed")
                    .map(ContextTrimmed::deserialize)
                    .transpose()
                    .map_err(|_| InvalidRunEvent)?
                    .filter(|counts| !counts.is_empty())
            } else {
                None
            };
        payload
            .as_object_mut()
            .ok_or(InvalidRunEvent)?
            .insert("type".into(), Value::String(event_type.into()));
        let body = serde_json::from_value(payload).map_err(|_| InvalidRunEvent)?;
        Ok(Self {
            v: 1,
            run_id,
            seq,
            at,
            context_trimmed,
            profile,
            body,
        })
    }

    #[must_use]
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.body,
            EventBody::RunSucceeded { .. } | EventBody::RunFailed { .. } | EventBody::RunCancelled
        )
    }

    #[must_use]
    pub fn run_id(&self) -> RunId {
        self.run_id
    }

    #[must_use]
    pub fn body(&self) -> &EventBody {
        &self.body
    }
}

#[derive(Default, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
struct ProfileAttribution {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    agent: Option<super::DefinitionIdentity>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    profile_id: Option<EventProfileId>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    profile_revision: Option<PositiveRevision>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ProblemCategory {
    MissingInput,
    CredentialFailure,
    ToolSilentFailure,
    Environment,
    Other,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all_fields = "camelCase")]
pub enum EventBody {
    #[serde(rename = "plan.created")]
    PlanCreated {
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
    },
    #[serde(rename = "plan.amended")]
    PlanAmended {
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "previousRevision"))]
        previous_revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "affectedStepIds"))]
        affected_step_ids: Vec<String>,
        #[cfg_attr(feature = "openapi", schema(rename = "reservedBefore"))]
        reserved_before: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "reservedAfter"))]
        reserved_after: i64,
    },
    #[serde(rename = "plan.stage.started")]
    PlanStageStarted {
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "stageId"))]
        stage_id: String,
        #[cfg_attr(feature = "openapi", schema(rename = "groupId"))]
        group_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "stepIds"))]
        step_ids: Vec<String>,
    },
    #[serde(rename = "plan.step.completed")]
    PlanStepCompleted {
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "stepId"))]
        step_id: String,
        outcome: crate::RunStatus,
        #[cfg_attr(feature = "openapi", schema(rename = "failureCode"))]
        failure_code: Option<crate::v1::FailureCode>,
    },
    #[serde(rename = "plan.completed")]
    PlanCompleted {
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "lastSuccessfulRevision"))]
        last_successful_revision: i64,
    },
    #[serde(rename = "plan.abandoned")]
    PlanAbandoned {
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        reason: String,
    },
    #[serde(rename = "plan.cancelled")]
    PlanCancelled {
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        reason: String,
    },
    #[serde(rename = "plan.needs_attention")]
    PlanNeedsAttention {
        #[cfg_attr(feature = "openapi", schema(rename = "planId"))]
        plan_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "ownerNodeId"))]
        owner_node_id: Uuid,
        revision: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "stepId"))]
        step_id: String,
        #[cfg_attr(feature = "openapi", schema(rename = "operationId"))]
        operation_id: Option<Uuid>,
    },
    #[serde(rename = "anomaly.detected")]
    AnomalyDetected {
        kind: super::RunAnomalyKind,
        action: super::AnomalyAction,
        step: super::PositiveInt,
    },
    #[serde(rename = "workflow.call.started")]
    WorkflowCallStarted {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "workflowId"))]
        workflow_id: crate::WorkflowId,
    },
    #[serde(rename = "workflow.call.completed")]
    WorkflowCallCompleted {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "workflowId"))]
        workflow_id: crate::WorkflowId,
        status: String,
    },
    #[serde(rename = "message.queued")]
    MessageQueued {
        #[cfg_attr(feature = "openapi", schema(rename = "messageId"))]
        message_id: crate::RunMessageId,
        #[cfg_attr(feature = "openapi", schema(minimum = 1))]
        sequence: i32,
    },
    #[serde(rename = "message.applied")]
    MessageApplied {
        #[cfg_attr(feature = "openapi", schema(rename = "messageId"))]
        message_id: crate::RunMessageId,
        #[cfg_attr(feature = "openapi", schema(minimum = 1))]
        sequence: i32,
        #[cfg_attr(feature = "openapi", schema(minimum = 1))]
        step: u32,
    },
    #[serde(rename = "subagent.started")]
    SubagentStarted {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: OpaqueId,
        /// Legacy delegation only. Shared-budget delegates have no credit reservation.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "reservedCredits", nullable = false)
        )]
        reserved_credits: Option<i64>,
        /// Private delegate on the shared root ledger.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[cfg_attr(
            feature = "openapi",
            schema(rename = "executionNodeId", nullable = false)
        )]
        execution_node_id: Option<Uuid>,
    },
    #[serde(rename = "subagent.finished")]
    SubagentFinished {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: OpaqueId,
        status: NonEmpty,
        #[cfg_attr(feature = "openapi", schema(rename = "durationMs"))]
        duration_ms: u64,
        #[cfg_attr(feature = "openapi", schema(rename = "costCredits"))]
        cost_credits: i64,
        #[cfg_attr(feature = "openapi", schema(rename = "costUsd"))]
        cost_usd: Option<String>,
    },
    #[serde(rename = "problem.reported")]
    ProblemReported {
        category: ProblemCategory,
        message: String,
    },
    #[serde(rename = "context.compacted")]
    ContextCompacted {
        phase: ContextCompactionPhase,
        strategy: ContextCompactionStrategy,
        #[cfg_attr(feature = "openapi", schema(rename = "estimatedTokensBefore"))]
        estimated_tokens_before: usize,
        #[cfg_attr(feature = "openapi", schema(rename = "estimatedTokensAfter"))]
        estimated_tokens_after: usize,
        #[cfg_attr(feature = "openapi", schema(rename = "toolResultsCleared"))]
        tool_results_cleared: usize,
    },
    #[serde(rename = "run.started")]
    RunStarted,
    #[serde(rename = "status.changed")]
    StatusChanged {
        status: ActiveStatus,
        #[serde(
            default,
            rename = "waitReason",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(feature = "openapi", schema(rename = "waitReason", nullable = false))]
        wait_reason: Option<super::WaitReason>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        limit: Option<super::LimitWait>,
        #[serde(
            default,
            deserialize_with = "optional",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        failure: Option<RunFailure>,
    },
    #[serde(rename = "text.started")]
    TextStarted {
        #[cfg_attr(feature = "openapi", schema(rename = "partId"))]
        part_id: OpaqueId,
    },
    #[serde(rename = "text.delta")]
    TextDelta {
        #[cfg_attr(feature = "openapi", schema(rename = "partId"))]
        part_id: OpaqueId,
        /// Append this chunk to the text for this `partId`. A run can include text before a
        /// tool call or text later revised by the provider in a separate part. Use the
        /// run result for the final answer.
        delta: String,
    },
    #[serde(rename = "text.completed")]
    TextCompleted {
        #[cfg_attr(feature = "openapi", schema(rename = "partId"))]
        part_id: OpaqueId,
    },
    #[serde(rename = "citation")]
    Citation {
        #[cfg_attr(feature = "openapi", schema(rename = "partId"))]
        part_id: OpaqueId,
        #[cfg_attr(feature = "openapi", schema(rename = "sourceId"))]
        source_id: OpaqueId,
        url: String,
        #[serde(
            default,
            deserialize_with = "optional",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        title: Option<String>,
        #[serde(
            default,
            deserialize_with = "optional",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(feature = "openapi", schema(rename = "citedText", nullable = false))]
        cited_text: Option<String>,
    },
    #[serde(rename = "tool.requested")]
    ToolRequested {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: OpaqueId,
        name: NonEmpty,
        input: Value,
    },
    #[serde(rename = "tool.completed")]
    ToolCompleted {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: OpaqueId,
        outcome: ToolOutcome,
        #[serde(
            default,
            deserialize_with = "optional",
            skip_serializing_if = "Option::is_none"
        )]
        output: Option<Value>,
    },
    /// An external MCP server's progress on a tool call, at most about once a second.
    /// `progress` only grows; the message is the server's own words, cut to one short line.
    #[serde(rename = "mcp.progress")]
    McpProgress {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: OpaqueId,
        #[cfg_attr(feature = "openapi", schema(minimum = 0))]
        progress: f64,
        #[serde(
            default,
            deserialize_with = "optional",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(feature = "openapi", schema(nullable = false, minimum = 0))]
        total: Option<f64>,
        #[serde(
            default,
            deserialize_with = "optional",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(
            feature = "openapi",
            schema(nullable = false, min_length = 1, max_length = 256)
        )]
        message: Option<String>,
    },
    #[serde(rename = "input.requested")]
    InputRequested {
        #[cfg_attr(feature = "openapi", schema(rename = "inputId"))]
        input_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: Uuid,
        source: crate::v1::InputSource,
        kind: crate::v1::InputKind,
        #[cfg_attr(feature = "openapi", schema(rename = "expiresAt"))]
        expires_at: String,
    },
    #[serde(rename = "input.resolved")]
    InputResolved {
        #[cfg_attr(feature = "openapi", schema(rename = "inputId"))]
        input_id: Uuid,
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: Uuid,
        source: crate::v1::InputSource,
        kind: crate::v1::InputKind,
        resolution: crate::v1::InputResolution,
        #[cfg_attr(feature = "openapi", schema(rename = "resolvedAt"))]
        resolved_at: String,
    },
    #[serde(rename = "usage.reported")]
    UsageReported { usage: EventUsage },
    #[serde(rename = "run.succeeded")]
    RunSucceeded { result: RunResult },
    #[serde(rename = "run.failed")]
    RunFailed { failure: RunFailure },
    #[serde(rename = "run.cancelled")]
    RunCancelled,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ActiveStatus {
    Queued,
    Running,
    Waiting,
    NeedsAttention,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ToolOutcome {
    Succeeded,
    Failed,
    Rejected,
    Uncertain,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventUsage {
    #[serde(deserialize_with = "Deserialize::deserialize")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    input_tokens: Option<SafeCounter>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    output_tokens: Option<SafeCounter>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    observation: Option<UsageObservation>,
}

impl EventUsage {
    #[must_use]
    pub fn tokens(&self) -> (Option<u64>, Option<u64>) {
        (
            self.input_tokens.as_ref().map(|counter| counter.0),
            self.output_tokens.as_ref().map(|counter| counter.0),
        )
    }

    #[must_use]
    pub fn observation(&self) -> Option<&UsageObservation> {
        self.observation.as_ref()
    }
}

fn optional<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(pattern = "^[A-Za-z0-9_-]{1,128}$"))]
#[serde(transparent)]
pub struct OpaqueId(#[serde(deserialize_with = "opaque_id")] String);

impl OpaqueId {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn opaque_id<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let id = String::deserialize(d)?;
    if (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
    {
        return Ok(id);
    }
    Err(de::Error::custom("invalid event identifier"))
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(value_type = String, pattern = "^[a-z0-9][a-z0-9-]{0,62}$"))]
#[serde(transparent)]
struct EventProfileId(#[serde(deserialize_with = "profile_id")] ProfileId);

fn profile_id<'de, D: Deserializer<'de>>(d: D) -> Result<ProfileId, D::Error> {
    let id = ProfileId::deserialize(d)?;
    let valid_byte = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    if id.0.len() <= 63
        && id.0.bytes().next().is_some_and(valid_byte)
        && id.0.bytes().all(|b| valid_byte(b) || b == b'-')
    {
        return Ok(id);
    }
    Err(de::Error::custom("invalid event profile identifier"))
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(min_length = 1))]
#[serde(transparent)]
pub struct NonEmpty(#[serde(deserialize_with = "non_empty")] String);

impl NonEmpty {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn non_empty<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let value = String::deserialize(d)?;
    if value.is_empty() {
        return Err(de::Error::custom("empty event field"));
    }
    Ok(value)
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "openapi",
    schema(minimum = 0, maximum = 9_007_199_254_740_991_i64)
)]
#[serde(transparent)]
struct SafeCounter(#[serde(deserialize_with = "safe_counter")] u64);

fn safe_counter<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    let value = u64::deserialize(d)?;
    if value > 9_007_199_254_740_991 {
        return Err(de::Error::custom(
            "event number exceeds the safe integer range",
        ));
    }
    Ok(value)
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(
    feature = "openapi",
    schema(minimum = 1, maximum = 9_007_199_254_740_991_i64)
)]
#[serde(transparent)]
struct PositiveRevision(#[serde(deserialize_with = "positive_revision")] u64);

fn positive_revision<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    let value = safe_counter(d)?;
    if value == 0 {
        return Err(de::Error::custom("invalid event profile revision"));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use uuid::Uuid;

    use crate::{RunId, RunMessageId, v1::RunMessageReceipt};

    use super::RunEvent;

    #[test]
    fn message_receipt_and_events_distinguish_message_sequence_from_stream_sequence() {
        let run_id = RunId(Uuid::from_u128(1));
        let message_id = RunMessageId(Uuid::from_u128(2));
        let at = "2026-01-02T03:04:05.006Z";
        let receipt = RunMessageReceipt {
            run_id,
            message_id,
            sequence: 3,
            accepted_at: at.into(),
        };
        assert_eq!(
            serde_json::to_value(receipt).unwrap(),
            json!({"runId": run_id, "messageId": message_id, "sequence": 3, "acceptedAt": at})
        );
        for (kind, seq, step) in [
            ("message.queued", 9, None),
            ("message.applied", 12, Some(4)),
        ] {
            let mut payload = json!({"messageId": message_id, "sequence": 3});
            let mut expected = json!({
                "v": 1, "runId": run_id, "seq": seq, "at": at, "type": kind,
                "messageId": message_id, "sequence": 3
            });
            if let Some(step) = step {
                payload["step"] = json!(step);
                expected["step"] = json!(step);
            }
            let event = RunEvent::from_payload(run_id, seq, at.into(), kind, payload).unwrap();
            assert!(!event.is_terminal());
            assert_eq!(serde_json::to_value(event).unwrap(), expected);
        }
    }

    #[test]
    fn limit_wait_event_preserves_the_reset_and_is_not_terminal() {
        let at = "2026-01-02T03:04:05.006Z";
        let limit = json!({"reason":"subscription_window","resetsAt":"2026-01-02T08:04:05Z"});
        let event = RunEvent::from_payload(
            RunId(Uuid::from_u128(1)),
            2,
            at.into(),
            "status.changed",
            json!({"status":"waiting","waitReason":"limit","limit":limit}),
        )
        .unwrap();
        assert!(!event.is_terminal());
        let value = serde_json::to_value(event).unwrap();
        assert_eq!(value["limit"], limit);
        assert_eq!(value["waitReason"], "limit");
    }

    #[test]
    fn citation_event_round_trips_and_omits_absent_fields() {
        let run_id = RunId(Uuid::from_u128(1));
        let full = RunEvent::from_payload(
            run_id,
            2,
            "2026-01-02T03:04:05.006Z".into(),
            "citation",
            json!({
                "partId": "response",
                "sourceId": "src-1",
                "url": "https://example.com/doc",
                "title": "Example Doc",
                "citedText": "snippet"
            }),
        )
        .unwrap();
        assert!(!full.is_terminal());
        assert_eq!(
            serde_json::to_value(&full).unwrap(),
            json!({
                "v": 1,
                "runId": "00000000-0000-0000-0000-000000000001",
                "seq": 2,
                "at": "2026-01-02T03:04:05.006Z",
                "type": "citation",
                "partId": "response",
                "sourceId": "src-1",
                "url": "https://example.com/doc",
                "title": "Example Doc",
                "citedText": "snippet"
            })
        );

        let minimal = RunEvent::from_payload(
            run_id,
            3,
            "2026-01-02T03:04:05.006Z".into(),
            "citation",
            json!({
                "partId": "response",
                "sourceId": "src-2",
                "url": "https://example.com/plain"
            }),
        )
        .unwrap();
        let minimal_json = serde_json::to_value(&minimal).unwrap();
        assert!(minimal_json.get("title").is_none());
        assert!(minimal_json.get("citedText").is_none());

        assert!(
            RunEvent::from_payload(
                run_id,
                4,
                "2026-01-02T03:04:05.006Z".into(),
                "citation",
                json!({
                    "partId": "response",
                    "sourceId": "src-3",
                    "url": "https://example.com/bad",
                    "title": null
                }),
            )
            .is_err()
        );
    }
}
