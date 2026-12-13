use std::io::{self, Write};

use patina_contracts::v1::{
    ActiveStatus, ContextCompaction, EventBody, EventUsage, RunEvent, RunFailure, ToolOutcome,
    UsageObservation,
};
use serde::{Serialize, Serializer, ser::SerializeMap};
use serde_json::{Value, ser::Formatter};

pub(super) const DONE: &str = "data: [DONE]\n\n";

pub(super) fn start(run_id: &str) -> Result<Vec<u8>, serde_json::Error> {
    let mut bytes = Vec::new();
    write_chunk(
        &mut bytes,
        &Chunk::Start {
            message_id: run_id,
            message_metadata: metadata(run_id, None),
        },
    )?;
    Ok(bytes)
}

pub(super) fn project(event: &RunEvent) -> Result<Vec<u8>, serde_json::Error> {
    let mut bytes = Vec::new();
    let mut id_buffer = [0; uuid::fmt::Hyphenated::LENGTH];
    let run_id: &str = event
        .run_id()
        .0
        .as_hyphenated()
        .encode_lower(&mut id_buffer);
    let chunk = match event.body() {
        EventBody::RunStarted => Chunk::StartStep,
        EventBody::StatusChanged {
            status: ActiveStatus::NeedsAttention,
            ..
        } => needs_attention(run_id, &mut bytes)?,
        EventBody::StatusChanged { .. }
        | EventBody::ProblemReported { .. }
        | EventBody::SubagentStarted { .. }
        | EventBody::SubagentFinished { .. }
        | EventBody::ApprovalRequested { .. }
        | EventBody::ApprovalResolved { .. }
        | EventBody::McpProgress { .. }
        | EventBody::McpInputRequested { .. }
        | EventBody::McpInputResolved { .. } => return Ok(bytes),
        EventBody::TextStarted { part_id } => Chunk::TextStart {
            id: part_id.as_str(),
        },
        EventBody::TextDelta { part_id, delta } => Chunk::TextDelta {
            id: part_id.as_str(),
            delta,
        },
        EventBody::TextCompleted { part_id } => Chunk::TextEnd {
            id: part_id.as_str(),
        },
        EventBody::Citation {
            source_id,
            url,
            title,
            ..
        } => Chunk::SourceUrl {
            source_id: source_id.as_str(),
            url,
            title: title.as_deref(),
        },
        EventBody::ToolRequested {
            tool_call_id,
            name,
            input,
        } => Chunk::ToolInputAvailable {
            tool_call_id: tool_call_id.as_str(),
            tool_name: name.as_str(),
            input: Jsonb(input),
            provider_executed: true,
            dynamic: true,
        },
        EventBody::ToolCompleted {
            tool_call_id,
            outcome,
            output,
        } => tool_result(tool_call_id.as_str(), outcome, output.as_ref()),
        EventBody::UsageReported { usage } => usage_chunk(run_id, usage),
        EventBody::ContextCompacted {
            phase,
            strategy,
            estimated_tokens_before,
            estimated_tokens_after,
            tool_results_cleared,
        } => metadata_chunk(
            run_id,
            MetadataUpdate::ContextCompacted {
                context_compacted: ContextCompaction {
                    phase: *phase,
                    strategy: *strategy,
                    estimated_tokens_before: *estimated_tokens_before,
                    estimated_tokens_after: *estimated_tokens_after,
                    tool_results_cleared: *tool_results_cleared,
                },
            },
        ),
        EventBody::RunSucceeded { .. } => {
            write_chunk(&mut bytes, &Chunk::FinishStep)?;
            Chunk::Finish {
                finish_reason: "stop",
            }
        }
        EventBody::RunFailed { failure } => {
            write_chunk(
                &mut bytes,
                &metadata_chunk(run_id, MetadataUpdate::Failure { failure }),
            )?;
            Chunk::Error {
                error_text: &failure.message,
            }
        }
        EventBody::RunCancelled => Chunk::Abort {
            reason: "cancelled",
        },
    };
    write_chunk(&mut bytes, &chunk)?;
    Ok(bytes)
}

fn needs_attention(run_id: &str, bytes: &mut Vec<u8>) -> Result<Chunk<'static>, serde_json::Error> {
    let status = "needs_attention";
    write_chunk(
        bytes,
        &metadata_chunk(run_id, MetadataUpdate::Status { status }),
    )?;
    Ok(Chunk::Abort { reason: status })
}

fn usage_chunk<'event>(run_id: &'event str, usage: &'event EventUsage) -> Chunk<'event> {
    let (input_tokens, output_tokens) = usage.tokens();
    let tokens = Tokens {
        input: input_tokens,
        output: output_tokens,
    };
    metadata_chunk(
        run_id,
        MetadataUpdate::Usage {
            usage: tokens,
            snapshots: [UsageSnapshot {
                tokens,
                observation: usage.observation().map(Observation),
            }],
        },
    )
}

fn tool_result<'event>(
    tool_call_id: &'event str,
    outcome: &ToolOutcome,
    output: Option<&'event Value>,
) -> Chunk<'event> {
    let error_text = match outcome {
        ToolOutcome::Succeeded => {
            return Chunk::ToolOutputAvailable {
                tool_call_id,
                output: Jsonb(output.unwrap_or(&Value::Null)),
                provider_executed: true,
                dynamic: true,
            };
        }
        ToolOutcome::Rejected => return Chunk::ToolOutputDenied { tool_call_id },
        ToolOutcome::Failed => "The tool failed.",
        ToolOutcome::Uncertain => "It is not known whether the tool took effect.",
    };
    Chunk::ToolOutputError {
        tool_call_id,
        error_text,
        provider_executed: true,
        dynamic: true,
    }
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = UiStreamChunk))]
#[serde(
    tag = "type",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase"
)]
enum Chunk<'event> {
    Start {
        #[cfg_attr(feature = "openapi", schema(rename = "messageId", format = Uuid))]
        message_id: &'event str,
        #[cfg_attr(feature = "openapi", schema(rename = "messageMetadata"))]
        message_metadata: MessageMetadata<'event>,
    },
    StartStep,
    TextStart {
        id: &'event str,
    },
    TextDelta {
        id: &'event str,
        delta: &'event str,
    },
    TextEnd {
        id: &'event str,
    },
    SourceUrl {
        #[cfg_attr(feature = "openapi", schema(rename = "sourceId"))]
        source_id: &'event str,
        url: &'event str,
        #[serde(skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        title: Option<&'event str>,
    },
    ToolInputAvailable {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: &'event str,
        #[cfg_attr(feature = "openapi", schema(rename = "toolName"))]
        tool_name: &'event str,
        #[cfg_attr(feature = "openapi", schema(value_type = Value))]
        input: Jsonb<'event>,
        #[cfg_attr(feature = "openapi", schema(rename = "providerExecuted"))]
        provider_executed: bool,
        dynamic: bool,
    },
    ToolOutputAvailable {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: &'event str,
        #[cfg_attr(feature = "openapi", schema(value_type = Value))]
        output: Jsonb<'event>,
        #[cfg_attr(feature = "openapi", schema(rename = "providerExecuted"))]
        provider_executed: bool,
        dynamic: bool,
    },
    ToolOutputDenied {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: &'event str,
    },
    ToolOutputError {
        #[cfg_attr(feature = "openapi", schema(rename = "toolCallId"))]
        tool_call_id: &'event str,
        #[cfg_attr(feature = "openapi", schema(rename = "errorText"))]
        error_text: &'static str,
        #[cfg_attr(feature = "openapi", schema(rename = "providerExecuted"))]
        provider_executed: bool,
        dynamic: bool,
    },
    MessageMetadata {
        #[cfg_attr(feature = "openapi", schema(rename = "messageMetadata"))]
        message_metadata: MessageMetadata<'event>,
    },
    FinishStep,
    Finish {
        #[cfg_attr(feature = "openapi", schema(rename = "finishReason"))]
        finish_reason: &'static str,
    },
    Error {
        #[cfg_attr(feature = "openapi", schema(rename = "errorText"))]
        error_text: &'event str,
    },
    Abort {
        reason: &'static str,
    },
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = UiMessageMetadata))]
#[serde(rename_all = "camelCase")]
struct MessageMetadata<'event> {
    patina: RouterMetadata<'event>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = UiRouterMetadata))]
#[serde(rename_all = "camelCase")]
struct RouterMetadata<'event> {
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 1))]
    v: u8,
    #[cfg_attr(feature = "openapi", schema(format = Uuid))]
    run_id: &'event str,
    #[serde(flatten)]
    #[cfg_attr(feature = "openapi", schema(schema_with = optional_metadata_schema))]
    update: Option<MetadataUpdate<'event>>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = UiMetadataUpdate))]
#[serde(untagged, rename_all_fields = "camelCase")]
enum MetadataUpdate<'event> {
    ContextCompacted {
        #[cfg_attr(feature = "openapi", schema(rename = "contextCompacted"))]
        context_compacted: ContextCompaction,
    },
    Status {
        status: &'static str,
    },
    Usage {
        usage: Tokens,
        // The AI SDK replaces arrays and deep-merges objects.
        #[serde(rename = "usageSnapshot")]
        snapshots: [UsageSnapshot<'event>; 1],
    },
    Failure {
        failure: &'event RunFailure,
    },
}

fn metadata<'event>(
    run_id: &'event str,
    update: Option<MetadataUpdate<'event>>,
) -> MessageMetadata<'event> {
    MessageMetadata {
        patina: RouterMetadata {
            v: 1,
            run_id,
            update,
        },
    }
}

fn metadata_chunk<'event>(run_id: &'event str, update: MetadataUpdate<'event>) -> Chunk<'event> {
    Chunk::MessageMetadata {
        message_metadata: metadata(run_id, Some(update)),
    }
}

#[derive(Clone, Copy, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = UiUsageTokens))]
struct Tokens {
    #[serde(rename = "inputTokens")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    input: Option<u64>,
    #[serde(rename = "outputTokens")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    output: Option<u64>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = UiUsageSnapshot))]
struct UsageSnapshot<'event> {
    #[serde(flatten)]
    tokens: Tokens,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<UsageObservation>, nullable = false))]
    observation: Option<Observation<'event>>,
}

#[cfg(feature = "openapi")]
pub(super) fn openapi_schemas(
    schemas: &mut Vec<(String, utoipa::openapi::RefOr<utoipa::openapi::Schema>)>,
) {
    use crate::openapi::schemas::collect;

    collect::<Chunk<'static>>(schemas);
    collect::<MetadataUpdate<'static>>(schemas);
}

#[cfg(feature = "openapi")]
fn optional_metadata_schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
    use utoipa::{
        PartialSchema,
        openapi::{Object, RefOr, Schema},
    };

    let variants = match MetadataUpdate::schema() {
        RefOr::T(Schema::OneOf(union)) => union.items,
        RefOr::T(Schema::AnyOf(union)) => union.items,
        _ => Vec::new(),
    };
    // An opening chunk has just the base metadata. Later chunks add one update.
    let mut update = Object::builder().build();
    for variant in variants {
        if let RefOr::T(Schema::Object(fields)) = variant {
            update.properties.extend(fields.properties);
        }
    }
    Schema::Object(update).into()
}

struct Observation<'event>(&'event UsageObservation);

impl Serialize for Observation<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let value = serde_json::to_value(self.0).map_err(serde::ser::Error::custom)?;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("source", &Source(&value["source"]))?;
        // Zod emits these keys in schema order.
        for key in [
            "basis",
            "epoch",
            "sourceSequence",
            "finality",
            "inputTotalTokens",
            "inputUncachedTokens",
            "cacheReadTokens",
            "cacheWriteTokens",
            "outputTotalTokens",
            "reasoningTokens",
            "type",
            "coverage",
            "method",
            "reason",
        ] {
            if let Some(field) = value.get(key) {
                map.serialize_entry(key, field)?;
            }
        }
        map.end()
    }
}

struct Source<'event>(&'event Value);

impl Serialize for Source<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("adapterId", &self.0["adapterId"])?;
        map.serialize_entry("protocolRevision", &self.0["protocolRevision"])?;
        map.end()
    }
}

fn write_chunk(bytes: &mut Vec<u8>, chunk: &Chunk<'_>) -> Result<(), serde_json::Error> {
    bytes.extend_from_slice(b"data: ");
    chunk.serialize(&mut serde_json::Serializer::with_formatter(
        &mut *bytes,
        JsNumbers,
    ))?;
    bytes.extend_from_slice(b"\n\n");
    Ok(())
}

struct JsNumbers;

impl Formatter for JsNumbers {
    fn write_f64<W: ?Sized + Write>(&mut self, writer: &mut W, value: f64) -> io::Result<()> {
        writer.write_all(ryu_js::Buffer::new().format_finite(value).as_bytes())
    }
}

struct Jsonb<'event>(&'event Value);

impl Serialize for Jsonb<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Object(object) => {
                let mut entries: Vec<_> = object.iter().collect();
                // JSON.stringify emits array indices first, then the order read from jsonb.
                entries.sort_unstable_by(|(a, _), (b, _)| match (array_index(a), array_index(b)) {
                    (Some(a), Some(b)) => a.cmp(&b),
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => a.len().cmp(&b.len()).then_with(|| a.cmp(b)),
                });
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (key, value) in entries {
                    map.serialize_entry(key, &Self(value))?;
                }
                map.end()
            }
            Value::Array(items) => serializer.collect_seq(items.iter().map(Self)),
            Value::Number(number) => number.as_f64().serialize(serializer),
            value => value.serialize(serializer),
        }
    }
}

fn array_index(key: &str) -> Option<u32> {
    if (key.len() > 1 && key.starts_with('0')) || !key.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    key.parse::<u32>().ok().filter(|index| *index < u32::MAX)
}

#[cfg(test)]
mod tests;
