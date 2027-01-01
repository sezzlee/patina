use std::collections::{HashMap, HashSet};

use oi_kit_provider_types::conversation::message::{Message, MessageContentBlock, ToolResponse};
use patina_contracts::v1::{ContextCompactionPhase, WebCitation};
use patina_store::run_messages::{self, PendingMessage, RequestCommit};
use patina_store::run_steps::{AppendStep, LoadSteps, StepKind, load};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    AgentRun, CitationKey, HistoryMessage, RunError, Turn, UsageTotals,
    compaction::{Compacted, Conversation, HistoryEdit, clear_result, strip_thinking},
};

pub(super) struct RequestRef<'a> {
    pub(super) batch: Option<&'a [PendingMessage]>,
    pub(super) suffix_len: usize,
    pub(super) step: u32,
    pub(super) provider: &'a str,
    pub(super) model: &'a str,
    pub(super) base_seq: i64,
    pub(super) conversation: &'a Conversation,
    pub(super) messages: &'a [Message],
    pub(super) usage: &'a UsageTotals,
    pub(super) input_budget: usize,
    pub(super) continuation: ContinuationRef<'a>,
    pub(super) phase: Option<ContextCompactionPhase>,
}

#[derive(Serialize)]
struct RequestWrite<'a> {
    #[serde(skip_serializing_if = "<[PendingMessage]>::is_empty")]
    applied_messages: &'a [PendingMessage],
    suffix_len: usize,
    step: u32,
    provider: &'a str,
    model: &'a str,
    base_seq: i64,
    message_start: usize,
    messages: Vec<MessageRef<'a>>,
    snapshot: Option<Snapshot>,
    usage: &'a UsageTotals,
    input_budget: usize,
    continuation: ContinuationDelta<'a>,
    phase: Option<ContextCompactionPhase>,
    overflow_retried: bool,
    observation: Option<(usize, usize)>,
}

#[derive(Serialize)]
struct MessageRef<'a>(#[serde(serialize_with = "HistoryMessage::serialize")] &'a Message);

#[derive(Deserialize, Serialize)]
struct LedgerMessage(#[serde(with = "HistoryMessage")] Message);

#[derive(Deserialize, Serialize)]
pub(super) struct Snapshot {
    history_omitted: bool,
    history_dropped: usize,
    history_edits: Vec<HistoryEdit>,
    compacted: Option<Prefix>,
    removed_results: Vec<(usize, usize, ToolResponse)>,
}

#[derive(Deserialize, Serialize)]
struct Prefix {
    current_start: usize,
    messages: Vec<PrefixMessage>,
}

#[derive(Deserialize, Serialize)]
enum PrefixMessage {
    History { index: usize, cleared: Vec<usize> },
    Inline(Box<LedgerMessage>),
}

fn cleared_history_blocks(base: &Message, compacted: &Message) -> Option<Vec<usize>> {
    if base.id != compacted.id
        || base.role != compacted.role
        || base.created != compacted.created
        || base.metadata != compacted.metadata
        || base.content.len() != compacted.content.len()
    {
        return None;
    }
    let mut cleared = Vec::new();
    for (index, (before, after)) in base.content.iter().zip(&compacted.content).enumerate() {
        if before == after {
            continue;
        }
        let (MessageContentBlock::ToolResponse(before), MessageContentBlock::ToolResponse(after)) =
            (before, after)
        else {
            return None;
        };
        if &clear_result(before)?.0 != after {
            return None;
        }
        cleared.push(index);
    }
    Some(cleared)
}

impl Snapshot {
    pub(super) fn capture(
        conversation: &Conversation,
        base_history: &[Vec<Message>],
    ) -> Result<Self, RunError> {
        let compacted = if let Some(compacted) = &conversation.compacted {
            let mut history = base_history.to_vec();
            for edit in &conversation.history_edits {
                edit.apply(&mut history)?;
            }
            if conversation.anthropic_thinking {
                for message in history.iter_mut().flatten() {
                    strip_thinking(message, |_, _| {});
                }
            }
            let messages = compacted
                .prefix
                .iter()
                .map(|message| {
                    history
                        .iter()
                        .flatten()
                        .enumerate()
                        .find_map(|(index, item)| {
                            cleared_history_blocks(item, message)
                                .map(|cleared| PrefixMessage::History { index, cleared })
                        })
                        .unwrap_or_else(|| {
                            PrefixMessage::Inline(Box::new(LedgerMessage(message.clone())))
                        })
                })
                .collect();
            Some(Prefix {
                current_start: compacted.current_start,
                messages,
            })
        } else {
            None
        };
        Ok(Self {
            history_omitted: conversation.history_omitted,
            history_dropped: conversation.history_dropped,
            history_edits: conversation.history_edits.clone(),
            compacted,
            removed_results: conversation.removed_results.clone(),
        })
    }

    pub(super) fn restore(
        self,
        mut history: Vec<Vec<Message>>,
        anthropic: bool,
    ) -> Result<Conversation, RunError> {
        for edit in &self.history_edits {
            edit.apply(&mut history)?;
        }
        let compacted = if let Some(prefix) = self.compacted {
            let mut history_messages: Vec<_> =
                std::mem::take(&mut history).into_iter().flatten().collect();
            if anthropic {
                for message in &mut history_messages {
                    strip_thinking(message, |_, _| {});
                }
            }
            let messages = prefix
                .messages
                .into_iter()
                .map(|entry| match entry {
                    PrefixMessage::Inline(message) => Ok(message.0),
                    PrefixMessage::History { index, cleared } => {
                        let invalid =
                            || super::unresumable("the compacted history reference is missing");
                        let mut message =
                            history_messages.get(index).cloned().ok_or_else(invalid)?;
                        for index in cleared {
                            let Some(MessageContentBlock::ToolResponse(response)) =
                                message.content.get_mut(index)
                            else {
                                return Err(invalid());
                            };
                            *response = clear_result(response).ok_or_else(invalid)?.0;
                        }
                        Ok(message)
                    }
                })
                .collect::<Result<_, _>>()?;
            Some(Compacted {
                current_start: prefix.current_start,
                prefix: messages,
            })
        } else {
            None
        };
        Ok(Conversation {
            anthropic_thinking: anthropic,
            history,
            history_omitted: self.history_omitted,
            history_dropped: self.history_dropped,
            compacted,
            removed_results: self.removed_results,
            history_edits: self.history_edits,
            ..Conversation::default()
        })
    }
}

#[derive(Default)]
pub(super) struct RequestCursor {
    revision: Option<usize>,
    messages: usize,
    seen: HashSet<String>,
    paused_text: String,
    citations: Vec<WebCitation>,
}

impl RequestCursor {
    pub(super) fn resumed(messages: usize, continuation: ContinuationRef<'_>) -> Self {
        Self {
            revision: Some(0),
            messages,
            seen: continuation.seen.clone(),
            paused_text: continuation.paused_text.to_owned(),
            citations: continuation.citations.to_vec(),
        }
    }

    pub(super) async fn record(
        &mut self,
        agent: &AgentRun<'_>,
        kind: StepKind,
        request: RequestRef<'_>,
        base_history: &[Vec<Message>],
    ) -> Result<bool, RunError> {
        let full = self.revision != Some(request.conversation.revision);
        let message_start = if full { 0 } else { self.messages };
        let messages = request
            .messages
            .get(message_start..)
            .ok_or(RunError::Store)?;
        let seen: HashSet<_> = request
            .continuation
            .seen
            .iter()
            .filter(|id| full || !self.seen.contains(*id))
            .cloned()
            .collect();
        let snapshot = full
            .then(|| Snapshot::capture(request.conversation, base_history))
            .transpose()?;
        let kind = if full {
            StepKind::RequestSnapshot
        } else {
            kind
        };
        let text_start = if !full
            && request
                .continuation
                .paused_text
                .starts_with(&self.paused_text)
        {
            self.paused_text.len()
        } else {
            0
        };
        let citation_start = if !full && request.continuation.citations.starts_with(&self.citations)
        {
            self.citations.len()
        } else {
            0
        };
        let write = RequestWrite {
            applied_messages: request.batch.unwrap_or_default(),
            suffix_len: request.suffix_len,
            step: request.step,
            provider: request.provider,
            model: request.model,
            base_seq: request.base_seq,
            message_start,
            messages: messages.iter().map(MessageRef).collect(),
            snapshot,
            usage: request.usage,
            input_budget: request.input_budget,
            continuation: ContinuationDelta {
                seen: &seen,
                citation_start,
                citations: &request.continuation.citations[citation_start..],
                text_start,
                paused_text: &request.continuation.paused_text[text_start..],
            },
            phase: request.phase,
            overflow_retried: request.conversation.overflow_retried,
            observation: request.conversation.observation,
        };
        if let Some(batch) = request.batch {
            let payload = serde_json::to_value(write).map_err(|_| RunError::Store)?;
            match run_messages::commit_request(
                agent.pool,
                agent.run.fence,
                kind,
                &payload,
                request.step,
                batch,
            )
            .await?
            {
                RequestCommit::InboxChanged => return Ok(false),
                RequestCommit::Appended(AppendStep::PayloadTooLarge) if request.suffix_len > 0 => {
                    return Err(super::unresumable(
                        "the message request exceeded the ledger limit",
                    ));
                }
                RequestCommit::Appended(outcome) => step_outcome(&outcome)?,
            }
        } else {
            agent.record_step(kind, &write).await?;
        }
        self.revision = Some(request.conversation.revision);
        self.messages = request.messages.len();
        self.seen.extend(seen);
        self.paused_text.clear();
        self.paused_text.push_str(request.continuation.paused_text);
        self.citations.clear();
        self.citations
            .extend_from_slice(request.continuation.citations);
        Ok(true)
    }
}

#[derive(Clone, Copy)]
pub(super) struct ContinuationRef<'a> {
    pub(super) seen: &'a HashSet<String>,
    pub(super) citations: &'a [WebCitation],
    pub(super) paused_text: &'a str,
}

#[derive(Serialize)]
struct ContinuationDelta<'a> {
    seen: &'a HashSet<String>,
    citation_start: usize,
    citations: &'a [WebCitation],
    text_start: usize,
    paused_text: &'a str,
}

#[derive(Deserialize)]
pub(super) struct Request {
    #[serde(default)]
    pub(super) suffix_len: usize,
    pub(super) step: u32,
    pub(super) provider: String,
    pub(super) model: String,
    pub(super) base_seq: i64,
    message_start: usize,
    messages: Vec<LedgerMessage>,
    snapshot: Option<Snapshot>,
    pub(super) overflow_retried: bool,
    pub(super) observation: Option<(usize, usize)>,
    pub(super) usage: UsageTotals,
    pub(super) input_budget: usize,
    pub(super) continuation: Continuation,
    pub(super) phase: Option<ContextCompactionPhase>,
}

impl Request {
    pub(super) fn restore(
        &mut self,
        history: Vec<Vec<Message>>,
        anthropic: bool,
    ) -> Result<(Conversation, Vec<Message>), RunError> {
        let mut conversation = self
            .snapshot
            .take()
            .ok_or(RunError::Store)?
            .restore(history, anthropic)?;
        conversation.overflow_retried = self.overflow_retried;
        conversation.observation = self.observation;
        let messages = std::mem::take(&mut self.messages)
            .into_iter()
            .map(|item| item.0)
            .collect();
        Ok((conversation, messages))
    }
}

#[derive(Deserialize)]
pub(super) struct Continuation {
    pub(super) seen: HashSet<String>,
    pub(super) citations: Vec<WebCitation>,
    pub(super) paused_text: String,
    citation_start: usize,
    text_start: usize,
}

impl Continuation {
    pub(super) fn citation_keys(&self) -> HashSet<CitationKey> {
        self.citations
            .iter()
            .map(|citation| {
                (
                    citation.url.clone(),
                    citation.title.clone(),
                    citation.cited_text.clone(),
                )
            })
            .collect()
    }

    fn extend(&mut self, mut previous: Self) -> Result<(), RunError> {
        if self.citation_start > 0 {
            if self.citation_start != previous.citations.len() {
                return Err(RunError::Store);
            }
            previous.citations.append(&mut self.citations);
            self.citations = previous.citations;
        }
        if self.text_start > 0 {
            if self.text_start != previous.paused_text.len() {
                return Err(RunError::Store);
            }
            previous.paused_text.push_str(&self.paused_text);
            self.paused_text = previous.paused_text;
        }
        self.seen.extend(previous.seen);
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Response {
    pub(super) turn: Turn,
    pub(super) observation: Option<(usize, usize)>,
}

#[derive(Deserialize)]
pub(super) struct ToolResult {
    pub(super) index: usize,
    pub(super) block: MessageContentBlock,
}

#[derive(Serialize)]
pub(super) struct ToolResultRef<'a> {
    pub(super) index: usize,
    pub(super) block: &'a MessageContentBlock,
}

#[derive(Deserialize)]
struct CompactionResponse {
    retry: usize,
    turn: Turn,
}

#[derive(Default)]
pub(super) struct Replay {
    pub(super) request: Option<Request>,
    pub(super) response: Option<Response>,
    pub(super) tools: HashMap<usize, MessageContentBlock>,
    pub(super) summaries: HashMap<usize, Turn>,
}

impl AgentRun<'_> {
    /// A running job can change files under the copy and make it fail. That copy is
    /// provisional: the open job fences recovery until the copy after the last exit.
    pub(super) async fn checkpoint_workspace(&self, job_running: bool) -> Result<(), RunError> {
        let Some(ready) = self.ready else {
            return Ok(());
        };
        let Some(objects) = self.objects else {
            return self
                .record_step(StepKind::LocalWorkspaceChange, &Value::Null)
                .await;
        };
        let Some(snapshot) =
            patina_store::session_files::load_run_workspace(self.pool, self.run.fence).await?
        else {
            return self
                .record_step(StepKind::LocalWorkspaceChange, &Value::Null)
                .await;
        };
        if crate::session_files::save(
            self.pool,
            self.run.fence,
            objects,
            ready,
            &snapshot,
            &self.cancellation,
            self.deadline.unwrap_or(ready.deadline).min(ready.deadline),
        )
        .await
            || job_running
        {
            Ok(())
        } else {
            Err(RunError::BoxMutationUncertain)
        }
    }

    pub(super) fn check_handover(&self) -> Result<(), RunError> {
        if self.handover.is_cancelled() {
            Err(RunError::Handover)
        } else {
            Ok(())
        }
    }

    pub(super) async fn replay(&self) -> Result<Replay, RunError> {
        let LoadSteps::Active(steps) = load(self.pool, self.run.fence).await? else {
            return Err(RunError::FenceLost);
        };
        let mut replay = Replay::default();
        for step in steps {
            let is_request = matches!(
                step.kind.as_str(),
                "context_preparation" | "model_request" | "request_snapshot"
            );
            if step.format != if is_request { 2 } else { 1 } {
                return Err(super::unresumable("the run step has another ledger format"));
            }
            match step.kind.as_str() {
                "context_preparation" | "model_request" | "request_snapshot" => {
                    let mut request: Request = decode(step.payload)?;
                    if request.snapshot.is_none() {
                        let mut previous = replay.request.take().ok_or(RunError::Store)?;
                        if request.message_start != previous.messages.len()
                            || request.base_seq != previous.base_seq
                        {
                            return Err(super::unresumable(
                                "the run step delta has no matching snapshot",
                            ));
                        }
                        previous.messages.append(&mut request.messages);
                        request.messages = previous.messages;
                        request.snapshot = previous.snapshot;
                        request.continuation.extend(previous.continuation)?;
                    }
                    replay.request = Some(request);
                    replay.response = None;
                    replay.tools.clear();
                    replay.summaries.clear();
                }
                "compaction_response" => {
                    let response: CompactionResponse = decode(step.payload)?;
                    replay.summaries.insert(response.retry, response.turn);
                }
                "model_response" => replay.response = Some(decode(step.payload)?),
                "park" | "task_resume" => replay = Replay::default(),
                "tool_result" => {
                    let result: ToolResult = decode(step.payload)?;
                    replay.tools.insert(result.index, result.block);
                }
                "tool_intent" | "started" | "local_workspace_change" => {}
                _ => return Err(super::unresumable("the run step kind is unknown")),
            }
        }
        Ok(replay)
    }

    pub(super) async fn record_step(
        &self,
        kind: StepKind,
        payload: &impl Serialize,
    ) -> Result<(), RunError> {
        let payload = serde_json::to_value(payload).map_err(|_| RunError::Store)?;
        step_outcome(
            &patina_store::run_steps::append(self.pool, self.run.fence, kind, &payload).await?,
        )
    }
}

pub(super) fn step_outcome(outcome: &AppendStep) -> Result<(), RunError> {
    match outcome {
        AppendStep::Committed | AppendStep::PayloadTooLarge => Ok(()),
        AppendStep::CancelRequested => Err(RunError::Cancelled),
        AppendStep::FenceLost => Err(RunError::FenceLost),
    }
}

fn decode<T: serde::de::DeserializeOwned>(payload: Value) -> Result<T, RunError> {
    serde_json::from_value(payload)
        .map_err(|_| super::unresumable("the run step could not be read"))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde_json::json;
    use tracing_subscriber::{Layer, layer::SubscriberExt};

    use super::{LedgerMessage, MessageRef, Response, decode};

    struct EventCount<'a>(&'a AtomicUsize);

    impl<S: tracing::Subscriber> Layer<S> for EventCount<'static> {
        fn on_event(&self, _: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn resume_ledger_preserves_wire_blocks_without_logging() {
        static EVENTS: AtomicUsize = AtomicUsize::new(0);
        let subscriber = tracing_subscriber::registry().with(EventCount(&EVENTS));
        tracing::subscriber::with_default(subscriber, || {
            let message = json!({
                "id": "response-id", "role": "assistant", "created": 123,
                "content": [
                    {"type":"text","text":"contains \u{e0061}a tag"},
                    {"type":"reasoning","text":"private reasoning","encrypted_content":"opaque"},
                    {"type":"conversationCompacted","opaque":{"revision":5}}
                ],
                "metadata": serde_json::to_value(super::super::MessageMetadata::default()).unwrap()
            });
            let Ok(LedgerMessage(decoded)) = decode(message.clone()) else {
                panic!("ledger message did not decode");
            };
            let serialized = serde_json::to_value(MessageRef(&decoded)).unwrap();
            assert_eq!(
                serde_json::to_vec(&serialized).unwrap(),
                serde_json::to_vec(&message).unwrap()
            );
            let response = json!({
                "turn": {"text":"", "assistant": serialized, "usage": null},
                "observation": null
            });
            let Ok(replayed): Result<Response, _> = decode(response.clone()) else {
                panic!("ledger response did not decode");
            };
            assert_eq!(
                serde_json::to_vec(&serde_json::to_value(&replayed).unwrap()).unwrap(),
                serde_json::to_vec(&response).unwrap()
            );
            assert_eq!(replayed.turn.assistant.content.len(), 3);
            assert!(
                serialized["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains('\u{e0061}')
            );
            assert_eq!(serialized["content"][1]["encrypted_content"], "opaque");
            assert_eq!(serialized["content"][2]["type"], "conversationCompacted");
        });
        assert_eq!(EVENTS.load(Ordering::Relaxed), 0);
    }
}
