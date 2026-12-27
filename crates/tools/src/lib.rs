pub mod ask_user;
pub mod box_tools;
pub mod children;
pub mod delegate;
pub mod mcp;
pub mod plans;
pub mod problem;
pub mod skill;
pub mod team;

use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use patina_contracts::v1::ToolOutcome;
use rmcp::model::Tool;
use serde_json::{Map, Value};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

const TRUNCATED: &str = "\n[truncated]";
pub const MASKED: &str = "[redacted]";

#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("invalid tool name")]
    Name,
    #[error("tool description must not be empty")]
    Description,
    #[error("invalid tool input schema")]
    Schema,
    #[error("tool budgets must fit a truncation marker")]
    Budget,
    #[error("duplicate tool name")]
    Duplicate,
}

#[derive(Clone, Copy)]
pub struct ResultBudget {
    model_bytes: usize,
    event_bytes: usize,
}

impl ResultBudget {
    /// # Errors
    /// Returns an error if either budget cannot fit its truncation marker.
    pub fn new(model_bytes: usize, event_bytes: usize) -> Result<Self, CatalogError> {
        if model_bytes < TRUNCATED.len() || event_bytes < 2 + json_string_bytes(TRUNCATED) {
            return Err(CatalogError::Budget);
        }
        Ok(Self {
            model_bytes,
            event_bytes,
        })
    }

    #[must_use]
    pub fn model_bytes(self) -> usize {
        self.model_bytes
    }

    #[must_use]
    pub fn model_text(self, value: &str) -> String {
        truncate(value, self.model_bytes, char::len_utf8)
    }

    #[must_use]
    pub fn event_text(self, value: &str) -> String {
        truncate(value, self.event_bytes - 2, json_char_bytes)
    }
}

fn json_char_bytes(c: char) -> usize {
    match c {
        '\u{0008}' | '\t' | '\n' | '\u{000c}' | '\r' | '"' | '\\' => 2,
        '\u{0000}'..='\u{001f}' => 6,
        _ => c.len_utf8(),
    }
}

fn json_string_bytes(value: &str) -> usize {
    value.chars().map(json_char_bytes).sum()
}

fn truncate(value: &str, limit: usize, width: fn(char) -> usize) -> String {
    let mut remaining = limit;
    let mut prefix = 0;
    let marker = TRUNCATED.chars().map(width).sum::<usize>();
    for (index, c) in value.char_indices() {
        let Some(bytes) = remaining.checked_sub(width(c)) else {
            return format!("{}{TRUNCATED}", &value[..prefix]);
        };
        remaining = bytes;
        if remaining >= marker {
            prefix = index + c.len_utf8();
        }
    }
    value.to_owned()
}

#[must_use]
pub fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 64
        && bytes.next().is_some_and(|c| c.is_ascii_lowercase())
        && bytes.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

pub struct Definition {
    remote: Option<Box<mcp::discovery::Target>>,
    tool: Tool,
    validator: jsonschema::Validator,
    mutates: bool,
    budget: ResultBudget,
}

impl Definition {
    /// # Errors
    /// Returns an error for an invalid name, blank description, or invalid object schema.
    pub fn new(
        name: String,
        description: String,
        input_schema: Map<String, Value>,
        mutates: bool,
        budget: ResultBudget,
    ) -> Result<Self, CatalogError> {
        if !valid_name(&name) {
            return Err(CatalogError::Name);
        }
        if description.trim().is_empty() {
            return Err(CatalogError::Description);
        }
        if input_schema.get("type").and_then(Value::as_str) != Some("object") {
            return Err(CatalogError::Schema);
        }
        let validator = jsonschema::validator_for(&Value::Object(input_schema.clone()))
            .map_err(|_| CatalogError::Schema)?;
        Ok(Self {
            tool: Tool::new(name, description, Arc::new(input_schema)),
            remote: None,
            validator,
            mutates,
            budget,
        })
    }

    #[must_use]
    pub fn remote(&self) -> Option<&mcp::discovery::Target> {
        self.remote.as_deref()
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.tool.name
    }

    #[must_use]
    pub fn accepts(&self, input: &Value) -> bool {
        self.validator.is_valid(input)
    }

    #[must_use]
    pub fn mutates(&self) -> bool {
        self.mutates
    }

    #[must_use]
    pub fn budget(&self) -> ResultBudget {
        self.budget
    }
}

#[derive(Default)]
pub struct Catalog(BTreeMap<String, Definition>);

impl Catalog {
    pub fn into_definitions(self) -> impl Iterator<Item = Definition> {
        self.0.into_values()
    }
    /// # Errors
    /// Returns an error if two definitions have the same name.
    pub fn new(definitions: impl IntoIterator<Item = Definition>) -> Result<Self, CatalogError> {
        let mut catalog = BTreeMap::new();
        for definition in definitions {
            let name = definition.tool.name.to_string();
            if catalog.insert(name, definition).is_some() {
                return Err(CatalogError::Duplicate);
            }
        }
        Ok(Self(catalog))
    }

    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Definition> {
        self.0.get(name)
    }

    #[must_use]
    pub fn provider_tools(&self) -> Vec<Tool> {
        self.0
            .values()
            .filter(|definition| definition.remote.is_none())
            .map(|definition| definition.tool.clone())
            .collect()
    }

    pub fn deferred(&self) -> impl Iterator<Item = (&Definition, &mcp::discovery::Target)> {
        self.0
            .values()
            .filter_map(|definition| Some((definition, definition.remote()?)))
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct ToolImage {
    pub data: String,
    pub mime_type: String,
}

impl fmt::Debug for ToolImage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolImage")
            .field("mime_type", &self.mime_type)
            .field("base64_len", &self.data.len())
            .finish_non_exhaustive()
    }
}

pub struct ToolOutput {
    pub model: String,
    /// A summary the tool explicitly approved for disclosure. Defaults to masking.
    pub public_summary: Option<String>,
    /// Validated raster images returned alongside `model` text for vision-capable models.
    pub images: Vec<ToolImage>,
}

impl ToolOutput {
    #[must_use]
    pub fn text(model: String, public_summary: Option<String>) -> Self {
        Self {
            model,
            public_summary,
            images: Vec::new(),
        }
    }
}

pub enum DispatchOutcome {
    Succeeded(ToolOutput),
    Failed(ToolOutput),
    InvalidOutput,
    Rejected,
    RejectedWithMessage(String),
    Uncertain,
    /// The call became an external server's task; its result comes once the task finishes.
    Parked(Box<ParkedCall>),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JoinMode {
    Any,
    #[default]
    All,
}

/// A tool call whose result will arrive on a later claim.
pub enum ParkedCall {
    Member(bool),
    Children {
        group_id: uuid::Uuid,
        mode: JoinMode,
    },
    Workflow {
        snapshot: uuid::Uuid,
        index: i32,
        digest: String,
        input: Value,
    },
    /// A validated native request. The public event is committed with the park.
    Box(Value),
    Task(RemoteTask),
    Input(InputWait),
}
pub enum InputWait {
    Questions(Vec<patina_contracts::v1::Question>),
    Write {
        server: Option<(uuid::Uuid, [u8; 32])>,
        name: String,
        arguments: [u8; 32],
        catalog_arguments: Option<Value>,
        summary: String,
    },
    Elicitation {
        server: uuid::Uuid,
        grant: Option<i32>,
        definition: [u8; 32],
        round: i16,
        asked: mcp::InputRequired,
        operation: Option<uuid::Uuid>,
    },
}
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "continuation", rename_all = "snake_case")]
pub enum InputResult {
    Questions {
        answers: Vec<Value>,
    },
    Write {
        input: uuid::Uuid,
        operation: uuid::Uuid,
        approved: bool,
    },
    Elicitation {
        server: uuid::Uuid,
        grant: Option<i32>,
        definition: [u8; 32],
        round: i16,
        state: Option<String>,
        answers: std::collections::BTreeMap<String, mcp::ElicitationAnswer>,
    },
}
pub struct RemoteTask {
    pub server_id: uuid::Uuid,
    pub server_url: String,
    pub operation_id: Option<uuid::Uuid>,
    /// The connection grant the call ran on; the task is only polled with that grant.
    pub grant_generation: Option<i32>,
    pub task_id: zeroize::Zeroizing<String>,
    pub ttl: Option<std::time::Duration>,
    pub created_at: String,
    pub poll_after: std::time::Duration,
}

impl DispatchOutcome {
    #[must_use]
    pub fn outcome(&self) -> ToolOutcome {
        match self {
            Self::Succeeded(_) => ToolOutcome::Succeeded,
            Self::Failed(_) | Self::InvalidOutput => ToolOutcome::Failed,
            Self::Rejected | Self::RejectedWithMessage(_) => ToolOutcome::Rejected,
            Self::Uncertain | Self::Parked(_) => ToolOutcome::Uncertain,
        }
    }
}

pub trait Dispatcher: Sync {
    fn needs_box(&self, _name: &str, _input: &Value) -> bool {
        false
    }

    /// Recheck permission for this invocation before any operation is sent.
    fn permits(&self, name: &str, input: &Value) -> bool;

    /// Smallest useful result budget for tools that can page to fit the model context.
    fn min_output_bytes(&self) -> Option<usize> {
        None
    }

    /// Content the tools' sources attached to the run, added to its first user turn.
    fn attached(&self) -> Option<String> {
        None
    }

    fn unavailable_servers(&self) -> BTreeMap<String, &'static str> {
        BTreeMap::new()
    }

    fn skill_listing(&self) -> Option<String> {
        None
    }

    /// Call `mark_sent` immediately before sending, and observe cancellation while
    /// awaiting the outcome. Return
    /// `Rejected` if nothing was sent, or `Uncertain` if a sent operation cannot be resolved.
    fn dispatch(
        &self,
        name: &str,
        input: &Value,
        context: &DispatchContext<'_>,
    ) -> impl Future<Output = DispatchOutcome> + Send;

    /// The result of a call that parked on a task, from what the task produced.
    fn resume(
        &self,
        name: &str,
        input: &Value,
        outcome: &str,
        operation: Option<uuid::Uuid>,
        context: &DispatchContext<'_>,
    ) -> impl Future<Output = DispatchOutcome> + Send {
        let _ = (name, input, outcome, operation, context);
        std::future::ready(DispatchOutcome::Rejected)
    }
}

pub struct DispatchContext<'a> {
    cancellation: &'a CancellationToken,
    output_limit: usize,
    workflow_schema: Option<&'a Map<String, Value>>,
    sent: AtomicBool,
    send_marker: Option<&'a AtomicBool>,
    tool_call_id: Option<uuid::Uuid>,
    model_call_path: Option<&'a str>,
}

impl<'a> DispatchContext<'a> {
    #[must_use]
    pub fn new(cancellation: &'a CancellationToken) -> Self {
        Self {
            cancellation,
            output_limit: usize::MAX,
            workflow_schema: None,
            sent: AtomicBool::new(false),
            send_marker: None,
            tool_call_id: None,
            model_call_path: None,
        }
    }

    #[must_use]
    pub fn with_output_limit(mut self, limit: usize) -> Self {
        self.output_limit = limit;
        self
    }

    /// A direct workflow consumes the complete result without model presentation.
    #[must_use]
    pub fn with_workflow_output(mut self, limit: usize, schema: &'a Map<String, Value>) -> Self {
        self.output_limit = limit;
        self.workflow_schema = Some(schema);
        self
    }

    #[must_use]
    pub fn workflow_schema(&self) -> Option<&Map<String, Value>> {
        self.workflow_schema
    }

    /// Marks a send in shared state that outlives this dispatch.
    #[must_use]
    pub fn with_send_marker(mut self, marker: &'a AtomicBool) -> Self {
        self.send_marker = Some(marker);
        self
    }

    #[must_use]
    pub fn output_limit(&self) -> usize {
        self.output_limit
    }

    #[must_use]
    pub fn with_tool_call_id(mut self, id: uuid::Uuid) -> Self {
        self.tool_call_id = Some(id);
        self
    }

    #[must_use]
    pub fn tool_call_id(&self) -> Option<uuid::Uuid> {
        self.tool_call_id
    }

    #[must_use]
    pub fn with_model_call_path(mut self, path: &'a str) -> Self {
        self.model_call_path = Some(path);
        self
    }

    #[must_use]
    pub fn model_call_path(&self) -> Option<&str> {
        self.model_call_path
    }

    #[must_use]
    pub fn cancellation(&self) -> &CancellationToken {
        self.cancellation
    }

    #[must_use]
    pub fn mark_sent(&self) -> bool {
        if self.cancellation.is_cancelled() || self.sent.swap(true, Ordering::Relaxed) {
            return false;
        }
        if let Some(marker) = self.send_marker {
            marker.store(true, Ordering::Release);
        }
        true
    }

    #[must_use]
    pub fn was_sent(&self) -> bool {
        self.sent.load(Ordering::Relaxed)
    }
}

pub struct NoTools;

impl Dispatcher for NoTools {
    fn permits(&self, _: &str, _: &Value) -> bool {
        false
    }

    fn dispatch(
        &self,
        _: &str,
        _: &Value,
        _: &DispatchContext<'_>,
    ) -> impl Future<Output = DispatchOutcome> + Send {
        std::future::ready(DispatchOutcome::Rejected)
    }
}

#[cfg(test)]
mod tests;
