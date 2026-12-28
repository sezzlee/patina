use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;

use super::{ExecutionPolicy, FencedGrant, RunLimits, present, timestamp};

mod responses;
mod validation;
pub use responses::*;
pub use validation::{validate_workflow_input, validate_workflow_output_schema};

#[cfg(test)]
mod tests;

pub const MAX_WORKFLOW_NODES: usize = 256;
pub const MAX_WORKFLOW_DEPTH: usize = 16;
pub const MAX_WORKFLOW_DEFINITION_BYTES: usize = 256 * 1024;
pub const MAX_WORKFLOW_INPUT_BYTES: usize = 256 * 1024;
pub const MAX_WORKFLOW_INVOCATIONS: usize = 1_000;
pub const MAX_WORKFLOW_PARALLEL: usize = 64;
pub const MAX_WORKFLOW_MAP_ITEMS: usize = 1_000;
pub const MAX_WORKFLOW_ATTEMPTS: usize = 5;
pub const MAX_WORKFLOW_ROUNDS: usize = 20;
pub const MAX_WORKFLOW_LABEL_LENGTH: usize = 120;
pub const MAX_WORKFLOW_PATH_LENGTH: usize = 1_024;
pub const MAX_WORKFLOW_EVALUATION_COST: usize = 32 * 1024 * 1024;
pub const MAX_WORKFLOW_RESULT_WEIGHT: usize = 8 * 1024 * 1024;
pub const MAX_WORKFLOW_INVOCATION_OUTPUT_BYTES: usize = MAX_WORKFLOW_RESULT_WEIGHT;

#[derive(Debug, Error, PartialEq, Eq)]
#[error("{path}: {reason}")]
pub struct InvalidWorkflow {
    pub path: String,
    pub reason: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubmitWorkflowRequest {
    /// Attribution only. Never selects execution behaviour.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, pattern = "^[a-z0-9._-]{1,64}$")
    )]
    pub experiment_variant_id: Option<String>,
    pub definition: super::WorkflowSelector,
    #[serde(default)]
    pub input: Value,
    pub limits: WorkflowLimits,
    /// Optional narrowing of the shared workflow root on root-ledger-v2.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub resource_limits: Option<super::ResourceLimits>,
    /// Initial deadline. Time waiting for human input extends it, counting overlapping waits once.
    #[serde(deserialize_with = "timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub deadline_at: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub policy: Option<ExecutionPolicy>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub gateway_scope_id: Option<uuid::Uuid>,
    #[serde(default, deserialize_with = "present", skip_serializing)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub tool_gateway: Option<FencedGrant>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowLimits {
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 1000))]
    pub max_invocations: usize,
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 64))]
    pub max_parallel: usize,
    #[serde(default = "default_attempts")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 5, default = 2))]
    pub max_attempts: usize,
}

fn default_attempts() -> usize {
    2
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowDefinition {
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 1))]
    pub format_version: u8,
    pub input_schema: Map<String, Value>,
    pub output_schema: Map<String, Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub limits: Option<WorkflowLimits>,
    pub root: WorkflowNode,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowAgentNode {
    pub id: String,
    pub agent: super::AgentSelector,
    pub prompt: Vec<WorkflowTemplatePart>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub output_schema: Option<Map<String, Value>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub limits: Option<RunLimits>,
    /// Requires a per-user catalog and a profile with tools enabled.
    #[serde(default)]
    pub gateway: bool,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub label: Option<Vec<WorkflowTemplatePart>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, min_length = 1, max_length = 120)
    )]
    pub phase: Option<String>,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub retry: Option<super::WorkflowRetry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub catch: Vec<super::WorkflowCatch>,
    #[serde(default)]
    pub on_failure: WorkflowOnFailure,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkflowOnFailure {
    #[default]
    Fail,
    Null,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum WorkflowNode {
    Agent(Box<WorkflowAgentNode>),
    Tool(Box<super::WorkflowToolNode>),
    Value {
        id: String,
        value: WorkflowExpression,
    },
    Sequence {
        id: String,
        #[cfg_attr(feature = "openapi", schema(no_recursion))]
        steps: Vec<Self>,
    },
    Parallel {
        id: String,
        #[cfg_attr(feature = "openapi", schema(no_recursion))]
        branches: Vec<Self>,
    },
    Map {
        id: String,
        items: WorkflowExpression,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        key: Option<WorkflowExpression>,
        #[serde(rename = "maxItems")]
        max_items: usize,
        #[cfg_attr(feature = "openapi", schema(no_recursion))]
        body: Box<Self>,
    },
    Repeat {
        id: String,
        #[serde(rename = "maxRounds")]
        max_rounds: usize,
        until: WorkflowExpression,
        #[cfg_attr(feature = "openapi", schema(no_recursion))]
        body: Box<Self>,
    },
    If {
        id: String,
        condition: WorkflowExpression,
        #[cfg_attr(feature = "openapi", schema(no_recursion))]
        #[serde(rename = "whenTrue")]
        when_true: Box<Self>,
        #[serde(
            rename = "whenFalse",
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(feature = "openapi", schema(no_recursion, nullable = false))]
        when_false: Option<Box<Self>>,
    },
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowRetry {
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 5))]
    pub max_attempts: i32,
    #[cfg_attr(feature = "openapi", schema(maximum = 86400000))]
    pub initial_delay_ms: u32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 100))]
    pub backoff_rate: f64,
    #[cfg_attr(feature = "openapi", schema(maximum = 86400000))]
    pub max_delay_ms: u32,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct WorkflowCatch {
    #[cfg_attr(feature = "openapi", schema(min_items = 1))]
    pub codes: Vec<WorkflowFailureCode>,
    #[cfg_attr(feature = "openapi", schema(no_recursion))]
    pub then: Box<WorkflowNode>,
}

impl WorkflowNode {
    #[must_use]
    pub fn handlers(&self) -> &[WorkflowCatch] {
        match self {
            Self::Agent(a) => &a.catch,
            Self::Tool(t) => &t.catch,
            _ => &[],
        }
    }

    #[must_use]
    pub fn id(&self) -> &str {
        match self {
            Self::Agent(agent) => &agent.id,
            Self::Tool(tool) => &tool.id,
            Self::Value { id, .. }
            | Self::Sequence { id, .. }
            | Self::Parallel { id, .. }
            | Self::Map { id, .. }
            | Self::Repeat { id, .. }
            | Self::If { id, .. } => id,
        }
    }

    #[must_use]
    pub fn uses_gateway(&self) -> bool {
        match self {
            Self::Agent(agent) => {
                agent.gateway
                    || agent
                        .catch
                        .iter()
                        .any(|handler| handler.then.uses_gateway())
            }
            Self::Tool(_) => true,
            Self::Value { .. } => false,
            Self::Sequence { steps, .. }
            | Self::Parallel {
                branches: steps, ..
            } => steps.iter().any(Self::uses_gateway),
            Self::Map { body, .. } | Self::Repeat { body, .. } => body.uses_gateway(),
            Self::If {
                when_true,
                when_false,
                ..
            } => when_true.uses_gateway() || when_false.as_deref().is_some_and(Self::uses_gateway),
        }
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged)]
pub enum WorkflowTemplatePart {
    Text(String),
    Expression(WorkflowExpression),
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged)]
pub enum WorkflowPathSegment {
    Name(String),
    Index(usize),
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkflowComparison {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(no_recursion))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkflowExpression {
    Literal {
        value: Value,
    },
    Input {
        path: Vec<WorkflowPathSegment>,
    },
    Item {
        path: Vec<WorkflowPathSegment>,
    },
    Index {},
    Round {},
    Previous {
        path: Vec<WorkflowPathSegment>,
    },
    Step {
        id: String,
        path: Vec<WorkflowPathSegment>,
    },
    Failure {
        path: Vec<WorkflowPathSegment>,
    },
    StringConcat {
        of: Vec<Self>,
    },
    Coalesce {
        of: Vec<Self>,
    },
    Add {
        left: Box<Self>,
        right: Box<Self>,
    },
    Subtract {
        left: Box<Self>,
        right: Box<Self>,
    },
    Multiply {
        left: Box<Self>,
        right: Box<Self>,
    },
    Divide {
        left: Box<Self>,
        right: Box<Self>,
    },
    Compare {
        op: WorkflowComparison,
        left: Box<Self>,
        right: Box<Self>,
    },
    All {
        of: Vec<Self>,
    },
    Any {
        of: Vec<Self>,
    },
    Concat {
        of: Vec<Self>,
    },
    Not {
        of: Box<Self>,
    },
    Length {
        of: Box<Self>,
    },
    IsNull {
        of: Box<Self>,
    },
    Compact {
        of: Box<Self>,
    },
    Object {
        fields: BTreeMap<String, Self>,
    },
    Array {
        items: Vec<Self>,
    },
}

pub fn serialize_workflow_digest(
    request: &SubmitWorkflowRequest,
) -> Result<String, serde_json::Error> {
    let mut content = serde_json::to_value(request)?;
    content["toolGateway"] = request.tool_gateway.as_ref().map_or(Value::Null, |grant| {
        json!({
            "catalogDigest": grant.catalog_digest(), "productFence": grant.product_fence(), "grantGeneration": grant.grant_generation()
        })
    });
    content.sort_all_objects();
    serde_json::to_string(&content)
}

pub fn workflow_digest(request: &SubmitWorkflowRequest) -> Result<[u8; 32], serde_json::Error> {
    Ok(Sha256::digest(serialize_workflow_digest(request)?).into())
}
