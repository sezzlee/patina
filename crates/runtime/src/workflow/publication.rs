//! Publication rebuilds a catalog workflow from verified pins and replacement prompts.
//! The caller verifies the successful revision, owner, tasks and absence of uncertainty.

use std::collections::{BTreeMap, BTreeSet};

use patina_contracts::v1::{
    AgentSelector, ChildAgent, DefinitionIdentity, MAX_WORKFLOW_DEFINITION_BYTES, PositiveInt,
    WorkflowAgentNode, WorkflowDefinition, WorkflowExpression, WorkflowLimits, WorkflowNode,
    WorkflowOnFailure, WorkflowPathSegment, WorkflowTemplatePart,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use thiserror::Error;
use uuid::Uuid;

use super::{
    MAX_PROMPT_UTF16,
    plan::{EffectivePlan, Plan, Stage, Task, valid_id},
    validate_workflow_definition,
};

#[cfg(test)]
mod tests;

const MAX_PARTS: usize = 64;

/// The reader looks up the exact admitted binding by stable task id, including frozen tasks.
pub struct TaskBinding<'a> {
    pub admitted: &'a DefinitionIdentity,
    pub catalog: &'a ChildAgent,
    pub catalog_digest: &'a str,
}

pub struct AgentPin {
    pub id: Uuid,
    pub version: PositiveInt,
    pub digest: String,
}

/// Stage and branch order are significant. No source names, prompts or execution records survive.
pub struct SuccessfulPlanProjection {
    stages: Vec<Vec<AgentPin>>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationMapping {
    pub parameters: Vec<String>,
    pub templates: Vec<TaskTemplate>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskTemplate {
    pub slot: String,
    pub parts: Vec<TemplatePart>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum TemplatePart {
    Text {
        text: String,
        #[serde(default)]
        application_authored: bool,
    },
    Input {
        name: String,
    },
    Result {
        slot: String,
    },
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PublicationError {
    #[error("unsupported plan format")]
    UnsupportedFormat,
    #[error("an empty plan cannot be published")]
    EmptyPlan,
    #[error("missing or inconsistent catalog binding for {0}")]
    InvalidBinding(String),
    #[error("agent definition digest differs for {0}")]
    DigestMismatch(String),
    #[error("missing template for {0}")]
    UnmappedTask(String),
    #[error("unknown template slot")]
    UnknownSlot,
    #[error("duplicate template for {0}")]
    DuplicateTemplate(String),
    #[error("invalid or duplicate parameter declaration")]
    InvalidParameter,
    #[error("unused parameter declaration")]
    UnusedParameter,
    #[error("undeclared parameter in {0}")]
    UnknownParameter(String),
    #[error("unknown result in {0}")]
    UnknownResult(String),
    #[error("result reference in {0} must target an earlier stage")]
    ResultNotEarlier(String),
    #[error("text in {0} must be marked as newly authored by the application")]
    HistoricalText(String),
    #[error("empty text or NUL in {0}")]
    InvalidText(String),
    #[error("{0} needs an input or earlier result")]
    StaticTemplate(String),
    #[error("publication exceeds template, schema or workflow bounds")]
    BoundsExceeded,
    #[error("generated workflow is invalid")]
    InvalidWorkflow,
}

impl SuccessfulPlanProjection {
    /// Supply the complete, validated effective revision after checking eligibility.
    pub fn from_verified<'a>(
        plan: &EffectivePlan,
        mut binding: impl FnMut(&str) -> Option<TaskBinding<'a>>,
    ) -> Result<Self, PublicationError> {
        let Plan {
            format_version,
            stages,
        } = plan.definition();
        if *format_version != 1 {
            return Err(PublicationError::UnsupportedFormat);
        }
        if stages.is_empty() {
            return Err(PublicationError::EmptyPlan);
        }
        let mut projected = Vec::with_capacity(stages.len());
        // Destructure exhaustively so extensions to the grammar require a publication decision.
        for (i, Stage { id: _, tasks }) in stages.iter().enumerate() {
            let mut pins = Vec::with_capacity(tasks.len());
            for (j, Task { id, agent, task: _ }) in tasks.iter().enumerate() {
                let invalid = || PublicationError::InvalidBinding(slot(i, j));
                let target = binding(id).ok_or_else(invalid)?;
                let DefinitionIdentity::Catalog {
                    id,
                    version,
                    digest,
                } = target.admitted
                else {
                    return Err(invalid());
                };
                if target.catalog.name != *agent
                    || target.catalog.id != *id
                    || i32::try_from(target.catalog.version.get()) != Ok(*version)
                {
                    return Err(invalid());
                }
                if digest != target.catalog_digest || !valid_digest(digest) {
                    return Err(PublicationError::DigestMismatch(slot(i, j)));
                }
                pins.push(AgentPin {
                    id: *id,
                    version: target.catalog.version,
                    digest: digest.clone(),
                });
            }
            projected.push(pins);
        }
        Ok(Self { stages: projected })
    }

    /// Preview and compilation use the same positional names.
    pub fn slots(&self) -> impl Iterator<Item = (String, &AgentPin)> {
        self.stages.iter().enumerate().flat_map(|(i, stage)| {
            stage
                .iter()
                .enumerate()
                .map(move |(j, pin)| (slot(i, j), pin))
        })
    }

    pub fn compile(
        &self,
        mapping: &PublicationMapping,
    ) -> Result<WorkflowDefinition, PublicationError> {
        let mut slots = BTreeMap::new();
        for (i, stage) in self.stages.iter().enumerate() {
            for j in 0..stage.len() {
                slots.insert(slot(i, j), (i, j));
            }
        }
        let mut templates = BTreeMap::new();
        let mut text_bytes = MAX_WORKFLOW_DEFINITION_BYTES;
        for template in &mapping.templates {
            let Some((name, _)) = slots.get_key_value(&template.slot) else {
                return Err(PublicationError::UnknownSlot);
            };
            if templates.insert(name, template).is_some() {
                return Err(PublicationError::DuplicateTemplate(name.clone()));
            }
            if template.parts.len() > MAX_PARTS {
                return Err(PublicationError::BoundsExceeded);
            }
            // Bound copies before the validator measures the complete escaped definition.
            for part in &template.parts {
                if let TemplatePart::Text { text, .. } = part {
                    text_bytes = text_bytes
                        .checked_sub(text.len())
                        .ok_or(PublicationError::BoundsExceeded)?;
                }
            }
        }

        if mapping.parameters.len() > slots.len() * MAX_PARTS {
            return Err(PublicationError::BoundsExceeded);
        }
        let mut parameters = BTreeSet::new();
        for name in &mapping.parameters {
            if !valid_id(name) || !parameters.insert(name.as_str()) {
                return Err(PublicationError::InvalidParameter);
            }
        }
        let mut used = BTreeSet::new();
        let mut steps = Vec::with_capacity(self.stages.len());
        for (i, stage) in self.stages.iter().enumerate() {
            let mut branches = Vec::with_capacity(stage.len());
            for (j, pin) in stage.iter().enumerate() {
                let id = slot(i, j);
                let template = templates
                    .get(&id)
                    .ok_or_else(|| PublicationError::UnmappedTask(id.clone()))?;
                let prompt = template.compile(i, &slots, &parameters, &mut used)?;
                branches.push(WorkflowNode::Agent(Box::new(WorkflowAgentNode {
                    id,
                    agent: AgentSelector::Catalog {
                        id: pin.id,
                        version: pin.version,
                    },
                    prompt,
                    output_schema: None,
                    limits: None,
                    gateway: false,
                    label: None,
                    phase: None,
                    retry: None,
                    catch: Vec::new(),
                    on_failure: WorkflowOnFailure::Fail,
                })));
            }
            steps.push(WorkflowNode::Parallel {
                id: stage_id(i),
                branches,
            });
        }
        if used != parameters {
            return Err(PublicationError::UnusedParameter);
        }
        let width = self.stages.last().ok_or(PublicationError::EmptyPlan)?.len();
        let definition = WorkflowDefinition {
            format_version: 1,
            input_schema: input_schema(&parameters),
            output_schema: Map::from_iter([
                ("type".into(), json!("array")),
                ("minItems".into(), json!(width)),
                ("maxItems".into(), json!(width)),
                ("items".into(), json!({})),
            ]),
            limits: Some(WorkflowLimits {
                max_attempts: 1,
                max_invocations: slots.len(),
                max_parallel: self.stages.iter().map(Vec::len).max().unwrap_or_default(),
            }),
            root: WorkflowNode::Sequence {
                id: "main".into(),
                steps,
            },
        };
        validate_workflow_definition(&definition).map_err(|issue| match issue.path.as_str() {
            "" | "/inputSchema" => PublicationError::BoundsExceeded,
            _ => PublicationError::InvalidWorkflow,
        })?;
        Ok(definition)
    }
}

fn valid_digest(digest: &str) -> bool {
    digest.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

fn slot(stage: usize, branch: usize) -> String {
    format!("task_{}_{}", stage + 1, branch + 1)
}

fn stage_id(stage: usize) -> String {
    format!("stage_{}", stage + 1)
}

fn input_schema(parameters: &BTreeSet<&str>) -> Map<String, Value> {
    let properties = parameters
        .iter()
        .map(|&name| (name.to_owned(), json!({"type":"string", "minLength":1})))
        .collect();
    Map::from_iter([
        ("type".into(), json!("object")),
        ("properties".into(), Value::Object(properties)),
        ("required".into(), json!(parameters)),
        ("additionalProperties".into(), json!(false)),
    ])
}

impl TaskTemplate {
    fn compile<'a>(
        &'a self,
        stage: usize,
        slots: &BTreeMap<String, (usize, usize)>,
        parameters: &BTreeSet<&str>,
        used: &mut BTreeSet<&'a str>,
    ) -> Result<Vec<WorkflowTemplatePart>, PublicationError> {
        let mut prompt = Vec::with_capacity(self.parts.len());
        let mut dynamic = false;
        let mut minimum = 0;
        for part in &self.parts {
            let expression = match part {
                TemplatePart::Text {
                    text,
                    application_authored,
                } => {
                    if !application_authored {
                        return Err(PublicationError::HistoricalText(self.slot.clone()));
                    }
                    if text.is_empty() || text.contains('\0') {
                        return Err(PublicationError::InvalidText(self.slot.clone()));
                    }
                    minimum += text.encode_utf16().count();
                    prompt.push(WorkflowTemplatePart::Text(text.clone()));
                    continue;
                }
                TemplatePart::Input { name } => {
                    if !parameters.contains(name.as_str()) {
                        return Err(PublicationError::UnknownParameter(self.slot.clone()));
                    }
                    used.insert(name);
                    minimum += 1;
                    WorkflowExpression::Input {
                        path: vec![WorkflowPathSegment::Name(name.clone())],
                    }
                }
                TemplatePart::Result { slot } => {
                    let &(earlier, branch) = slots
                        .get(slot)
                        .ok_or_else(|| PublicationError::UnknownResult(self.slot.clone()))?;
                    if earlier >= stage {
                        return Err(PublicationError::ResultNotEarlier(self.slot.clone()));
                    }
                    // Only the completed parallel node is in scope. Its array follows branch order.
                    WorkflowExpression::Step {
                        id: stage_id(earlier),
                        path: vec![WorkflowPathSegment::Index(branch)],
                    }
                }
            };
            dynamic = true;
            prompt.push(WorkflowTemplatePart::Expression(expression));
        }
        if !dynamic {
            return Err(PublicationError::StaticTemplate(self.slot.clone()));
        }
        if minimum > MAX_PROMPT_UTF16 {
            return Err(PublicationError::BoundsExceeded);
        }
        Ok(prompt)
    }
}
