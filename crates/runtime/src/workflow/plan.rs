//! An owner replaces only unstarted stages. Admission and catalog pins live outside the grammar.

use std::collections::{BTreeMap, BTreeSet};

use patina_contracts::{
    RunStatus,
    v1::{
        AgentDefinition, AgentSelector, ChildAgent, InvalidWorkflow, WorkflowAgentNode,
        WorkflowDefinition, WorkflowNode, WorkflowOnFailure, WorkflowTemplatePart,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::Map;
use thiserror::Error;

use super::{canonical_digest, validate_workflow_definition};

#[cfg(test)]
mod tests;

pub const MAX_STAGES: usize = 8;
pub const MAX_TASKS_PER_STAGE: usize = 8;
// Match the delegate and children tools without a runtime dependency on tools.
pub const TASK_BYTES: usize = 8192;
pub const TOTAL_TASK_BYTES: usize = 32_768;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Plan {
    pub format_version: u8,
    pub stages: Vec<Stage>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Stage {
    pub id: String,
    pub tasks: Vec<Task>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub id: String,
    pub agent: String,
    pub task: String,
}

#[derive(Debug, Error)]
pub enum PlanError {
    #[error("unsupported plan format version {0}")]
    FormatVersion(u8),
    #[error("a plan has at most {MAX_STAGES} stages")]
    StageCount,
    #[error("stage {0} needs 1 to {MAX_TASKS_PER_STAGE} tasks")]
    TaskCount(String),
    #[error("invalid plan id")]
    InvalidId,
    #[error("duplicate plan id {0}")]
    DuplicateId(String),
    #[error("retired plan id {0}")]
    RetiredId(String),
    #[error("plan id {0} changed between stage and task")]
    ChangedKind(String),
    #[error("invalid agent name for task {0}")]
    InvalidAgent(String),
    #[error("task {0} needs nonblank text without NUL, up to {TASK_BYTES} UTF-8 bytes")]
    InvalidText(String),
    #[error("combined task text exceeds {TOTAL_TASK_BYTES} UTF-8 bytes")]
    TotalBytes,
    #[error("admitted tasks must cover a contiguous prefix of whole stages")]
    InvalidPrefix,
    #[error("id {0} belongs to an admitted stage")]
    FrozenId(String),
    #[error("no matching catalog target for task {0}")]
    MissingTarget(String),
    #[error(transparent)]
    Workflow(#[from] InvalidWorkflow),
    #[error(transparent)]
    Digest(#[from] serde_json::Error),
}

#[derive(Debug)]
pub struct EffectivePlan {
    definition: Plan,
    started: usize,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Requirements {
    pub children: usize,
    pub descendants: usize,
    pub depth: usize,
    /// Widest queued group, independent of available execution slots.
    pub max_parallel: usize,
    pub stages: usize,
}

pub(super) fn valid_id(id: &str) -> bool {
    id.len() <= 48
        && id.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn check_id<'a>(
    id: &'a str,
    seen: &mut BTreeSet<&'a str>,
    retired: &BTreeSet<String>,
) -> Result<(), PlanError> {
    if !valid_id(id) {
        return Err(PlanError::InvalidId);
    }
    if retired.contains(id) {
        return Err(PlanError::RetiredId(id.into()));
    }
    if !seen.insert(id) {
        return Err(PlanError::DuplicateId(id.into()));
    }
    Ok(())
}

impl Plan {
    pub fn validate(self, retired: &BTreeSet<String>) -> Result<EffectivePlan, PlanError> {
        if self.format_version != 1 {
            return Err(PlanError::FormatVersion(self.format_version));
        }
        if self.stages.len() > MAX_STAGES {
            return Err(PlanError::StageCount);
        }
        let mut seen = BTreeSet::new();
        let mut remaining = TOTAL_TASK_BYTES;
        for stage in &self.stages {
            check_id(&stage.id, &mut seen, retired)?;
            if !(1..=MAX_TASKS_PER_STAGE).contains(&stage.tasks.len()) {
                return Err(PlanError::TaskCount(stage.id.clone()));
            }
            for task in &stage.tasks {
                check_id(&task.id, &mut seen, retired)?;
                if !(1..=64).contains(&task.agent.len())
                    || !task
                        .agent
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
                {
                    return Err(PlanError::InvalidAgent(task.id.clone()));
                }
                if task.task.len() > TASK_BYTES
                    || task.task.contains('\0')
                    || task.task.trim().is_empty()
                {
                    return Err(PlanError::InvalidText(task.id.clone()));
                }
                remaining = remaining
                    .checked_sub(task.task.len())
                    .ok_or(PlanError::TotalBytes)?;
            }
        }
        Ok(EffectivePlan {
            definition: self,
            started: 0,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Position {
    Ready(String),
    Waiting(String),
    NeedsAttention(String),
    Complete,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Progress {
    pub started_stages: usize,
    pub position: Position,
}

impl EffectivePlan {
    /// A queued or waiting task already owns an attempt. Collection is independent
    /// of readiness, so even uncollected terminal results settle their stage.
    pub fn reconcile(
        &mut self,
        attempts: &BTreeMap<String, RunStatus>,
    ) -> Result<Progress, PlanError> {
        let mut started_stages = 0;
        let mut seen = 0;
        let mut position = Position::Complete;
        for stage in &self.definition.stages {
            if !matches!(position, Position::Complete) {
                break;
            }
            if !attempts.contains_key(&stage.tasks[0].id) {
                position = Position::Ready(stage.id.clone());
                break;
            }
            started_stages += 1;
            for task in &stage.tasks {
                seen += 1;
                match attempts.get(&task.id).ok_or(PlanError::InvalidPrefix)? {
                    RunStatus::NeedsAttention => {
                        position = Position::NeedsAttention(stage.id.clone());
                    }
                    RunStatus::Queued | RunStatus::Running | RunStatus::Waiting => {
                        if !matches!(position, Position::NeedsAttention(_)) {
                            position = Position::Waiting(stage.id.clone());
                        }
                    }
                    RunStatus::Succeeded | RunStatus::Failed | RunStatus::Cancelled => {}
                }
            }
        }
        if seen != attempts.len() || started_stages < self.started {
            return Err(PlanError::InvalidPrefix);
        }
        self.started = started_stages;
        Ok(Progress {
            started_stages,
            position,
        })
    }

    #[must_use]
    pub fn definition(&self) -> &Plan {
        &self.definition
    }

    #[must_use]
    pub fn remaining(&self) -> &[Stage] {
        &self.definition.stages[self.started..]
    }

    /// The caller supplies every admitted task, including terminal ones. A split admits
    /// a whole stage, so a partial stage or a gap cannot describe a valid history.
    pub fn amend(
        &self,
        frozen: &BTreeSet<String>,
        mut remainder: Plan,
        retired: &BTreeSet<String>,
    ) -> Result<Self, PlanError> {
        let stages = &self.definition.stages;
        let mut started = 0;
        let mut admitted = 0;
        for stage in stages {
            if !stage.tasks.iter().all(|task| frozen.contains(&task.id)) {
                break;
            }
            started += 1;
            admitted += stage.tasks.len();
        }
        if admitted != frozen.len() || started < self.started {
            return Err(PlanError::InvalidPrefix);
        }
        if remainder.stages.len() > MAX_STAGES - started {
            return Err(PlanError::StageCount);
        }
        let (prefix, unstarted) = stages.split_at(started);
        remainder.stages.splice(..0, prefix.iter().cloned());
        let mut effective = remainder.validate(retired).map_err(|error| match error {
            PlanError::DuplicateId(id)
                if frozen.contains(&id) || prefix.iter().any(|s| s.id == id) =>
            {
                PlanError::FrozenId(id)
            }
            other => other,
        })?;
        effective.started = started;
        for stage in effective.remaining() {
            if unstarted
                .iter()
                .flat_map(|s| &s.tasks)
                .any(|t| t.id == stage.id)
            {
                return Err(PlanError::ChangedKind(stage.id.clone()));
            }
            for task in &stage.tasks {
                if unstarted.iter().any(|s| s.id == task.id) {
                    return Err(PlanError::ChangedKind(task.id.clone()));
                }
            }
        }
        Ok(effective)
    }

    #[must_use]
    pub fn requirements(&self) -> Requirements {
        let future = self.remaining();
        let children = future.iter().map(|stage| stage.tasks.len()).sum();
        Requirements {
            children,
            descendants: children,
            depth: usize::from(!future.is_empty()),
            max_parallel: future
                .iter()
                .map(|stage| stage.tasks.len())
                .max()
                .unwrap_or_default(),
            stages: future.len(),
        }
    }

    pub fn digest(&self) -> Result<String, PlanError> {
        Ok(canonical_digest("patina/plan/v1", &self.definition)?)
    }

    /// Supply the pinned catalog entry and its expanded definition by task id.
    /// Already admitted tasks need their original pins even if a name now resolves differently.
    /// Match outcomes by task id because the generated sequence id can change on a name collision.
    pub fn compile<'a>(
        &self,
        mut resolve: impl FnMut(&Task) -> Option<(&'a ChildAgent, AgentDefinition)>,
    ) -> Result<Option<WorkflowDefinition>, PlanError> {
        if self.definition.stages.is_empty() {
            // Empty sequences are invalid workflows.
            return Ok(None);
        }
        let mut steps = Vec::with_capacity(self.definition.stages.len());
        for stage in &self.definition.stages {
            let mut branches = Vec::with_capacity(stage.tasks.len());
            for task in &stage.tasks {
                let (_, definition) = resolve(task)
                    .filter(|(entry, _)| entry.name == task.agent)
                    .ok_or_else(|| PlanError::MissingTarget(task.id.clone()))?;
                branches.push(WorkflowNode::Agent(Box::new(WorkflowAgentNode {
                    id: task.id.clone(),
                    agent: AgentSelector::Inline {
                        definition: Box::new(definition),
                    },
                    prompt: vec![WorkflowTemplatePart::Text(task.task.clone())],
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
                id: stage.id.clone(),
                branches,
            });
        }
        let mut id = String::from("plan");
        let mut suffix = 0;
        while self
            .definition
            .stages
            .iter()
            .any(|s| s.id == id || s.tasks.iter().any(|t| t.id == id))
        {
            suffix += 1;
            id = format!("plan{suffix}");
        }
        let workflow = WorkflowDefinition {
            format_version: 1,
            input_schema: Map::new(),
            output_schema: Map::new(),
            limits: None,
            root: WorkflowNode::Sequence { id, steps },
        };
        validate_workflow_definition(&workflow)?;
        Ok(Some(workflow))
    }
}
