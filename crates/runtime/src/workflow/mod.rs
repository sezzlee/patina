mod admission;
mod expression;
mod output;
pub mod plan;
pub mod publication;
mod validation;

#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use patina_contracts::v1::{
    AgentDefinition, AgentSelector, GatewayTarget, MAX_WORKFLOW_EVALUATION_COST,
    MAX_WORKFLOW_INVOCATIONS, MAX_WORKFLOW_LABEL_LENGTH, MAX_WORKFLOW_PATH_LENGTH,
    MAX_WORKFLOW_RESULT_WEIGHT, RunLimits, WorkflowDefinition, WorkflowFailure,
    WorkflowFailureCode as Code, WorkflowNode as Node, WorkflowOnFailure, WorkflowTemplatePart,
    validate_workflow_input,
};
use serde::Serialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

pub use admission::invocation_bound;
pub use output::{InvalidWorkflowOutput, read_workflow_invocation_output};
pub use validation::{validate_workflow_definition, workflow_issues};

pub enum WorkflowInvocationOutcome {
    Succeeded(Value),
    Failed,
    GatewayUnavailable,
    BudgetExhausted,
    LimitWaitExpired,
    ToolContractChanged,
    InvalidToolOutput,
    Uncertain,
}

pub enum WorkflowEvaluation<'a> {
    NeedsInvocations(Vec<WorkflowInvocationRequest<'a>>),
    Complete(Value),
    Failed(WorkflowFailure),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowInvocationRequest<'a> {
    pub path: String,
    pub node_id: &'a str,
    pub target: InvocationTarget<'a>,
    pub input: String,
    pub gateway: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry: Option<patina_contracts::v1::WorkflowRetry>,
    #[serde(skip)]
    pub routes_failure: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<&'a Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limits: Option<RunLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(
    tag = "kind",
    rename_all = "lowercase",
    rename_all_fields = "camelCase"
)]
pub enum InvocationTarget<'a> {
    Agent {
        definition: &'a AgentDefinition,
    },
    Tool {
        contract: &'a GatewayTarget,
        max_output_bytes: u64,
    },
}
pub use output::output_validator;

pub fn canonical_digest(domain: &str, body: &impl Serialize) -> Result<String, serde_json::Error> {
    use std::fmt::Write as _;
    let mut v = serde_json::to_value(body)?;
    v.sort_all_objects();
    let mut hash = Sha256::new();
    hash.update(domain.as_bytes());
    hash.update([0]);
    hash.update(serde_json::to_vec(&v)?);
    let mut s = String::from("sha256:");
    for b in hash.finalize() {
        let _ = write!(s, "{b:02x}");
    }
    Ok(s)
}
impl WorkflowInvocationRequest<'_> {
    pub fn digest(&self) -> Result<[u8; 32], serde_json::Error> {
        let mut content = serde_json::to_value(self)?;
        if let Value::Object(fields) = &mut content {
            for name in ["path", "nodeId", "label", "phase"] {
                fields.remove(name);
            }
        }
        content.sort_all_objects();
        Ok(Sha256::digest(serde_json::to_vec(&content)?).into())
    }
}

type EvaluationResult<T> = Result<T, WorkflowFailure>;
type Step = EvaluationResult<Option<Value>>;

const MAX_PROMPT_UTF16: usize = 200_000;

fn invalid(message: &str) -> WorkflowFailure {
    WorkflowFailure {
        code: Code::EvaluationError,
        message: message.into(),
        path: None,
    }
}

struct Budget(usize);

impl Budget {
    fn charge(&mut self, cost: usize) -> EvaluationResult<()> {
        self.0 = self
            .0
            .checked_sub(cost)
            .ok_or_else(|| invalid("workflow exceeds the evaluation or result budget"))?;
        Ok(())
    }

    fn array(&mut self, len: usize) -> EvaluationResult<Vec<Value>> {
        self.charge(len.saturating_mul(size_of::<Value>()))?;
        Ok(Vec::with_capacity(len))
    }

    fn object_storage<'a>(
        &mut self,
        mut keys: impl ExactSizeIterator<Item = &'a str>,
    ) -> EvaluationResult<()> {
        let len = keys.len();
        if len != 0 {
            // Even a one-field BTreeMap allocates a full node. Allow for splits and links too.
            let slots = len.saturating_mul(3).saturating_add(12);
            self.charge(slots.saturating_mul(size_of::<(String, Value)>()))?;
        }
        keys.try_for_each(|key| self.charge(key.len()))
    }

    fn weigh(&mut self, value: &Value) -> EvaluationResult<()> {
        self.charge(size_of::<Value>())?;
        match value {
            Value::String(text) => self.charge(text.len()),
            Value::Array(items) => items.iter().try_for_each(|item| self.weigh(item)),
            Value::Object(fields) => {
                self.object_storage(fields.keys().map(String::as_str))?;
                fields.values().try_for_each(|field| self.weigh(field))
            }
            _ => Ok(()),
        }
    }

    fn copy(&mut self, value: &Value) -> EvaluationResult<Value> {
        self.weigh(value)?;
        Ok(value.clone())
    }

    fn render(
        &mut self,
        parts: &[WorkflowTemplatePart],
        scope: &Scope<'_>,
        label: bool,
    ) -> EvaluationResult<String> {
        let mut text = String::new();
        let mut length = 0;
        for part in parts {
            let rendered;
            let fragment = match part {
                WorkflowTemplatePart::Text(fragment) => fragment,
                WorkflowTemplatePart::Expression(expression) => {
                    let mut value = self.expression(expression, scope)?;
                    rendered = if let Value::String(fragment) = value {
                        fragment
                    } else {
                        // A control byte can expand to six bytes when escaped as JSON.
                        Budget(self.0 / 6).weigh(&value)?;
                        value.sort_all_objects();
                        serde_json::to_string(&value).map_err(|_| invalid("cannot render value"))?
                    };
                    &rendered
                }
            };
            self.charge(fragment.len().saturating_mul(2))?;
            if fragment.contains('\0') {
                return Err(invalid("template contains NUL"));
            }
            if label {
                for character in fragment.chars() {
                    length += character.len_utf16();
                    if length > MAX_WORKFLOW_LABEL_LENGTH {
                        break;
                    }
                    text.push(character);
                }
            } else {
                length += fragment.encode_utf16().count();
                if length > MAX_PROMPT_UTF16 {
                    return Err(invalid("prompt too long"));
                }
                text.push_str(fragment);
            }
        }
        if !label && text.is_empty() {
            return Err(invalid("empty prompt"));
        }
        Ok(text)
    }
}

struct Scope<'a> {
    input: &'a Value,
    failure: Option<&'a Value>,
    optional: bool,
    parent: Option<&'a Scope<'a>>,
    steps: BTreeMap<&'a str, Rc<Value>>,
    iteration: Option<(usize, &'a Value)>,
    repetition: Option<(usize, &'a Value)>,
}

impl Scope<'_> {
    fn child(&self) -> Scope<'_> {
        Scope {
            input: self.input,
            optional: self.optional,
            failure: self.failure,
            parent: Some(self),
            steps: BTreeMap::new(),
            iteration: self.iteration,
            repetition: self.repetition,
        }
    }

    fn step(&self, id: &str) -> Option<&Value> {
        self.steps
            .get(id)
            .map(AsRef::as_ref)
            .or_else(|| self.parent?.step(id))
    }
}

struct Evaluation<'definition, 'outcomes> {
    unchanged: &'outcomes mut BTreeMap<String, usize>,
    budget: Budget,
    remaining: usize,
    outcomes: &'outcomes BTreeMap<String, WorkflowInvocationOutcome>,
    requests: Vec<WorkflowInvocationRequest<'definition>>,
}

#[must_use]
pub fn evaluate_workflow<'a>(
    definition: &'a WorkflowDefinition,
    input: &Value,
    outcomes: &BTreeMap<String, WorkflowInvocationOutcome>,
    max_invocations: usize,
) -> WorkflowEvaluation<'a> {
    evaluate_with_rounds(
        definition,
        input,
        outcomes,
        max_invocations,
        &mut BTreeMap::new(),
    )
}

#[must_use]
pub fn evaluate_with_rounds<'a>(
    definition: &'a WorkflowDefinition,
    input: &Value,
    outcomes: &BTreeMap<String, WorkflowInvocationOutcome>,
    max_invocations: usize,
    unchanged: &mut BTreeMap<String, usize>,
) -> WorkflowEvaluation<'a> {
    if let Err(error) =
        validate_workflow_definition(definition).and_then(|()| validate_workflow_input(input))
    {
        return WorkflowEvaluation::Failed(WorkflowFailure {
            path: Some(error.path),
            ..invalid(&error.reason)
        });
    }
    if !(1..=MAX_WORKFLOW_INVOCATIONS).contains(&max_invocations) {
        return WorkflowEvaluation::Failed(WorkflowFailure {
            path: Some("limits.maxInvocations".into()),
            ..invalid("invalid invocation limit")
        });
    }
    let scope = Scope {
        input,
        parent: None,
        optional: false,
        failure: None,
        steps: BTreeMap::new(),
        iteration: None,
        repetition: None,
    };
    let mut evaluation = Evaluation {
        unchanged,
        budget: Budget(MAX_WORKFLOW_EVALUATION_COST),
        remaining: max_invocations,
        outcomes,
        requests: Vec::new(),
    };
    match evaluation.visit(&definition.root, &scope, "") {
        Ok(None) => WorkflowEvaluation::NeedsInvocations(evaluation.requests),
        Ok(Some(result)) => match Budget(MAX_WORKFLOW_RESULT_WEIGHT).weigh(&result) {
            Ok(())
                if serde_json::to_string(&result).is_ok_and(|s| {
                    s.len() <= 65536
                        && read_workflow_invocation_output(&s, Some(&definition.output_schema))
                            .is_ok()
                }) =>
            {
                WorkflowEvaluation::Complete(result)
            }
            Ok(()) => WorkflowEvaluation::Failed(WorkflowFailure {
                code: Code::InvalidWorkflowOutput,
                path: None,
                message: "Invalid or oversized workflow result.".into(),
            }),
            Err(error) => WorkflowEvaluation::Failed(WorkflowFailure {
                path: Some(definition.root.id().into()),
                ..error
            }),
        },
        Err(error) => WorkflowEvaluation::Failed(error),
    }
}

impl<'a> Evaluation<'a, '_> {
    fn visit(&mut self, node: &'a Node, scope: &Scope<'_>, prefix: &str) -> Step {
        let path = format!("{prefix}{}", node.id());
        self.budget
            .charge(size_of::<Value>() + path.len())
            .and_then(|()| self.evaluate(node, scope, &path))
            .map_err(|mut failure| {
                failure.path.get_or_insert_with(|| {
                    if path.len() > MAX_WORKFLOW_PATH_LENGTH {
                        node.id().into()
                    } else {
                        path
                    }
                });
                failure
            })
    }

    fn sequence(&mut self, steps: &'a [Node], scope: &Scope<'_>, path: &str) -> Step {
        let mut within = scope.child();
        let prefix = format!("{path}/");
        let (last, earlier) = steps
            .split_last()
            .ok_or_else(|| invalid("empty sequence"))?;
        for step in earlier {
            let Some(value) = self.visit(step, &within, &prefix)? else {
                return Ok(None);
            };
            within.steps.insert(step.id(), Rc::new(value));
        }
        self.visit(last, &within, &prefix)
    }

    fn together<T>(
        &mut self,
        steps: impl ExactSizeIterator<Item = T>,
        mut visit: impl FnMut(&mut Self, T) -> Step,
    ) -> Step {
        let mut values = Some(self.budget.array(steps.len())?);
        for step in steps {
            match visit(self, step)? {
                Some(value) => {
                    if let Some(items) = &mut values {
                        items.push(value);
                    }
                }
                None => values = None,
            }
        }
        Ok(values.map(Value::Array))
    }

    fn evaluate(&mut self, node: &'a Node, scope: &Scope<'_>, path: &str) -> Step {
        match node {
            Node::Agent(_) | Node::Tool(_) => self.invoke(node, scope, path),
            Node::Value { value, .. } => self.budget.expression(value, scope).map(Some),
            Node::Sequence { steps, .. } => self.sequence(steps, scope, path),
            Node::Parallel { branches, .. } => {
                let prefix = format!("{path}/");
                self.together(branches.iter(), |evaluation, branch| {
                    evaluation.visit(branch, scope, &prefix)
                })
            }
            Node::Map {
                items,
                key,
                max_items,
                body,
                ..
            } => {
                let items = self.budget.list(items, scope)?;
                if items.len() > *max_items {
                    return Err(WorkflowFailure {
                        code: Code::ItemLimit,
                        message: format!("{} items exceed the limit of {max_items}", items.len()),
                        path: None,
                    });
                }
                let mut seen = BTreeSet::new();
                self.together(items.iter().enumerate(), |evaluation, (index, item)| {
                    let within = Scope {
                        iteration: Some((index, item)),
                        ..scope.child()
                    };
                    let key = match key {
                        Some(expression) => {
                            item_key(evaluation.budget.expression(expression, &within)?)?
                        }
                        None => index.to_string(),
                    };
                    if !seen.insert(key.clone()) {
                        return Err(invalid("duplicate item key"));
                    }
                    evaluation.visit(body, &within, &format!("{path}[{key}]/"))
                })
            }
            Node::Repeat {
                body,
                until,
                max_rounds,
                ..
            } => {
                let mut previous = Rc::new(Value::Null);
                for round in 0..*max_rounds {
                    let mut within = Scope {
                        repetition: Some((round, &previous)),
                        ..scope.child()
                    };
                    let Some(value) = self.visit(body, &within, &format!("{path}[{round}]/"))?
                    else {
                        return Ok(None);
                    };
                    if round > 0 && value == *previous {
                        self.unchanged.entry(path.to_owned()).or_insert(round + 1);
                    }
                    let value = Rc::new(value);
                    within.steps.insert(body.id(), Rc::clone(&value));
                    let done = self.budget.boolean(until, &within)?;
                    drop(within);
                    if done || round + 1 == *max_rounds {
                        self.budget
                            .object_storage(["done", "rounds", "value"].into_iter())?;
                        self.budget.charge(2 * size_of::<Value>())?;
                        return Ok(Some(Value::Object(Map::from_iter([
                            ("done".into(), done.into()),
                            ("rounds".into(), (round + 1).into()),
                            ("value".into(), Rc::unwrap_or_clone(value)),
                        ]))));
                    }
                    previous = value;
                }
                Err(invalid("empty repeat"))
            }
            Node::If {
                condition,
                when_true,
                when_false,
                ..
            } => {
                let branch = if self.budget.boolean(condition, scope)? {
                    when_true
                } else if let Some(otherwise) = when_false {
                    otherwise
                } else {
                    return Ok(Some(Value::Null));
                };
                self.visit(branch, scope, &format!("{path}/"))
            }
        }
    }

    fn invoke(&mut self, node: &'a Node, scope: &Scope<'_>, path: &str) -> Step {
        use WorkflowInvocationOutcome as Outcome;
        let on_failure = match node {
            Node::Agent(a) => a.on_failure,
            Node::Tool(t) => t.on_failure,
            _ => return Err(invalid("invalid invocation")),
        };
        if path.len() > MAX_WORKFLOW_PATH_LENGTH {
            return Err(invalid("invocation path too long"));
        }
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or_else(|| WorkflowFailure {
                code: Code::InvocationLimit,
                message: "workflow invocation limit exceeded".into(),
                path: None,
            })?;
        let Some(outcome) = self.outcomes.get(path) else {
            return match self.schedule(node, scope, path) {
                Err(error) => self.handle(node, scope, path, error, on_failure),
                pending => pending,
            };
        };
        let (code, message) = match outcome {
            Outcome::Succeeded(value) => return self.budget.copy(value).map(Some),
            Outcome::InvalidToolOutput => (
                Code::InvalidToolOutput,
                "The gateway returned an invalid result.",
            ),
            Outcome::ToolContractChanged => {
                (Code::ToolContractChanged, "The gateway contract changed.")
            }
            Outcome::GatewayUnavailable => (
                Code::ToolGatewayUnavailable,
                "The workflow gateway is unavailable.",
            ),
            Outcome::LimitWaitExpired => (
                Code::LimitWaitExpired,
                "The invocation's limit wait expired.",
            ),
            Outcome::BudgetExhausted => (
                Code::BudgetExhausted,
                "The workflow budget cannot cover the next attempt.",
            ),
            Outcome::Uncertain => {
                return Err(WorkflowFailure {
                    code: Code::InvocationFailed,
                    message: "The tool outcome is uncertain.".into(),
                    path: Some(path.into()),
                });
            }
            Outcome::Failed => (Code::InvocationFailed, "An invocation failed."),
        };
        self.handle(
            node,
            scope,
            path,
            WorkflowFailure {
                code,
                message: message.into(),
                path: Some(path.into()),
            },
            on_failure,
        )
    }

    fn handle(
        &mut self,
        node: &'a Node,
        scope: &Scope<'_>,
        path: &str,
        mut failure: WorkflowFailure,
        on_failure: WorkflowOnFailure,
    ) -> Step {
        failure.path = Some(path.into());
        if let Some(handler) = node
            .handlers()
            .iter()
            .find(|handler| handler.codes.contains(&failure.code))
        {
            let value =
                serde_json::to_value(&failure).map_err(|_| invalid("cannot encode failure"))?;
            self.budget.weigh(&value)?;
            let nested = Scope {
                failure: Some(&value),
                ..scope.child()
            };
            return self.visit(&handler.then, &nested, &format!("{path}/catch/"));
        }
        if on_failure == WorkflowOnFailure::Null {
            return Ok(Some(Value::Null));
        }
        Err(failure)
    }

    fn schedule(&mut self, node: &'a Node, scope: &Scope<'_>, path: &str) -> Step {
        self.budget
            .charge(2 * size_of::<WorkflowInvocationRequest<'_>>())?;
        let request = match node {
            Node::Agent(agent) => {
                let AgentSelector::Inline { definition } = &agent.agent else {
                    return Err(invalid("unresolved agent"));
                };
                WorkflowInvocationRequest {
                    path: path.into(),
                    node_id: &agent.id,
                    target: InvocationTarget::Agent { definition },
                    input: self.budget.render(&agent.prompt, scope, false)?,
                    gateway: agent.gateway,
                    retry: agent.retry,
                    routes_failure: !agent.catch.is_empty()
                        || agent.on_failure == WorkflowOnFailure::Null,
                    output_schema: agent
                        .output_schema
                        .as_ref()
                        .or(definition.output_schema.as_ref()),
                    limits: Some(
                        agent
                            .limits
                            .unwrap_or_default()
                            .narrowed(definition.limits.unwrap_or_default()),
                    ),
                    label: agent
                        .label
                        .as_ref()
                        .map(|parts| self.budget.render(parts, scope, true))
                        .transpose()?,
                    phase: agent.phase.as_deref(),
                }
            }
            Node::Tool(tool) => {
                let args = self.budget.expression(&tool.arguments, scope)?;
                if !args.is_object()
                    || tool.target.effect.is_none()
                    || tool.target.schema_digest.is_none()
                    || !tool.target.input_schema.as_ref().is_some_and(|schema| {
                        output_validator(schema).is_ok_and(|v| v.is_valid(&args))
                    })
                {
                    return Err(invalid("invalid gateway arguments"));
                }
                WorkflowInvocationRequest {
                    path: path.into(),
                    node_id: &tool.id,
                    target: InvocationTarget::Tool {
                        contract: &tool.target,
                        max_output_bytes: tool.max_output_bytes.get(),
                    },
                    input: serde_json::to_string(&args)
                        .map_err(|_| invalid("invalid arguments"))?,
                    gateway: true,
                    retry: tool.retry,
                    routes_failure: !tool.catch.is_empty()
                        || tool.on_failure == WorkflowOnFailure::Null,
                    output_schema: Some(&tool.output_schema),
                    limits: Some(RunLimits {
                        deadline_ms: Some(tool.timeout_ms),
                        ..RunLimits::default()
                    }),
                    label: None,
                    phase: None,
                }
            }
            _ => return Err(invalid("invalid invocation")),
        };
        self.requests.push(request);
        Ok(None)
    }
}

fn item_key(value: Value) -> EvaluationResult<String> {
    match value {
        Value::String(key)
            if (1..=128).contains(&key.len())
                && key
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte)) =>
        {
            Ok(key)
        }
        Value::Number(number)
            if let Some(value) = number.as_f64()
                && value.fract() == 0.0
                && (0.0..=9_007_199_254_740_991.0).contains(&value) =>
        {
            Ok(if value == 0.0 {
                "0".into()
            } else {
                value.to_string()
            })
        }
        _ => Err(invalid("invalid item key")),
    }
}
