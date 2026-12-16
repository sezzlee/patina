use std::collections::BTreeSet;

use patina_contracts::v1::{
    InvalidWorkflow, WorkflowDefinition, WorkflowExpression as Expression, WorkflowNode as Node,
    WorkflowTemplatePart,
};

pub fn validate_workflow_definition(
    definition: &WorkflowDefinition,
) -> Result<(), InvalidWorkflow> {
    workflow_issues(definition)
        .into_iter()
        .next()
        .map_or(Ok(()), Err)
}

#[must_use]
pub fn workflow_issues(definition: &WorkflowDefinition) -> Vec<InvalidWorkflow> {
    let mut issues = definition.issues();
    for (path, schema) in [
        ("/inputSchema", &definition.input_schema),
        ("/outputSchema", &definition.output_schema),
    ] {
        if !issues.iter().any(|i| i.path == path)
            && super::output::output_validator(schema).is_err()
        {
            issues.push(InvalidWorkflow {
                path: path.into(),
                reason: "invalid schema".into(),
            });
        }
    }
    Scope::default().visit(&definition.root, "/root", &mut BTreeSet::new(), &mut issues);
    issues
}

#[derive(Clone, Default)]
struct Scope<'a> {
    steps: BTreeSet<&'a str>,
    in_catch: bool,
    in_map: bool,
    in_repeat: bool,
}

impl<'a> Scope<'a> {
    fn visit(
        &self,
        node: &'a Node,
        path: &str,
        seen: &mut BTreeSet<&'a str>,
        issues: &mut Vec<InvalidWorkflow>,
    ) {
        let id = node.id();
        if !seen.insert(id) {
            issues.push(InvalidWorkflow {
                path: format!("{path}/id"),
                reason: format!("Duplicate step id `{id}`."),
            });
        }
        for (i, handler) in node.handlers().iter().enumerate() {
            let scope = Self {
                in_catch: true,
                ..self.clone()
            };
            scope.visit(
                &handler.then,
                &format!("{path}/catch/{i}/then"),
                seen,
                issues,
            );
        }
        match node {
            Node::Tool(tool) => self.check(&tool.arguments, &format!("{path}/arguments"), issues),
            Node::Agent(agent) => {
                for (name, parts) in [
                    ("prompt", Some(&agent.prompt)),
                    ("label", agent.label.as_ref()),
                ] {
                    for (index, part) in parts.into_iter().flatten().enumerate() {
                        if let WorkflowTemplatePart::Expression(expression) = part {
                            self.check(expression, &format!("{path}/{name}/{index}"), issues);
                        }
                    }
                }
            }
            Node::Value { value, .. } => self.check(value, &format!("{path}/value"), issues),
            Node::Sequence { steps, .. } => {
                let mut scope = self.clone();
                for (i, step) in steps.iter().enumerate() {
                    scope.visit(step, &format!("{path}/steps/{i}"), seen, issues);
                    scope.steps.insert(step.id());
                }
            }
            Node::Parallel { branches, .. } => {
                for (i, branch) in branches.iter().enumerate() {
                    self.visit(branch, &format!("{path}/branches/{i}"), seen, issues);
                }
            }
            Node::Map {
                items, key, body, ..
            } => {
                self.check(items, &format!("{path}/items"), issues);
                let scope = Self {
                    in_map: true,
                    ..self.clone()
                };
                if let Some(key) = key {
                    scope.check(key, &format!("{path}/key"), issues);
                }
                scope.visit(body, &format!("{path}/body"), seen, issues);
            }
            Node::Repeat { body, until, .. } => {
                let mut scope = Self {
                    in_repeat: true,
                    ..self.clone()
                };
                scope.visit(body, &format!("{path}/body"), seen, issues);
                scope.steps.insert(body.id());
                scope.check(until, &format!("{path}/until"), issues);
            }
            Node::If {
                condition,
                when_true,
                when_false,
                ..
            } => {
                self.check(condition, &format!("{path}/condition"), issues);
                self.visit(when_true, &format!("{path}/whenTrue"), seen, issues);
                if let Some(otherwise) = when_false {
                    self.visit(otherwise, &format!("{path}/whenFalse"), seen, issues);
                }
            }
        }
    }

    fn check(&self, e: &Expression, path: &str, issues: &mut Vec<InvalidWorkflow>) {
        let mut invalid = |reason: &str| {
            issues.push(InvalidWorkflow {
                path: path.into(),
                reason: reason.into(),
            });
        };
        match e {
            Expression::Step { id, .. } if !self.steps.contains(id.as_str()) => {
                invalid(&format!("`{id}` must be a completed step in this scope."));
            }
            Expression::Item { .. } | Expression::Index {} if !self.in_map => {
                invalid("item or index outside a map");
            }
            Expression::Round {} | Expression::Previous { .. } if !self.in_repeat => {
                invalid("round or previous outside a repeat");
            }
            Expression::Failure { .. } if !self.in_catch => {
                invalid("failure is only available in a catch handler");
            }
            Expression::Add { left, right }
            | Expression::Subtract { left, right }
            | Expression::Multiply { left, right }
            | Expression::Divide { left, right }
            | Expression::Compare { left, right, .. } => {
                self.check(left, &format!("{path}/left"), issues);
                self.check(right, &format!("{path}/right"), issues);
            }
            Expression::StringConcat { of }
            | Expression::Coalesce { of }
            | Expression::All { of }
            | Expression::Any { of }
            | Expression::Concat { of }
            | Expression::Array { items: of } => {
                let field = if matches!(e, Expression::Array { .. }) {
                    "items"
                } else {
                    "of"
                };
                for (i, item) in of.iter().enumerate() {
                    self.check(item, &format!("{path}/{field}/{i}"), issues);
                }
            }
            Expression::Not { of }
            | Expression::Length { of }
            | Expression::Compact { of }
            | Expression::IsNull { of } => self.check(of, &format!("{path}/of"), issues),
            Expression::Object { fields } => {
                for (name, item) in fields {
                    let escaped = name.replace('~', "~0").replace('/', "~1");
                    self.check(item, &format!("{path}/fields/{escaped}"), issues);
                }
            }
            Expression::Failure { .. }
            | Expression::Literal { .. }
            | Expression::Input { .. }
            | Expression::Item { .. }
            | Expression::Index {}
            | Expression::Round {}
            | Expression::Previous { .. }
            | Expression::Step { .. } => (),
        }
    }
}
