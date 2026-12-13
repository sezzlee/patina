use std::collections::BTreeSet;

use patina_contracts::v1::{
    InvalidWorkflow, WorkflowDefinition, WorkflowExpression as Expression, WorkflowNode as Node,
    WorkflowTemplatePart,
};

pub fn validate_workflow_definition(
    definition: &WorkflowDefinition,
) -> Result<(), InvalidWorkflow> {
    definition.validate()?;
    Scope::default().visit(&definition.root, &mut BTreeSet::new())
}

#[derive(Clone, Default)]
struct Scope<'a> {
    steps: BTreeSet<&'a str>,
    in_map: bool,
    in_repeat: bool,
}

impl<'a> Scope<'a> {
    fn visit(&self, node: &'a Node, seen: &mut BTreeSet<&'a str>) -> Result<(), InvalidWorkflow> {
        let id = node.id();
        if !seen.insert(id) {
            return Err(InvalidWorkflow {
                path: format!("{id}.id"),
                reason: "duplicate node id",
            });
        }
        match node {
            Node::Agent(agent) => {
                for (name, parts) in [
                    ("prompt", Some(&agent.prompt)),
                    ("label", agent.label.as_ref()),
                ] {
                    for (index, part) in parts.into_iter().flatten().enumerate() {
                        if let WorkflowTemplatePart::Expression(expression) = part {
                            self.check(expression, &format!("{id}.{name}[{index}]"))?;
                        }
                    }
                }
            }
            Node::Value { value, .. } => self.check(value, &format!("{id}.value"))?,
            Node::Sequence { steps, .. } => {
                let mut scope = self.clone();
                for step in steps {
                    scope.visit(step, seen)?;
                    scope.steps.insert(step.id());
                }
            }
            Node::Parallel { branches, .. } => {
                for branch in branches {
                    self.visit(branch, seen)?;
                }
            }
            Node::Map {
                items, key, body, ..
            } => {
                self.check(items, &format!("{id}.items"))?;
                let scope = Self {
                    in_map: true,
                    ..self.clone()
                };
                if let Some(key) = key {
                    scope.check(key, &format!("{id}.key"))?;
                }
                scope.visit(body, seen)?;
            }
            Node::Repeat { body, until, .. } => {
                let mut scope = Self {
                    in_repeat: true,
                    ..self.clone()
                };
                scope.visit(body, seen)?;
                scope.steps.insert(body.id());
                scope.check(until, &format!("{id}.until"))?;
            }
            Node::If {
                condition,
                when_true,
                when_false,
                ..
            } => {
                self.check(condition, &format!("{id}.condition"))?;
                self.visit(when_true, seen)?;
                if let Some(otherwise) = when_false {
                    self.visit(otherwise, seen)?;
                }
            }
        }
        Ok(())
    }

    fn check(&self, expression: &Expression, path: &str) -> Result<(), InvalidWorkflow> {
        let invalid = |reason| InvalidWorkflow {
            path: path.into(),
            reason,
        };
        let check = |child| self.check(child, path);
        match expression {
            Expression::Step { id, .. } if !self.steps.contains(id.as_str()) => {
                Err(InvalidWorkflow {
                    path: format!("{path}.step[{id}]"),
                    reason: "not an earlier step in scope",
                })
            }
            Expression::Item { .. } | Expression::Index {} if !self.in_map => {
                Err(invalid("item or index outside a map"))
            }
            Expression::Round {} | Expression::Previous { .. } if !self.in_repeat => {
                Err(invalid("round or previous outside a repeat"))
            }
            Expression::Compare { left, right, .. } => {
                check(left)?;
                check(right)
            }
            Expression::All { of }
            | Expression::Any { of }
            | Expression::Concat { of }
            | Expression::Array { items: of } => of.iter().try_for_each(check),
            Expression::Not { of }
            | Expression::Length { of }
            | Expression::Compact { of }
            | Expression::IsNull { of } => check(of),
            Expression::Object { fields } => fields.values().try_for_each(check),
            Expression::Literal { .. }
            | Expression::Input { .. }
            | Expression::Item { .. }
            | Expression::Index {}
            | Expression::Round {}
            | Expression::Previous { .. }
            | Expression::Step { .. } => Ok(()),
        }
    }
}
