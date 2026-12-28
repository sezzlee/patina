use patina_contracts::v1::{AgentSelector, GatewayTarget, WorkflowNode};
use serde_json::Value;

pub(crate) enum Leaf<'a> {
    Agent(
        &'a str,
        &'a mut AgentSelector,
        Option<&'a serde_json::Map<String, Value>>,
        Option<patina_contracts::v1::RunLimits>,
        bool,
    ),
    Tool(
        &'a str,
        &'a mut GatewayTarget,
        &'a serde_json::Map<String, Value>,
    ),
}
pub(crate) fn leaves<'a>(root: &'a mut WorkflowNode, base: &str) -> Vec<(String, Leaf<'a>)> {
    let mut result = vec![];
    let mut stack = vec![(format!("{base}/root"), root)];
    while let Some((path, node)) = stack.pop() {
        match node {
            WorkflowNode::If {
                when_true,
                when_false,
                ..
            } => {
                if let Some(other) = when_false {
                    stack.push((format!("{path}/whenFalse"), other));
                }
                stack.push((format!("{path}/whenTrue"), when_true));
            }
            WorkflowNode::Map { body, .. } | WorkflowNode::Repeat { body, .. } => {
                stack.push((format!("{path}/body"), body));
            }
            WorkflowNode::Sequence { steps, .. } => stack.extend(
                steps
                    .iter_mut()
                    .enumerate()
                    .rev()
                    .map(|(i, n)| (format!("{path}/steps/{i}"), n)),
            ),
            WorkflowNode::Parallel { branches, .. } => stack.extend(
                branches
                    .iter_mut()
                    .enumerate()
                    .rev()
                    .map(|(i, n)| (format!("{path}/branches/{i}"), n)),
            ),
            WorkflowNode::Tool(t) => {
                for (i, h) in t.catch.iter_mut().enumerate().rev() {
                    stack.push((format!("{path}/catch/{i}/then"), &mut h.then));
                }
                result.push((path, Leaf::Tool(&t.id, &mut t.target, &t.output_schema)));
            }
            WorkflowNode::Agent(a) => {
                for (i, h) in a.catch.iter_mut().enumerate().rev() {
                    stack.push((format!("{path}/catch/{i}/then"), &mut h.then));
                }
                result.push((
                    path,
                    Leaf::Agent(
                        &a.id,
                        &mut a.agent,
                        a.output_schema.as_ref(),
                        a.limits,
                        a.gateway,
                    ),
                ));
            }
            WorkflowNode::Value { .. } => (),
        }
    }
    result
}
