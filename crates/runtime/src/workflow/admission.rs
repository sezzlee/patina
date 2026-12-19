use patina_contracts::v1::{
    PlanLimitExceeded, WorkflowDefinition, WorkflowLimits, WorkflowNode as Node,
};

/// Checks a resolved, structurally valid definition against its narrowed limits.
/// Each agent or tool path consumes one invocation across all of its attempts.
pub fn invocation_bound(
    definition: &WorkflowDefinition,
    limits: &WorkflowLimits,
) -> Result<usize, PlanLimitExceeded> {
    let limit = limits.max_invocations;
    let expansion = expand(&definition.root, "/root", limit);
    match expansion.count {
        Some(n) if n <= limit => Ok(n),
        bound => Err(PlanLimitExceeded {
            limit: "maxInvocations",
            bound: bound.map(Into::into),
            effective_limit: limit,
            path: expansion.excess.unwrap_or_else(|| "/root".into()),
        }),
    }
}

struct Expansion {
    count: Option<usize>,
    excess: Option<String>,
}

impl Expansion {
    fn add(&mut self, child: Self) {
        self.count = self.count.and_then(|n| n.checked_add(child.count?));
        self.excess = self.excess.take().or(child.excess);
    }

    fn remaining(&self, limit: usize) -> usize {
        limit.saturating_sub(self.count.unwrap_or(usize::MAX))
    }

    fn larger(self, other: Self) -> Self {
        match (self.count, other.count) {
            (Some(_), None) => other,
            (Some(a), Some(b)) if b > a => other,
            _ => self,
        }
    }
}

fn expand(node: &Node, path: &str, limit: usize) -> Expansion {
    let mut total = Expansion {
        count: Some(0),
        excess: None,
    };
    match node {
        Node::Agent(_) | Node::Tool(_) => total.count = Some(1),
        Node::Value { .. } => {}
        Node::Sequence { steps, .. }
        | Node::Parallel {
            branches: steps, ..
        } => {
            let field = if matches!(node, Node::Sequence { .. }) {
                "steps"
            } else {
                "branches"
            };
            for (i, child) in steps.iter().enumerate() {
                total.add(expand(
                    child,
                    &format!("{path}/{field}/{i}"),
                    total.remaining(limit),
                ));
            }
        }
        Node::Map {
            max_items: times,
            body,
            ..
        }
        | Node::Repeat {
            max_rounds: times,
            body,
            ..
        } => {
            total = expand(body, &format!("{path}/body"), limit);
            total.count = total.count.and_then(|n| n.checked_mul(*times));
        }
        Node::If {
            when_true,
            when_false,
            ..
        } => {
            total = expand(when_true, &format!("{path}/whenTrue"), limit);
            if let Some(other) = when_false {
                total = total.larger(expand(other, &format!("{path}/whenFalse"), limit));
            }
        }
    }
    if total.count.is_none_or(|n| n > limit) && total.excess.is_none() {
        total.excess = Some(path.to_owned());
    }
    // The evaluator charges the failed invocation before visiting the first matching handler.
    let recovery = node
        .handlers()
        .iter()
        .enumerate()
        .map(|(i, handler)| {
            expand(
                &handler.then,
                &format!("{path}/catch/{i}/then"),
                total.remaining(limit),
            )
        })
        .reduce(Expansion::larger);
    if let Some(handler) = recovery {
        total.add(handler);
    }
    total
}
