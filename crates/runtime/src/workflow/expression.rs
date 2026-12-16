use std::cmp::Ordering;

use patina_contracts::v1::{
    WorkflowComparison as Comparison, WorkflowExpression as Expression,
    WorkflowPathSegment as Segment,
};
use serde_json::{Number, Value};

use super::{Budget, EvaluationResult, Scope, invalid};

impl Budget {
    pub(super) fn expression(
        &mut self,
        expression: &Expression,
        scope: &Scope<'_>,
    ) -> EvaluationResult<Value> {
        self.charge(size_of::<Value>())?;
        match expression {
            Expression::Literal { value } => self.copy(value),
            Expression::Input { path } => self.copy(lookup(scope.input, path, scope.optional)?),
            Expression::Item { path } => self.copy(lookup(
                scope.iteration.ok_or_else(|| invalid("no item"))?.1,
                path,
                scope.optional,
            )?),
            Expression::Index {} => {
                Ok(scope.iteration.ok_or_else(|| invalid("no index"))?.0.into())
            }
            Expression::Round {} => Ok(scope
                .repetition
                .ok_or_else(|| invalid("no round"))?
                .0
                .into()),
            Expression::Previous { path } => self.copy(lookup(
                scope
                    .repetition
                    .ok_or_else(|| invalid("no previous round"))?
                    .1,
                path,
                scope.optional,
            )?),
            Expression::Step { id, path } => {
                let value = scope.step(id).ok_or_else(|| invalid("step not in scope"))?;
                self.copy(lookup(value, path, scope.optional)?)
            }
            Expression::Failure { path } => self.copy(lookup(
                scope.failure.ok_or_else(|| invalid("no failure"))?,
                path,
                scope.optional,
            )?),
            Expression::Coalesce { of } => {
                let optional = Scope {
                    optional: true,
                    ..scope.child()
                };
                for child in of {
                    let value = self.expression(child, &optional)?;
                    if !value.is_null() {
                        return Ok(value);
                    }
                }
                Ok(Value::Null)
            }
            Expression::StringConcat { of } => self.string_concat(of, scope),
            Expression::Add { left, right }
            | Expression::Subtract { left, right }
            | Expression::Multiply { left, right }
            | Expression::Divide { left, right } => {
                let left = self.expression(left, scope)?;
                let right = self.expression(right, scope)?;
                arithmetic(expression, &left, &right)
            }
            Expression::Compare { op, left, right } => {
                let left = self.expression(left, scope)?;
                let right = self.expression(right, scope)?;
                self.weigh(&left)?;
                self.weigh(&right)?;
                compare(*op, &left, &right).map(Value::Bool)
            }
            Expression::All { of } | Expression::Any { of } => {
                self.logical(matches!(expression, Expression::All { .. }), of, scope)
            }
            Expression::Not { of } => Ok(Value::Bool(!self.boolean(of, scope)?)),
            Expression::IsNull { of } => Ok(Value::Bool(self.expression(of, scope)?.is_null())),
            Expression::Length { of } => match self.expression(of, scope)? {
                Value::Array(items) => Ok(items.len().into()),
                Value::String(text) => Ok(text.encode_utf16().count().into()),
                _ => Err(invalid("length needs text or a list")),
            },
            Expression::Compact { of } => {
                let mut items = self.list(of, scope)?;
                self.charge(items.len())?;
                items.retain(|item| !item.is_null());
                items.shrink_to_fit();
                Ok(Value::Array(items))
            }
            Expression::Concat { of } => self.concat_lists(of, scope),
            Expression::Object { fields } => {
                self.object_storage(fields.keys().map(String::as_str))?;
                let mut result = serde_json::Map::new();
                for (name, child) in fields {
                    result.insert(name.clone(), self.expression(child, scope)?);
                }
                Ok(Value::Object(result))
            }
            Expression::Array { items } => {
                let mut result = self.array(items.len())?;
                for item in items {
                    result.push(self.expression(item, scope)?);
                }
                Ok(Value::Array(result))
            }
        }
    }

    fn logical(
        &mut self,
        all: bool,
        of: &[Expression],
        scope: &Scope<'_>,
    ) -> EvaluationResult<Value> {
        let mut result = all;
        for child in of {
            let value = self.boolean(child, scope)?;
            if all {
                result &= value;
            } else {
                result |= value;
            }
        }
        Ok(Value::Bool(result))
    }

    fn concat_lists(&mut self, of: &[Expression], scope: &Scope<'_>) -> EvaluationResult<Value> {
        let lists = of
            .iter()
            .map(|child| self.list(child, scope))
            .collect::<EvaluationResult<Vec<_>>>()?;
        let mut result = self.array(lists.iter().map(Vec::len).sum())?;
        for items in lists {
            result.extend(items);
        }
        Ok(Value::Array(result))
    }

    fn string_concat(&mut self, of: &[Expression], scope: &Scope<'_>) -> EvaluationResult<Value> {
        let mut text = String::new();
        for part in of {
            let part = match self.expression(part, scope)? {
                Value::String(s) => s,
                Value::Bool(b) => b.to_string(),
                Value::Number(n) if n.is_f64() => {
                    let number = n.as_f64().ok_or_else(|| invalid("invalid number"))?;
                    if number == 0.0 {
                        "0".into()
                    } else {
                        number.to_string()
                    }
                }
                Value::Number(n) => n.to_string(),
                _ => return Err(invalid("string_concat needs text, numbers or booleans")),
            };
            self.charge(part.len().saturating_mul(2))?;
            text.push_str(&part);
        }
        Ok(Value::String(text))
    }

    pub(super) fn boolean(
        &mut self,
        expression: &Expression,
        scope: &Scope<'_>,
    ) -> EvaluationResult<bool> {
        self.expression(expression, scope)?
            .as_bool()
            .ok_or_else(|| invalid("expected true or false"))
    }

    pub(super) fn list(
        &mut self,
        expression: &Expression,
        scope: &Scope<'_>,
    ) -> EvaluationResult<Vec<Value>> {
        match self.expression(expression, scope)? {
            Value::Array(items) => Ok(items),
            _ => Err(invalid("expected a list")),
        }
    }
}

fn lookup<'a>(
    mut value: &'a Value,
    path: &[Segment],
    optional: bool,
) -> EvaluationResult<&'a Value> {
    for segment in path {
        let next = match segment {
            Segment::Name(name) => value.get(name),
            Segment::Index(index) => value.get(*index),
        };
        match next {
            Some(found) => value = found,
            None if optional => return Ok(&Value::Null),
            None => return Err(invalid("nothing recorded at the requested path")),
        }
    }
    Ok(value)
}

fn compare(op: Comparison, left: &Value, right: &Value) -> EvaluationResult<bool> {
    let predicate: fn(Ordering) -> bool = match op {
        Comparison::Eq => return Ok(equal(left, right)),
        Comparison::Ne => return Ok(!equal(left, right)),
        Comparison::Lt => Ordering::is_lt,
        Comparison::Lte => Ordering::is_le,
        Comparison::Gt => Ordering::is_gt,
        Comparison::Gte => Ordering::is_ge,
    };
    let order = match (left, right) {
        (Value::Number(left), Value::Number(right)) => numeric_order(left, right),
        (Value::String(left), Value::String(right)) => {
            left.encode_utf16().cmp(right.encode_utf16())
        }
        _ => return Err(invalid("only two numbers or two texts can be ordered")),
    };
    Ok(predicate(order))
}

fn equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => numeric_order(left, right).is_eq(),
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(first, second)| equal(first, second))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .all(|(key, value)| right.get(key).is_some_and(|other| equal(value, other)))
        }
        _ => left == right,
    }
}

fn integer(number: &Number) -> Option<i128> {
    number
        .as_i64()
        .map(i128::from)
        .or_else(|| number.as_u64().map(i128::from))
}
fn arithmetic(op: &Expression, left: &Value, right: &Value) -> EvaluationResult<Value> {
    let (Value::Number(a), Value::Number(b)) = (left, right) else {
        return Err(invalid("arithmetic needs two numbers"));
    };
    if let (Some(a), Some(b)) = (integer(a), integer(b))
        && !matches!(op, Expression::Divide { .. })
    {
        let n = match op {
            Expression::Add { .. } => a.checked_add(b),
            Expression::Subtract { .. } => a.checked_sub(b),
            Expression::Multiply { .. } => a.checked_mul(b),
            _ => None,
        };
        return n
            .and_then(Number::from_i128)
            .map(Value::Number)
            .ok_or_else(|| invalid("integer overflow"));
    }
    let (Some(a), Some(b)) = (a.as_f64(), b.as_f64()) else {
        return Err(invalid("invalid number"));
    };
    let result = match op {
        Expression::Add { .. } => a + b,
        Expression::Subtract { .. } => a - b,
        Expression::Multiply { .. } => a * b,
        Expression::Divide { .. } if b == 0.0 => return Err(invalid("division by zero")),
        Expression::Divide { .. } => a / b,
        _ => return Err(invalid("unknown arithmetic operation")),
    };
    Number::from_f64(result)
        .map(Value::Number)
        .ok_or_else(|| invalid("non-finite arithmetic result"))
}

fn numeric_order(left: &Number, right: &Number) -> Ordering {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Compare the integer part exactly, then the fraction; i128 saturation is beyond every JSON integer"
    )]
    fn mixed(integer: i128, float: f64) -> Ordering {
        integer.cmp(&(float as i128)).then_with(|| {
            0.0_f64
                .partial_cmp(&float.fract())
                .unwrap_or(Ordering::Equal)
        })
    }
    match (integer(left), integer(right)) {
        (Some(left), Some(right)) => left.cmp(&right),
        (Some(left), None) => mixed(left, right.as_f64().unwrap_or_default()),
        (None, Some(right)) => mixed(right, left.as_f64().unwrap_or_default()).reverse(),
        (None, None) => left
            .as_f64()
            .partial_cmp(&right.as_f64())
            .unwrap_or(Ordering::Equal),
    }
}
