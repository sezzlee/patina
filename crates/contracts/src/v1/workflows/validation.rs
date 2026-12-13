use super::{
    InvalidWorkflow, MAX_WORKFLOW_ATTEMPTS, MAX_WORKFLOW_DEFINITION_BYTES, MAX_WORKFLOW_DEPTH,
    MAX_WORKFLOW_INPUT_BYTES, MAX_WORKFLOW_INVOCATIONS, MAX_WORKFLOW_LABEL_LENGTH,
    MAX_WORKFLOW_MAP_ITEMS, MAX_WORKFLOW_NODES, MAX_WORKFLOW_PARALLEL, MAX_WORKFLOW_ROUNDS,
    SubmitWorkflowRequest, WorkflowAgentNode, WorkflowDefinition, WorkflowExpression, WorkflowNode,
    WorkflowPathSegment, WorkflowTemplatePart,
};
use crate::v1::{
    requests::{checked_output_schema, valid_text},
    visible_ascii,
};
use serde::Serialize;
use serde_json::{Map, Value};
use std::io::{self, Write};

fn invalid(path: impl Into<String>, reason: &'static str) -> InvalidWorkflow {
    InvalidWorkflow {
        path: path.into(),
        reason,
    }
}

fn bounded(path: &str, value: usize, max: usize) -> Result<(), InvalidWorkflow> {
    if !(1..=max).contains(&value) {
        return Err(invalid(path, "outside the allowed range"));
    }
    Ok(())
}

pub(super) fn valid_id(id: &str) -> bool {
    id.len() <= 48
        && id.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && id
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

impl SubmitWorkflowRequest {
    pub fn validate(&self) -> Result<(), InvalidWorkflow> {
        self.definition.validate()?;
        validate_workflow_input(&self.input)?;
        bounded(
            "limits.maxInvocations",
            self.limits.max_invocations,
            MAX_WORKFLOW_INVOCATIONS,
        )?;
        bounded(
            "limits.maxParallel",
            self.limits.max_parallel,
            MAX_WORKFLOW_PARALLEL,
        )?;
        bounded(
            "limits.maxAttempts",
            self.limits.max_attempts,
            MAX_WORKFLOW_ATTEMPTS,
        )?;
        if let Some(policy) = &self.policy {
            policy
                .validate()
                .map_err(|error| invalid(error.0, "invalid policy"))?;
        }
        if let Some(grant) = &self.tool_gateway {
            if !visible_ascii(grant.token(), 16, 512) {
                return Err(invalid("toolGateway.token", "invalid token"));
            }
            if i32::try_from(grant.product_fence()).is_err() {
                return Err(invalid("toolGateway.productFence", "out of range"));
            }
            if i32::try_from(grant.grant_generation()).is_err() {
                return Err(invalid("toolGateway.grantGeneration", "out of range"));
            }
        } else if self.definition.root.uses_gateway() {
            return Err(invalid(
                "toolGateway",
                "a gateway-enabled agent needs a grant",
            ));
        }
        Ok(())
    }
}

struct ByteLimit(usize);

impl Write for ByteLimit {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(bytes.len())
            .ok_or(io::ErrorKind::FileTooLarge)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn fits_json(value: &impl Serialize, limit: usize) -> bool {
    serde_json::to_writer(ByteLimit(limit), value).is_ok()
}

#[test]
fn json_limit_stops_serializing_after_the_first_oversized_element() {
    struct Sequence;

    impl Serialize for Sequence {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.collect_seq(["too large", "unreachable"].into_iter().inspect(|item| {
                assert_ne!(*item, "unreachable");
            }))
        }
    }

    assert!(!fits_json(&Sequence, 4));
}

pub fn validate_workflow_input(input: &Value) -> Result<(), InvalidWorkflow> {
    if !fits_json(input, MAX_WORKFLOW_INPUT_BYTES) {
        return Err(invalid("input", "serialized input exceeds 256 KiB"));
    }
    Ok(())
}

impl WorkflowDefinition {
    pub fn validate(&self) -> Result<(), InvalidWorkflow> {
        if self.version != 1 {
            return Err(invalid("definition.version", "expected version 1"));
        }
        self.root.validate("definition.root", 0, &mut 0)?;
        if !fits_json(self, MAX_WORKFLOW_DEFINITION_BYTES) {
            return Err(invalid(
                "definition",
                "serialized definition exceeds 256 KiB",
            ));
        }
        Ok(())
    }
}

impl WorkflowNode {
    fn validate(&self, path: &str, depth: usize, count: &mut usize) -> Result<(), InvalidWorkflow> {
        *count += 1;
        if *count > MAX_WORKFLOW_NODES {
            return Err(invalid(path, "too many nodes"));
        }
        if depth > MAX_WORKFLOW_DEPTH {
            return Err(invalid(path, "node nested too deeply"));
        }
        if !valid_id(self.id()) {
            return Err(invalid(format!("{path}.id"), "invalid node id"));
        }
        match self {
            Self::Agent(agent) => agent.validate(path)?,
            Self::Value { value, .. } => value.validate(&format!("{path}.value"), 0)?,
            Self::Sequence { steps, .. }
            | Self::Parallel {
                branches: steps, ..
            } => {
                let field = if matches!(self, Self::Sequence { .. }) {
                    "steps"
                } else {
                    "branches"
                };
                bounded(&format!("{path}.{field}"), steps.len(), 64)?;
                for (index, child) in steps.iter().enumerate() {
                    child.validate(&format!("{path}.{field}[{index}]"), depth + 1, count)?;
                }
            }
            Self::Map {
                items,
                key,
                max_items,
                body,
                ..
            } => {
                bounded(
                    &format!("{path}.maxItems"),
                    *max_items,
                    MAX_WORKFLOW_MAP_ITEMS,
                )?;
                items.validate(&format!("{path}.items"), 0)?;
                if let Some(key) = key {
                    key.validate(&format!("{path}.key"), 0)?;
                }
                body.validate(&format!("{path}.body"), depth + 1, count)?;
            }
            Self::Repeat {
                max_rounds,
                until,
                body,
                ..
            } => {
                bounded(
                    &format!("{path}.maxRounds"),
                    *max_rounds,
                    MAX_WORKFLOW_ROUNDS,
                )?;
                until.validate(&format!("{path}.until"), 0)?;
                body.validate(&format!("{path}.body"), depth + 1, count)?;
            }
            Self::If {
                condition,
                when_true,
                when_false,
                ..
            } => {
                condition.validate(&format!("{path}.condition"), 0)?;
                when_true.validate(&format!("{path}.whenTrue"), depth + 1, count)?;
                if let Some(otherwise) = when_false {
                    otherwise.validate(&format!("{path}.whenFalse"), depth + 1, count)?;
                }
            }
        }
        Ok(())
    }
}

impl WorkflowAgentNode {
    fn validate(&self, path: &str) -> Result<(), InvalidWorkflow> {
        self.profile_id
            .validate()
            .map_err(|_| invalid(format!("{path}.profileId"), "invalid profile id"))?;
        if let Some(instructions) = &self.instructions {
            instructions
                .validate()
                .map_err(|error| invalid(format!("{path}.{}", error.0), "invalid instruction"))?;
        }
        if let Some(schema) = &self.output_schema {
            validate_workflow_output_schema(schema)
                .map_err(|error| invalid(format!("{path}.outputSchema"), error.reason))?;
        }
        if self
            .phase
            .as_deref()
            .is_some_and(|phase| !valid_text(phase, MAX_WORKFLOW_LABEL_LENGTH))
        {
            return Err(invalid(format!("{path}.phase"), "invalid phase"));
        }
        for (field, parts) in [
            ("prompt", Some(&self.prompt)),
            ("label", self.label.as_ref()),
        ] {
            let Some(parts) = parts else { continue };
            bounded(&format!("{path}.{field}"), parts.len(), 64)?;
            for (index, part) in parts.iter().enumerate() {
                let location = format!("{path}.{field}[{index}]");
                match part {
                    WorkflowTemplatePart::Text(text) if text.is_empty() => {
                        return Err(invalid(location, "empty template text"));
                    }
                    WorkflowTemplatePart::Text(_) => (),
                    WorkflowTemplatePart::Expression(expression) => {
                        expression.validate(&location, 0)?;
                    }
                }
            }
        }
        Ok(())
    }
}

struct SchemaNumbers;

impl serde_json::ser::Formatter for SchemaNumbers {
    #[expect(
        clippy::cast_precision_loss,
        reason = "Match checked_output_schema's JSON.parse rounding"
    )]
    fn write_i64<W: Write + ?Sized>(&mut self, writer: &mut W, value: i64) -> io::Result<()> {
        self.write_f64(writer, value as f64)
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "Match checked_output_schema's JSON.parse rounding"
    )]
    fn write_u64<W: Write + ?Sized>(&mut self, writer: &mut W, value: u64) -> io::Result<()> {
        self.write_f64(writer, value as f64)
    }

    fn write_f64<W: Write + ?Sized>(&mut self, writer: &mut W, value: f64) -> io::Result<()> {
        writer.write_all(ryu_js::Buffer::new().format(value).as_bytes())
    }
}

pub fn validate_workflow_output_schema(schema: &Map<String, Value>) -> Result<(), InvalidWorkflow> {
    let mut counter = serde_json::Serializer::with_formatter(ByteLimit(64 * 1024), SchemaNumbers);
    if schema.serialize(&mut counter).is_err()
        || checked_output_schema(schema).is_none()
        || unsupported_schema(schema)
    {
        return Err(invalid(
            "outputSchema",
            "invalid or oversized output schema, forbidden regex or unsupported reference",
        ));
    }
    Ok(())
}

const DATA_KEYWORDS: &[&str] = &["enum", "const", "default", "examples"];
const SCHEMA_MAPS: &[&str] = &[
    "properties",
    "patternProperties",
    "$defs",
    "definitions",
    "dependentSchemas",
    "dependencies",
];

fn definition_reference(reference: &str) -> bool {
    let Some(pointer) = reference
        .strip_prefix("#/$defs/")
        .or_else(|| reference.strip_prefix("#/definitions/"))
    else {
        return false;
    };
    // URI decoding must not introduce a hidden separator or keyword after inspection.
    if pointer.is_empty()
        || pointer.contains(['%', '#'])
        || pointer
            .split('~')
            .skip(1)
            .any(|tail| !tail.starts_with(['0', '1']))
    {
        return false;
    }
    let mut tokens = pointer.split('/').skip(1);
    while let Some(token) = tokens.next() {
        if DATA_KEYWORDS.contains(&token)
            || (SCHEMA_MAPS.contains(&token) && tokens.next().is_none())
        {
            return false;
        }
    }
    true
}

fn unsupported_schema(schema: &Map<String, Value>) -> bool {
    fn nested(value: &Value) -> bool {
        match value {
            Value::Array(items) => items.iter().any(nested),
            Value::Object(fields) => unsupported_schema(fields),
            _ => false,
        }
    }
    schema.iter().any(|(key, value)| match key.as_str() {
        "pattern" | "patternProperties" | "$dynamicAnchor" | "$recursiveRef" => true,
        "$ref" | "$dynamicRef" => !value.as_str().is_some_and(definition_reference),
        keyword if DATA_KEYWORDS.contains(&keyword) => false,
        keyword if SCHEMA_MAPS.contains(&keyword) && value.is_object() => {
            value.as_object().is_some_and(|fields| {
                fields.values().any(|member| match (keyword, member) {
                    ("dependencies", Value::Array(names)) => !names.iter().all(Value::is_string),
                    _ => nested(member),
                })
            })
        }
        _ => nested(value),
    })
}

impl WorkflowExpression {
    fn validate(&self, path: &str, depth: usize) -> Result<(), InvalidWorkflow> {
        if depth > MAX_WORKFLOW_DEPTH {
            return Err(invalid(path, "expression nested too deeply"));
        }
        let valid_name = |name: &str| !name.is_empty() && name.encode_utf16().count() <= 128;
        match self {
            Self::Literal { .. } | Self::Index {} | Self::Round {} => (),
            Self::Input { path: segments }
            | Self::Item { path: segments }
            | Self::Previous { path: segments }
            | Self::Step { path: segments, .. } => {
                if let Self::Step { id, .. } = self
                    && !valid_id(id)
                {
                    return Err(invalid(format!("{path}.id"), "invalid step id"));
                }
                if segments.len() > 16
                    || segments.iter().any(|segment| match segment {
                        WorkflowPathSegment::Name(name) => !valid_name(name),
                        WorkflowPathSegment::Index(index) => *index > 9_007_199_254_740_991,
                    })
                {
                    return Err(invalid(format!("{path}.path"), "invalid lookup path"));
                }
            }
            Self::Compare { left, right, .. } => {
                left.validate(&format!("{path}.left"), depth + 1)?;
                right.validate(&format!("{path}.right"), depth + 1)?;
            }
            Self::All { of } | Self::Any { of } | Self::Concat { of } => {
                bounded(&format!("{path}.of"), of.len(), 32)?;
                for (index, item) in of.iter().enumerate() {
                    item.validate(&format!("{path}.of[{index}]"), depth + 1)?;
                }
            }
            Self::Not { of } | Self::Length { of } | Self::IsNull { of } | Self::Compact { of } => {
                of.validate(&format!("{path}.of"), depth + 1)?;
            }
            Self::Object { fields } => {
                for (key, field) in fields {
                    if !valid_name(key) {
                        return Err(invalid(format!("{path}.fields"), "invalid field name"));
                    }
                    field.validate(&format!("{path}.fields.{key}"), depth + 1)?;
                }
            }
            Self::Array { items } => {
                if items.len() > 64 {
                    return Err(invalid(format!("{path}.items"), "too many elements"));
                }
                for (index, item) in items.iter().enumerate() {
                    item.validate(&format!("{path}.items[{index}]"), depth + 1)?;
                }
            }
        }
        Ok(())
    }
}
