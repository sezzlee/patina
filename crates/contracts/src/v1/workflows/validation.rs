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

fn check_tool(t: &crate::v1::WorkflowToolNode, path: &str, issues: &mut Vec<InvalidWorkflow>) {
    t.arguments.check(&format!("{path}/arguments"), 0, issues);
    check_schema(
        &t.target.input_schema,
        &format!("{path}/target/inputSchema"),
        issues,
    );
    let bad_id = |s: &str| s.trim().is_empty() || s.len() > 512 || s.contains('\0');
    check_schema(&t.output_schema, &format!("{path}/outputSchema"), issues);
    for (field, invalid_bound) in [
        ("target/name", bad_id(&t.target.name)),
        ("target/sourceId", bad_id(&t.target.source_id)),
        (
            "target/inputSchema",
            t.target.input_schema.get("type").and_then(Value::as_str) != Some("object"),
        ),
        ("maxOutputBytes", t.max_output_bytes.get() > 262_144),
        ("timeoutMs", t.timeout_ms.get() > 3_600_000),
    ] {
        if invalid_bound {
            issues.push(invalid(format!("{path}/{field}"), "invalid tool bounds"));
        }
    }
}

fn invalid(path: impl Into<String>, reason: &'static str) -> InvalidWorkflow {
    InvalidWorkflow {
        path: path.into(),
        reason: reason.into(),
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
        if self
            .experiment_variant_id
            .as_deref()
            .is_some_and(|id| !crate::v1::valid_run_feature(id))
        {
            return Err(invalid("experimentVariantId", "invalid variant identifier"));
        }
        if let Some(d) = self.definition.inline() {
            d.validate()?;
        }
        if self.resource_limits.is_some_and(|l| !l.valid()) {
            return Err(invalid("resourceLimits", "outside the allowed range"));
        }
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
        if self.gateway_scope_id.is_some() != self.tool_gateway.is_some() {
            return Err(invalid(
                "gatewayScopeId",
                "supply a scope together with toolGateway",
            ));
        }
        if let Some(grant) = &self.tool_gateway {
            if !visible_ascii(grant.token(), 16, 512) {
                return Err(invalid("toolGateway.token", "invalid token"));
            }
            if grant.catalog_digest().is_none() {
                return Err(invalid(
                    "toolGateway.catalogDigest",
                    "missing catalog digest",
                ));
            }
            if i32::try_from(grant.product_fence()).is_err() {
                return Err(invalid("toolGateway.productFence", "out of range"));
            }
            if i32::try_from(grant.grant_generation()).is_err() {
                return Err(invalid("toolGateway.grantGeneration", "out of range"));
            }
        } else if self
            .definition
            .inline()
            .is_some_and(|d| d.root.uses_gateway())
        {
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
        if let Some(mut issue) = self.issues().into_iter().next() {
            issue.path = format!("definition{}", issue.path.replace('/', "."));
            return Err(issue);
        }
        Ok(())
    }

    /// Structural diagnostics use JSON Pointers relative to the workflow.
    #[must_use]
    pub fn issues(&self) -> Vec<InvalidWorkflow> {
        let mut issues = Vec::new();
        if self.format_version != 1 {
            issues.push(invalid("/formatVersion", "expected version 1"));
        }
        check_schema(&self.input_schema, "/inputSchema", &mut issues);
        check_schema(&self.output_schema, "/outputSchema", &mut issues);
        if let Some(l) = &self.limits {
            for (name, value, max) in [
                (
                    "maxInvocations",
                    l.max_invocations,
                    MAX_WORKFLOW_INVOCATIONS,
                ),
                ("maxParallel", l.max_parallel, MAX_WORKFLOW_PARALLEL),
                ("maxAttempts", l.max_attempts, MAX_WORKFLOW_ATTEMPTS),
            ] {
                issues.extend(bounded(&format!("/limits/{name}"), value, max).err());
            }
        }
        self.root.check("/root", 0, &mut 0, &mut issues);
        if !fits_json(self, MAX_WORKFLOW_DEFINITION_BYTES) {
            issues.push(invalid("", "serialized definition exceeds 256 KiB"));
        }
        issues
    }
}

fn check_schema(schema: &Map<String, Value>, path: &str, issues: &mut Vec<InvalidWorkflow>) {
    if validate_workflow_output_schema(schema).is_err() {
        issues.push(invalid(
            path,
            "invalid or oversized schema, forbidden regex or unsupported reference",
        ));
    }
}

impl WorkflowNode {
    fn check_handlers(
        &self,
        path: &str,
        depth: usize,
        count: &mut usize,
        issues: &mut Vec<InvalidWorkflow>,
    ) {
        let retry = match self {
            Self::Agent(a) => a.retry,
            Self::Tool(t) => t.retry,
            _ => None,
        };
        if let Some(r) = retry {
            for (field, ok) in [
                ("maxAttempts", (1..=5).contains(&r.max_attempts)),
                ("initialDelayMs", r.initial_delay_ms <= r.max_delay_ms),
                ("maxDelayMs", r.max_delay_ms <= 86_400_000),
                ("backoffRate", (1.0..=100.0).contains(&r.backoff_rate)),
            ] {
                if !ok {
                    issues.push(invalid(
                        format!("{path}/retry/{field}"),
                        "invalid retry bound",
                    ));
                }
            }
        }
        for (i, handler) in self.handlers().iter().enumerate() {
            if handler.codes.is_empty() {
                issues.push(invalid(
                    format!("{path}/catch/{i}/codes"),
                    "expected at least one failure code",
                ));
            }
            handler
                .then
                .check(&format!("{path}/catch/{i}/then"), depth + 1, count, issues);
        }
    }

    fn check(
        &self,
        path: &str,
        depth: usize,
        count: &mut usize,
        issues: &mut Vec<InvalidWorkflow>,
    ) {
        *count += 1;
        if *count > MAX_WORKFLOW_NODES {
            issues.push(invalid(path, "too many nodes"));
            return;
        }
        if depth > MAX_WORKFLOW_DEPTH {
            issues.push(invalid(path, "node nested too deeply"));
            return;
        }
        if !valid_id(self.id()) {
            issues.push(invalid(format!("{path}/id"), "invalid node id"));
        }
        self.check_handlers(path, depth, count, issues);
        match self {
            Self::Agent(agent) => agent.check(path, issues),
            Self::Tool(t) => check_tool(t, path, issues),
            Self::Value { value, .. } => {
                value.check(&format!("{path}/value"), 0, issues);
            }
            Self::Sequence { steps, .. }
            | Self::Parallel {
                branches: steps, ..
            } => {
                let field = if matches!(self, Self::Sequence { .. }) {
                    "steps"
                } else {
                    "branches"
                };
                issues.extend(bounded(&format!("{path}/{field}"), steps.len(), 64).err());
                for (index, child) in steps.iter().enumerate() {
                    child.check(&format!("{path}/{field}/{index}"), depth + 1, count, issues);
                }
            }
            Self::Map {
                items,
                key,
                max_items,
                body,
                ..
            } => {
                issues.extend(
                    bounded(
                        &format!("{path}/maxItems"),
                        *max_items,
                        MAX_WORKFLOW_MAP_ITEMS,
                    )
                    .err(),
                );
                items.check(&format!("{path}/items"), 0, issues);
                if let Some(key) = key {
                    key.check(&format!("{path}/key"), 0, issues);
                }
                body.check(&format!("{path}/body"), depth + 1, count, issues);
            }
            Self::Repeat {
                max_rounds,
                until,
                body,
                ..
            } => {
                issues.extend(
                    bounded(
                        &format!("{path}/maxRounds"),
                        *max_rounds,
                        MAX_WORKFLOW_ROUNDS,
                    )
                    .err(),
                );
                until.check(&format!("{path}/until"), 0, issues);
                body.check(&format!("{path}/body"), depth + 1, count, issues);
            }
            Self::If {
                condition,
                when_true,
                when_false,
                ..
            } => {
                condition.check(&format!("{path}/condition"), 0, issues);
                when_true.check(&format!("{path}/whenTrue"), depth + 1, count, issues);
                if let Some(otherwise) = when_false {
                    otherwise.check(&format!("{path}/whenFalse"), depth + 1, count, issues);
                }
            }
        }
    }
}

impl WorkflowAgentNode {
    fn check(&self, path: &str, issues: &mut Vec<InvalidWorkflow>) {
        if self.agent.validate().is_err() {
            issues.push(invalid(format!("{path}/agent"), "invalid agent"));
        }
        if let Some(schema) = &self.output_schema {
            check_schema(schema, &format!("{path}/outputSchema"), issues);
        }
        if self
            .phase
            .as_deref()
            .is_some_and(|phase| !valid_text(phase, MAX_WORKFLOW_LABEL_LENGTH))
        {
            issues.push(invalid(format!("{path}/phase"), "invalid phase"));
        }
        for (field, parts) in [
            ("prompt", Some(&self.prompt)),
            ("label", self.label.as_ref()),
        ] {
            let Some(parts) = parts else { continue };
            issues.extend(bounded(&format!("{path}/{field}"), parts.len(), 64).err());
            for (index, part) in parts.iter().enumerate() {
                let location = format!("{path}/{field}/{index}");
                match part {
                    WorkflowTemplatePart::Text(text) if text.is_empty() => {
                        issues.push(invalid(location, "empty template text"));
                    }
                    WorkflowTemplatePart::Text(_) => (),
                    WorkflowTemplatePart::Expression(expression) => {
                        expression.check(&location, 0, issues);
                    }
                }
            }
        }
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
    fn check(&self, path: &str, depth: usize, issues: &mut Vec<InvalidWorkflow>) {
        if depth > MAX_WORKFLOW_DEPTH {
            issues.push(invalid(path, "expression nested too deeply"));
            return;
        }
        let valid_name = |name: &str| !name.is_empty() && name.encode_utf16().count() <= 128;
        match self {
            Self::Literal { .. } | Self::Index {} | Self::Round {} => (),
            Self::Failure { path: segments }
            | Self::Input { path: segments }
            | Self::Item { path: segments }
            | Self::Previous { path: segments }
            | Self::Step { path: segments, .. } => {
                if let Self::Step { id, .. } = self
                    && !valid_id(id)
                {
                    issues.push(invalid(format!("{path}/id"), "invalid step id"));
                }
                if segments.len() > 16
                    || segments.iter().any(|segment| match segment {
                        WorkflowPathSegment::Name(name) => !valid_name(name),
                        WorkflowPathSegment::Index(index) => *index > 9_007_199_254_740_991,
                    })
                {
                    issues.push(invalid(format!("{path}/path"), "invalid lookup path"));
                }
            }
            Self::Add { left, right }
            | Self::Subtract { left, right }
            | Self::Multiply { left, right }
            | Self::Divide { left, right }
            | Self::Compare { left, right, .. } => {
                left.check(&format!("{path}/left"), depth + 1, issues);
                right.check(&format!("{path}/right"), depth + 1, issues);
            }
            Self::Coalesce { of }
            | Self::StringConcat { of }
            | Self::All { of }
            | Self::Any { of }
            | Self::Concat { of } => {
                if !matches!(self, Self::StringConcat { .. }) {
                    issues.extend(bounded(&format!("{path}/of"), of.len(), 32).err());
                }
                for (index, item) in of.iter().enumerate() {
                    item.check(&format!("{path}/of/{index}"), depth + 1, issues);
                }
            }
            Self::Not { of } | Self::Length { of } | Self::IsNull { of } | Self::Compact { of } => {
                of.check(&format!("{path}/of"), depth + 1, issues);
            }
            Self::Object { fields } => {
                for (key, field) in fields {
                    if !valid_name(key) {
                        issues.push(invalid(format!("{path}/fields"), "invalid field name"));
                    }
                    field.check(
                        &format!(
                            "{path}/fields/{}",
                            key.replace('~', "~0").replace('/', "~1")
                        ),
                        depth + 1,
                        issues,
                    );
                }
            }
            Self::Array { items } => {
                if items.len() > 64 {
                    issues.push(invalid(format!("{path}/items"), "too many elements"));
                }
                for (index, item) in items.iter().enumerate() {
                    item.check(&format!("{path}/items/{index}"), depth + 1, issues);
                }
            }
        }
    }
}
