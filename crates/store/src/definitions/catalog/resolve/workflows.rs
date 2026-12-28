use patina_contracts::v1::{
    AgentDefinition, AgentSelector, DefinitionIdentity, WorkflowDefinition, WorkflowSelector,
};
use patina_runtime::workflow::{output_validator, workflow_issues};
use serde_json::{Value, json};

use super::leaves::{Leaf, leaves};
use super::{
    AgentRole, Compiler, Invalid, Named, NotFound, Refusal, Refused, Result, exact, identity,
};

// A root can already retain 255 workflows plus its own definition.
const MAX_CALLABLE_WORKFLOWS: usize = 255;

pub(super) struct CompiledWorkflow {
    pub(super) body: WorkflowDefinition,
    pub(super) completed: Value,
    pub(super) pin: DefinitionIdentity,
    pub(super) targets: Value,
    pub(super) digest: String,
    name: String,
}

impl Compiler<'_> {
    async fn load_workflow(
        &mut self,
        selector: &WorkflowSelector,
    ) -> Result<(WorkflowDefinition, Named, String)> {
        let (raw, named, name) = match selector {
            WorkflowSelector::Inline { definition } => (
                serde_json::to_value(definition)?,
                None,
                definition.root.id().to_owned(),
            ),
            WorkflowSelector::Catalog { id, version } => {
                let (raw, name) = self
                    .load(
                        "workflow",
                        *id,
                        i32::try_from(version.get()).map_err(|_| Refused(NotFound))?,
                    )
                    .await?;
                (raw, exact(*id, version.get())?, name)
            }
        };

        Ok((serde_json::from_value(raw)?, named, name))
    }

    pub(super) async fn workflow(
        &mut self,
        selector: &WorkflowSelector,
        base: &str,
        published_parent: bool,
    ) -> Result<CompiledWorkflow> {
        let key = match selector {
            WorkflowSelector::Catalog { id, version } => exact(*id, version.get())?,
            WorkflowSelector::Inline { .. } => None,
        };
        if self.visiting.len() >= patina_contracts::v1::MAX_WORKFLOW_DEPTH
            || (key.is_some() && self.visiting.contains(&key))
        {
            return Err(Refused(Invalid));
        }
        self.visiting.push(key);
        let result = self
            .compile_workflow(selector, base, published_parent)
            .await;
        self.visiting.pop();
        result
    }

    async fn complete_leaves(
        &mut self,
        body: &mut WorkflowDefinition,
        base: &str,
        published: bool,
    ) -> Result<(Value, serde_json::Map<String, Value>)> {
        let mut targets = json!({});
        let mut calls = serde_json::Map::new();
        // Complete contracts before hashing. Catalog agent selectors remain exact
        // references in the published body and expand only in the execution plan.
        for (path, node) in leaves(&mut body.root, base) {
            if matches!(node, Leaf::Agent(.., true)) {
                self.publishes_gateway_agent = true;
            }
            if let Leaf::Agent(id, AgentSelector::Inline { definition }, ..) = node {
                let pins = self
                    .callable_workflows(
                        definition,
                        AgentRole::WorkflowStep,
                        &format!("{path}/agent/definition"),
                        published,
                    )
                    .await?;
                if !pins.is_empty() {
                    calls.insert(id.to_owned(), Value::Array(pins));
                }
            } else if let Leaf::Tool(id, contract, output) = node {
                if output_validator(output).is_err() {
                    self.issue(
                        &format!("{path}/outputSchema"),
                        Invalid,
                        "Invalid output schema.",
                    )?;
                }
                let location = format!("{path}/target");
                let result = self.gateway(contract, &location).await;
                if let Some(generation) = self.dependency(result, &location)? {
                    targets[id] = json!({"kind":"tool","sourceId":contract.source_id,"name":contract.name,"effect":contract.effect,"schemaDigest":contract.schema_digest,"generation":generation});
                }
            }
        }
        Ok((targets, calls))
    }

    async fn compile_workflow(
        &mut self,
        selector: &WorkflowSelector,
        base: &str,
        published_parent: bool,
    ) -> Result<CompiledWorkflow> {
        let (mut body, named, name) = self.load_workflow(selector).await?;
        for issue in workflow_issues(&body) {
            self.issue(&format!("{base}{}", issue.path), Invalid, &issue.reason)?;
        }
        let (mut targets, mut calls) = self
            .complete_leaves(&mut body, base, published_parent || named.is_some())
            .await?;
        let completed = serde_json::to_value(&body)?;
        let digest = self.retain("workflow", &completed).await?;
        for (path, node) in leaves(&mut body.root, base) {
            if let Leaf::Agent(id, selector, output, limits, gateway) = node {
                let location = format!("{path}/agent");
                let loaded = self.load_agent(selector).await;
                let Some((mut agent, named)) = self.dependency(loaded, &location)? else {
                    continue;
                };
                if named.is_some() {
                    let start = self.issues.as_ref().map_or(0, Vec::len);
                    let pins = self
                        .callable_workflows(&mut agent, AgentRole::WorkflowStep, &location, true)
                        .await?;
                    self.attribute_to_selector(start, &location);
                    if !pins.is_empty() {
                        calls.insert(id.to_owned(), Value::Array(pins));
                    }
                }
                let base_agent = if named.is_some() {
                    location.clone()
                } else {
                    format!("{location}/definition")
                };
                let path_agent = if named.is_some() {
                    location
                } else {
                    format!("{location}/definition/profile")
                };
                let result = self
                    .agent(agent, named, AgentRole::WorkflowStep, &base_agent)
                    .await;
                let Some((agent, pin, _, profile)) = self.dependency(result, &path_agent)? else {
                    continue;
                };
                if gateway && profile.capabilities["tools"] != true {
                    self.issue(
                        &format!("{path}/gateway"),
                        Refusal::Unsupported,
                        "The pinned profile cannot use tools.",
                    )?;
                }
                if output.is_some() && !profile.supports_structured_output() {
                    self.issue(
                        &format!("{path}/outputSchema"),
                        Refusal::Unsupported,
                        "The pinned profile does not support structured output.",
                    )?;
                }
                if !profile.supports_output_limit(limits.and_then(|l| l.max_output_tokens)) {
                    self.issue(
                        &format!("{path}/limits/maxOutputTokens"),
                        Refusal::Unsupported,
                        "The pinned profile cannot enforce this output token limit.",
                    )?;
                }
                if let Some(schema) = output
                    && (output_validator(schema).is_err()
                        || agent.output_schema.as_ref().is_some_and(|s| s != schema))
                {
                    self.issue(
                        &format!("{path}/outputSchema"),
                        Invalid,
                        "Invalid or incompatible output schema.",
                    )?;
                }
                targets[id] = json!({"kind":"agent","agent":pin,"profile":agent.profile});
                *selector = AgentSelector::Inline {
                    definition: Box::new(agent),
                };
            }
        }
        // Evaluation reads the expanded plan, including every occurrence of a pinned agent.
        if serde_json::to_vec(&body)?.len() > patina_contracts::v1::MAX_WORKFLOW_DEFINITION_BYTES {
            self.issue(
                base,
                Invalid,
                "Expanded workflow definition exceeds 256 KiB.",
            )?;
        }
        if !calls.is_empty() {
            self.step_workflows
                .insert(digest.clone(), Value::Object(calls));
        }
        Ok(CompiledWorkflow {
            body,
            completed,
            pin: identity(named, digest.clone()),
            targets,
            digest,
            name,
        })
    }

    // An exact dependency's internals are outside the submitted JSON.
    fn attribute_to_selector(&mut self, start: usize, path: &str) {
        if let Some(issues) = self.issues.as_mut() {
            for issue in &mut issues[start..] {
                path.clone_into(&mut issue.path);
            }
        }
    }

    pub(super) async fn callable_workflows(
        &mut self,
        agent: &mut AgentDefinition,
        role: AgentRole,
        base: &str,
        published: bool,
    ) -> Result<Vec<Value>> {
        if !role.can_call_workflows() {
            return Ok(vec![]);
        }
        let mut workflows = Vec::new();
        for (index, selector) in agent
            .tools
            .as_mut()
            .and_then(|t| t.workflows.as_mut())
            .into_iter()
            .flatten()
            .enumerate()
        {
            let path = format!("{base}/tools/workflows/{index}");
            if self.target_count >= MAX_CALLABLE_WORKFLOWS {
                self.issue(
                    &path,
                    Invalid,
                    "More than 255 callable workflows across the snapshot.",
                )?;
                break;
            }
            self.target_count += 1;
            let start = self.issues.as_ref().map_or(0, Vec::len);
            let result =
                Box::pin(self.workflow(selector, &format!("{path}/definition"), published)).await;
            if matches!(selector, WorkflowSelector::Catalog { .. }) {
                self.attribute_to_selector(start, &path);
            }
            let Some(CompiledWorkflow {
                body,
                completed,
                pin,
                targets,
                digest,
                name,
            }) = self.dependency(result, &path)?
            else {
                continue;
            };
            if body
                .input_schema
                .get("type")
                .is_some_and(|ty| ty != "object")
            {
                let location = if matches!(selector, WorkflowSelector::Inline { .. }) {
                    format!("{path}/definition/inputSchema")
                } else {
                    path
                };
                self.issue(
                    &location,
                    Invalid,
                    "A chat workflow must accept an object as input.",
                )?;
            }
            if let WorkflowSelector::Inline { definition } = selector {
                **definition = serde_json::from_value(completed)?;
            }
            workflows.push(
                json!({"body":body,"identity":pin,"targets":targets,"digest":digest,"name":name}),
            );
        }
        Ok(workflows)
    }
}
