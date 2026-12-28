// file-length-exemption: Agent and workflow resolution share a compiler that tracks pinned dependencies across the catalog.
use super::{
    CatalogDefinition, Invalid, NotFound, Refusal, Refused, Result, StoreError, canonical_digest,
};
use crate::access::profiles::{ProfileRevision, allows_reasoning_effort, effective_model};
use patina_contracts::{
    ApplicationId,
    v1::{
        AgentDefinition, AgentSelector, CatalogIssue, DefinitionIdentity, ErrorCode, GatewayEffect,
        GatewayTarget, WorkflowDefinition, WorkflowNode, WorkflowSelector, storable_value,
    },
};
use patina_runtime::workflow::{output_validator, workflow_issues};
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, PgConnection, Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

// A root can already retain 255 workflows plus its own definition.
const MAX_CALLABLE_WORKFLOWS: usize = 255;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AgentRole {
    Root,
    TeamMember,
    WorkflowStep,
    QueuedChild,
}

impl AgentRole {
    fn can_call_workflows(self) -> bool {
        match self {
            Self::Root | Self::TeamMember | Self::WorkflowStep => true,
            Self::QueuedChild => false,
        }
    }
}

struct GatewayPolicy {
    generation: i64,
    ceiling: Value,
    rules: crate::gateway::user_catalog::CatalogRules,
}

struct Compiler<'a> {
    gateway_policy: Option<GatewayPolicy>,
    publishes_gateway_agent: bool,
    target_count: usize,
    requires_planning: bool,
    visiting: Vec<Named>,
    step_workflows: serde_json::Map<String, Value>,
    tx: &'a mut PgConnection,
    app: Uuid,
    issues: Option<Vec<CatalogIssue>>,
    remaining: usize,
    bodies: Vec<(&'static str, String)>,
    profiles: Vec<(String, i32)>,
}

pub(crate) struct Resolved<T> {
    pub id: Uuid,
    pub identity: DefinitionIdentity,
    pub body: T,
    pub targets: Value,
    pub has_step_workflows: bool,
    pub requires_planning: bool,
}
type Named = Option<(Uuid, i32)>;
fn exact(id: Uuid, n: u64) -> Result<Named> {
    Ok(Some((id, i32::try_from(n).map_err(|_| Refused(NotFound))?)))
}
fn identity(name: Named, digest: String) -> DefinitionIdentity {
    match name {
        Some((id, version)) => DefinitionIdentity::Catalog {
            id,
            version,
            digest,
        },
        None => DefinitionIdentity::Inline { digest },
    }
}

impl<'a> Compiler<'a> {
    fn new(tx: &'a mut PgConnection, app: ApplicationId) -> Self {
        Self {
            target_count: 0,
            gateway_policy: None,
            publishes_gateway_agent: false,
            requires_planning: false,
            visiting: vec![],
            step_workflows: serde_json::Map::new(),
            tx,
            app: app.0,
            issues: None,
            remaining: 2 * 1024 * 1024,
            bodies: vec![],
            profiles: vec![],
        }
    }
    // Validation uses a consistent read-only snapshot. Publication and admission
    // lock the exact dependencies until their pins are durable.
    fn lookup(&self, sql: &'static str, lock: &str) -> AssertSqlSafe<String> {
        AssertSqlSafe(if self.issues.is_some() {
            sql.to_owned()
        } else {
            format!("{sql} FOR SHARE{lock}")
        })
    }

    fn issue(&mut self, path: &str, reason: Refusal, message: &str) -> Result<()> {
        let Some(issues) = &mut self.issues else {
            return Err(Refused(reason));
        };
        let code = match reason {
            NotFound => ErrorCode::NotFound,
            Refusal::Unsupported => ErrorCode::UnsupportedCapability,
            Refusal::WorkersUpdating => ErrorCode::Unavailable,
            Refusal::AuthorityExceeded => ErrorCode::AuthorityExceeded,
            _ => ErrorCode::InvalidRequest,
        };
        issues.push(CatalogIssue {
            path: path.into(),
            code,
            message: message.into(),
        });
        Ok(())
    }

    fn dependency<T>(&mut self, result: Result<T>, path: &str) -> Result<Option<T>> {
        match result {
            Ok(value) => Ok(Some(value)),
            Err(Refused(reason)) => {
                let message = match reason {
                    NotFound => "Dependency unavailable.",
                    Refusal::AuthorityExceeded => "Gateway access unavailable.",
                    Refusal::Unsupported => "Incompatible dependency or profile settings.",
                    _ => "Invalid definition or dependency limit exceeded.",
                };
                self.issue(path, reason, message)?;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    async fn load(&mut self, kind: &str, id: Uuid, n: i32) -> Result<(Value, String)> {
        query_as(
            self.lookup("SELECT d.body, e.name FROM catalog_entry e
             JOIN catalog_version v ON (v.application_id,v.entry_id)=(e.application_id,e.id)
             JOIN catalog_definition d ON (d.application_id,d.kind,d.digest)=(v.application_id,v.kind,v.definition_digest)
             WHERE e.application_id=$1 AND e.id=$2 AND e.kind=$3 AND v.version=$4
               AND e.archived_at IS NULL"," OF e"),
        )
        .bind(self.app).bind(id).bind(kind).bind(n)
        .fetch_optional(&mut *self.tx).await?.ok_or(Refused(NotFound))
    }

    async fn retain(&mut self, kind: &'static str, body: &Value) -> Result<String> {
        let size = serde_json::to_vec(body)?.len();
        if size > 262_144 || self.bodies.len() >= 256 || !storable_value(body) {
            return Err(Refused(Invalid));
        }
        self.remaining = self.remaining.checked_sub(size).ok_or(Refused(Invalid))?;
        let digest = canonical_digest(&format!("patina/{kind}/v1"), body)?;
        if self.issues.is_some() {
            self.bodies.push((kind, digest.clone()));
            return Ok(digest);
        }
        // A retention sweep may retire the final reference between the insert
        // and lock. Retry the insert if that row disappeared.
        loop {
            let inserted = query(
                "INSERT INTO catalog_definition(application_id,kind,format_version,digest,body)
                 VALUES($1,$2,1,$3,$4) ON CONFLICT DO NOTHING",
            )
            .bind(self.app)
            .bind(kind)
            .bind(&digest)
            .bind(body)
            .execute(&mut *self.tx)
            .await?;
            if inserted.rows_affected() == 1 {
                break;
            }
            let same = query_scalar::<_, bool>(
                "SELECT body=$4 FROM catalog_definition
                 WHERE application_id=$1 AND kind=$2 AND digest=$3 FOR KEY SHARE",
            )
            .bind(self.app)
            .bind(kind)
            .bind(&digest)
            .bind(body)
            .fetch_optional(&mut *self.tx)
            .await?;
            match same {
                Some(true) => break,
                Some(false) => return Err(StoreError::InvalidPolicy.into()),
                None => (),
            }
        }
        self.bodies.push((kind, digest.clone()));
        Ok(digest)
    }

    async fn load_agent(&mut self, selector: &AgentSelector) -> Result<(AgentDefinition, Named)> {
        let (raw, named) = match selector {
            AgentSelector::Inline { definition } => (serde_json::to_value(definition)?, None),
            AgentSelector::Catalog { id, version } => {
                let named = exact(*id, version.get())?;
                (
                    self.load(
                        "agent",
                        *id,
                        i32::try_from(version.get()).map_err(|_| Refused(NotFound))?,
                    )
                    .await?
                    .0,
                    named,
                )
            }
        };
        Ok((serde_json::from_value(raw)?, named))
    }

    async fn agent_tools(
        &mut self,
        agent: &AgentDefinition,
        role: AgentRole,
        settings: &Value,
        capabilities: &Value,
        path: impl Fn(&str) -> String,
    ) -> Result<Vec<&'static str>> {
        let mut unsupported = Vec::new();
        // Workers deserialize pinned step, member and child definitions with
        // deny_unknown_fields, even when planning is explicitly false.
        self.requires_planning |=
            role != AgentRole::Root && agent.tools.as_ref().is_some_and(|t| t.planning.is_some());
        if let Some(tools) = &agent.tools {
            if tools.delegation == Some(true) && settings["delegate"] != true {
                unsupported.push("tools/delegation");
            }
            if tools.questions == Some(true) && settings["askUser"] != true {
                unsupported.push("tools/questions");
            }
            if tools
                .workflows
                .as_ref()
                .is_some_and(|w| !w.is_empty() && capabilities["tools"] != true)
            {
                unsupported.push("tools/workflows");
            }
            if let Some(names) = &tools.gateway {
                for (i, name) in names.iter().enumerate() {
                    if !crate::gateway::policy_allows(settings.pointer("/toolPolicy/gateway"), name)
                    {
                        self.issue(
                            &path(&format!("tools/gateway/{i}")),
                            Refusal::Unsupported,
                            "Gateway tool outside profile policy.",
                        )?;
                    }
                }
            }
            if let Some(ids) = &tools.external {
                let allowed: Vec<Uuid> = query_scalar(self.lookup(
                    "SELECT id FROM mcp_server WHERE application_id=$1 AND id=ANY($2) AND enabled",
                    "",
                ))
                .bind(self.app)
                .bind(ids)
                .fetch_all(&mut *self.tx)
                .await?;
                for (i, id) in ids.iter().enumerate() {
                    if !allowed.contains(id) {
                        self.issue(
                            &path(&format!("tools/external/{i}")),
                            NotFound,
                            "Server unavailable.",
                        )?;
                    }
                }
            }
        }
        Ok(unsupported)
    }

    async fn agent(
        &mut self,
        agent: AgentDefinition,
        named: Named,
        role: AgentRole,
        base: &str,
    ) -> Result<(AgentDefinition, DefinitionIdentity, String, ProfileRevision)> {
        // Pin direct targets in the same snapshot. Each queued child pins its
        // own split dependencies at admission.
        if let Some(children) = agent.tools.as_ref().and_then(|t| t.children.as_ref()) {
            for (index, child) in children.iter().take(8).enumerate() {
                let path = format!("{base}/tools/children/{index}");
                let loaded = self.load_agent(&child.selector()).await;
                if let Some((body, identity)) = self.dependency(loaded, &path)? {
                    let result = self
                        .agent_body(body, identity, AgentRole::QueuedChild, &path)
                        .await;
                    self.dependency(result, &path)?;
                }
            }
        }
        self.agent_body(agent, named, role, base).await
    }

    async fn agent_body(
        &mut self,
        mut agent: AgentDefinition,
        named: Named,
        role: AgentRole,
        base: &str,
    ) -> Result<(AgentDefinition, DefinitionIdentity, String, ProfileRevision)> {
        let path = |field: &str| {
            if named.is_some() {
                base.to_owned()
            } else {
                format!("{base}/{field}")
            }
        };
        for field in agent.invalid_fields() {
            self.issue(
                &path(&field.replace('.', "/")),
                Invalid,
                "Invalid agent field.",
            )?;
        }
        if agent.profile.id.0.contains('\0') {
            return Err(Refused(Invalid));
        }
        if !role.can_call_workflows()
            && agent
                .tools
                .as_ref()
                .and_then(|t| t.workflows.as_ref())
                .is_some_and(|w| !w.is_empty())
        {
            self.issue(
                &path("tools/workflows"),
                Invalid,
                "Nested agents cannot call workflows.",
            )?;
        }
        let revision =
            i32::try_from(agent.profile.revision.get()).map_err(|_| Refused(NotFound))?;
        let profile:ProfileRevision = query_as(
            self.lookup("SELECT p.profile_id,p.revision,p.adapter_kind::text,p.adapter,p.capabilities,p.settings,p.credential_ref,p.deadline_ms,p.max_model_calls, p.max_output_tokens,p.created_at,p.allowed_models
             FROM application_profile a JOIN profile_revision p ON p.profile_id=a.profile_id
            WHERE a.application_id=$1 AND a.profile_id=$2 AND p.revision=$3 AND p.adapter='patina' AND p.adapter_kind='agent'"," OF a,p"))
            .bind(self.app)
            .bind(&agent.profile.id.0)
            .bind(revision)
            .fetch_optional(&mut *self.tx)
            .await?
            .ok_or(Refused(NotFound))?;
        let settings = &profile.settings;
        let default = effective_model(settings, None);
        let limits = agent.limits.unwrap_or_default();
        let mut unsupported = self
            .agent_tools(&agent, role, settings, &profile.capabilities, path)
            .await?;
        if agent
            .model
            .as_ref()
            .is_some_and(|m| Some(m.as_str()) != default && !profile.allowed_models.contains(m))
        {
            unsupported.push("model");
        }
        if !allows_reasoning_effort(
            settings,
            agent.model.as_deref().or(default),
            agent
                .reasoning_effort
                .map(patina_contracts::v1::ReasoningEffort::as_str),
        ) {
            unsupported.push("reasoningEffort");
        }
        if agent
            .output_schema
            .as_ref()
            .is_some_and(|s| !profile.supports_structured_output() || output_validator(s).is_err())
        {
            unsupported.push("outputSchema");
        }
        if limits.deadline_ms.is_some_and(|d| {
            d.get() > u64::from(profile.deadline_ms.unwrap_or(i32::MAX).unsigned_abs())
        }) {
            unsupported.push("limits/deadlineMs");
        }
        if limits
            .max_output_tokens
            .is_some_and(|d| i32::try_from(d.get()).unwrap_or(i32::MAX) > profile.max_output_tokens)
            || !profile.supports_output_limit(limits.max_output_tokens)
        {
            unsupported.push("limits/maxOutputTokens");
        }
        for field in unsupported {
            self.issue(
                &path(field),
                Refusal::Unsupported,
                "Setting exceeds the pinned profile's capabilities.",
            )?;
        }
        if agent.model.is_none() {
            agent.model = default.map(str::to_owned);
        }
        let digest = self.retain("agent", &serde_json::to_value(&agent)?).await?;
        self.profiles.push((agent.profile.id.0.clone(), revision));
        Ok((agent, identity(named, digest.clone()), digest, profile))
    }

    async fn gateway_policy(&mut self) -> Result<&GatewayPolicy> {
        if let Some(ref policy) = self.gateway_policy {
            return Ok(policy);
        }
        let (generation, ceiling, rules): (i64, Value, Value) = query_as(self.lookup(
            "SELECT s.registration_generation,s.tool_ceiling,to_jsonb(s)->'user_catalog_rules'
             FROM mcp_server_policy s JOIN application a ON a.id=s.application_id
             AND a.gateway_registration_generation=s.registration_generation
             WHERE s.application_id=$1 AND s.enabled AND a.tool_gateway_url IS NOT NULL
               AND to_jsonb(s)->>'user_catalog_rules' IS NOT NULL",
            " OF s",
        ))
        .bind(self.app)
        .fetch_optional(&mut *self.tx)
        .await?
        .ok_or(Refused(Refusal::AuthorityExceeded))?;
        let rules = crate::gateway::user_catalog::CatalogRules::parse(rules)
            .ok_or(Refused(Refusal::AuthorityExceeded))?;
        Ok(self.gateway_policy.insert(GatewayPolicy {
            generation,
            ceiling,
            rules,
        }))
    }

    async fn gateway(&mut self, contract: &mut GatewayTarget, path: &str) -> Result<i64> {
        let policy = self.gateway_policy().await?;
        let generation = policy.generation;
        if !crate::gateway::policy_allows(Some(&policy.ceiling), &contract.name)
            || !policy
                .rules
                .allows(&contract.name, contract.effect == GatewayEffect::Write)
        {
            return Err(Refused(Refusal::AuthorityExceeded));
        }
        if output_validator(&contract.input_schema).is_err() {
            return Err(Refused(Refusal::Unsupported));
        }
        let digest = canonical_digest("patina/gateway/v1", &contract.input_schema)?;
        if contract
            .schema_digest
            .as_ref()
            .is_some_and(|s| s != &digest)
        {
            self.issue(
                &format!("{path}/schemaDigest"),
                Refusal::Unsupported,
                "Assertion differs from the input schema.",
            )?;
        }
        contract.schema_digest = Some(digest);
        Ok(generation)
    }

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

    async fn workflow(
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

    async fn callable_workflows(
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

    async fn root_agent(
        &mut self,
        selector: &AgentSelector,
        role: AgentRole,
    ) -> Result<(AgentDefinition, DefinitionIdentity, String, Value)> {
        let (mut agent, named) = self.load_agent(selector).await?;
        let workflows = self
            .callable_workflows(&mut agent, role, "/definition", named.is_some())
            .await?;
        let (body, pin, digest, _) = self.agent(agent, named, role, "/definition").await?;
        Ok((body, pin, digest, Value::Array(workflows)))
    }

    fn add_step_workflows(&mut self, manifest: &mut Value) {
        if !self.step_workflows.is_empty() {
            manifest["stepWorkflows"] = Value::Object(std::mem::take(&mut self.step_workflows));
        }
    }

    async fn snapshot(&mut self, root: &DefinitionIdentity, targets: &Value) -> Result<Uuid> {
        let mut manifest = json!({"formatVersion":1,"root":root,"targets":targets,"profiles":self.profiles,"definitions":self.bodies});
        self.add_step_workflows(&mut manifest);
        if self.requires_planning {
            manifest["requiresPlanning"] = json!(true);
        }
        let digest = canonical_digest("patina/snapshot/v1", &manifest)?;
        let id: Uuid = query_scalar(
            "INSERT INTO execution_snapshot(application_id,digest,manifest) VALUES($1,$2,$3) RETURNING id",
        )
        .bind(self.app).bind(digest).bind(manifest).fetch_one(&mut *self.tx).await?;
        for (kind, digest) in &self.bodies {
            query(
                "INSERT INTO execution_snapshot_definition VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
            )
            .bind(self.app)
            .bind(id)
            .bind(kind)
            .bind(digest)
            .execute(&mut *self.tx)
            .await?;
        }
        for (profile, rev) in &self.profiles {
            query(
                "INSERT INTO execution_snapshot_profile VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
            )
            .bind(self.app)
            .bind(id)
            .bind(profile)
            .bind(rev)
            .execute(&mut *self.tx)
            .await?;
        }
        Ok(id)
    }
}

struct CompiledWorkflow {
    body: WorkflowDefinition,
    completed: Value,
    pin: DefinitionIdentity,
    targets: Value,
    digest: String,
    name: String,
}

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

pub(crate) struct Completed {
    pub(crate) digest: String,
    pub(crate) body: CatalogDefinition,
}

pub(crate) struct Validation {
    pub(crate) completed: Option<Completed>,
    pub(crate) issues: Vec<CatalogIssue>,
}

impl Compiler<'_> {
    async fn compile(&mut self, definition: CatalogDefinition) -> Result<Completed> {
        let compiled = match definition {
            CatalogDefinition::Agent(definition) => {
                let (body, _, digest, _) = self
                    .root_agent(&AgentSelector::Inline { definition }, AgentRole::Root)
                    .await?;
                Completed {
                    digest,
                    body: CatalogDefinition::Agent(Box::new(body)),
                }
            }
            CatalogDefinition::Workflow(definition) => {
                let workflow = self
                    .workflow(
                        &WorkflowSelector::Inline { definition },
                        "/definition",
                        false,
                    )
                    .await?;
                Completed {
                    digest: workflow.digest,
                    body: CatalogDefinition::Workflow(serde_json::from_value(workflow.completed)?),
                }
            }
        };
        if self.publishes_gateway_agent {
            let registration = self.gateway_policy().await.map(|_| ());
            self.dependency(registration, "/definition")?;
        }
        if !self.step_workflows.is_empty()
            && !crate::admin::readiness::nested_workflow_fleet_ready(self.tx).await?
        {
            self.issue(
                "/definition",
                Refusal::WorkersUpdating,
                "The worker fleet is not ready for workflow calls from agent steps.",
            )?;
        }
        Ok(compiled)
    }
}

pub(super) async fn prepare_publication(
    tx: &mut PgConnection,
    app: ApplicationId,
    definition: CatalogDefinition,
) -> Result<Completed> {
    Compiler::new(tx, app).compile(definition).await
}

pub(crate) async fn validate_in(
    tx: &mut Transaction<'_, Postgres>,
    app: ApplicationId,
    definition: CatalogDefinition,
) -> Result<Validation> {
    query_scalar::<_, Uuid>("SELECT id FROM application WHERE id=$1")
        .bind(app.0)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Refused(NotFound))?;
    let path = match &definition {
        CatalogDefinition::Agent(_) => "/definition/profile",
        CatalogDefinition::Workflow(_) => "/definition",
    };
    let mut c = Compiler::new(tx, app);
    c.issues = Some(vec![]);
    let compiled = c.compile(definition).await;
    let completed = c.dependency(compiled, path)?;
    let issues = c.issues.unwrap_or_default();
    Ok(Validation {
        completed: if issues.is_empty() { completed } else { None },
        issues,
    })
}

pub(crate) async fn resolve_agent(
    tx: &mut PgConnection,
    app: ApplicationId,
    selector: &AgentSelector,
    role: AgentRole,
) -> Result<Resolved<AgentDefinition>> {
    if !super::workers_compatible(tx).await? {
        return Err(Refused(Refusal::WorkersUpdating));
    }
    let mut c = Compiler::new(tx, app);
    let (body, identity, _, targets) = Box::pin(c.root_agent(selector, role)).await?;
    let has_step_workflows = !c.step_workflows.is_empty();
    let id = c.snapshot(&identity, &targets).await?;
    Ok(Resolved {
        id,
        identity,
        body,
        targets,
        has_step_workflows,
        requires_planning: c.requires_planning,
    })
}
pub(crate) async fn resolve_workflow(
    tx: &mut PgConnection,
    app: ApplicationId,
    selector: &WorkflowSelector,
) -> Result<Resolved<WorkflowDefinition>> {
    if !super::workers_compatible(tx).await? {
        return Err(Refused(Refusal::WorkersUpdating));
    }
    let mut c = Compiler::new(tx, app);
    let CompiledWorkflow {
        body,
        pin: identity,
        targets,
        ..
    } = Box::pin(c.workflow(selector, "/definition", false)).await?;
    let has_step_workflows = !c.step_workflows.is_empty();
    let id = c.snapshot(&identity, &targets).await?;
    Ok(Resolved {
        id,
        identity,
        body,
        targets,
        has_step_workflows,
        requires_planning: c.requires_planning,
    })
}

// Expand catalog references without retaining a snapshot or taking row locks.
pub(crate) async fn preview(
    tx: &mut PgConnection,
    app: ApplicationId,
    kind: &str,
    body: Value,
) -> Result<Value> {
    let mut c = Compiler::new(tx, app);
    c.issues = Some(vec![]);
    let mut result = if kind == "agent" {
        let (agent, _, _, targets) = c
            .root_agent(
                &AgentSelector::Inline {
                    definition: serde_json::from_value(body)?,
                },
                AgentRole::Root,
            )
            .await?;
        json!({"caller":agent,"targets":targets})
    } else {
        let plan = c
            .workflow(
                &WorkflowSelector::Inline {
                    definition: serde_json::from_value(body)?,
                },
                "/definition",
                false,
            )
            .await?;
        json!({"targets":[{"body":plan.body,"targets":plan.targets,"digest":plan.digest}]})
    };
    if c.issues.as_ref().is_some_and(|i| !i.is_empty()) {
        return Err(Refused(Invalid));
    }
    c.add_step_workflows(&mut result);
    Ok(result)
}
