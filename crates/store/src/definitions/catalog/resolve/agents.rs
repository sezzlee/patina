use patina_contracts::v1::{AgentDefinition, AgentSelector, DefinitionIdentity};
use patina_runtime::workflow::output_validator;
use serde_json::Value;
use sqlx::{query_as, query_scalar};
use uuid::Uuid;

use super::{
    AgentRole, Compiler, Invalid, Named, NotFound, Refusal, Refused, Result, exact, identity,
};
use crate::access::profiles::{ProfileRevision, allows_reasoning_effort, effective_model};

impl Compiler<'_> {
    pub(super) async fn load_agent(
        &mut self,
        selector: &AgentSelector,
    ) -> Result<(AgentDefinition, Named)> {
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

    pub(super) async fn agent(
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

    pub(super) async fn root_agent(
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
}
