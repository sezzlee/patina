use std::{collections::HashMap, sync::Arc, time::Duration};

use patina_execution::MAX_RUN_RESULT_BYTES;
use patina_store::{
    execution::RunFence,
    gateway::{
        self,
        catalog::Effect,
        user_catalog::{self, BoundTool},
    },
};
use patina_tools::{
    Catalog, DispatchContext, DispatchOutcome,
    mcp::{
        self, DiscoveredTool, GatewayError,
        user_catalog::{CatalogCache, CatalogScope},
    },
};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::time::Instant;
use uuid::Uuid;

use super::{
    ServerLimit, UNAVAILABLE, call_deadline, close, contract_changed, gateway_failure, unavailable,
};
use crate::delivery::fit_result;
use crate::run_error::RunError;

pub(super) async fn confirmed(
    pool: &PgPool,
    run: RunFence,
    grant: &mut gateway::LiveGateway,
    cache: &CatalogCache,
) -> Result<Vec<BoundTool>, GatewayError> {
    grant.confirm_catalog(cache).await?;
    let tools = user_catalog::eligible(pool, run, grant)
        .await
        .map_err(|_| GatewayError::Policy)?
        .ok_or(GatewayError::Policy)?;
    tracing::debug!(count = tools.len(), "confirmed gateway tools");
    Ok(tools)
}

pub(super) struct UserTool {
    reference: String,
    source: String,
    connection: String,
    revision: String,
    digest: String,
}

pub(super) fn user_tools(
    eligible: Vec<BoundTool>,
) -> Result<HashMap<String, RemoteTool>, RunError> {
    let mut tools = HashMap::new();
    for BoundTool {
        tool,
        reference,
        digest,
    } in eligible
    {
        let read_only = tool.effect == patina_contracts::v1::GatewayEffect::Read;
        // This name also reaches evidence and intent records. Keep it opaque.
        let name = format!("mcp_user_{}", &reference[..54]);
        let remote = RemoteTool {
            original_name: tool.name,
            user: Some(UserTool {
                reference,
                source: tool.source_id,
                connection: tool.connection_id,
                revision: tool.authorization_revision,
                digest,
            }),
            effect: if read_only {
                Effect::Read
            } else {
                Effect::Write
            },
            definition: DiscoveredTool {
                description: if tool.description.trim().is_empty() {
                    "Application gateway tool".into()
                } else {
                    tool.description
                },
                input_schema: tool.input_schema,
                output_schema: tool.output_schema.map(Value::Object),
                read_only,
            },
        };
        if tools.insert(name, remote).is_some() {
            return Err(contract_changed());
        }
    }
    Ok(tools)
}

pub(super) struct RemoteTool {
    pub(super) user: Option<UserTool>,
    pub(super) original_name: String,
    pub(super) effect: Effect,
    pub(super) definition: DiscoveredTool,
}

impl RemoteTool {
    pub(super) fn identifier(&self) -> &str {
        self.user
            .as_ref()
            .map_or(&self.original_name, |u| &u.reference)
    }
}

pub(crate) struct GatewayTools<'a> {
    pub(super) catalogs: Arc<CatalogCache>,
    pub(super) scope: Option<CatalogScope>,
    pub(super) server: String,
    pub(super) tenant: String,
    pub(super) actor: String,
    pub(super) registration: i64,
    pub(super) pool: &'a PgPool,
    pub(super) run: RunFence,
    pub(super) deadline: Option<Instant>,
    pub(super) limit: Arc<ServerLimit>,
    pub(super) timeout: Duration,
    pub(super) tools: HashMap<String, RemoteTool>,
}

impl GatewayTools<'_> {
    #[cfg(test)]
    pub(crate) fn mixed_effects(pool: &PgPool, run: RunFence) -> GatewayTools<'_> {
        let tools = [
            ("mcp_fixture_write", Effect::Write),
            ("mcp_fixture_read", Effect::Read),
        ]
        .into_iter()
        .map(|(name, effect)| {
            (name.to_owned(), RemoteTool {
                user:None, original_name: name.to_owned(), effect,
                definition: serde_json::from_value(json!({
                    "description":"Access record","inputSchema":{"type":"object"},"readOnly":true
                })).unwrap(),
            })
        })
        .collect();
        GatewayTools {
            catalogs: Arc::default(),
            scope: None,
            server: "fixture".into(),
            tenant: "tenant".into(),
            actor: "actor".into(),
            registration: 1,
            pool,
            run,
            tools,
            deadline: Some(Instant::now()),
            timeout: Duration::ZERO,
            limit: Arc::new(ServerLimit::new(1)),
        }
    }

    pub(crate) fn catalog(&self) -> Result<Catalog, RunError> {
        self.filtered_catalog(false)
    }

    pub(crate) fn read_catalog(&self) -> Result<Catalog, RunError> {
        self.filtered_catalog(true)
    }

    fn filtered_catalog(&self, reads_only: bool) -> Result<Catalog, RunError> {
        let definitions = self
            .tools
            .iter()
            .filter(|(_, tool)| !reads_only || tool.effect == Effect::Read)
            .map(|(name, tool)| {
                if let Some(user) = &tool.user {
                    let scope = self.scope.ok_or(patina_tools::CatalogError::Schema)?;
                    return tool.definition.deferred(
                        name.clone(),
                        tool.effect == Effect::Write,
                        self.run.application_id,
                        mcp::discovery::Source::UserGateway {
                            scope,
                            reference: user.reference.clone(),
                        },
                        &user.source,
                        &tool.original_name,
                    );
                }
                tool.definition.deferred(
                    name.clone(),
                    tool.effect == Effect::Write,
                    self.run.application_id,
                    mcp::discovery::Source::Gateway {
                        registration: self.registration,
                        tenant: self.tenant.clone(),
                        actor: self.actor.clone(),
                    },
                    &self.server,
                    &tool.original_name,
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| unavailable())?;
        Catalog::new(definitions).map_err(|_| unavailable())
    }

    async fn call(
        &self,
        tool: &RemoteTool,
        input: &Value,
        context: &DispatchContext<'_>,
        boxed: bool,
    ) -> Result<String, GatewayError> {
        let mut initial = gateway::live_gateway(self.pool, self.run)
            .await
            .map_err(|_| GatewayError::Identity)?
            .ok_or(GatewayError::Identity)?;
        let mut session = initial.connect(&self.catalogs).await?;
        let (grant, operation) = gateway::authorize_read(
            self.pool,
            self.run,
            tool.identifier(),
            Uuid::now_v7(),
            &initial,
        )
        .await
        .map_err(|_| GatewayError::Identity)?
        .ok_or(GatewayError::Policy)?;
        if initial.authority.grant_generation != grant.authority.grant_generation
            || initial.registration != grant.registration
        {
            return Err(GatewayError::Policy);
        }
        let metadata = self.metadata(&initial, operation, tool);
        if !context.mark_sent() {
            return Err(GatewayError::Transport);
        }
        let result = if context.workflow_schema().is_some() {
            session
                .call_result(
                    &tool.original_name,
                    input,
                    metadata,
                    tool.definition.output_schema.as_ref(),
                    mcp::RESULT_BYTES + context.output_limit(),
                )
                .await
                .and_then(|model| validate_direct_result(model, context))
        } else {
            let transport_limit = if boxed {
                MAX_RUN_RESULT_BYTES + mcp::RESULT_BYTES
            } else {
                mcp::RESULT_BYTES
            };
            session
                .call_result(
                    &tool.original_name,
                    input,
                    metadata,
                    tool.definition.output_schema.as_ref(),
                    transport_limit,
                )
                .await
        };
        close(session).await;
        if grant.catalog.is_some()
            && !gateway::complete_read(self.pool, self.run, operation, result.is_ok())
                .await
                .map_err(|_| GatewayError::Identity)?
        {
            return Err(GatewayError::Identity);
        }
        result
    }

    pub(super) fn metadata(
        &self,
        grant: &gateway::LiveGateway,
        operation: Uuid,
        tool: &RemoteTool,
    ) -> Value {
        let authority = &grant.authority;
        let mut metadata = json!({
            "applicationId": self.run.application_id.0, "tenantId": grant.tenant_id, "actorId": grant.actor_id,
            "runId": authority.run_id, "attemptId": authority.attempt_id,
            "routerFence": authority.router_fence, "productFence": authority.product_fence,
            "grantGeneration": authority.grant_generation, "operationId": operation,
        });
        if let (Some(user), Some(key)) = (&tool.user, &grant.catalog) {
            metadata["registrationGeneration"] = json!(key.registration);
            match key.scope {
                CatalogScope::Session(id) => metadata["sessionId"] = json!(id),
                CatalogScope::Workflow(id) => metadata["gatewayScopeId"] = json!(id),
            }
            metadata["catalogDigest"] = json!(grant.confirmed_digest());
            metadata["sourceId"] = json!(user.source);
            metadata["connectionId"] = json!(user.connection);
            metadata["authorizationRevision"] = json!(user.revision);
            metadata["definitionDigest"] = json!(user.digest);
            metadata["effect"] = json!(tool.effect);
        }
        if let Some(workflow) = authority.workflow_id {
            metadata["workflowId"] = json!(workflow);
        }
        metadata
    }
}

impl GatewayTools<'_> {
    pub(crate) fn direct_name(&self, contract: &Value) -> Option<&str> {
        self.tools.iter().find_map(|(name, t)| {
            let effect = if t.effect == Effect::Write {
                "write"
            } else {
                "read"
            };
            (contract["sourceId"] == t.user.as_ref()?.source
                && contract["name"] == t.original_name
                && contract["effect"] == effect
                && contract["inputSchema"].as_object() == Some(&t.definition.input_schema))
            .then_some(name.as_str())
        })
    }
    pub(super) fn permits(&self, name: &str) -> bool {
        self.tools.contains_key(name)
    }

    pub(super) async fn dispatch(
        &self,
        name: &str,
        input: &Value,
        context: &DispatchContext<'_>,
        workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
    ) -> DispatchOutcome {
        let Some(tool) = self.tools.get(name) else {
            return DispatchOutcome::Rejected;
        };
        if tool.effect == Effect::Write {
            return self
                .dispatch_write(tool, input, context, workspace, None)
                .await;
        }
        let deadline = call_deadline(self.deadline, self.timeout);
        let result = tokio::select! {
            biased;
            () = context.cancellation().cancelled() => return DispatchOutcome::Rejected,
            result = Box::pin(self.limit.run(deadline, self.call(tool, input, context, workspace.is_some()))) => result,
        };
        match result {
            Ok(model) => fit_result(model, context, workspace).await,
            Err(error) => dispatch_failure(&error, context, tool),
        }
    }
}

pub(super) fn validate_direct_result(
    model: String,
    context: &DispatchContext<'_>,
) -> Result<String, GatewayError> {
    if let Some(schema) = context.workflow_schema() {
        if model.len() > context.output_limit() {
            return Err(GatewayError::Limit);
        }
        patina_runtime::workflow::read_workflow_invocation_output(&model, Some(schema))
            .map_err(|_| GatewayError::Schema)?;
    }
    Ok(model)
}

pub(super) fn dispatch_failure(
    error: &GatewayError,
    context: &DispatchContext<'_>,
    tool: &RemoteTool,
) -> DispatchOutcome {
    if context.workflow_schema().is_some()
        && !context.was_sent()
        && matches!(
            error,
            GatewayError::Policy | GatewayError::Identity | GatewayError::CatalogChanged
        )
    {
        return DispatchOutcome::Rejected;
    }
    if tool.user.is_some() && !context.was_sent() && matches!(error, GatewayError::Policy) {
        return DispatchOutcome::RejectedWithMessage(UNAVAILABLE.into());
    }
    if context.workflow_schema().is_some()
        && matches!(error, GatewayError::Schema | GatewayError::Limit)
    {
        return DispatchOutcome::InvalidOutput;
    }
    gateway_failure(error)
}
