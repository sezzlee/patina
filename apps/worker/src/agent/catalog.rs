use oi_kit_provider_types::conversation::{
    escape_run_context_tags,
    message::{Message, MessageMetadata},
};
use patina_contracts::{admin::SandboxMode, v1::FailureCode};
use patina_store::execution::{EffectiveSearchMode, EffectiveWebSearch, Finished};
use patina_tools::Catalog;
use rmcp::model::Role;
use serde_json::Value;

use super::{AgentRun, ModelSource, RemoteTools, RunError, failure, resources};
use crate::parked_results::ParkedResults;

impl RemoteTools<'_> {
    fn is_empty(self) -> bool {
        self.gateway.is_none() && self.external.is_none() && self.platform.is_none()
    }
}

pub(super) fn is_child_catalog(message: &Message) -> bool {
    message.role == Role::User
        && message.metadata.operation_note("patina", "child_catalog") == Some(&Value::Bool(true))
}

pub(super) fn child_catalog_update(
    agents: &[patina_contracts::v1::ChildAgent],
    history: &[Vec<Message>],
) -> Option<Message> {
    use std::fmt::Write as _;
    let mut agents: Vec<_> = agents.iter().collect();
    agents.sort_unstable_by_key(|a| &a.name);
    let mut list = String::from("Available child agents (application configuration)");
    for agent in agents {
        let _ = write!(list, "\n- {} — {}", agent.name, agent.purpose);
    }
    let mut metadata = MessageMetadata::agent_only();
    metadata.set_operation_note("patina", "child_catalog", Value::Bool(true));
    let message = Message::user()
        .with_text(escape_run_context_tags(&list))
        .with_metadata(metadata);
    let previous = history.iter().flatten().rev().find(|m| is_child_catalog(m));
    previous
        .is_none_or(|m| m.content != message.content)
        .then_some(message)
}

impl AgentRun<'_> {
    fn can_ask(&self) -> bool {
        self.run.settings.get("askUser").and_then(Value::as_bool) == Some(true)
    }

    async fn builtins(&self) -> Result<Vec<patina_tools::Definition>, RunError> {
        let member = patina_store::teams::is_member(self.pool, self.run.fence).await?;
        let planning = self.run.planning.is_some();
        let children = planning
            || !self.run.child_agents.is_empty()
                && patina_store::execution::split_fleet_ready(self.pool).await?;
        [
            self.run.reporting.then(patina_tools::problem::definition),
            (self.run.settings.get("delegate").and_then(Value::as_bool) == Some(true))
                .then(patina_tools::delegate::definition),
            self.can_ask().then(patina_tools::ask_user::definition),
            member.then(patina_tools::team::definition),
            children.then(patina_tools::children::definition),
            planning.then(patina_tools::plans::read),
            planning.then(patina_tools::plans::amend),
            planning.then(patina_tools::plans::start),
            Some(resources::definition()),
        ]
        .into_iter()
        .flatten()
        .collect::<Result<_, _>>()
        .map_err(|_| {
            RunError::Failed(failure(
                FailureCode::Internal,
                "The run tool catalog is unavailable.",
            ))
        })
    }

    fn deferred_box(&self, unattached: bool) -> Option<patina_worker::box_tools::BoxTools<'_>> {
        (unattached && self.run.effective_sandbox == SandboxMode::OnDemand).then(|| {
            patina_worker::box_tools::BoxTools::deferred(self.objects.map(|objects| {
                patina_worker::box_tools::DurableResults {
                    pool: self.pool,
                    objects,
                    run: self.run.fence,
                    session: self.run.session_id,
                }
            }))
        })
    }

    pub(crate) async fn execute_for_box(
        &self,
        source: ModelSource<'_>,
        tools: Option<&patina_worker::box_tools::BoxTools<'_>>,
        remote: RemoteTools<'_>,
    ) -> Result<Finished, RunError> {
        let RemoteTools {
            gateway,
            external,
            platform,
        } = remote;
        let enabled =
            self.run.box_tools.enabled() && self.run.effective_sandbox != SandboxMode::Off;
        let tools = tools.filter(|_| enabled);
        let deferred = self.deferred_box(enabled && tools.is_none());
        let workspace = tools.or(deferred.as_ref());
        let reporting = self.run.reporting;
        let mut skills = self.skills(workspace.is_some()).await?;
        if let (Some(skills), Some(tools)) = (&mut skills, tools) {
            skills
                .install(tools, self.deadline, &self.cancellation)
                .await;
        }
        let invalid_catalog = || {
            RunError::Failed(failure(
                FailureCode::Internal,
                "The run tool catalog is unavailable.",
            ))
        };
        let delivery =
            workspace.filter(|_| !remote.is_empty() || skills.is_some() || platform.is_some());
        let local = if enabled {
            patina_tools::box_tools::catalog().map_err(|_| invalid_catalog())?
        } else {
            Catalog::default()
        };
        let application = gateway
            .map(crate::gateway::GatewayTools::catalog)
            .transpose()?
            .unwrap_or_default();
        let selected = external
            .map(crate::gateway::ExternalTools::catalog)
            .transpose()?
            .unwrap_or_default();
        let fetch = matches!(
            self.run.web_search,
            EffectiveWebSearch::Enabled {
                mode: EffectiveSearchMode::Live,
                ..
            }
        )
        .then(crate::gateway::platform::definition)
        .transpose()
        .map_err(|_| invalid_catalog())?;
        // All agent profiles accept per-run skills and MCP selections. Only
        // the backend bindings and permissions depend on this run's selection.
        let skill_catalog = crate::skills::SkillTools::catalog().map_err(|_| invalid_catalog())?;
        let builtins = self.builtins().await?;
        let catalog = Catalog::new(
            local
                .into_definitions()
                .chain(builtins)
                .chain(self.workflow_tools().await?)
                .chain(application.into_definitions())
                .chain(selected.into_definitions())
                .chain(fetch)
                .chain(skill_catalog.into_definitions()),
        )
        .and_then(|registry| registry.with_discovery(true))
        .map_err(|_| {
            RunError::Failed(failure(
                FailureCode::ToolGatewayUnavailable,
                "Tool names collide across the application gateway, external MCP servers, and platform tools.",
            ))
        })?;
        let results = tools
            .zip(self.objects)
            .map(|(tools, objects)| ParkedResults {
                tools,
                objects,
                cancellation: &self.cancellation,
            });
        let mut agent = self.clone();
        agent.box_mutation.tools = tools;
        Box::pin(agent.supervise_jobs(agent.execute_turns(
            source,
            &catalog,
            &crate::gateway::RunTools {
                reporting: reporting.then_some((self.pool, self.run.fence)),
                workspace,
                gateway,
                external,
                platform,
                skills: skills.as_ref(),
                delivery,
            },
            results.as_ref(),
            gateway,
        )))
        .await
    }

    async fn skills(
        &self,
        has_box: bool,
    ) -> Result<Option<crate::skills::SkillTools<'_>>, RunError> {
        if self.objects.is_none() && !has_box {
            return Ok(None);
        }
        let fence = &self.run.fence;
        let pinned =
            patina_store::skills::run_skills(self.pool, fence.application_id, fence.run_id)
                .await
                .map_err(|_| {
                    RunError::Failed(failure(
                        FailureCode::Internal,
                        "The run's skills are unavailable.",
                    ))
                })?;
        Ok(crate::skills::SkillTools::new(
            self.pool,
            self.objects,
            fence.application_id,
            fence.run_id,
            pinned,
            &self.run.harness,
        ))
    }
}
