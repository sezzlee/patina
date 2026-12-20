use std::collections::{HashMap, HashSet};

use oi_kit_provider_types::conversation::message::ToolRequest;
use patina_store::gateway::{catalog, external};
use patina_tools::{
    Catalog, Definition, DispatchOutcome, ToolOutput,
    mcp::discovery::{self, Source, Target},
};
use serde_json::Value;

use super::{AgentRun, RunError};
use crate::gateway::external::{connection, permits};

pub(super) const UNAVAILABLE: &str = "Tool unavailable. Search again with search_tools.";

pub(super) fn has_workflows(catalog: &Catalog) -> bool {
    catalog
        .deferred()
        .any(|(_, t)| matches!(t.source, Source::Workflow { .. }))
}

pub(super) fn is_search(call: &ToolRequest) -> bool {
    call.tool_call
        .as_ref()
        .is_ok_and(|params| params.name == discovery::SEARCH)
}

pub(super) fn workflow_definition(
    application: patina_contracts::ApplicationId,
    caller_session: Option<uuid::Uuid>,
    snapshot: uuid::Uuid,
    index: usize,
    t: &Value,
) -> Option<Definition> {
    let mut input_schema = t["body"]["inputSchema"].as_object()?.clone();
    // call_tool takes an object. Narrow unconstrained schemas only in the
    // discovery projection, leaving the pinned SDK definition unchanged.
    input_schema
        .entry("type")
        .or_insert_with(|| Value::from("object"));
    let name = t["name"].as_str()?;
    let tool = patina_tools::mcp::DiscoveredTool {
        description: format!("Run workflow {name}"),
        input_schema,
        output_schema: Some(t["body"]["outputSchema"].clone()),
        read_only: false,
    };
    let source = Source::Workflow {
        caller_session,
        snapshot,
        index: i32::try_from(index).ok()?,
        identity: t["identity"].clone(),
        output: t["body"]["outputSchema"].clone(),
        digest: t["digest"].as_str()?.to_owned(),
    };
    tool.deferred(
        format!("workflow_{index}"),
        true,
        application,
        source,
        "workflows",
        name,
    )
    .ok()
}

impl AgentRun<'_> {
    fn workflow_caller_session(&self) -> Option<uuid::Uuid> {
        (!self.run.is_standalone()).then_some(self.run.session_id.0)
    }

    pub(super) async fn workflow_tools(&self) -> Result<Vec<Definition>, RunError> {
        let mut definitions = vec![];
        let Some((snapshot, targets)) = Box::pin(patina_store::workflows::workflow_targets(
            self.pool,
            self.run.fence,
        ))
        .await?
        else {
            return Ok(definitions);
        };
        for (index, t) in targets
            .as_array()
            .ok_or(RunError::Store)?
            .iter()
            .enumerate()
        {
            if let Some(tool) = workflow_definition(
                self.run.fence.application_id,
                self.workflow_caller_session(),
                snapshot,
                index,
                t,
            ) {
                definitions.push(tool);
            } else {
                tracing::warn!(index, "Omitting an invalid workflow discovery target");
            }
        }
        Ok(definitions)
    }

    async fn eligible<'a>(
        &self,
        registry: &'a Catalog,
        reference: Option<&str>,
    ) -> Result<Vec<(&'a Definition, &'a Target)>, RunError> {
        let run = self.run.fence;
        let candidates: Vec<_> = registry
            .deferred()
            .filter(|(_, target)| reference.is_none_or(|key| key == target.reference))
            .collect();
        let gateway = if let Some(registration) =
            candidates
                .iter()
                .find_map(|(_, target)| match target.source {
                    Source::Gateway { registration, .. } => Some(registration),
                    Source::Workflow { .. } | Source::External { .. } => None,
                }) {
            catalog::eligible(self.pool, run, registration).await?
        } else {
            HashSet::default()
        };
        let external_id = candidates
            .iter()
            .find_map(|(_, target)| match target.source {
                Source::External { id, .. } => Some(id),
                Source::Workflow { .. } | Source::Gateway { .. } => None,
            });
        let servers = if let Some(id) = external_id {
            let only = (candidates.len() == 1).then_some(id);
            external::live_servers(self.pool, run, only)
                .await?
                .into_iter()
                .map(|server| (server.server_id, server))
                .collect::<HashMap<_, _>>()
        } else {
            HashMap::new()
        };
        Ok(candidates
            .into_iter()
            .filter(|(definition, target)| match &target.source {
                Source::Workflow { caller_session, .. } => {
                    *caller_session == self.workflow_caller_session()
                }
                Source::Gateway { .. } => gateway.contains(&target.original),
                Source::External {
                    id,
                    url,
                    connection: bound,
                    generation,
                } => servers.get(id).is_some_and(|server| {
                    server.name == target.server
                        && server.grant_generation == *generation
                        && server.url == *url
                        && connection(server) == *bound
                        && permits(server, &target.original, definition.mutates())
                }),
            })
            .collect())
    }

    pub(super) async fn authorized_target<'a>(
        &self,
        registry: &'a Catalog,
        reference: &str,
    ) -> Result<&'a Definition, &'static str> {
        let unavailable = if self.run.workflow_id.is_some() && has_workflows(registry) {
            "Tool unavailable for this workflow step."
        } else {
            UNAVAILABLE
        };
        let eligible = self
            .eligible(registry, Some(reference))
            .await
            .map_err(|_| unavailable)?;
        let &[(definition, _)] = eligible.as_slice() else {
            return Err(unavailable);
        };
        Ok(definition)
    }

    pub(super) async fn resolve<'a>(
        &self,
        registry: &'a Catalog,
        envelope: &Value,
    ) -> Result<(&'a Definition, Value), &'static str> {
        let reference = envelope["ref"].as_str().ok_or(UNAVAILABLE)?;
        let definition = self.authorized_target(registry, reference).await?;
        let arguments = envelope["arguments_json"]
            .as_str()
            .ok_or("Invalid tool input.")?;
        let input: Value = serde_json::from_str(arguments).map_err(|_| "Invalid tool input.")?;
        if !input.is_object() || !definition.accepts(&input) {
            return Err("Invalid tool input.");
        }
        Ok((definition, input))
    }

    pub(super) async fn search(
        &self,
        registry: &Catalog,
        dispatcher: &impl patina_tools::Dispatcher,
        input: &Value,
        limit: usize,
    ) -> DispatchOutcome {
        let Ok(eligible) = self.eligible(registry, None).await else {
            return DispatchOutcome::Failed(ToolOutput::text(
                "Tool discovery unavailable.".into(),
                None,
            ));
        };
        let unavailable = dispatcher.unavailable_servers();
        let available = eligible.into_iter().filter(|(_, target)| {
            !matches!(target.source, Source::External { .. })
                || !unavailable.contains_key(&target.server)
        });
        match discovery::search(available, input, limit, &unavailable) {
            Ok(text) => DispatchOutcome::Succeeded(ToolOutput::text(text, None)),
            Err(reason) => DispatchOutcome::RejectedWithMessage(reason.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::workflow_definition;
    use patina_contracts::ApplicationId;
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn sibling_steps_get_distinct_references_even_for_identical_pins() {
        let app = ApplicationId(Uuid::now_v7());
        let snapshot = Uuid::now_v7();
        let target = json!({"name":"quote","digest":"same","identity":{"type":"inline","digest":"same"},
            "body":{"inputSchema":{},"outputSchema":{}}});
        let reference = |session| {
            workflow_definition(app, session, snapshot, 0, &target)
                .unwrap()
                .remote()
                .unwrap()
                .reference
                .clone()
        };
        let left = Some(Uuid::now_v7());
        assert_ne!(reference(left), reference(Some(Uuid::now_v7())));
        assert_ne!(reference(left), reference(None));
    }
}
