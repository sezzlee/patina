use std::collections::HashSet;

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

pub(super) fn is_search(call: &ToolRequest) -> bool {
    call.tool_call
        .as_ref()
        .is_ok_and(|params| params.name == discovery::SEARCH)
}

impl AgentRun<'_> {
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
                    Source::External { .. } => None,
                }) {
            catalog::eligible(self.pool, run, registration).await?
        } else {
            HashSet::default()
        };
        let servers = if candidates
            .iter()
            .any(|(_, target)| matches!(target.source, Source::External { .. }))
        {
            external::live_servers(self.pool, run, None).await?
        } else {
            Vec::new()
        };
        Ok(candidates
            .into_iter()
            .filter(|(definition, target)| match &target.source {
                Source::Gateway { .. } => gateway.contains(&target.original),
                Source::External {
                    id,
                    url,
                    connection: bound,
                    generation,
                } => servers.iter().any(|server| {
                    server.server_id == *id
                        && server.name == target.server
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
        let eligible = self
            .eligible(registry, Some(reference))
            .await
            .map_err(|_| UNAVAILABLE)?;
        let &[(definition, _)] = eligible.as_slice() else {
            return Err(UNAVAILABLE);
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
        input: &Value,
        limit: usize,
    ) -> DispatchOutcome {
        let Ok(eligible) = self.eligible(registry, None).await else {
            return DispatchOutcome::Failed(ToolOutput::text(
                "Tool discovery unavailable.".into(),
                None,
            ));
        };
        match discovery::search(eligible.into_iter(), input, limit) {
            Ok(text) => DispatchOutcome::Succeeded(ToolOutput::text(text, None)),
            Err(reason) => DispatchOutcome::RejectedWithMessage(reason.into()),
        }
    }
}
