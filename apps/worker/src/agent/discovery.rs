use std::collections::HashSet;

use oi_kit_provider_types::conversation::message::{Message, MessageContentBlock, ToolRequest};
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
    pub(super) async fn discovery_history(
        &self,
        registry: &Catalog,
        history: &mut [Vec<Message>],
    ) -> Result<(), RunError> {
        let mut authorized = None;
        for turn in history {
            let searches: HashSet<_> = turn
                .iter()
                .flat_map(|message| &message.content)
                .filter_map(MessageContentBlock::as_tool_request)
                .filter(|call| is_search(call))
                .map(|call| call.id.clone())
                .collect();
            if searches.is_empty() {
                continue;
            }
            let references = match &authorized {
                Some(known) => known,
                None => authorized.insert(
                    self.eligible(registry, None)
                        .await?
                        .into_iter()
                        .map(|(_, target)| target.reference.as_str())
                        .collect::<HashSet<_>>(),
                ),
            };
            for block in turn.iter_mut().flat_map(|message| &mut message.content) {
                let Some(result) = block.as_tool_response() else {
                    continue;
                };
                if searches.contains(&result.id)
                    && result
                        .tool_result
                        .as_ref()
                        .is_ok_and(|value| value.is_error != Some(true))
                    && !receipt_allowed(block, references)
                {
                    *block = MessageContentBlock::tool_response(
                        &result.id,
                        Ok(rmcp::model::CallToolResult::error(vec![
                            rmcp::model::ContentBlock::text(UNAVAILABLE),
                        ])),
                    );
                }
            }
        }
        Ok(())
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

fn receipt_allowed(block: &MessageContentBlock, references: &HashSet<&str>) -> bool {
    block
        .as_tool_response_text()
        .and_then(|text| serde_json::from_str::<Value>(&text).ok())
        .is_some_and(|page| {
            page["tools"].as_array().is_some_and(|tools| {
                tools.iter().all(|tool| {
                    tool.get("ref").is_none_or(|value| {
                        value.as_str().is_some_and(|key| references.contains(key))
                    })
                })
            })
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::model::{CallToolResult, ContentBlock};
    use serde_json::json;

    #[test]
    fn a_replayed_search_page_requires_every_original_binding() {
        let page = json!({"tools":[
            {"ref":"still-allowed"},
            {"server":"docs","name":"large","error":"definition_too_large"},
            {"ref":"revoked"}
        ],"next_cursor":null});
        let block = MessageContentBlock::tool_response(
            "find",
            Ok(CallToolResult::success(vec![ContentBlock::text(
                page.to_string(),
            )])),
        );
        let mut eligible = HashSet::from(["still-allowed", "revoked"]);
        assert!(receipt_allowed(&block, &eligible));
        eligible.remove("revoked");
        assert!(!receipt_allowed(&block, &eligible));
    }
}
