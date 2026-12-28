use oi_kit_provider_types::conversation::message::{Message, ToolRequest};
use patina_tools::mcp::discovery::{CALL, SEARCH, Source};
use patina_tools::{Catalog, Definition, Dispatcher};
use serde_json::Value;

use super::{AgentRun, CONTEXT_REJECTION, Parked, ToolTurn, context};
use crate::gateway::UNAVAILABLE;

pub(super) struct Invocation<'a> {
    pub(super) call_id: &'a str,
    pub(super) name: &'a str,
    pub(super) definition: &'a Definition,
    pub(super) input: Value,
    pub(super) output_limit: usize,
}

impl<D: Dispatcher> ToolTurn<'_, D> {
    pub(super) async fn admit<'a>(
        agent: &AgentRun<'_>,
        catalog: &'a Catalog,
        call: &'a ToolRequest,
        fresh: bool,
        parked: Option<&Parked>,
    ) -> Result<Invocation<'a>, &'static str> {
        if !fresh {
            return Err("Duplicate tool call id.");
        }
        let params = call
            .tool_call
            .as_ref()
            .map_err(|_| "Invalid tool request.")?;
        let name = params.name.as_ref();
        if !patina_tools::valid_name(name) {
            return Err("Invalid tool name.");
        }
        let definition = catalog
            .get(name)
            .ok_or("no tools available for this name")?;
        if let Some(target) = definition.remote() {
            if parked.is_none_or(|saved| saved.reference.is_some())
                || !matches!(target.source, Source::External { .. })
            {
                return Err("no tools available for this name");
            }
            agent.authorized_target(catalog, &target.reference).await?;
        }
        let input = Value::Object(params.arguments.clone().unwrap_or_default());
        if !definition.accepts(&input) {
            return Err(
                if matches!(
                    name,
                    patina_tools::plans::READ
                        | patina_tools::plans::AMEND
                        | patina_tools::plans::START
                ) {
                    r#"{"status":"rejected","code":"invalid_plan","field":"input","reason":"Invalid fields or limits."}"#
                } else {
                    "Invalid tool input."
                },
            );
        }
        let (definition, input) = if name == CALL {
            if let Some(saved) = parked
                && saved.reference.as_deref() != input["ref"].as_str()
            {
                return Err(UNAVAILABLE);
            }
            agent.resolve(catalog, &input).await?
        } else {
            (definition, input)
        };
        Ok(Invocation {
            call_id: &call.id,
            name: definition.name(),
            definition,
            input,
            output_limit: definition.budget().model_bytes(),
        })
    }

    pub(super) fn usable(
        &self,
        invocation: &Invocation<'_>,
        messages: &[Message],
    ) -> Result<usize, &'static str> {
        let request = context::Request {
            current: &messages[self.current_start..],
            ..self.context
        };
        Self::output_limit(self.dispatcher, invocation, request, self.next_input_budget)
    }

    pub(super) fn output_limit(
        dispatcher: &D,
        invocation: &Invocation<'_>,
        request: context::Request<'_>,
        budget: usize,
    ) -> Result<usize, &'static str> {
        // The placeholders reserve the response envelope and a rejection for each pending call.
        // JSON can use up to six bytes per byte of tool text.
        let maximum = invocation.output_limit;
        if budget
            .checked_sub(maximum.saturating_mul(6))
            .is_some_and(|remaining| request.prepare(remaining).is_ok())
        {
            return Ok(maximum);
        }
        // Discovery and workflow calls can run without a remote dispatcher.
        let local = matches!(
            invocation.name,
            SEARCH
                | "resources"
                | patina_tools::delegate::NAME
                | patina_tools::ask_user::NAME
                | patina_tools::team::NAME
                | patina_tools::children::NAME
                | patina_tools::plans::AMEND
                | patina_tools::plans::READ
                | patina_tools::plans::START
        ) || matches!(
            invocation.definition.remote().map(|t| &t.source),
            Some(Source::Workflow { .. })
        );
        let minimum = dispatcher
            .min_output_bytes()
            .or(local.then_some(128))
            .ok_or(CONTEXT_REJECTION)?;
        let remaining = budget
            .checked_sub(minimum.saturating_mul(6))
            .ok_or(CONTEXT_REJECTION)?;
        let prepared = request.prepare(remaining).map_err(|_| CONTEXT_REJECTION)?;
        Ok(maximum.min(budget.saturating_sub(prepared.estimated_tokens) / 6))
    }
}
