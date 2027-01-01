use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolDeclaration {
    Always,
    Gated,
}

/// The setting or run property that declares a gated tool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolGate {
    /// Root-ledger execution policy (`root-ledger-v2`).
    RootLedger,
    /// Sandbox mode is `on_demand` or `always` and native access is `full`.
    /// A `none` ceiling or override removes all six workspace tools.
    Sandbox,
    /// Profile `settings.delegate`, unless the agent sets `tools.delegation: false`.
    Delegate,
    /// Agent `tools.children` is non-empty and the profile enables `split`.
    Children,
    /// The run is a team member.
    TeamMember,
    /// Profile `settings.askUser`, narrowed by the agent's `tools.questions`.
    AskUser,
    /// The run is a workflow step or a background run.
    WorkflowOrBackground,
    /// Profile `planning` and `split`, and the agent's `tools.planning`.
    Planning,
    /// Effective web search is `live`. The run's `tools.webSearch: {"mode":"off"}` removes it.
    LiveWebSearch,
}

/// What a call can change outside the model conversation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolEffect {
    /// Reads only this run's own data, catalog or box.
    None,
    /// Changes files or runs processes in this run's own box.
    Box,
    /// Starts or messages other runs, which spend the shared execution budget.
    Runs,
    /// Pauses the run for an answer from the application.
    Input,
    /// Records state on the run's workflow or plan.
    Record,
    /// Fetches a public web page through the operator's fetch service.
    Network,
    /// Calls an application gateway or external MCP tool, which may write.
    Gateway,
}

/// The name a `tool.requested` event carries for this tool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolEventName {
    /// The tool's own name.
    Own,
    /// The resolved target (`mcp_…` or `workflow_…`); the tool's own name appears only for a call that cannot be resolved.
    Target,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuiltinTool {
    pub name: &'static str,
    pub declared: ToolDeclaration,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gate: Option<ToolGate>,
    pub effect: ToolEffect,
    pub event_name: ToolEventName,
}

const fn always(name: &'static str, effect: ToolEffect) -> BuiltinTool {
    BuiltinTool {
        name,
        declared: ToolDeclaration::Always,
        gate: None,
        effect,
        event_name: ToolEventName::Own,
    }
}

const fn gated(name: &'static str, gate: ToolGate, effect: ToolEffect) -> BuiltinTool {
    BuiltinTool {
        name,
        declared: ToolDeclaration::Gated,
        gate: Some(gate),
        effect,
        event_name: ToolEventName::Own,
    }
}

/// Every tool Patina itself can declare to a model. Application gateway and
/// external MCP tools are not listed: they are reached through `call_tool`
/// and reported under their `mcp_` names.
pub const BUILTIN_TOOLS: &[BuiltinTool] = &[
    always("search_tools", ToolEffect::None),
    BuiltinTool {
        event_name: ToolEventName::Target,
        ..always("call_tool", ToolEffect::Gateway)
    },
    always("skill", ToolEffect::None),
    gated("resources", ToolGate::RootLedger, ToolEffect::None),
    gated("read", ToolGate::Sandbox, ToolEffect::None),
    gated("grep", ToolGate::Sandbox, ToolEffect::None),
    gated("glob", ToolGate::Sandbox, ToolEffect::None),
    gated("bash", ToolGate::Sandbox, ToolEffect::Box),
    gated("job_status", ToolGate::Sandbox, ToolEffect::None),
    gated("job_wait", ToolGate::Sandbox, ToolEffect::None),
    gated("job_stop", ToolGate::Sandbox, ToolEffect::Box),
    gated("write", ToolGate::Sandbox, ToolEffect::Box),
    gated("edit", ToolGate::Sandbox, ToolEffect::Box),
    gated("delegate", ToolGate::Delegate, ToolEffect::Runs),
    gated("children", ToolGate::Children, ToolEffect::Runs),
    gated("team", ToolGate::TeamMember, ToolEffect::Runs),
    gated("ask_user", ToolGate::AskUser, ToolEffect::Input),
    gated(
        "report_problem",
        ToolGate::WorkflowOrBackground,
        ToolEffect::Record,
    ),
    gated("plan_read", ToolGate::Planning, ToolEffect::None),
    gated("plan_amend", ToolGate::Planning, ToolEffect::Record),
    gated("plan_start", ToolGate::Planning, ToolEffect::Runs),
    gated("web_fetch", ToolGate::LiveWebSearch, ToolEffect::Network),
];

#[must_use]
pub fn builtin_tool(name: &str) -> Option<&'static BuiltinTool> {
    BUILTIN_TOOLS.iter().find(|tool| tool.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn package_snapshot_matches_the_rust_list() {
        let snapshot: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../packages/contracts/src/builtin-tools.json"
        ))
        .unwrap();
        assert_eq!(
            snapshot,
            serde_json::to_value(BUILTIN_TOOLS).unwrap(),
            "update packages/contracts/src/builtin-tools.json and builtin-tools.ts"
        );
    }

    #[test]
    fn names_are_unique() {
        let mut names: Vec<_> = BUILTIN_TOOLS.iter().map(|tool| tool.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), BUILTIN_TOOLS.len());
    }
}
