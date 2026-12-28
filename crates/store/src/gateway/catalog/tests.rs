use super::*;

#[test]
fn gateway_discovery_and_pinning_distinguish_absent_and_empty_layers() {
    let empty = json!({"mode":"allowlist","tools":[]});
    let ceiling = json!({"mode":"allowlist","tools":["Lookup"]});
    for (profile_gateway, agent_gateway, run_gateway, expected) in [
        (None, None, None, true),
        (Some(empty.clone()), None, None, false),
        (None, Some(json!([])), None, false),
        (None, None, Some(empty), false),
        (
            None,
            None,
            Some(json!({"mode":"unknown","tools":["Lookup"]})),
            false,
        ),
        (None, Some(json!(["Lookup", "Other"])), None, true),
    ] {
        let inputs = PolicyInputs {
            profile_gateway,
            agent_gateway,
            run_gateway,
            timeout_seconds: 60,
            step_timeout_ms: None,
        };
        assert_eq!(inputs.permits_gateway(), expected);
        assert_eq!(inputs.allows_tool("Lookup", &ceiling), expected);
        assert!(!inputs.allows_tool("Other", &ceiling));
    }
}
