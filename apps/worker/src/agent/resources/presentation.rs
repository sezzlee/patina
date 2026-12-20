use super::*;
use crate::{agent::provider_request_tests::schema_run, tests::wire_prompt};
use patina_contracts::v1::{
    CounterMode, FundingMode, ResourceCredit, ResourceSnapshot, ResourceTime,
};
use patina_tools::{children, delegate, team};
use serde_json::json;
use uuid::Uuid;

fn snapshot() -> ResourceSnapshot {
    ResourceSnapshot {
        as_of: String::new(),
        revision: 1,
        time: ResourceTime {
            execution_remaining_ms: 700,
            wall_remaining_ms: 900,
            human_wait_remaining_ms: None,
            paused_for_human: false,
        },
        credit: ResourceCredit {
            mode: FundingMode::Metered,
            root_reserved: 24,
            root_consumed: 3,
            root_pending: 1,
            root_available: 20,
            outstanding_overshoot: None,
            local_available: 20,
            reserved_for_other_work: 0,
            unallocated: 20,
            returned: 0,
        },
        work: ResourceWork {
            depth: 1,
            remaining_depth: 2,
            remaining_children: Some(8),
            remaining_descendants: Some(3),
            active_slots: 1,
            available_parallel_slots: 0,
            model_attempts_mode: CounterMode::Limited,
            model_turns_mode: CounterMode::Limited,
            remaining_model_attempts: Some(5),
            remaining_model_turns: Some(4),
        },
        max_output_tokens: None,
        provider_enforces_output_limit: None,
        estimated_context_remaining: None,
        queue_expires_at: None,
        wait_reason: None,
    }
}

const COMMON: &str = "Resources at decision. Execution time remaining: 700 ms. Wall time remaining: 900 ms. Available credits: 20. Pending: 1.";
const TAIL: &str = " Model attempts remaining: 5. Model turns remaining: 4. Max output tokens per generation: 128. Estimated context remaining before this observation: 88 tokens.";
const SPLIT: &str = " Children remaining here 8. Descendants remaining in this branch 3. Remaining depth 2. Parallel slots in use 1 of 1. Waiting releases this run's slot.";
const BRANCH: &str = " Direct children available here 3. Descendants remaining in this branch 3. Remaining depth 2. Parallel slots available 0 of 1. Waiting releases this run's slot.";
const CALLS: &str = " Workflow calls remaining 1. Invocations remaining in this branch 2. Invocation attempts remaining 3. This run can reserve 900 more attempts for workflow calls. The next call can fit up to 2 steps before definition limits.";
const DEPTH: &str = " Remaining depth 2. Waiting releases this run's slot.";
const COST: &str =
    " A workflow needs one depth level and its agent or gateway steps need one more.";

fn check(mut run: ClaimedRun, catalog: &Catalog, default: Option<&str>, expanded: &str) {
    let cap = WorkflowCapacity {
        calls: 1,
        invocations: 2,
        attempts: 3,
        reservation_left: 900,
        per_call: 2,
    };
    let tools = catalog.provider_tools();
    for setting in [None, Some(false), Some(true)] {
        if let Some(value) = setting {
            run.settings["delegationResources"] = json!(value);
        }
        let turn = run
            .workflow_id
            .map(|_| patina_store::workflows::WorkflowTurn {
                attempt: 1,
                max_attempts: 2,
                remaining: None,
            });
        let mode = Presentation::for_run(&run, catalog, &tools, turn.as_ref());
        let expected = if setting == Some(true) {
            Some(expanded)
        } else {
            default
        };
        let Some(facts) = expected else {
            assert_eq!(mode, None);
            continue;
        };
        let mode = mode.unwrap();
        for (provider, model) in [("openai", "gpt-5.4"), ("claude", "claude-opus-5-5")] {
            let config = ModelConfig::new(model)
                .with_max_tokens(Some(128))
                .with_cache_ttl("1h");
            let wire = |note| {
                wire_prompt(
                    provider,
                    &config,
                    "system",
                    &[Message::user().with_text("Review"), note],
                    &tools,
                )
            };
            let actual = mode
                .ledger_note(&snapshot(), Some(&cap), provider, &config, 88)
                .ok()
                .unwrap();
            assert!(context::message_tokens(&actual) <= mode.reserve());
            let expected = Message::user()
                .with_text(format!("{COMMON}{facts}{TAIL}"))
                .with_metadata(MessageMetadata::agent_only());
            assert_eq!(
                wire(actual),
                wire(expected),
                "{provider}, setting {setting:?}"
            );
        }
    }
}

#[test]
fn a_withdrawn_split_tool_and_exhausted_depth_do_not_offer_children() {
    let mut run = schema_run("gpt-5.4", "medium");
    run.execution_policy_version = execution::AUTHORITY.into();
    run.settings["delegationResources"] = json!(true);
    let catalog = Catalog::new([children::definition().unwrap()]).unwrap();
    assert_eq!(
        Presentation::for_run(&run, &catalog, &[], None),
        Some(Presentation::Ledger {
            children: false,
            workflows: false
        })
    );
    let mode = Presentation::for_run(&run, &catalog, &catalog.provider_tools(), None).unwrap();
    let mut limits = snapshot();
    limits.work.remaining_depth = 0;
    let note = mode
        .ledger_note(&limits, None, "openai", &ModelConfig::new("gpt-5.4"), 88)
        .ok()
        .unwrap();
    assert!(note.as_concat_text().contains("Direct children available here 0. Descendants remaining in this branch 3. Remaining depth 0."));
}

#[test]
fn delegation_observation_preserves_default_bytes_and_only_shows_enabled_limits() {
    let run = || {
        let mut r = schema_run("gpt-5.4", "medium");
        r.execution_policy_version = execution::AUTHORITY.into();
        r
    };
    check(run(), &Catalog::default(), Some(""), "");
    check(
        run(),
        &Catalog::new([delegate::definition().unwrap()]).unwrap(),
        Some(""),
        &format!("{BRANCH} Inline delegates share this run's slot."),
    );
    let mut leaf = run();
    leaf.split_owner_node_id = Some(Uuid::now_v7());
    check(leaf, &Catalog::default(), Some(SPLIT), "");
    let mut split = run();
    split.child_agents = serde_json::from_value(json!([{
        "name":"writer","purpose":"Review","id":Uuid::nil(),"version":1
    }]))
    .unwrap();
    check(
        split,
        &Catalog::new([children::definition().unwrap()]).unwrap(),
        Some(SPLIT),
        BRANCH,
    );
    let mut member = run();
    member.team_root_id = Some(Uuid::now_v7().into());
    check(
        member,
        &Catalog::new([team::definition().unwrap()]).unwrap(),
        None,
        BRANCH,
    );
}

#[test]
fn workflow_callers_share_one_observation_with_depth_and_slot_facts_once() {
    let nested = format!("{CALLS}{DEPTH}{COST}");
    for kind in ["chat", "step", "lead", "member"] {
        let mut run = schema_run("gpt-5.4", "medium");
        run.execution_policy_version = execution::AUTHORITY.into();
        let target =
            json!({"name":"review","digest":"pin","body":{"inputSchema":{},"outputSchema":{}}});
        let workflow =
            discovery::workflow_definition(run.fence.application_id, None, Uuid::nil(), 0, &target)
                .unwrap();
        let mut tools = vec![workflow];
        match kind {
            "step" => run.workflow_id = Some(Uuid::nil().into()),
            "lead" | "member" => {
                run.team_root_id = Some(if kind == "lead" {
                    run.fence.run_id
                } else {
                    Uuid::now_v7().into()
                });
                tools.push(team::definition().unwrap());
            }
            _ => {}
        }
        let catalog = Catalog::new(tools).unwrap().with_discovery(true).unwrap();
        let attempt = if kind == "step" {
            " Workflow attempt 1 of 2."
        } else {
            ""
        };
        check(
            run,
            &catalog,
            Some(if kind == "chat" { "" } else { &nested }),
            &format!("{attempt}{BRANCH}{CALLS}{COST}"),
        );
    }
}
