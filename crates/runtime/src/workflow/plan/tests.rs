use super::*;
use crate::workflow::invocation_bound;
use patina_contracts::v1::WorkflowLimits;
use serde_json::json;

fn plan(widths: &[usize]) -> Plan {
    Plan {
        format_version: 1,
        stages: widths
            .iter()
            .enumerate()
            .map(|(i, &width)| Stage {
                id: format!("stage_{i}"),
                tasks: (0..width)
                    .map(|j| Task {
                        id: format!("task_{i}_{j}"),
                        agent: "Reader-1".into(),
                        task: "Read".into(),
                    })
                    .collect(),
            })
            .collect(),
    }
}

#[test]
fn reconciliation_freezes_whole_stages_until_every_attempt_settles() {
    use RunStatus::{Cancelled, Failed, NeedsAttention, Queued, Running, Succeeded, Waiting};
    let mut effective = plan(&[2, 1]).validate(&ids(&[])).unwrap();
    for invalid in [
        BTreeMap::from([("task_0_0".into(), Succeeded)]),
        BTreeMap::from([("task_1_0".into(), Queued)]),
        BTreeMap::from([("other".into(), Running)]),
    ] {
        assert!(matches!(
            effective.reconcile(&invalid),
            Err(PlanError::InvalidPrefix)
        ));
    }
    let mut attempts = BTreeMap::from([("task_0_0".into(), Succeeded)]);
    for status in [
        Queued,
        Running,
        Waiting,
        NeedsAttention,
        Failed,
        Cancelled,
        Succeeded,
    ] {
        attempts.insert("task_0_1".into(), status);
        let progress = effective.reconcile(&attempts).unwrap();
        assert_eq!(progress.started_stages, 1);
        assert_eq!(effective.requirements().children, 1);
        let expected = match status {
            Queued | Running | Waiting => Position::Waiting("stage_0".into()),
            NeedsAttention => Position::NeedsAttention("stage_0".into()),
            Failed | Cancelled | Succeeded => Position::Ready("stage_1".into()),
        };
        assert_eq!(progress.position, expected);
    }
    attempts.insert("task_1_0".into(), Succeeded);
    assert_eq!(
        effective.reconcile(&attempts).unwrap().position,
        Position::Complete
    );
    assert!(effective.remaining().is_empty());
    attempts.remove("task_1_0");
    assert!(matches!(
        effective.reconcile(&attempts),
        Err(PlanError::InvalidPrefix)
    ));
}

fn ids(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|&name| name.to_owned()).collect()
}

#[test]
fn stage_and_task_ids_share_one_registry_across_stages_and_revisions() {
    let mut duplicate = plan(&[1, 1]);
    for id in ["task_0_0", "stage_0", "stage_1"] {
        duplicate.stages[1].tasks[0].id = id.into();
        assert!(matches!(duplicate.clone().validate(&ids(&[])),
            Err(PlanError::DuplicateId(found)) if found == id));
    }
    let previous = plan(&[1, 1]).validate(&ids(&[])).unwrap();
    let reduced = previous.amend(&ids(&[]), plan(&[1]), &ids(&[])).unwrap();
    for id in ["stage_1", "task_1_0"] {
        assert!(
            matches!(reduced.amend(&ids(&[]), plan(&[1, 1]), &ids(&[id])),
            Err(PlanError::RetiredId(found)) if found == id)
        );
    }
    let mut changed = plan(&[1]);
    changed.stages[0].id = "task_1_0".into();
    assert!(matches!(
        previous.amend(&ids(&[]), changed, &ids(&[])),
        Err(PlanError::ChangedKind(_))
    ));
}

#[test]
fn grammar_accepts_only_version_one_with_bounded_ids_and_agent_names() {
    let mut valid = plan(&[1]);
    valid.stages[0].id = "a".repeat(48);
    valid.stages[0].tasks[0].agent = "A_0-".repeat(16);
    valid.clone().validate(&ids(&[])).unwrap();
    for id in ["", "9", "Upper", "a-b", "aé", &"a".repeat(49)] {
        let mut bad = valid.clone();
        bad.stages[0].id = id.into();
        assert!(matches!(bad.validate(&ids(&[])), Err(PlanError::InvalidId)));
    }
    for name in ["", "a.b", "ä", &"a".repeat(65)] {
        let mut bad = valid.clone();
        bad.stages[0].tasks[0].agent = name.into();
        assert!(matches!(
            bad.validate(&ids(&[])),
            Err(PlanError::InvalidAgent(_))
        ));
    }
    valid.format_version = 2;
    assert!(matches!(
        valid.validate(&ids(&[])),
        Err(PlanError::FormatVersion(2))
    ));
    let mut wire = json!(plan(&[1]));
    wire["stages"][0]["tasks"][0]["gateway"] = json!(true);
    assert!(serde_json::from_value::<Plan>(wire).is_err());
}

#[test]
fn reordering_and_editing_future_stages_keeps_ids_and_reserves_only_future_work() {
    let previous = plan(&[4, 1, 2]).validate(&ids(&[])).unwrap();
    let mut remaining = plan(&[4, 1, 2]);
    remaining.stages.remove(0);
    remaining.stages.reverse();
    remaining.stages[0].tasks[0].agent = "Writer".into();
    remaining.stages[0].tasks[0].task = "Summarize".into();

    let frozen = ids(&["task_0_0", "task_0_1", "task_0_2", "task_0_3"]);
    let next = previous.amend(&frozen, remaining, &ids(&[])).unwrap();
    let stages = &next.definition().stages;
    assert_eq!(stages[0], previous.definition().stages[0]);
    assert_eq!(stages[1].id, "stage_2");
    assert_eq!(
        stages[1].tasks[0],
        Task {
            id: "task_2_0".into(),
            agent: "Writer".into(),
            task: "Summarize".into(),
        }
    );
    assert_eq!(stages[2], previous.definition().stages[1]);
    assert_eq!(
        next.requirements(),
        Requirements {
            children: 3,
            descendants: 3,
            depth: 1,
            max_parallel: 2,
            stages: 2,
        }
    );
    let cleared = next.amend(&frozen, plan(&[]), &ids(&[])).unwrap();
    assert_eq!(cleared.definition().stages, stages[..1]);
    assert_eq!(cleared.requirements(), Requirements::default());
}

#[test]
fn remainder_cannot_rewrite_frozen_text_agent_stage_or_position() {
    let previous = plan(&[2, 1]).validate(&ids(&[])).unwrap();
    let frozen = ids(&["task_0_0", "task_0_1"]);
    let mut text = plan(&[2]);
    text.stages[0].tasks[0].task = "Rewrite".into();
    let mut agent = plan(&[2]);
    agent.stages[0].tasks[0].agent = "Other".into();
    let mut reordered = plan(&[2]);
    reordered.stages[0].tasks.swap(0, 1);
    let mut replaced = plan(&[1]);
    replaced.stages[0].tasks[0].id = "new".into();
    for proposed in [text, agent, reordered, replaced] {
        assert!(matches!(previous.amend(&frozen, proposed, &ids(&[])),
            Err(PlanError::FrozenId(id)) if id == "stage_0"));
    }
    let mut moved = plan(&[2]);
    moved.stages[0].id = "stage_1".into();
    assert!(matches!(previous.amend(&frozen, moved, &ids(&[])),
        Err(PlanError::FrozenId(id)) if id == "task_0_0"));
}

#[test]
fn frozen_tasks_must_form_a_monotonic_prefix_of_whole_stages() {
    let previous = plan(&[2, 1]).validate(&ids(&[])).unwrap();
    for frozen in [ids(&["task_0_0"]), ids(&["task_1_0"]), ids(&["unknown"])] {
        assert!(matches!(
            previous.amend(&frozen, plan(&[]), &ids(&[])),
            Err(PlanError::InvalidPrefix)
        ));
    }
    let next = previous
        .amend(&ids(&["task_0_0", "task_0_1"]), plan(&[]), &ids(&[]))
        .unwrap();
    assert!(matches!(
        next.amend(&ids(&[]), plan(&[]), &ids(&[])),
        Err(PlanError::InvalidPrefix)
    ));
}

#[test]
fn task_and_aggregate_byte_limits_include_multibyte_text_and_the_frozen_prefix() {
    let full = "🦀".repeat(2048);
    let mut initial = plan(&[3, 1]);
    for task in initial.stages.iter_mut().flat_map(|s| &mut s.tasks) {
        task.task.clone_from(&full);
    }
    let previous = initial.validate(&ids(&[])).unwrap();
    let mut remainder = plan(&[1, 2]);
    remainder.stages.remove(0);
    remainder.stages[0].tasks[0].task = full.clone();
    remainder.stages[0].tasks[1].task = "x".into();
    assert!(matches!(
        previous.amend(
            &ids(&["task_0_0", "task_0_1", "task_0_2"]),
            remainder,
            &ids(&[])
        ),
        Err(PlanError::TotalBytes)
    ));
    for text in ["", " \n\u{2003}", "a\0b", &format!("{full}x")] {
        let mut bad = plan(&[1]);
        bad.stages[0].tasks[0].task = text.into();
        assert!(matches!(
            bad.validate(&ids(&[])),
            Err(PlanError::InvalidText(_))
        ));
    }
}

#[test]
fn eight_full_stages_reserve_64_children_but_have_width_eight() {
    let full = plan(&[8; 8]).validate(&ids(&[])).unwrap();
    assert_eq!(
        full.requirements(),
        Requirements {
            children: 64,
            descendants: 64,
            depth: 1,
            max_parallel: 8,
            stages: 8,
        }
    );
    let mut remaining = plan(&[1; 9]);
    remaining.stages.remove(0);
    let first = plan(&[1]).validate(&ids(&[])).unwrap();
    assert!(matches!(
        first.amend(&ids(&["task_0_0"]), remaining, &ids(&[])),
        Err(PlanError::StageCount)
    ));
    for width in [0, 9] {
        assert!(matches!(
            plan(&[width]).validate(&ids(&[])),
            Err(PlanError::TaskCount(_))
        ));
    }
}

#[test]
fn digest_ignores_json_key_order_but_binds_ids_and_execution_order() {
    let digest = |plan: Plan| plan.validate(&ids(&[])).unwrap().digest().unwrap();
    let wire = r#"{"stages":[{"tasks":[{"task":"Read","agent":"Reader-1","id":"task_0_0"}],"id":"stage_0"}],"formatVersion":1}"#;
    assert_eq!(
        digest(serde_json::from_str(wire).unwrap()),
        digest(plan(&[1]))
    );
    let mut changed = plan(&[1]);
    changed.stages[0].tasks[0].id = "different".into();
    assert_ne!(digest(changed), digest(plan(&[1])));
    let mut retargeted = plan(&[1]);
    retargeted.stages[0].tasks[0].agent = "Writer".into();
    assert_ne!(digest(retargeted), digest(plan(&[1])));
    let mut reversed = plan(&[1, 1]);
    reversed.stages.reverse();
    assert_ne!(digest(reversed), digest(plan(&[1, 1])));
}

fn catalog_entry() -> ChildAgent {
    serde_json::from_value(json!({
        "name":"Reader-1", "purpose":"Read", "version":3,
        "id":"01890a5d-ac96-774b-bcce-b302099a8057",
    }))
    .unwrap()
}

fn definition(system: &str) -> AgentDefinition {
    serde_json::from_value(json!({
        "formatVersion":1, "profile":{"id":"worker","revision":1},
        "instructions":{"system":system},
    }))
    .unwrap()
}

#[test]
fn compilation_preserves_literal_tasks_and_existing_workflow_expansion_limits() {
    let mut source = plan(&[2, 1]);
    source.stages[0].id = "plan".into();
    source.stages[0].tasks[0].task = r#"{"kind":"input"}"#.into();
    let effective = source.validate(&ids(&[])).unwrap();
    let mut entry = catalog_entry();
    let compiled = effective
        .compile(|_| Some((&entry, definition("Read"))))
        .unwrap()
        .unwrap();
    let limits = WorkflowLimits {
        max_invocations: 2,
        max_parallel: 1,
        max_attempts: 1,
    };
    assert_eq!(
        invocation_bound(&compiled, &limits).unwrap_err().path,
        "/root/steps/1/branches/0"
    );
    let root = json!(compiled.root);
    assert_eq!(root["kind"], "sequence");
    let stage = &root["steps"][0];
    assert_eq!(stage["kind"], "parallel");
    assert_eq!(stage["id"], "plan");
    let leaf = &stage["branches"][0];
    assert_eq!(leaf["kind"], "agent");
    assert_eq!(leaf["id"], "task_0_0");
    assert_eq!(leaf["gateway"], false);
    assert_eq!(leaf["prompt"], json!([r#"{"kind":"input"}"#]));
    entry.name = "other".into();
    assert!(matches!(
        effective.compile(|_| Some((&entry, definition("Read")))),
        Err(PlanError::MissingTarget(_))
    ));
    assert!(
        plan(&[])
            .validate(&ids(&[]))
            .unwrap()
            .compile(|_| None)
            .unwrap()
            .is_none()
    );
}

#[test]
fn repeated_catalog_agents_count_toward_the_expanded_definition_byte_bound() {
    let entry = catalog_entry();
    let system = "s".repeat(90_000);
    let compile = |width| {
        plan(&[width])
            .validate(&ids(&[]))
            .unwrap()
            .compile(|_| Some((&entry, definition(&system))))
    };
    assert!(compile(2).is_ok());
    assert!(matches!(compile(3), Err(PlanError::Workflow(error)) if error.path.is_empty()));
}
