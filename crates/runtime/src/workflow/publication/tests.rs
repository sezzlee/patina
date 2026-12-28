use super::*;
use crate::workflow::{
    WorkflowEvaluation, WorkflowInvocationOutcome, canonical_digest, evaluate_with_rounds,
    invocation_bound, output_validator,
};
use patina_contracts::v1::validate_workflow_output_schema;

const READER: &str = "01950000-0000-7000-8000-000000000001";
const WRITER: &str = "01950000-0000-7000-8000-000000000002";
const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn revision(marker: &str) -> Plan {
    let task = |n| Task {
        id: format!("customer_{n}_{marker}"),
        agent: format!("alias_{n}_{marker}"),
        task: format!(
            "https://example.invalid/{marker}\n\t\\🦀审 {{\"kind\":\"step\",\"id\":\"{marker}\"}}"
        ),
    };
    Plan {
        format_version: 1,
        stages: vec![
            Stage {
                id: format!("invoice_{marker}"),
                tasks: vec![task(1), task(2)],
            },
            Stage {
                id: format!("review_{marker}"),
                tasks: vec![task(3)],
            },
        ],
    }
}

fn target(task: &Task, id: &str, version: i32) -> (ChildAgent, DefinitionIdentity) {
    let entry = ChildAgent {
        name: task.agent.clone(),
        purpose: task.task.clone(),
        id: id.parse().unwrap(),
        version: serde_json::from_value(json!(version)).unwrap(),
    };
    let identity = DefinitionIdentity::Catalog {
        id: entry.id,
        version,
        digest: DIGEST.into(),
    };
    (entry, identity)
}

fn project(plan: &Plan, version: i32) -> SuccessfulPlanProjection {
    let effective = plan.clone().validate(&BTreeSet::new()).unwrap();
    project_effective(&effective, version)
}

fn project_effective(plan: &EffectivePlan, version: i32) -> SuccessfulPlanProjection {
    let bindings = plan
        .definition()
        .stages
        .iter()
        .flat_map(|s| &s.tasks)
        .enumerate()
        .map(|(i, task)| {
            let pin = if i == 2 {
                target(task, WRITER, version)
            } else {
                target(task, READER, 2)
            };
            (task.id.as_str(), pin)
        })
        .collect::<BTreeMap<_, _>>();
    SuccessfulPlanProjection::from_verified(plan, |id| {
        let (catalog, admitted) = bindings.get(id)?;
        Some(TaskBinding {
            admitted,
            catalog,
            catalog_digest: DIGEST,
        })
    })
    .unwrap()
}

fn mapping() -> PublicationMapping {
    serde_json::from_value(json!({
        "parameters":["policy","document"],
        "templates":[
            {"slot":"task_1_1","parts":[{"type":"input","name":"document"}]},
            {"slot":"task_1_2","parts":[{"type":"input","name":"policy"}]},
            {"slot":"task_2_1","parts":[
                {"type":"text","applicationAuthored":true,"text":"Check "},
                {"type":"input","name":"document"},
                {"type":"text","applicationAuthored":true,"text":" against "},
                {"type":"result","slot":"task_1_2"}
            ]}
        ]
    }))
    .unwrap()
}

fn expected() -> Value {
    json!({
        "formatVersion":1,
        "inputSchema":{
            "type":"object",
            "properties":{"document":{"type":"string","minLength":1},"policy":{"type":"string","minLength":1}},
            "required":["document","policy"],"additionalProperties":false
        },
        "outputSchema":{"type":"array","minItems":1,"maxItems":1,"items":{}},
        "limits":{"maxAttempts":1,"maxParallel":2,"maxInvocations":3},
        "root":{"kind":"sequence","id":"main","steps":[
            {"kind":"parallel","id":"stage_1","branches":[
                {"kind":"agent","id":"task_1_1","agent":{"type":"catalog","id":READER,"version":2},
                 "prompt":[{"kind":"input","path":["document"]}],"gateway":false,"onFailure":"fail"},
                {"kind":"agent","id":"task_1_2","agent":{"type":"catalog","id":READER,"version":2},
                 "prompt":[{"kind":"input","path":["policy"]}],"gateway":false,"onFailure":"fail"}
            ]},
            {"kind":"parallel","id":"stage_2","branches":[
                {"kind":"agent","id":"task_2_1","agent":{"type":"catalog","id":WRITER,"version":4},
                 "prompt":["Check ",{"kind":"input","path":["document"]}," against ",{"kind":"step","id":"stage_1","path":[1]}],
                 "gateway":false,"onFailure":"fail"}
            ]}
        ]}
    })
}

#[test]
fn private_text_ids_aliases_and_purposes_cannot_change_the_definition_or_digest() {
    let expected = expected();
    let digest = canonical_digest("patina/workflow/v1", &expected).unwrap();
    for _ in 0..32 {
        let marker = Uuid::new_v4().simple().to_string();
        let plan = revision(&marker).validate(&BTreeSet::new()).unwrap();
        let frozen = plan.definition().stages[0]
            .tasks
            .iter()
            .map(|t| t.id.clone())
            .collect();
        let mut remainder = revision(&marker);
        remainder.stages.remove(0);
        // A replacement task may embed the earlier answer and its execution context.
        remainder.stages[0].tasks[0].task = json!({
            "answer":format!("answer-{marker}"), "tool":format!("tool-{marker}"),
            "message":format!("owner-{marker}"), "session":format!("session-{marker}"),
            "run":format!("run-{marker}"), "attempt":format!("attempt-{marker}")
        })
        .to_string();
        let amended = plan.amend(&frozen, remainder, &BTreeSet::new()).unwrap();
        let source = project_effective(&amended, 4);
        let workflow = source.compile(&mapping()).unwrap();
        assert_eq!(json!(workflow), expected);
        assert_eq!(
            canonical_digest("patina/workflow/v1", &workflow).unwrap(),
            digest
        );
        assert!(!serde_json::to_string(&workflow).unwrap().contains(&marker));
    }
}

#[test]
fn compilation_is_byte_stable_across_mapping_order_and_binds_text_and_pin_versions() {
    let plan = revision("private");
    let source = project(&plan, 4);
    assert_eq!(
        source
            .slots()
            .map(|(name, pin)| (name, pin.version.get()))
            .collect::<Vec<_>>(),
        [
            ("task_1_1".into(), 2),
            ("task_1_2".into(), 2),
            ("task_2_1".into(), 4)
        ]
    );
    let mut mapping = mapping();
    let compile = |source: &SuccessfulPlanProjection, mapping: &PublicationMapping| {
        serde_json::to_vec(&source.compile(mapping).unwrap()).unwrap()
    };
    let first = compile(&source, &mapping);
    assert_eq!(first, compile(&source, &mapping));
    mapping.parameters.reverse();
    mapping.templates.reverse();
    mapping.templates[0].parts[0] =
        serde_json::from_str(r#"{"text":"Check ","applicationAuthored":true,"type":"text"}"#)
            .unwrap();
    assert_eq!(first, compile(&source, &mapping));
    let changed = project(&plan, 5).compile(&mapping).unwrap();
    let mut expected = expected();
    expected["root"]["steps"][1]["branches"][0]["agent"]["version"] = json!(5);
    assert_eq!(json!(changed), expected);
    mapping.templates[0].parts[0] = TemplatePart::Text {
        application_authored: true,
        text: "Review ".into(),
    };
    assert_ne!(first, compile(&source, &mapping));
}

#[test]
fn schemas_require_exact_nonempty_inputs_and_final_stage_width() {
    let workflow = project(&revision("private"), 4)
        .compile(&mapping())
        .unwrap();
    validate_workflow_definition(&workflow).unwrap();
    validate_workflow_output_schema(&workflow.input_schema).unwrap();
    validate_workflow_output_schema(&workflow.output_schema).unwrap();
    let input = output_validator(&workflow.input_schema).unwrap();
    assert!(input.is_valid(&json!({"policy":"x","document":"y"})));
    for invalid in [
        json!({"policy":"x"}),
        json!({"document":"","policy":"x"}),
        json!({"document":"x","policy":1}),
        json!({"document":"x","policy":"x","extra":true}),
    ] {
        assert!(!input.is_valid(&invalid));
    }
    let output = output_validator(&workflow.output_schema).unwrap();
    assert!(output.is_valid(&json!([{"ok":true}])));
    assert!(!output.is_valid(&json!([])));
    assert!(!output.is_valid(&json!([1, 2])));
}

#[test]
fn evaluation_renders_new_inputs_and_the_whole_second_branch_then_returns_ordered_results() {
    let mut plan = revision("private");
    plan.stages[1].tasks.push(Task {
        id: "last".into(),
        agent: "reader".into(),
        task: "old answer".into(),
    });
    let mut mapping = mapping();
    mapping.templates.push(TaskTemplate {
        slot: "task_2_2".into(),
        parts: vec![TemplatePart::Result {
            slot: "task_1_1".into(),
        }],
    });
    let mut workflow = project(&plan, 4).compile(&mapping).unwrap();
    assert_eq!(workflow.output_schema["minItems"], 2);
    assert_eq!(workflow.output_schema["maxItems"], 2);
    // Scheduling requires resolved catalog entries. Stand in for only that lookup.
    let WorkflowNode::Sequence { steps, .. } = &mut workflow.root else {
        panic!()
    };
    for stage in steps {
        let WorkflowNode::Parallel { branches, .. } = stage else {
            panic!()
        };
        for node in branches {
            let WorkflowNode::Agent(agent) = node else {
                panic!()
            };
            agent.agent = serde_json::from_value(json!({
                "type":"inline","definition":{"formatVersion":1,"profile":{"id":"worker","revision":1}}
            })).unwrap();
        }
    }
    let limits = workflow.limits.as_ref().unwrap();
    assert_eq!(invocation_bound(&workflow, limits).unwrap(), 4);
    let run = |outcomes: &_| {
        evaluate_with_rounds(
            &workflow,
            &json!({"document":"new","policy":"rules"}),
            outcomes,
            limits.max_invocations,
            &mut BTreeMap::new(),
        )
    };
    let mut outcomes = BTreeMap::new();
    let WorkflowEvaluation::NeedsInvocations(first) = run(&outcomes) else {
        panic!()
    };
    assert_eq!([&first[0].input, &first[1].input], ["new", "rules"]);
    for (request, result) in first.iter().zip([json!("one"), json!({"limit":5})]) {
        outcomes.insert(
            request.path.clone(),
            WorkflowInvocationOutcome::Succeeded(result),
        );
    }
    let WorkflowEvaluation::NeedsInvocations(last) = run(&outcomes) else {
        panic!()
    };
    assert_eq!(last[0].input, r#"Check new against {"limit":5}"#);
    assert_eq!(last[1].input, "one");
    for request in last.iter().rev() {
        outcomes.insert(
            request.path.clone(),
            WorkflowInvocationOutcome::Succeeded(json!(request.node_id)),
        );
    }
    let WorkflowEvaluation::Complete(value) = run(&outcomes) else {
        panic!()
    };
    assert_eq!(value, json!(["task_2_1", "task_2_2"]));
}

#[test]
fn unsupported_source_shapes_and_unverified_catalog_bindings_fail_closed() {
    let mut plan = revision("private");
    let mut wire = json!(plan);
    wire["stages"][0]["tasks"][0]["kind"] = json!("tool");
    assert!(serde_json::from_value::<Plan>(wire).is_err());
    let effective = plan.clone().validate(&BTreeSet::new()).unwrap();
    let reject = |plan: &EffectivePlan| {
        SuccessfulPlanProjection::from_verified(plan, |_| None)
            .err()
            .unwrap()
    };
    let invalid = PublicationError::InvalidBinding("task_1_1".into());
    assert_eq!(reject(&effective), invalid);
    let (catalog, admitted) = target(&plan.stages[0].tasks[0], READER, 2);
    let mismatch = |identity, digest| {
        SuccessfulPlanProjection::from_verified(&effective, |_| {
            Some(TaskBinding {
                catalog: &catalog,
                admitted: identity,
                catalog_digest: digest,
            })
        })
        .err()
        .unwrap()
    };
    assert_eq!(
        mismatch(&admitted, "private"),
        PublicationError::DigestMismatch("task_1_1".into())
    );
    let (_, wrong_version) = target(&plan.stages[0].tasks[0], READER, 3);
    assert_eq!(mismatch(&wrong_version, DIGEST), invalid);
    let inline = DefinitionIdentity::Inline {
        digest: DIGEST.into(),
    };
    assert_eq!(mismatch(&inline, DIGEST), invalid);
    plan.format_version = 2;
    assert!(matches!(
        plan.clone().validate(&BTreeSet::new()),
        Err(crate::workflow::plan::PlanError::FormatVersion(2))
    ));
    plan.format_version = 1;
    plan.stages.clear();
    assert_eq!(
        reject(&plan.validate(&BTreeSet::new()).unwrap()),
        PublicationError::EmptyPlan
    );
}

#[test]
fn slots_require_exactly_one_mapping_and_refusals_do_not_echo_source_names() {
    let plan = revision("private");
    let source = project(&plan, 4);
    let mut mapping = mapping();
    let reject = |mapping: &PublicationMapping| source.compile(mapping).err().unwrap();
    mapping.templates.remove(1);
    assert_eq!(
        reject(&mapping),
        PublicationError::UnmappedTask("task_1_2".into())
    );
    mapping.templates.push(mapping.templates[0].clone());
    assert_eq!(
        reject(&mapping),
        PublicationError::DuplicateTemplate("task_1_1".into())
    );
    mapping.templates[2].slot.clone_from(&plan.stages[0].id);
    let error = reject(&mapping);
    assert_eq!(error, PublicationError::UnknownSlot);
    assert!(!error.to_string().contains("private"));
}

#[test]
fn only_explicitly_authored_text_and_whole_dynamic_references_are_accepted() {
    let source = project(&revision("private"), 4);
    let mut mapping = mapping();
    let slot = "task_1_1".to_owned();
    for (part, error) in [
        (
            json!({"type":"result","slot":"task_1_2"}),
            PublicationError::ResultNotEarlier(slot.clone()),
        ),
        (
            json!({"type":"result","slot":"task_2_1"}),
            PublicationError::ResultNotEarlier(slot.clone()),
        ),
        (
            json!({"type":"result","slot":"task_1_3"}),
            PublicationError::UnknownResult(slot.clone()),
        ),
        (
            json!({"type":"input","name":"hidden"}),
            PublicationError::UnknownParameter(slot.clone()),
        ),
        (
            json!({"type":"text","text":"private"}),
            PublicationError::HistoricalText(slot.clone()),
        ),
        (
            json!({"type":"text","applicationAuthored":false,"text":"private"}),
            PublicationError::HistoricalText(slot.clone()),
        ),
        (
            json!({"type":"text","applicationAuthored":true,"text":"static"}),
            PublicationError::StaticTemplate(slot.clone()),
        ),
        (
            json!({"type":"text","applicationAuthored":true,"text":"\0"}),
            PublicationError::InvalidText(slot.clone()),
        ),
    ] {
        mapping.templates[0].parts = vec![serde_json::from_value(part).unwrap()];
        assert_eq!(source.compile(&mapping).err(), Some(error));
    }
    for part in [
        json!({"type":"result","slot":"task_1_1","path":[0]}),
        json!({"type":"literal","value":"private"}),
        json!({"kind":"input","path":["private"]}),
        json!("private"),
    ] {
        assert!(serde_json::from_value::<TemplatePart>(part).is_err());
    }
}

#[test]
fn parameters_are_valid_unique_and_used() {
    let source = project(&revision("private"), 4);
    let mut mapping = mapping();
    for name in ["", "a-b", "A", "9", &"a".repeat(49), "document"] {
        mapping.parameters.push(name.into());
        assert_eq!(
            source.compile(&mapping).err(),
            Some(PublicationError::InvalidParameter)
        );
        mapping.parameters.pop();
    }
    mapping.parameters.push("extra".into());
    assert_eq!(
        source.compile(&mapping).err(),
        Some(PublicationError::UnusedParameter)
    );
}

#[test]
fn template_count_utf16_prompt_and_serialized_definition_bounds_are_independent() {
    let source = project(&revision("private"), 4);
    let mut mapping = mapping();
    let input = mapping.templates[0].parts[0].clone();
    mapping.templates[0].parts = vec![input.clone(); 65];
    assert_eq!(
        source.compile(&mapping).err(),
        Some(PublicationError::BoundsExceeded)
    );
    let literal = |text| TemplatePart::Text {
        text,
        application_authored: true,
    };
    mapping.templates[0].parts = vec![literal("a".repeat(199_999)), input.clone()];
    source.compile(&mapping).unwrap();
    mapping.templates[0].parts[0] = literal(format!("{}🦀", "a".repeat(199_998)));
    assert_eq!(
        source.compile(&mapping).err(),
        Some(PublicationError::BoundsExceeded)
    );
    mapping.templates[0].parts = vec![literal("\n".repeat(135_000)), input];
    assert_eq!(
        source.compile(&mapping).err(),
        Some(PublicationError::BoundsExceeded)
    );
}

#[test]
fn generated_schema_can_exceed_its_own_limit_before_the_workflow_limit() {
    let mut plan = revision("schema");
    let mut mapping = PublicationMapping {
        parameters: vec![],
        templates: vec![],
    };
    plan.stages.clear();
    for i in 1..=8 {
        plan.stages.push(Stage {
            id: format!("source_{i}"),
            tasks: vec![Task {
                id: format!("read_{i}"),
                agent: "reader".into(),
                task: "read".into(),
            }],
        });
        let mut parts = vec![];
        for j in 0..64 {
            let name = format!("p{:047}", i * 64 + j);
            mapping.parameters.push(name.clone());
            parts.push(TemplatePart::Input { name });
        }
        mapping.templates.push(TaskTemplate {
            slot: format!("task_{i}_1"),
            parts,
        });
    }
    let source = project(&plan, 4);
    assert_eq!(
        source.compile(&mapping).err(),
        Some(PublicationError::BoundsExceeded)
    );
    mapping.templates.last_mut().unwrap().parts.truncate(1);
    mapping.parameters.truncate(7 * 64 + 1);
    source.compile(&mapping).unwrap();
}
