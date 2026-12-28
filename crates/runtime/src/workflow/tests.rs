use super::*;
use serde_json::json;

type Outcomes = BTreeMap<String, WorkflowInvocationOutcome>;

fn definition(root: &Value) -> WorkflowDefinition {
    serde_json::from_value(
        json!({"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":root}),
    )
    .unwrap_or_else(|error| panic!("{error}"))
}

fn agent(id: &str, prompt: Value) -> Value {
    let mut node = json!({"kind":"agent","id":id,"agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":"worker","revision":1}}}});
    node["prompt"] = prompt;
    node
}

fn step(id: &str) -> Value {
    json!({"kind":"step","id":id,"path":[]})
}

fn recorded(entries: &[(&str, Value)]) -> Outcomes {
    entries
        .iter()
        .map(|(path, value)| {
            (
                (*path).into(),
                WorkflowInvocationOutcome::Succeeded(value.clone()),
            )
        })
        .collect()
}

fn evaluate<'a>(
    definition: &'a WorkflowDefinition,
    input: &Value,
    outcomes: &Outcomes,
) -> WorkflowEvaluation<'a> {
    // Exercise each fixture with the tightest admitted ceiling, including partial replays.
    let bound = invocation_bound(definition, &limits(MAX_WORKFLOW_INVOCATIONS, 5)).unwrap();
    let result = evaluate_with_rounds(
        definition,
        input,
        outcomes,
        bound.max(1),
        &mut BTreeMap::new(),
    );
    if let WorkflowEvaluation::Failed(failure) = &result {
        assert_ne!(failure.code, Code::InvocationLimit, "{failure:?}");
    }
    result
}

fn requests(evaluation: WorkflowEvaluation<'_>) -> Vec<WorkflowInvocationRequest<'_>> {
    match evaluation {
        WorkflowEvaluation::NeedsInvocations(requests) => requests,
        WorkflowEvaluation::Failed(error) => panic!("{error:?}"),
        WorkflowEvaluation::Complete(result) => panic!("unexpected completion: {result}"),
    }
}

fn asked(evaluation: WorkflowEvaluation<'_>) -> Value {
    Value::Array(
        requests(evaluation)
            .into_iter()
            .map(|request| json!([request.path, request.input]))
            .collect(),
    )
}

fn complete(evaluation: WorkflowEvaluation<'_>) -> Value {
    match evaluation {
        WorkflowEvaluation::Complete(value) => value,
        WorkflowEvaluation::Failed(error) => panic!("{error:?}"),
        WorkflowEvaluation::NeedsInvocations(_) => panic!("unexpected invocation"),
    }
}

fn failure(evaluation: WorkflowEvaluation<'_>, code: Code, path: &str) {
    let WorkflowEvaluation::Failed(error) = evaluation else {
        panic!("expected failure at {path}")
    };
    assert_eq!(error.code, code);
    assert_eq!(error.path.as_deref(), Some(path));
}

#[test]
fn sequence_waits_for_prior_steps_and_replays_recorded_null_as_a_value() {
    let plan = definition(&json!({"kind":"sequence","id":"main","steps":[
        agent("first", json!(["Find the topic of ",{"kind":"input","path":[]}])),
        agent("second", json!(["Summarise ",step("first")]))
    ]}));
    let input = json!("x.txt");
    assert_eq!(
        asked(evaluate(&plan, &input, &Outcomes::new())),
        json!([["main/first", "Find the topic of x.txt"]])
    );
    let mut outcomes = recorded(&[("main/first", json!("tax law"))]);
    assert_eq!(
        asked(evaluate(&plan, &input, &outcomes)),
        json!([["main/second", "Summarise tax law"]])
    );
    outcomes.insert(
        "main/second".into(),
        WorkflowInvocationOutcome::Succeeded(Value::Null),
    );
    assert_eq!(complete(evaluate(&plan, &input, &outcomes)), Value::Null);
}

#[test]
fn parallel_collects_all_ready_requests_and_preserves_branch_order_and_failure_policy() {
    let mut root = json!({"kind":"parallel","id":"both","branches":[agent("left",json!(["L"])),agent("right",json!(["R"]))]});
    let plan = definition(&root);
    let run = |outcomes: &Outcomes| evaluate(&plan, &Value::Null, outcomes);
    assert_eq!(
        asked(run(&Outcomes::new())),
        json!([["both/left", "L"], ["both/right", "R"]])
    );
    let mut outcomes = recorded(&[("both/right", json!(2))]);
    assert_eq!(asked(run(&outcomes)), json!([["both/left", "L"]]));
    outcomes.insert(
        "both/left".into(),
        WorkflowInvocationOutcome::Succeeded(json!(1)),
    );
    assert_eq!(complete(run(&outcomes)), json!([1, 2]));
    outcomes.insert("both/left".into(), WorkflowInvocationOutcome::Failed);
    failure(run(&outcomes), Code::InvocationFailed, "both/left");
    root["branches"][0]["onFailure"] = json!("null");
    assert_eq!(
        complete(evaluate(&definition(&root), &Value::Null, &outcomes)),
        json!([null, 2])
    );
}

#[test]
fn uncertain_invocation_cannot_be_replaced_with_null() {
    let mut root = agent("write", json!(["Update"]));
    root["onFailure"] = json!("null");
    let outcomes = Outcomes::from([("write".into(), WorkflowInvocationOutcome::Uncertain)]);
    failure(
        evaluate(&definition(&root), &Value::Null, &outcomes),
        Code::InvocationFailed,
        "write",
    );
}

fn audit() -> WorkflowDefinition {
    let file = json!({"kind":"item","path":["ref"]});
    definition(
        &json!({"kind":"map","id":"audit","items":{"kind":"input","path":[]},"key":{"kind":"item","path":["id"]},"maxItems":3,
        "body":{"kind":"sequence","id":"doc","steps":[agent("review",json!(["Review ",file])),agent("verify",json!(["Verify ",file,": ",step("review")]))]}}),
    )
}

#[test]
fn keyed_items_progress_independently_and_reordering_changes_only_result_order() {
    let plan = audit();
    let first = json!({"id":"doc-7","ref":"A.pdf"});
    let second = json!({"id":2,"ref":"B.pdf"});
    let input = json!([first, second]);
    let partial = recorded(&[("audit[doc-7]/doc/review", json!({"findings":1}))]);
    assert_eq!(
        asked(evaluate(&plan, &input, &partial)),
        json!([
            ["audit[doc-7]/doc/verify", "Verify A.pdf: {\"findings\":1}"],
            ["audit[2]/doc/review", "Review B.pdf"]
        ])
    );
    let all = recorded(&[
        ("audit[2]/doc/review", json!("rb")),
        ("audit[2]/doc/verify", json!("vb")),
        ("audit[doc-7]/doc/review", json!("ra")),
        ("audit[doc-7]/doc/verify", json!("va")),
    ]);
    assert_eq!(complete(evaluate(&plan, &input, &all)), json!(["va", "vb"]));
    assert_eq!(
        complete(evaluate(&plan, &json!([second, first]), &all)),
        json!(["vb", "va"])
    );
    assert_eq!(complete(evaluate(&plan, &json!([]), &all)), json!([]));
    failure(
        evaluate_with_rounds(&plan, &input, &Outcomes::new(), 1, &mut BTreeMap::new()),
        Code::InvocationLimit,
        "audit[2]/doc/review",
    );
    failure(
        evaluate_with_rounds(&plan, &input, &all, 3, &mut BTreeMap::new()),
        Code::InvocationLimit,
        "audit[2]/doc/verify",
    );
}

#[test]
fn map_rejects_bad_keys_duplicates_and_item_overflow_without_partial_requests() {
    let plan = audit();
    for key in [
        json!("doc-7"),
        json!("a b"),
        json!("x/y"),
        json!(-1),
        json!(1.25),
        json!("x".repeat(129)),
        Value::Null,
    ] {
        failure(
            evaluate(
                &plan,
                &json!([{"id":"doc-7","ref":"a"},{"id":key,"ref":"b"}]),
                &Outcomes::new(),
            ),
            Code::EvaluationError,
            "audit",
        );
    }
    failure(
        evaluate(
            &plan,
            &json!([{"id":1.0,"ref":"a"},{"id":"1","ref":"b"}]),
            &Outcomes::new(),
        ),
        Code::EvaluationError,
        "audit",
    );
    failure(
        evaluate(&plan, &json!([1, 2, 3, 4]), &Outcomes::new()),
        Code::ItemLimit,
        "audit",
    );
}

#[test]
fn unkeyed_map_uses_zero_based_positions_and_can_read_an_enclosing_step() {
    let plan = definition(
        &json!({"kind":"sequence","id":"main","steps":[agent("source",json!(["list"])),
        {"kind":"map","id":"each","items":step("source"),"maxItems":5,"body":agent("echo",json!([{"kind":"index"},"=",{"kind":"item","path":[]}]))}]}),
    );
    assert_eq!(
        asked(evaluate(
            &plan,
            &Value::Null,
            &recorded(&[("main/source", json!(["x", "y"]))])
        )),
        json!([["main/each[0]/echo", "0=x"], ["main/each[1]/echo", "1=y"]])
    );
}

#[test]
fn condition_selects_only_one_branch_and_defaults_to_null() {
    let findings = json!({"kind":"step","id":"review","path":["findings"]});
    let mut root = json!({"kind":"sequence","id":"main","steps":[agent("review",json!(["Review"])),
        {"kind":"if","id":"check","condition":{"kind":"compare","op":"gt","left":{"kind":"length","of":findings},"right":{"kind":"literal","value":0}},"whenTrue":agent("verify",json!(["Verify ",findings]))}]});
    let plan = definition(&root);
    let empty = recorded(&[("main/review", json!({"findings":[]}))]);
    assert_eq!(complete(evaluate(&plan, &Value::Null, &empty)), Value::Null);
    assert_eq!(
        asked(evaluate(
            &plan,
            &Value::Null,
            &recorded(&[("main/review", json!({"findings":["f1"]}))])
        )),
        json!([["main/check/verify", "Verify [\"f1\"]"]])
    );
    root["steps"][1]["whenFalse"] = agent("skip", json!(["Skip"]));
    assert_eq!(
        asked(evaluate(&definition(&root), &Value::Null, &empty)),
        json!([["main/check/skip", "Skip"]])
    );
}

#[test]
fn repeat_reads_previous_and_distinguishes_success_from_exhaustion() {
    let plan = definition(
        &json!({"kind":"repeat","id":"fix","maxRounds":3,"until":{"kind":"step","id":"attempt","path":["passed"]},
        "body":agent("attempt",json!(["Round ",{"kind":"round"}," after ",{"kind":"previous","path":[]}]))}),
    );
    let run = |outcomes: &Outcomes| evaluate(&plan, &Value::Null, outcomes);
    assert_eq!(
        asked(run(&Outcomes::new())),
        json!([["fix[0]/attempt", "Round 0 after null"]])
    );
    let mut outcomes = recorded(&[("fix[0]/attempt", json!({"passed":false}))]);
    assert_eq!(
        asked(run(&outcomes)),
        json!([["fix[1]/attempt", "Round 1 after {\"passed\":false}"]])
    );
    outcomes.insert(
        "fix[1]/attempt".into(),
        WorkflowInvocationOutcome::Succeeded(json!({"passed":true})),
    );
    assert_eq!(
        complete(run(&outcomes)),
        json!({"done":true,"rounds":2,"value":{"passed":true}})
    );
    for round in [1, 2] {
        outcomes.insert(
            format!("fix[{round}]/attempt"),
            WorkflowInvocationOutcome::Succeeded(json!({"passed":false})),
        );
    }
    assert_eq!(
        complete(run(&outcomes)),
        json!({"done":false,"rounds":3,"value":{"passed":false}})
    );
}

#[test]
fn value_expressions_build_a_report_from_recorded_results() {
    let mut left = agent("one", json!(["1"]));
    left["onFailure"] = json!("null");
    let plan = definition(
        &json!({"kind":"sequence","id":"main","steps":[{"kind":"parallel","id":"reviews","branches":[left,agent("two",json!(["2"]))]},
        {"kind":"value","id":"report","value":{"kind":"object","fields":{
            "kept":{"kind":"compact","of":step("reviews")},
            "merged":{"kind":"concat","of":[{"kind":"step","id":"reviews","path":[1]},{"kind":"literal","value":["z"]}]},
            "missing":{"kind":"is_null","of":{"kind":"step","id":"reviews","path":[0]}}
        }}}]}),
    );
    let mut outcomes = recorded(&[("main/reviews/two", json!(["x", "y"]))]);
    outcomes.insert("main/reviews/one".into(), WorkflowInvocationOutcome::Failed);
    assert_eq!(
        complete(evaluate(&plan, &Value::Null, &outcomes)),
        json!({"kept":[["x","y"]],"merged":["x","y","z"],"missing":true})
    );
}

#[test]
fn missing_paths_wrong_shapes_and_invalid_boolean_operands_fail_closed() {
    for expression in [
        json!({"kind":"input","path":["missing"]}),
        json!({"kind":"not","of":{"kind":"literal","value":0}}),
        json!({"kind":"compare","op":"lt","left":{"kind":"literal","value":1},"right":{"kind":"literal","value":"2"}}),
        json!({"kind":"any","of":[{"kind":"literal","value":true},{"kind":"literal","value":1}]}),
        json!({"kind":"all","of":[{"kind":"literal","value":false},{"kind":"literal","value":null}]}),
    ] {
        let plan = definition(&json!({"kind":"value","id":"out","value":expression}));
        failure(
            evaluate(&plan, &json!({}), &Outcomes::new()),
            Code::EvaluationError,
            "out",
        );
    }
}

#[test]
fn numeric_comparisons_are_exact_across_integer_float_and_nested_values() {
    for (op, left, right, expected) in [
        ("eq", json!({"x":[1,0]}), json!({"x":[1.0,-0.0]}), true),
        ("ne", json!(1), json!(1.0), false),
        ("lt", json!(-1.5), json!(-1), true),
        ("lte", json!(1), json!(1.0), true),
        ("gte", json!(0), json!(0.25), false),
        (
            "gt",
            json!(9_007_199_254_740_993_u64),
            json!(9_007_199_254_740_992.0),
            true,
        ),
        (
            "lt",
            json!(u64::MAX),
            json!(18_446_744_073_709_551_616.0),
            true,
        ),
        ("eq", json!(u64::MAX), json!(u64::MAX - 1), false),
        ("lt", json!(1.25), json!(1.5), true),
    ] {
        let plan = definition(
            &json!({"kind":"value","id":"out","value":{"kind":"compare","op":op,"left":{"kind":"literal","value":left},"right":{"kind":"literal","value":right}}}),
        );
        assert_eq!(
            complete(evaluate(&plan, &Value::Null, &Outcomes::new())),
            expected,
            "{left} {op} {right}"
        );
    }
}

#[test]
fn validation_rejects_duplicate_ids_and_nonlexical_references_even_in_unselected_branches() {
    let first = agent("first", json!(["go"]));
    let second = agent("second", json!([step("first")]));
    for root in [
        json!({"kind":"sequence","id":"both","steps":[first,first]}),
        json!({"kind":"parallel","id":"both","branches":[first,second]}),
        json!({"kind":"sequence","id":"both","steps":[second,first]}),
        json!({"kind":"sequence","id":"both","steps":[{"kind":"map","id":"each","items":{"kind":"input","path":[]},"maxItems":2,"body":first},second]}),
        json!({"kind":"repeat","id":"loop","maxRounds":1,"body":first,"until":step("missing")}),
        json!({"kind":"if","id":"choose","condition":{"kind":"literal","value":true},"whenTrue":first,"whenFalse":second}),
        agent("alone", json!([{"kind":"item","path":[]}])),
        agent("alone", json!([{"kind":"round"}])),
        agent("alone", json!([{"kind":"index"}])),
        agent("alone", json!([{"kind":"previous","path":[]}])),
    ] {
        let plan = definition(&root);
        assert!(validate_workflow_definition(&plan).is_err(), "{root}");
    }
}

#[test]
fn agent_request_keeps_options_but_excludes_paths_and_progress_from_identity()
-> Result<(), serde_json::Error> {
    let mut root = json!({"kind":"agent","id":"review","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":"worker","revision":2},"instructions":{"system":"stay brief"}}},"gateway":true,"prompt":["Review ",{"kind":"input","path":[]}],
        "label":[{"kind":"input","path":[]},"x".repeat(120)],"phase":"Review","limits":{"maxOutputTokens":3},"outputSchema":{"type":"string"}});
    let input = json!("A.pdf");
    let plan = definition(&root);
    let result = requests(evaluate(&plan, &input, &Outcomes::new()));
    let request = &result[0];
    assert_eq!(request.input, "Review A.pdf");
    assert_eq!(request.phase, Some("Review"));
    assert_eq!(
        request.label.as_deref(),
        Some(format!("A.pdf{}", "x".repeat(115)).as_str())
    );
    let wire = serde_json::to_value(request)?;
    assert_eq!(
        wire["target"]["definition"]["instructions"],
        root["agent"]["definition"]["instructions"]
    );
    assert_eq!(wire["limits"], root["limits"]);
    assert_eq!(wire["outputSchema"], root["outputSchema"]);
    let identity = request.digest()?;
    root["id"] = json!("renamed");
    root["label"] = json!(["other"]);
    root["phase"] = json!("other");
    let digest =
        |root: &Value| requests(evaluate(&definition(root), &input, &Outcomes::new()))[0].digest();
    assert_eq!(digest(&root)?, identity);
    for (field, value) in [
        ("gateway", json!(false)),
        ("profileRevision", json!(3)),
        ("profileId", json!("other")),
        ("prompt", json!(["other"])),
    ] {
        let mut changed = root.clone();
        match field {
            "profileRevision" => changed["agent"]["definition"]["profile"]["revision"] = value,
            "profileId" => changed["agent"]["definition"]["profile"]["id"] = value,
            _ => changed[field] = value,
        }
        assert_ne!(digest(&changed)?, identity);
    }
    Ok(())
}

#[test]
fn only_invocation_paths_are_limited_to_1024_bytes() {
    let nested = |mut body: Value, last_key: usize| {
        for index in 0..8 {
            let key = "x".repeat(if index == 0 { last_key } else { 128 });
            body = json!({"kind":"map","id":format!("m{index}"),"maxItems":1,
                "items":{"kind":"literal","value":[key]},"key":{"kind":"item","path":[]},"body":body});
        }
        definition(&body)
    };
    let leaf = agent("leaf", json!(["go"]));
    let boundary = nested(leaf.clone(), 84);
    let outcomes = Outcomes::new();
    let ready = requests(evaluate(&boundary, &Value::Null, &outcomes));
    assert_eq!(ready[0].path.len(), 1024);
    failure(
        evaluate(&nested(leaf, 85), &Value::Null, &outcomes),
        Code::EvaluationError,
        "leaf",
    );
    let value = json!({"kind":"value","id":"leaf","value":{"kind":"literal","value":1}});
    assert_eq!(
        complete(evaluate(&nested(value, 128), &Value::Null, &outcomes)),
        json!([[[[[[[[1]]]]]]]])
    );
}

#[test]
fn rendered_prompts_must_fit_the_run_text_contract() {
    let plan = definition(&agent("echo", json!([{"kind":"input","path":[]}])));
    for input in [json!(""), json!("bad\0text"), json!("a".repeat(200_001))] {
        failure(
            evaluate(&plan, &input, &Outcomes::new()),
            Code::EvaluationError,
            "echo",
        );
    }
    let input = json!("a".repeat(200_000));
    assert_eq!(
        requests(evaluate(&plan, &input, &Outcomes::new()))[0]
            .input
            .len(),
        200_000
    );
}

fn assert_budget_failure(evaluation: WorkflowEvaluation<'_>) {
    let WorkflowEvaluation::Failed(error) = evaluation else {
        panic!("expected budget failure");
    };
    assert_eq!(error.code, Code::EvaluationError);
    assert!(error.message.contains("budget"));
}

#[test]
fn evaluator_rejects_oversized_intermediates_even_with_a_small_final_step() {
    let mut steps = vec![agent("big", json!(["write"]))];
    let mut id = String::from("big");
    for index in 1..=3 {
        let items = vec![step(&id); 64];
        id = format!("level{index}");
        steps.push(json!({"kind":"value","id":id,"value":{"kind":"array","items":items}}));
    }
    steps.push(json!({"kind":"value","id":"small","value":{"kind":"literal","value":true}}));
    let plan = definition(&json!({"kind":"sequence","id":"main","steps":steps}));
    assert_budget_failure(evaluate(
        &plan,
        &Value::Null,
        &recorded(&[("main/big", json!("x".repeat(1000)))]),
    ));
}

#[test]
fn evaluator_rejects_overweight_results() {
    let plan = definition(&agent("result", json!(["go"])));
    assert_budget_failure(evaluate(
        &plan,
        &Value::Null,
        &recorded(&[("result", json!("x".repeat(MAX_WORKFLOW_RESULT_WEIGHT)))]),
    ));
}

#[test]
fn nested_maps_exhaust_the_evaluation_budget_with_earlier_steps_in_scope() {
    let mut body = json!({"kind":"value","id":"leaf","value":step("s0_0")});
    for level in 0..5 {
        body = json!({"kind":"map","id":format!("map{level}"),"maxItems":1000,
            "items":{"kind":"input","path":[]},"body":body});
    }
    for level in (0..3).rev() {
        let mut steps: Vec<_> = (0..60).map(|index| json!({
            "kind":"value","id":format!("s{level}_{index}"),"value":{"kind":"literal","value":true}
        })).collect();
        steps.push(body);
        body = json!({"kind":"sequence","id":format!("seq{level}"),"steps":steps});
    }
    let plan = definition(&body);
    assert_budget_failure(evaluate(&plan, &json!(vec![0; 1000]), &Outcomes::new()));
}

#[test]
fn evaluator_rejects_an_oversized_map_with_a_small_final_step() {
    let plan = definition(&json!({"kind":"sequence","id":"main","steps":[
        {"kind":"value","id":"source","value":{"kind":"input","path":[]}},
        {"kind":"map","id":"rows","maxItems":256,"items":{"kind":"literal","value":vec![0; 256]},
            "body":{"kind":"value","id":"row","value":step("source")}},
        {"kind":"value","id":"small","value":{"kind":"literal","value":true}}
    ]}));
    assert_budget_failure(evaluate(&plan, &json!(vec![0; 8192]), &Outcomes::new()));
}

#[test]
fn output_validation_resolves_local_references_and_rejects_external_ones()
-> Result<(), Box<dyn std::error::Error>> {
    let local =
        serde_json::from_value(json!({"$ref":"#/$defs/x", "$defs":{"x":{"type":"integer"}}}))?;
    assert_eq!(
        read_workflow_invocation_output("42", Some(&local))?,
        json!(42)
    );
    assert_eq!(
        read_workflow_invocation_output(r#""42""#, Some(&local)),
        Err(InvalidWorkflowOutput)
    );
    let external = serde_json::from_value(json!({"$ref":"https://example.invalid/answer"}))?;
    assert_eq!(
        read_workflow_invocation_output("42", Some(&external)),
        Err(InvalidWorkflowOutput)
    );
    let custom = serde_json::from_value(json!({"$schema":"https://example.invalid/meta"}))?;
    patina_contracts::v1::validate_workflow_output_schema(&custom)?;
    assert_eq!(
        read_workflow_invocation_output("42", Some(&custom)),
        Err(InvalidWorkflowOutput)
    );
    Ok(())
}

#[test]
fn invocation_output_limit_applies_to_verbatim_and_schema_valid_text()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = serde_json::from_value(json!({"type":"string"}))?;
    let mut text = format!("\"{}\"", "é".repeat((MAX_WORKFLOW_RESULT_WEIGHT - 2) / 2));
    for format in [None, Some(&schema)] {
        assert!(read_workflow_invocation_output(&text, format).is_ok());
    }
    text.push(' ');
    for format in [None, Some(&schema)] {
        assert!(matches!(
            read_workflow_invocation_output(&text, format),
            Err(InvalidWorkflowOutput)
        ));
    }
    Ok(())
}

#[test]
fn output_is_verbatim_without_schema_and_otherwise_parsed_without_coercion_or_stripping()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = serde_json::from_value(
        json!({"type":"object","additionalProperties":false,"required":["findings"],"properties":{"findings":{"type":"array","items":{"type":"string"}}}}),
    )?;
    assert_eq!(
        read_workflow_invocation_output(r#"{"a":1}"#, None)?,
        json!(r#"{"a":1}"#)
    );
    assert_eq!(
        read_workflow_invocation_output(r#"{"findings":["late fee"]}"#, Some(&schema))?,
        json!({"findings":["late fee"]})
    );
    for text in [
        "The findings are: late fee",
        "{}",
        r#"{"findings":"late fee"}"#,
        r#"{"findings":["\u0000"]}"#,
        r#"{"findings":[],"note":"x"}"#,
    ] {
        assert_eq!(
            read_workflow_invocation_output(text, Some(&schema)),
            Err(InvalidWorkflowOutput)
        );
    }
    Ok(())
}

#[test]
fn definition_digest_sorts_nested_keys_but_preserves_ordered_instructions()
-> Result<(), serde_json::Error> {
    let first = super::canonical_digest(
        "patina/agent/v1",
        &json!({"a":{"z":1,"b":2},"steps":["one","two"]}),
    )?;
    assert_eq!(
        first,
        super::canonical_digest(
            "patina/agent/v1",
            &json!({"steps":["one","two"],"a":{"b":2,"z":1}})
        )?
    );
    assert_ne!(
        first,
        super::canonical_digest(
            "patina/agent/v1",
            &json!({"a":{"z":1,"b":2},"steps":["two","one"]})
        )?
    );
    Ok(())
}

#[test]
fn optional_paths_short_circuit_and_arithmetic_formats_scalars() {
    let plan = definition(
        &json!({"kind":"value","id":"total","value":{"kind":"string_concat","of":[
            {"kind":"coalesce","of":[{"kind":"input","path":["optional","label"]},{"kind":"literal","value":"price="},
                {"kind":"divide","left":{"kind":"literal","value":1},"right":{"kind":"literal","value":0}}]},
            {"kind":"divide","left":{"kind":"multiply","left":{"kind":"add","left":{"kind":"input","path":["n"]},"right":{"kind":"literal","value":3}},
            "right":{"kind":"literal","value":2}},"right":{"kind":"subtract","left":{"kind":"literal","value":5},"right":{"kind":"literal","value":1}}},
            {"kind":"literal","value":" "},{"kind":"compare","op":"gt","left":{"kind":"input","path":["n"]},"right":{"kind":"literal","value":0}}
        ]}}),
    );
    assert_eq!(
        complete(evaluate(&plan, &json!({"n":2}), &Outcomes::new())),
        "price=2.5 true"
    );
    assert_eq!(
        complete(evaluate(
            &plan,
            &json!({"n":-3,"optional":{"label":"x"}}),
            &Outcomes::new()
        )),
        "x0 false"
    );
}

#[test]
fn invalid_arithmetic_and_concatenation_are_evaluation_errors() {
    for (op, a, b) in [
        ("multiply", json!(1e308), json!(2.5)),
        ("add", json!(u64::MAX), json!(1)),
        ("divide", json!(1), json!(0)),
        ("subtract", json!("1"), json!(1)),
    ] {
        let plan = definition(
            &json!({"kind":"value","id":"math","value":{"kind":op,"left":{"kind":"literal","value":a},"right":{"kind":"literal","value":b}}}),
        );
        failure(
            evaluate(&plan, &Value::Null, &Outcomes::new()),
            Code::EvaluationError,
            "math",
        );
    }
    for v in [json!([]), json!({}), Value::Null] {
        let plan = definition(
            &json!({"kind":"value","id":"text","value":{"kind":"string_concat","of":[{"kind":"input","path":[]}]}}),
        );
        failure(
            evaluate(&plan, &v, &Outcomes::new()),
            Code::EvaluationError,
            "text",
        );
    }
}

#[test]
fn first_handler_wins_and_uncertain_writes_bypass_recovery() {
    use WorkflowInvocationOutcome as Outcome;
    let mut root = agent("load", json!(["load"]));
    root["onFailure"] = json!("null");
    root["catch"] = json!([
        {"codes":["invocation_failed"],"then":{"kind":"value","id":"recover","value":{"kind":"failure","path":["code"]}}},
        {"codes":["invocation_failed"],"then":{"kind":"value","id":"other","value":{"kind":"literal","value":false}}}
    ]);
    let plan = definition(&root);
    let result = |outcome| {
        evaluate(
            &plan,
            &Value::Null,
            &Outcomes::from([("load".into(), outcome)]),
        )
    };
    assert_eq!(complete(result(Outcome::Failed)), "invocation_failed");
    assert_eq!(complete(result(Outcome::ToolContractChanged)), Value::Null);
    failure(result(Outcome::Uncertain), Code::InvocationFailed, "load");
}

#[test]
fn retry_and_nested_handler_limits_are_validated_together() {
    let mut root = agent("end", json!(["go"]));
    for i in 0..17 {
        let mut node = agent(&format!("a{i}"), json!(["go"]));
        node["catch"] = json!([{"codes":["invocation_failed"],"then":root}]);
        root = node;
    }
    root["retry"] = json!({"maxAttempts":6,"initialDelayMs":2,"maxDelayMs":1,"backoffRate":0.5});
    let issues = definition(&root).issues();
    for field in ["maxAttempts", "initialDelayMs", "backoffRate"] {
        assert!(
            issues
                .iter()
                .any(|i| i.path == format!("/root/retry/{field}"))
        );
    }
    assert!(
        issues
            .iter()
            .any(|i| i.path.matches("/catch/0/then").count() == 17)
    );
}

fn limits(max_invocations: usize, max_attempts: usize) -> patina_contracts::v1::WorkflowLimits {
    patina_contracts::v1::WorkflowLimits {
        max_parallel: 1,
        max_invocations,
        max_attempts,
    }
}

#[test]
fn invocation_bound_counts_each_step_once_even_with_five_attempts() {
    for n in 2..=6 {
        let steps: Vec<_> = (0..n)
            .map(|i| {
                let mut step = agent(&format!("s{i}"), json!(["read"]));
                step["retry"] =
                    json!({"maxAttempts":5,"initialDelayMs":1,"maxDelayMs":1,"backoffRate":1});
                step
            })
            .collect();
        let plan = definition(&json!({"kind":"sequence","id":"main","steps":steps}));
        validate_workflow_definition(&plan).unwrap();
        let bound = invocation_bound(&plan, &limits(n, 5)).unwrap();
        assert_eq!(bound, n);
        assert_eq!(bound, replay_to_completion(&plan, &Value::Null, bound));
        let refusal = invocation_bound(&plan, &limits(n - 1, 5)).unwrap_err();
        assert_eq!(refusal.bound, Some(n.into()));
        assert_eq!(refusal.path, format!("/root/steps/{}", n - 1));
    }
}

#[test]
fn invocation_bound_adds_only_the_largest_handler_to_the_failed_invocation() {
    let mut root = agent("load", json!(["load"]));
    root["catch"] = json!([
        {"codes":["evaluation_error"],"then":agent("small",json!(["small"]))},
        {"codes":["invocation_failed"],"then":{"kind":"parallel","id":"both","branches":[
            agent("left",json!(["L"])),agent("right",json!(["R"]))
        ]}}
    ]);
    let plan = definition(&root);
    validate_workflow_definition(&plan).unwrap();
    let outcomes = Outcomes::from([("load".into(), WorkflowInvocationOutcome::Failed)]);
    assert_eq!(invocation_bound(&plan, &limits(3, 5)), Ok(3));
    assert_eq!(
        asked(evaluate_with_rounds(
            &plan,
            &Value::Null,
            &outcomes,
            3,
            &mut BTreeMap::new()
        )),
        json!([
            ["load/catch/both/left", "L"],
            ["load/catch/both/right", "R"]
        ])
    );
    failure(
        evaluate_with_rounds(&plan, &Value::Null, &outcomes, 2, &mut BTreeMap::new()),
        Code::InvocationLimit,
        "load/catch/both/right",
    );
    assert_eq!(
        invocation_bound(&plan, &limits(2, 5)).unwrap_err().path,
        "/root/catch/1/then/branches/1"
    );
}

#[test]
fn invocation_bound_counts_nested_recovery_and_only_the_larger_if_branch() {
    let mut load = agent("load", json!(["load"]));
    let retry = |n| json!({"maxAttempts":n,"initialDelayMs":1,"maxDelayMs":1,"backoffRate":1});
    load["retry"] = retry(2);
    load["catch"] = json!([
        {"codes":["invocation_failed"],"then":agent("recover",json!(["retry"]))},
        {"codes":["evaluation_error"],"then":{"kind":"tool","id":"lookup",
         "target":{"source":"gateway","sourceId":"fixture","name":"Lookup","effect":"read","inputSchema":{"type":"object"}},"arguments":{"kind":"input","path":[]},
         "outputSchema":{},"timeoutMs":5000,"maxOutputBytes":1024,"retry":retry(5)}}
    ]);
    let plan = definition(&json!({"kind":"sequence","id":"run","steps":[
        {"kind":"value","id":"skip","value":{"kind":"literal","value":0}},
        {"kind":"parallel","id":"both","branches":[agent("start",json!(["start"])),
            {"kind":"if","id":"choose","condition":{"kind":"literal","value":true},
             "whenTrue":agent("small",json!(["small"])),
             "whenFalse":{"kind":"repeat","id":"fix","maxRounds":2,"until":{"kind":"literal","value":true},
                "body":{"kind":"map","id":"each","maxItems":4,"items":{"kind":"literal","value":[]},"body":load}}}
        ]},
        agent("last",json!(["last"]))
    ]}));
    validate_workflow_definition(&plan).unwrap();
    assert_eq!(invocation_bound(&plan, &limits(18, 3)), Ok(18));
    let refusal = invocation_bound(&plan, &limits(15, 3)).unwrap_err();
    assert_eq!(refusal.bound, Some(18_usize.into()));
    assert_eq!(refusal.path, "/root/steps/1/branches/1/whenFalse");
    assert_eq!(
        invocation_bound(&plan, &limits(17, 3)).unwrap_err().path,
        "/root/steps/2"
    );
    assert_eq!(
        invocation_bound(&plan, &limits(2, 3)).unwrap_err().path,
        "/root/steps/1/branches/1/whenFalse/body/body/catch/0/then"
    );
}

#[test]
fn invocation_bound_refuses_overflow_without_expanding_items() {
    let mut root = agent("read", json!(["read"]));
    for i in 0..8 {
        if i == 6 {
            let large = invocation_bound(&definition(&root), &limits(1000, 1)).unwrap_err();
            assert_eq!(json!(large)["bound"], "1000000000000000000");
        }
        root = json!({"kind":"map","id":format!("m{i}"),"maxItems":1000,
            "items":{"kind":"literal","value":[]},"body":root});
    }
    let plan = definition(&root);
    validate_workflow_definition(&plan).unwrap();
    let refusal = invocation_bound(&plan, &limits(1000, 1)).unwrap_err();
    assert_eq!(refusal.bound, None);
    assert_eq!(refusal.path, "/root/body/body/body/body/body/body");
}

#[test]
fn invocation_bound_covers_every_partial_replay_of_keyed_sequences() {
    let plan = audit();
    let bound = invocation_bound(&plan, &limits(6, 2)).unwrap();
    assert_eq!(bound, 6);
    for size in 0..=3 {
        let input = Value::Array((0..size).map(|i| json!({"id":i,"ref":"file"})).collect());
        let consumed = replay_to_completion(&plan, &input, bound);
        assert_eq!(consumed, size * 2);
        assert!(consumed <= bound);
    }
}

#[test]
fn invocation_bound_equals_consumption_for_fixed_sequences_and_parallel_branches() {
    for width in 1..=5 {
        let branches: Vec<_> = (0..width).map(|i| json!({
            "kind":"sequence","id":format!("branch{i}"),"steps":[
                agent(&format!("read{i}"),json!(["read"])),
                {"kind":"value","id":format!("skip{i}"),"value":{"kind":"literal","value":0}},
                {"kind":"tool","id":format!("lookup{i}"),
                 "target":{"source":"gateway","sourceId":"fixture","name":"Lookup","effect":"read",
                           "schemaDigest":"a".repeat(64),"inputSchema":{"type":"object"}},
                 "arguments":{"kind":"input","path":[]},"outputSchema":{},
                 "timeoutMs":5000,"maxOutputBytes":1024}
            ]
        })).collect();
        let plan = definition(&json!({"kind":"parallel","id":"both","branches":branches}));
        validate_workflow_definition(&plan).unwrap();
        let bound = invocation_bound(&plan, &limits(MAX_WORKFLOW_INVOCATIONS, 2)).unwrap();
        assert_eq!(bound, replay_to_completion(&plan, &json!({}), bound));
    }
}

fn replay_to_completion(plan: &WorkflowDefinition, input: &Value, limit: usize) -> usize {
    let mut outcomes = Outcomes::new();
    loop {
        match evaluate_with_rounds(plan, input, &outcomes, limit, &mut BTreeMap::new()) {
            WorkflowEvaluation::Complete(_) => break,
            WorkflowEvaluation::Failed(error) => panic!("{error:?}"),
            WorkflowEvaluation::NeedsInvocations(requests) => {
                assert!(!requests.is_empty());
                for request in requests {
                    assert!(
                        outcomes
                            .insert(
                                request.path,
                                WorkflowInvocationOutcome::Succeeded(json!("ok"))
                            )
                            .is_none()
                    );
                }
            }
        }
    }
    if outcomes.len() > 1 {
        assert!(matches!(
            evaluate_with_rounds(
                plan,
                input,
                &outcomes,
                outcomes.len() - 1,
                &mut BTreeMap::new()
            ),
            WorkflowEvaluation::Failed(WorkflowFailure {
                code: Code::InvocationLimit,
                ..
            })
        ));
    }
    outcomes.len()
}
