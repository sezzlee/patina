use super::*;
use crate::tests::{tool_calls::turn, workflows};
use patina_contracts::v1::WaitReason;
use patina_store::{
    admin::{
        applications::{UpdateApplication, update_application},
        runs::find_run_detail,
    },
    catalog::{Publication, Publisher, publish},
    runs::{AcceptRunOutcome, find_run},
    sessions::{CreateSessionOutcome, create_agent_session},
    workflows::list_workflow_invocations,
};
use sqlx::{query, query_scalar};

#[path = "../../../../../crates/store/tests/common/split_fleet.rs"]
mod split_fleet;

use super::workflow_calls::fleet;

async fn configured(operator: bool, listed: bool, delegate: bool) -> TestResult<(Fixture, Value)> {
    let f = Fixture::new(None).await?;
    f.registration(true).await?;
    let agent = configure_agent(&f, operator, listed, delegate).await?;
    Ok((f, agent))
}

async fn configure_agent(
    f: &Fixture,
    operator: bool,
    listed: bool,
    delegate: bool,
) -> TestResult<Value> {
    let enabled = operator && listed;
    let defaults = json!({"rootDefaults":{

        "limits":{"executionMs":60000,"wallMs":120_000,"maxParallel":1,"maxDepth":2,
            "maxModelAttempts":if enabled{16}else{4},"maxModelTurns":if enabled{16}else{3}}
    }});
    assert!(matches!(
        update_application(&f.pool, f.app, serde_json::from_value(defaults)?).await?,
        UpdateApplication::Updated(_)
    ));
    query("UPDATE application SET max_web_search='off',root_max_children=2,root_max_descendants=3 WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    let profile = json!({"id":f.profile,"revision":1});
    let child = publish(
        &f.pool,
        f.app,
        "writer",
        Publisher::Operator,
        Publication::Create(serde_json::from_value(json!({
            "name":"writer","displayName":"Writer","body":{"kind":"agent","definition":{
                "formatVersion":1,"role":"Writer","profile":profile
            }}
        }))?),
    )
    .await?;
    let mut settings =
        json!({"callTargets":[child.digest],"callModels":["scripted"],"delegate":delegate});
    if operator {
        settings["split"] = json!(true);
    }
    query(
        "UPDATE profile_revision p SET settings=settings || $3,capabilities='{\"tools\":true}'
           FROM application_profile a WHERE (a.application_id,a.profile_id)=($1,$2)
           AND p.profile_id=a.profile_id AND p.revision=1",
    )
    .bind(f.app.0)
    .bind(&f.profile.0)
    .bind(settings)
    .execute(&f.pool)
    .await?;
    let mut agent = json!({"type":"inline","definition":{"formatVersion":1,"profile":profile}});
    if listed {
        agent["definition"]["tools"] = json!({"children":[
            {"name":"writer","purpose":"Draft a response.","id":child.entry_id,"version":1},
            {"name":"audit","purpose":"Review totals.","id":child.entry_id,"version":1}
        ]});
    }
    Ok(agent)
}

async fn parent(operator: bool, listed: bool, delegate: bool) -> TestResult<(Fixture, ClaimedRun)> {
    let (f, agent) = configured(operator, listed, delegate).await?;
    let claim = submit(&f, agent).await?;
    Ok((f, claim))
}

async fn submit(f: &Fixture, agent: Value) -> TestResult<ClaimedRun> {
    enqueue_agent(f, agent).await?;
    f.claim().await
}

async fn enqueue_agent(f: &Fixture, agent: Value) -> TestResult {
    let CreateSessionOutcome::Created(session) =
        create_agent_session(&f.pool, f.scope(), &serde_json::from_value(agent)?, None).await?
    else {
        return Err("parent session refused".into());
    };
    assert!(matches!(
        f.submit(session.id, 60000).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    Ok(())
}

async fn play(
    f: &Fixture,
    run: &ClaimedRun,
    name: &'static str,
    steps: Vec<Message>,
) -> Vec<RecordedRequest> {
    let provider = RecordingProvider::new(
        name,
        steps.into_iter().map(|m| {
            (
                vec![m],
                Some(usage_with_finish((name == "google").then_some("STOP"))),
            )
        }),
    );
    run_with_platform(&f.worker(), run, None, &provider, false).await;
    provider.recorded()
}

fn split(second: &str) -> Message {
    turn(&[(
        "start",
        "children",
        json!({"action":"split","key":"work","tasks":[
            {"agent":"writer","task":"private first task"},{"agent":second,"task":"private other task"}
        ]}),
    )])
}
fn wait() -> Message {
    turn(&[("join", "children", json!({"action":"wait","key":"work"}))])
}
fn answer(text: &str) -> Message {
    Message::assistant().with_text(text)
}
fn result(request: &RecordedRequest) -> TestResult<Value> {
    Ok(serde_json::from_str(
        &request.last_content().ok_or("missing response")?.content[0]
            .as_tool_response_text()
            .ok_or("missing result")?,
    )?)
}

#[tokio::test]
async fn children_tool_is_absent_without_operator_right_or_application_list() -> TestResult {
    for (operator, listed) in [(false, true), (true, false)] {
        let (f, claim) = parent(operator, listed, false).await?;
        let requests = play(&f, &claim, "openai", vec![split("audit"), answer("done")]).await;
        assert_eq!(requests.len(), 2);
        assert!(!requests[0].tools.iter().any(|t| t == "children"));
        assert!(!std::str::from_utf8(&requests[0].wire)?.contains("Draft a response."));
        assert_eq!(
            query_scalar::<_, i64>("SELECT count(*) FROM execution_split WHERE application_id=$1")
                .bind(f.app.0)
                .fetch_one(&f.pool)
                .await?,
            0
        );
    }
    Ok(())
}

#[tokio::test]
async fn disabled_split_preserves_existing_provider_request_bytes() -> TestResult {
    for (operator, listed) in [(false, true), (true, false)] {
        let (f, claim) = parent(operator, listed, false).await?;
        let requests = play(&f, &claim, "openai", vec![answer("done")]).await;
        assert_eq!(requests.len(), 1);
        harness_golden::compare_golden(
            "root-ledger-v2",
            "fresh",
            &[harness_golden::wire_body(&requests[0].wire)?],
        )?;
    }
    Ok(())
}

#[tokio::test]
async fn inline_delegate_shares_the_run_without_children_or_planning_authority() -> TestResult {
    use patina_store::{execution::claim_run, ledger};
    let f = Fixture::new(None).await?;
    let worker = f.registration(true).await?;
    fleet::run_with_workers(f.pool.clone(), f.app.0, None, &[worker.instance_id], async move {
        let mut agent = configure_agent(&f, true, true, true).await?;
        agent["definition"]["tools"]["planning"] = json!(true);
        query("UPDATE profile_revision p SET settings=settings||$3 FROM application_profile a
                   WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
                .bind(f.app.0).bind(&f.profile.0).bind(json!({"planning":true})).execute(&f.pool).await?;
        enqueue_agent(&f, agent).await?;
        let claim = claim_run(&f.pool, &worker, Some(f.app), 120_000, 120_000)
            .await?
            .ok_or("missing owner")?;
        let delegate = turn(&[("inline", "delegate", json!({"task":"check"}))]);
        let requests = play(
            &f,
            &claim,
            "openai",
            vec![delegate, answer("private result"), answer("done")],
        )
        .await;
        assert_eq!(requests.len(), 3);
        assert!(requests[0].tools.iter().any(|t| t == "children"));
        assert!(!requests[1].tools.iter().any(|t| t == "children"));
        assert!(!std::str::from_utf8(&requests[1].wire)?.contains("Draft a response."));
        for name in ["plan_read","plan_amend","plan_start"] {
            assert!(requests[0].tools.iter().any(|t|t==name));
            assert!(!requests[1].tools.iter().any(|t|t==name));
            assert!(requests[2].tools.iter().any(|t|t==name));
        }
        let root = claim.fence.run_id.0;
        assert!(query_scalar::<_,bool>(
                "SELECT parent.effective#>'{permissions,rights}' ? 'amend_own_plan'
                    AND NOT (child.effective#>'{permissions,rights}' ? 'amend_own_plan')
                 FROM execution_node n JOIN execution_authority child
                   ON (child.application_id,child.root_id,child.node_id)=(n.application_id,n.root_id,n.id)
                 JOIN execution_authority parent ON (parent.application_id,parent.root_id,parent.node_id)=(n.application_id,n.root_id,n.parent_id)
                 WHERE (n.application_id,n.root_id,n.run_id,n.kind)=($1,$2,$2,'delegate')")
                .bind(f.app.0).bind(root).fetch_one(&f.pool).await?);
        ledger::drain(&f.pool, f.scope(), root).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn split_by_unknown_name_is_a_tool_result_and_admits_nothing() -> TestResult {
    let (f, claim) = parent(true, true, false).await?;
    let requests = play(&f, &claim, "openai", vec![split("unknown"), answer("done")]).await;
    assert_eq!(
        requests[1].last_content().unwrap().content[0]
            .as_tool_response_text()
            .unwrap(),
        "Unknown child agent name."
    );
    assert_eq!(
        query_scalar::<_, i64>(
            "SELECT count(*) FROM run WHERE application_id=$1 AND execution_parent_run_id=$2"
        )
        .bind(f.app.0)
        .bind(claim.fence.run_id.0)
        .fetch_one(&f.pool)
        .await?,
        0
    );
    assert_eq!(f.snapshot(claim.fence.run_id).await?.status, "succeeded");
    Ok(())
}

#[tokio::test]
async fn split_rechecks_the_exact_target_and_call_permission() -> TestResult {
    for archived in [false, true] {
        let (f, agent) = configured(true, true, false).await?;
        if !archived {
            query(
                "UPDATE profile_revision p SET settings=settings - 'callTargets'
                   FROM application_profile a WHERE (a.application_id,a.profile_id)=($1,$2)
                   AND p.profile_id=a.profile_id AND p.revision=1",
            )
            .bind(f.app.0)
            .bind(&f.profile.0)
            .execute(&f.pool)
            .await?;
        }
        let claim = submit(&f, agent).await?;
        assert_eq!(claim.child_agents.len(), 2);
        if archived {
            patina_store::catalog::archive(
                &f.pool,
                f.app,
                claim.child_agents[0].id,
                Publisher::Operator,
            )
            .await?;
        }
        let requests = play(&f, &claim, "openai", vec![split("audit"), answer("done")]).await;
        let expected = if archived {
            "The child agent, group or saved answer is unavailable."
        } else {
            "Child execution is outside the permitted authority."
        };
        assert_eq!(
            requests[1].last_content().unwrap().content[0]
                .as_tool_response_text()
                .unwrap(),
            expected
        );
        assert_eq!(
            query_scalar::<_, i64>("SELECT count(*) FROM execution_split WHERE application_id=$1")
                .bind(f.app.0)
                .fetch_one(&f.pool)
                .await?,
            0
        );
    }
    Ok(())
}

async fn join(
    f: &Fixture,
    claim: &ClaimedRun,
    provider: &'static str,
    large: &str,
) -> TestResult<(Vec<RecordedRequest>, ClaimedRun)> {
    let requests = play(f, claim, provider, vec![split("audit"), wait()]).await;
    assert_eq!(requests.len(), 2);
    assert_eq!(result(&requests[1])?, json!({"key":"work","children":2}));
    assert_eq!(
        f.snapshot(claim.fence.run_id).await?.status,
        "waiting_mcp_task"
    );
    for _ in 0..2 {
        let child = f.claim().await?;
        assert!(child.pinned.is_some());
        let text = if child.input["text"] == "private first task" {
            large
        } else {
            "other private answer"
        };
        let child_requests = play(f, &child, provider, vec![answer(text)]).await;
        assert_eq!(child_requests.len(), 1);
        assert!(!std::str::from_utf8(&child_requests[0].wire)?.contains("current input"));
        assert_eq!(f.snapshot(child.fence.run_id).await?.status, "succeeded");
    }
    workflows::tick(f, 1).await?;
    let resumed = f.claim().await?;
    assert_eq!(resumed.fence.run_id, claim.fence.run_id);
    assert!(resumed.fence.fence > claim.fence.fence);
    Ok((requests, resumed))
}

#[tokio::test]
async fn children_tool_prefix_is_identical_after_split_wait_and_resume() -> TestResult {
    for provider in ["openai", "anthropic", "google"] {
        let (f, claim) = parent(true, true, false).await?;
        let (mut requests, resumed) = join(&f, &claim, provider, "first answer").await?;
        // Recover the newly claimed lease before the worker consumes the sealed join.
        patina_store::execution::release_for_recovery(&f.pool, resumed.fence).await?;
        assert_eq!(
            patina_store::execution::recover_expired_runs(&f.pool, Some(f.app)).await?,
            1
        );
        let recovered = f.claim().await?;
        assert_eq!(recovered.fence.run_id, claim.fence.run_id);
        assert!(recovered.fence.fence > resumed.fence.fence);
        requests.extend(play(&f, &recovered, provider, vec![answer("merged")]).await);
        assert_eq!(f.snapshot(claim.fence.run_id).await?.status, "succeeded");
        assert_eq!(requests.len(), 3);
        patina_store::ledger::drain(&f.pool, f.scope(), claim.fence.run_id.0).await?;
        assert!(matches!(
            f.submit_input(claim.session_id, 60000, "next", "continue")
                .await?,
            AcceptRunOutcome::Accepted(_)
        ));
        let next = f.claim().await?;
        assert_eq!(next.session_id, claim.session_id);
        requests.extend(play(&f, &next, provider, vec![answer("done")]).await);
        assert_eq!(requests.len(), 4);
        assert_eq!(f.snapshot(next.fence.run_id).await?.status, "succeeded");
        patina_store::ledger::drain(&f.pool, f.scope(), next.fence.run_id.0).await?;
        for request in &requests {
            assert_eq!(
                request
                    .tools
                    .iter()
                    .filter(|t| t.as_str() == "children")
                    .count(),
                1
            );
            let wire = std::str::from_utf8(&request.wire)?;
            assert_eq!(wire.matches("Available child agents").count(), 1);
            assert!(wire.find("Review totals.").unwrap() < wire.find("Draft a response.").unwrap());
        }
        for pair in requests.windows(2) {
            assert!(pair[1].wire.starts_with(&pair[0].wire), "{provider}");
            assert_eq!(pair[0].tools, pair[1].tools);
        }
    }
    Ok(())
}

#[tokio::test]
async fn split_wait_read_round_trip_through_the_worker() -> TestResult {
    let (f, claim) = parent(true, true, false).await?;
    let large = format!("{}🦀private tail", "a".repeat(8191));
    let (_, resumed) = join(&f, &claim, "openai", &large).await?;
    let read = |id, offset| {
        turn(&[(
            id,
            "children",
            json!({"action":"read","key":"work","index":0,"offset":offset}),
        )])
    };
    let requests = play(
        &f,
        &resumed,
        "openai",
        vec![
            read("page1", 0),
            read("page2", 8191),
            wait_again(),
            answer("done"),
        ],
    )
    .await;
    let joined = result(&requests[0])?;
    assert_eq!(joined["results"][0]["truncated"], true);
    assert_eq!(joined["results"][1]["text"], "other private answer");
    let first = result(&requests[1])?;
    let second = result(&requests[2])?;
    assert_eq!(first["nextOffset"], 8191);
    assert!(second["nextOffset"].is_null());
    assert_eq!(
        format!(
            "{}{}",
            first["text"].as_str().unwrap(),
            second["text"].as_str().unwrap()
        ),
        large
    );
    assert_eq!(
        result(&requests[3])?,
        json!({"key":"work","results":[],"remaining":0})
    );
    let events = serde_json::to_string(&f.events(claim.fence.run_id).await?)?;
    for private in [
        "private first task",
        "private other task",
        "other private answer",
        "private tail",
        "aaaaaaaa",
    ] {
        assert!(!events.contains(private));
    }
    assert_eq!(f.snapshot(claim.fence.run_id).await?.status, "succeeded");
    Ok(())
}

fn wait_again() -> Message {
    turn(&[(
        "again",
        "children",
        json!({"action":"wait","key":"work","mode":"any"}),
    )])
}

#[tokio::test]
async fn child_does_not_inherit_split_right() -> TestResult {
    let (f, claim) = parent(true, true, false).await?;
    play(&f, &claim, "openai", vec![split("writer"), wait()]).await;
    let child = f.claim().await?;
    let authority: sqlx::types::Json<patina_runtime::authority::Authority> = query_scalar(
        "SELECT effective FROM execution_authority WHERE (application_id,root_id,node_id)=($1,$2,$3)",
    )
    .bind(f.app.0)
    .bind(claim.fence.run_id.0)
    .bind(child.fence.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(
        !authority
            .permissions
            .rights
            .contains(&patina_runtime::authority::Right::Split)
    );
    assert!(matches!(
        f.submit_input(child.session_id, 60000, "foreign", "new")
            .await?,
        AcceptRunOutcome::NotFound
    ));
    let requests = play(&f, &child, "openai", vec![answer("done")]).await;
    assert!(!requests[0].tools.iter().any(|name| name == "children"));
    Ok(())
}

#[tokio::test]
async fn worker_resources_show_effective_ancestor_limits_for_split_parents_and_children()
-> TestResult {
    let (f, claim) = parent(true, true, false).await?;
    let resources = |id| turn(&[(id, "resources", json!({}))]);
    let requests = play(
        &f,
        &claim,
        "openai",
        vec![split("audit"), resources("parent"), wait()],
    )
    .await;
    let snapshot = result(&requests[2])?;
    assert!(snapshot.to_string().len() <= 4096);
    let work = &snapshot["resources"]["work"];
    assert!(work.get("usedModelAttempts").is_none());
    assert!(work.get("usedModelTurns").is_none());
    assert_eq!(work["remainingChildren"], 0);
    assert_eq!(work["remainingDescendants"], 1);
    assert_eq!(snapshot["counters"]["children"]["consumed"], 2);
    let child = f.claim().await?;
    let requests = play(
        &f,
        &child,
        "openai",
        vec![resources("child"), answer("done")],
    )
    .await;
    let work = &result(&requests[1])?["resources"]["work"];
    assert_eq!(work["remainingDepth"], 1);
    assert_eq!(work["remainingChildren"], 2);
    assert_eq!(work["remainingDescendants"], 1);
    assert_eq!(work["activeSlots"], 1);
    assert_eq!(work["availableParallelSlots"], 0);
    let wire = std::str::from_utf8(&requests[0].wire)?;
    assert!(wire.contains("Descendants remaining in this branch 1."));
    assert!(wire.contains("Parallel slots in use 1 of 1."));
    Ok(())
}

async fn enable_questions(f: &Fixture) -> TestResult {
    query("UPDATE profile_revision p SET settings=settings||$3 FROM application_profile a
           WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(f.app.0).bind(&f.profile.0).bind(json!({"askUser":true})).execute(&f.pool).await?;
    Ok(())
}

fn child_question() -> Message {
    turn(&[(
        "ask",
        "ask_user",
        json!({"questions":[{"kind":"text","question":"private question"}]}),
    )])
}

async fn workflow_parent() -> TestResult<(Fixture, ClaimedRun)> {
    let (f, agent) = configured(true, true, false).await?;
    enable_questions(&f).await?;
    let request = json!({
        "input":{},"definition":{"type":"inline","definition":{
            "formatVersion":1,"inputSchema":{},"outputSchema":{},
            "root":{"kind":"agent","id":"review","agent":agent,"prompt":["Review"]}
        }}
    });
    let id = workflows::submit(&f, request).await?;
    workflows::tick(&f, 1).await?;
    let claim = f.claim().await?;
    assert_eq!(claim.workflow_id, Some(id));
    Ok((f, claim))
}

fn report(message: &str) -> Message {
    turn(&[(
        "report",
        "report_problem",
        json!({"category":"missing_input","message":message}),
    )])
}

#[tokio::test]
async fn owner_and_private_child_reports_reach_the_application_once() -> TestResult {
    for step in [false, true] {
        let (f, owner) = if step {
            workflow_parent().await?
        } else {
            parent(true, true, false).await?
        };
        let requests = play(
            &f,
            &owner,
            "openai",
            vec![report("Title"), split("audit"), wait()],
        )
        .await;
        assert!(
            requests[0]
                .tools
                .iter()
                .any(|name| name == "report_problem")
        );
        let child = f.claim().await?;
        let requests = play(&f, &child, "openai", vec![report("Author"), answer("done")]).await;
        assert!(
            requests[0]
                .tools
                .iter()
                .any(|name| name == "report_problem")
        );
        assert!(
            find_run(&f.pool, f.scope(), child.fence.run_id)
                .await?
                .is_none()
        );
        assert!(
            f.events(child.fence.run_id)
                .await?
                .iter()
                .any(|(_, kind, payload)| kind == "problem.reported"
                    && payload["message"] == "Author")
        );
        let visible = if let Some(id) = owner.workflow_id {
            let page =
                patina_store::workflows::list_workflow_events(&f.pool, f.scope(), id, 0, 100)
                    .await?
                    .ok_or("workflow missing")?;
            page.events
                .into_iter()
                .filter_map(|event| match event.body {
                    patina_contracts::v1::WorkflowEventBody::ProblemReported {
                        path,
                        category,
                        message,
                    } => {
                        assert!(!path.is_empty());
                        Some(json!({"category":category,"message":message}))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
        } else {
            patina_store::events::list_run_events(&f.pool, f.app, owner.fence.run_id, 0, 100)
                .await?
                .into_iter()
                .filter(|event| event.r#type == "problem.reported")
                .map(|event| event.payload)
                .collect()
        };
        assert_eq!(
            visible,
            [
                json!({"category":"missing_input","message":"Title"}),
                json!({"category":"missing_input","message":"Author"})
            ]
        );
    }
    Ok(())
}

#[tokio::test]
async fn children_wait_reason_matches_run_read_event_admin_and_workflow_invocation() -> TestResult {
    for implicit in [false, true] {
        for step in [false, true] {
            let (f, claim) = if step {
                workflow_parent().await?
            } else {
                parent(true, true, false).await?
            };
            let requests = play(
                &f,
                &claim,
                "openai",
                vec![
                    split("audit"),
                    if implicit { answer("held") } else { wait() },
                ],
            )
            .await;
            assert!(std::str::from_utf8(&requests[0].wire)?.contains("Children remaining here 2."));
            let id = claim.fence.run_id;
            let expected = Some(WaitReason::Children);
            let detail = find_run_detail(&f.pool, id)
                .await?
                .ok_or("missing detail")?;
            assert_eq!(detail.run.coordination_wait.map(|r| r.0), expected);
            assert!(
                f.events(id)
                    .await?
                    .iter()
                    .any(|(_, kind, p)| kind == "status.changed"
                        && p == &json!({"status":"waiting","waitReason":"children"}))
            );
            if let Some(workflow) = claim.workflow_id {
                let child = f.claim().await?;
                play(&f, &child, "openai", vec![child_question()]).await;
                let page = list_workflow_invocations(&f.pool, f.scope(), workflow, 0, 10)
                    .await?
                    .ok_or("missing workflow")?;
                let invocation = &page.invocations[0];
                assert_eq!(invocation.wait_reason, expected);
                let input = &invocation.pending_inputs[0];
                assert_eq!(
                    input.origin.as_ref().ok_or("missing origin")?.agent,
                    "writer"
                );
                assert!(
                    patina_store::run_inputs::detail(&f.pool, f.scope(), id, input.input_id)
                        .await?
                        .is_some()
                );
            } else {
                let run = find_run(&f.pool, f.scope(), id)
                    .await?
                    .ok_or("missing run")?;
                assert_eq!(run.coordination_wait.map(|r| r.0), expected);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn owner_reply_resumes_only_the_asking_child_and_preserves_the_join() -> TestResult {
    use patina_contracts::v1::{AnswerRunInputRequest, AnswerSource, QuestionAnswer};
    use patina_store::run_inputs::{self, Decided};

    let (f, agent) = configured(true, true, false).await?;
    enable_questions(&f).await?;
    let parent = submit(&f, agent).await?;
    let owner = parent.fence.run_id;
    let start = turn(&[(
        "start",
        "children",
        json!({"action":"split","key":"work",
        "tasks":[{"agent":"writer","task":"private task"}]}),
    )]);
    play(&f, &parent, "openai", vec![start, wait()]).await;
    let child = f.claim().await?;
    let before = play(&f, &child, "openai", vec![child_question()]).await;
    let view = find_run(&f.pool, f.scope(), owner)
        .await?
        .ok_or("missing owner")?;
    let input = view.pending_inputs[0].input_id;
    let answer_body = AnswerRunInputRequest::Answer {
        value: QuestionAnswer::Single("private reply".into()),
    };
    let decide = |run| run_inputs::answer(&f.pool, f.scope(), run, input, &answer_body);
    assert_eq!(decide(child.fence.run_id).await?, Decided::NotFound);
    let Decided::Recorded(receipt) = decide(owner).await? else {
        return Err("reply refused".into());
    };
    assert_eq!(receipt.run_id, owner);
    let resumed = f.claim().await?;
    assert_eq!(resumed.fence.run_id, child.fence.run_id);
    assert!(resumed.fence.fence > child.fence.fence);
    assert_eq!(decide(owner).await?, Decided::Recorded(receipt.clone()));
    let detail = run_inputs::detail(&f.pool, f.scope(), owner, input)
        .await?
        .ok_or("missing answer")?;
    assert_eq!(detail.receipt, Some(receipt));
    assert_eq!(detail.answer_source, Some(AnswerSource::Text));
    assert_eq!(f.snapshot(owner).await?.status, "waiting_mcp_task");
    let after = play(&f, &resumed, "openai", vec![answer("child result")]).await;
    assert!(after[0].wire.starts_with(&before[0].wire));
    assert_eq!(
        result(&after[0])?["answers"],
        json!([{"action":"answer","source":"text","value":"private reply"}])
    );
    workflows::tick(&f, 1).await?;
    let joined = f.claim().await?;
    assert_eq!(joined.fence.run_id, owner);
    let requests = play(&f, &joined, "openai", vec![answer("done")]).await;
    assert_eq!(
        result(&requests[0])?,
        json!({"key":"work","remaining":0,"results":[
        {"index":0,"agent":"writer","status":"succeeded","text":"child result"}]})
    );
    let events = f.events(owner).await?;
    for kind in ["input.requested", "input.resolved"] {
        assert_eq!(
            events
                .iter()
                .filter(|(_, ty, p)| ty == kind && p["inputId"] == json!(input))
                .count(),
            1
        );
        assert!(
            !f.events(child.fence.run_id)
                .await?
                .iter()
                .any(|(_, ty, _)| ty == kind)
        );
    }
    let public = serde_json::to_string(&events)?;
    for hidden in [
        "private reply",
        "private question",
        "private task",
        &child.fence.run_id.0.to_string(),
    ] {
        assert!(!public.contains(hidden));
    }
    Ok(())
}

async fn downgrade(
    f: &Fixture,
    instance: uuid::Uuid,
) -> TestResult<sqlx::Transaction<'static, sqlx::Postgres>> {
    let mut tx = split_fleet::registration(&f.pool, f.app.0).await?;
    query("UPDATE worker_registration SET adapters=adapters #- '{patina,splitVersion}' WHERE instance_id=$1")
        .bind(instance).execute(&mut *tx).await?;
    Ok(tx)
}

#[tokio::test]
async fn split_admission_is_refused_until_the_fleet_supports_split() -> TestResult {
    let (f, claim) = parent(true, true, false).await?;
    let old = f.registration(true).await?;
    // Keep the incompatible registration uncommitted until the worker has
    // offered the tool and the split insert is waiting for the shared lock.
    let mut tx = downgrade(&f, old.instance_id).await?;
    let run = play(&f, &claim, "openai", vec![split("audit"), answer("done")]);
    tokio::pin!(run);
    let blocked = async {
        while !query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND locktype='advisory'
             AND mode='ShareLock' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))",
        )
        .fetch_one(&mut *tx)
        .await?
        {
            tokio::task::yield_now().await;
        }
        Ok::<_, sqlx::Error>(())
    };
    tokio::select! {
        _ = &mut run => return Err("split did not wait for the registration".into()),
        result = tokio::time::timeout(Duration::from_secs(5), blocked) => result??,
    }
    tx.commit().await?;
    let requests = run.await;
    old.heartbeat(&f.pool, 120_000).await?;
    assert_eq!(requests.len(), 2);
    assert!(requests[0].tools.iter().any(|name| name == "children"));
    assert!(!requests[1].tools.iter().any(|name| name == "children"));
    assert_eq!(
        requests[1].last_content().unwrap().content[0]
            .as_tool_response_text()
            .unwrap(),
        "Child execution is unavailable."
    );
    assert_eq!(f.snapshot(claim.fence.run_id).await?.status, "succeeded");
    assert!(query_scalar::<_, bool>(
        "SELECT NOT EXISTS (SELECT FROM execution_split WHERE (application_id,root_id)=($1,$2))
          AND NOT EXISTS (SELECT FROM execution_node WHERE (application_id,root_id)=($1,$2) AND id<>$2)
          AND NOT EXISTS (SELECT FROM run WHERE (application_id,execution_parent_run_id)=($1,$2))
          AND NOT EXISTS (SELECT FROM session WHERE (application_id,split_owner_node_id)=($1,$2))",
    )
    .bind(f.app.0)
    .bind(claim.fence.run_id.0)
    .fetch_one(&f.pool)
    .await?);
    old.expire(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn children_tool_is_absent_until_the_fleet_supports_split() -> TestResult {
    let (f, agent) = configured(true, true, false).await?;
    let worker = f.registration(true).await?;
    for ready in [false, true, false] {
        if ready {
            worker.heartbeat(&f.pool, 120_000).await?;
        } else {
            downgrade(&f, worker.instance_id).await?.commit().await?;
        }
        let claim = submit(&f, agent.clone()).await?;
        let requests = play(&f, &claim, "openai", vec![answer("done")]).await;
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].tools.iter().any(|t| t == "children"), ready);
        assert_eq!(
            std::str::from_utf8(&requests[0].wire)?.contains("Draft a response."),
            ready
        );
    }
    worker.heartbeat(&f.pool, 120_000).await?;
    worker.expire(&f.pool).await?;
    Ok(())
}

mod planning;
