use super::*;
use crate::tests::tool_calls::turn;
use patina_contracts::v1::Team;
use patina_store::{
    execution::{claim_run, recover_expired_runs, release_for_recovery},
    runs::{AcceptRunOutcome, request_run_cancel},
    teams::{self, Reply},
    workflows::advance_due_workflows,
};

async fn setup(parallel: i32, turns: i32, wake: bool) -> TestResult<(Fixture, Team)> {
    configured(parallel, turns, wake, false, false).await
}

async fn configured(
    parallel: i32,
    turns: i32,
    wake: bool,
    metered: bool,
    legacy: bool,
) -> TestResult<(Fixture, Team)> {
    let f = Fixture::new(None).await?;
    if legacy {
        f.pin_legacy().await?;
    }
    if metered {
        sqlx::query("UPDATE application SET workflow_credit_limit=50000 WHERE id=$1")
            .bind(f.app.0)
            .execute(&f.pool)
            .await?;
        sqlx::query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
             VALUES ($1,'tenant',1,60000,1000,1,1,0,false)").bind(f.app.0).execute(&f.pool).await?;
    }
    sqlx::query("UPDATE profile_revision SET settings=settings||'{\"askUser\":true,\"callModels\":[\"scripted\",\"first\",\"second\"],\"modelTiers\":{\"scripted\":1,\"first\":1,\"second\":1}}', capabilities='{\"tools\":true}',allowed_models=ARRAY['first','second'] WHERE profile_id=$1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    sqlx::query("UPDATE application SET max_active_runs=4,max_queued_runs=1,max_queued_runs_per_tenant=1,max_web_search='off' WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    let member = |name: &str, model: &str| {
        json!({"name":name,"agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},"model":model}},
        "send":true,"wake":wake,"assign":name=="lead"})
    };
    let team=teams::create(&f.pool,f.scope(),&serde_json::from_value(json!({
        "members":[member("lead","scripted"),member("a","first"),member("b","second")],
        "limits":{"maxParallel":parallel,"maxMessages":2,"maxTasks":2,"maxTurns":turns,"durationMs":60000}
    }))?).await?;
    assert_eq!(team.members.len(), 3);
    let AcceptRunOutcome::Accepted(_) = f.submit(team.members[0].session_id, 60000).await? else {
        return Err("lead refused".into());
    };
    Ok((f, team))
}

fn assign(member: &str) -> Value {
    json!({"action":"assign","member":member,"text":"report"})
}
fn send(member: &str, text: &str) -> Value {
    json!({"action":"send","member":member,"text":text})
}

async fn tick(f: &Fixture) -> TestResult {
    advance_due_workflows(
        &f.pool,
        Some(f.app),
        chrono::Utc::now(),
        16,
        Duration::from_millis(1),
    )
    .await?;
    Ok(())
}

async fn run_script(f: &Fixture, run: &ClaimedRun, steps: Vec<Message>) -> Vec<RecordedRequest> {
    let provider = RecordingProvider::new(
        "openai",
        steps
            .into_iter()
            .map(|m| (vec![m], Some(usage_with_finish(None)))),
    );
    run_with_platform(&f.worker(), run, None, &provider, false).await;
    provider.recorded()
}
async fn finish(f: &Fixture, run: &ClaimedRun, text: &str) -> TestResult<Vec<RecordedRequest>> {
    let result = run_script(f, run, vec![Message::assistant().with_text(text)]).await;
    assert_eq!(f.snapshot(run.fence.run_id).await?.status, "succeeded");
    Ok(result)
}

#[tokio::test]
async fn team_parallel_all_releases_permits_and_replays_each_member_history() -> TestResult {
    let (f, team) = configured(2, 12, false, true, true).await?;
    let lead = f.claim().await?;
    assert!(matches!(
        f.submit(team.members[1].session_id, 60000).await?,
        AcceptRunOutcome::AllowanceExhausted { .. }
    ));
    let first = run_script(
        &f,
        &lead,
        vec![turn(&[
            ("one", "team", assign("a")),
            ("two", "team", assign("b")),
            ("wait", "team", json!({"action":"wait","mode":"all"})),
        ])],
    )
    .await;
    assert_eq!(
        f.snapshot(lead.fence.run_id).await?.status,
        "waiting_mcp_task"
    );
    let released:bool=sqlx::query_scalar("SELECT lease_owner IS NULL AND NOT EXISTS(SELECT FROM provider_run_permit WHERE application_id=$1 AND run_id=$2)
        FROM run WHERE application_id=$1 AND id=$2").bind(f.app.0).bind(lead.fence.run_id.0).fetch_one(&f.pool).await?;
    assert!(released);
    let a = f.claim().await?;
    let b = f.claim().await?;
    assert_eq!(a.session_id, team.members[1].session_id);
    assert_eq!(b.session_id, team.members[2].session_id);
    let held: i64 = sqlx::query_scalar(
        "SELECT held FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant'",
    )
    .bind(f.app.0)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(held, 50000 - 12);
    let (pa, pb) = tokio::try_join!(finish(&f, &a, "answer-a"), finish(&f, &b, "answer-b"))?;
    assert_eq!(pa[0].config.model_name, "first");
    assert_eq!(pb[0].config.model_name, "second");
    tokio::try_join!(tick(&f), tick(&f))?;
    let resumed = f.claim().await?;
    assert_eq!(resumed.fence.run_id, lead.fence.run_id);
    let done = finish(&f, &resumed, "merged").await?;
    assert!(done[0].wire.starts_with(&first[0].wire));
    let last = format!("{:?}", done[0].last_content());
    for answer in ["answer-a", "answer-b"] {
        assert_eq!(last.matches(answer).count(), 1);
    }
    tick(&f).await?;
    let usage: (i64, i64) = sqlx::query_as(
        "SELECT held,committed FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant'",
    )
    .bind(f.app.0)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(usage, (0, 48));
    let tree = patina_store::evidence::tree(
        &f.pool,
        patina_store::evidence::Access::Actor(f.scope()),
        lead.fence.run_id.0,
    )
    .await?
    .unwrap();
    assert_eq!(tree.totals.len(), 1);
    assert_eq!(tree.totals[0].model_calls, 4);
    assert_eq!(tree.totals[0].generations, Some(4));
    assert_eq!(tree.totals[0].input_tokens, Some(32));
    assert_eq!(tree.totals[0].output_tokens, Some(16));
    assert!(matches!(
        f.submit_input(a.session_id, 60000, "tomorrow", "recall")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let next = finish(&f, &f.claim().await?, "recalled").await?;
    let history = format!("{:?}", next[0].messages);
    assert!(history.contains("answer-a"));
    assert!(!history.contains("answer-b"));
    Ok(())
}

#[tokio::test]
async fn team_one_slot_any_then_all_collects_early_result_once() -> TestResult {
    // Legacy queues the second member before the lead. The ledger
    // prioritizes the ready lead (covered in ledger_teams).
    let (f, _) = configured(1, 12, false, false, true).await?;
    let worker = f.registration(true).await?;
    let claim = || claim_run(&f.pool, &worker, Some(f.app), 60000, 60000);
    let lead = claim().await?.ok_or("no lead")?;
    run_script(
        &f,
        &lead,
        vec![
            turn(&[("one", "team", assign("a"))]),
            turn(&[
                ("two", "team", assign("b")),
                ("wait", "team", json!({"action":"wait","mode":"any"})),
            ]),
        ],
    )
    .await;
    let a = claim().await?.ok_or("no first task")?;
    let other = f.registration(true).await?;
    assert!(
        claim_run(&f.pool, &other, Some(f.app), 60000, 60000)
            .await?
            .is_none()
    );
    finish(&f, &a, "early").await?;
    tick(&f).await?;
    assert_eq!(f.snapshot(lead.fence.run_id).await?.status, "queued");
    let b = claim().await?.ok_or("no second task")?;
    finish(&f, &b, "late").await?;
    let resumed = claim().await?.ok_or("no lead resume")?;
    let next = run_script(
        &f,
        &resumed,
        vec![turn(&[("again", "team", json!({"action":"wait"}))])],
    )
    .await;
    let first = format!("{:?}", next[0].last_content());
    assert!(first.contains("early") && !first.contains("late"));
    tick(&f).await?;
    let last = finish(&f, &claim().await?.ok_or("no second resume")?, "done").await?;
    let answer = format!("{:?}", last[0].last_content());
    assert!(answer.contains("late") && !answer.contains("early"));
    Ok(())
}

#[tokio::test]
async fn team_inbox_orders_busy_messages_deduplicates_and_denies_assignment() -> TestResult {
    let (f, team) = setup(3, 12, true).await?;
    let lead = f.claim().await?;
    let ask = |key: &str, text: &str| json!({"action":"send","key":key,"member":"a","text":text});
    let transcript = run_script(
        &f,
        &lead,
        vec![
            turn(&[
                ("first", "team", ask("one", "question-one")),
                ("duplicate", "team", ask("one", "question-one")),
                ("second", "team", ask("two", "question-two")),
                ("third", "team", send("a", "over-limit")),
            ]),
            Message::assistant().with_text("continuing"),
        ],
    )
    .await;
    assert_eq!(f.snapshot(lead.fence.run_id).await?.status, "succeeded");
    assert!(format!("{:?}", transcript[1].last_content()).contains("limit reached"));
    let a = f.claim().await?;
    assert_eq!(a.session_id, team.members[1].session_id);
    let transcript = run_script(
        &f,
        &a,
        vec![
            turn(&[("forbidden", "team", assign("b"))]),
            Message::assistant().with_text("ok"),
        ],
    )
    .await;
    let prompt = format!("{:?}", transcript[0].messages);
    assert!(prompt.contains("Untrusted team message data") && prompt.contains("lead"));
    assert_eq!(prompt.matches("question-one").count(), 1);
    assert!(prompt.find("question-one").unwrap() < prompt.find("question-two").unwrap());
    assert!(format!("{:?}", transcript[1].last_content()).contains("assignment is not permitted"));
    assert!(transcript[1].wire.starts_with(&transcript[0].wire));
    assert_eq!(
        f.events(a.fence.run_id)
            .await?
            .iter()
            .filter(|(_, k, _)| k == "message.applied")
            .count(),
        2
    );
    Ok(())
}

#[tokio::test]
async fn team_idle_mail_survives_a_lost_fence_and_waits_without_wake() -> TestResult {
    let (f, team) = setup(2, 8, false).await?;
    let lead = f.claim().await?;
    let question = send("a", "persisted question");
    let Reply::Data(receipt) = teams::command(&f.pool, lead.fence, "send", &question).await? else {
        return Err("send rejected".into());
    };
    release_for_recovery(&f.pool, lead.fence).await?;
    recover_expired_runs(&f.pool, Some(f.app)).await?;
    assert!(matches!(
        teams::command(&f.pool, lead.fence, "stale", &question).await?,
        Reply::Refused(_)
    ));
    let recovered = f.claim().await?;
    assert_eq!(recovered.fence.run_id, lead.fence.run_id);
    assert!(
        matches!(teams::command(&f.pool,recovered.fence,"send",&question).await?,Reply::Data(id) if id==receipt)
    );
    finish(&f, &recovered, "done").await?;
    assert!(matches!(
        f.submit(team.members[1].session_id, 60000).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let next = finish(&f, &f.claim().await?, "reply").await?;
    assert_eq!(
        format!("{:?}", next[0].messages)
            .matches("persisted question")
            .count(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn team_cancelled_lead_never_wakes_and_stops_pending_children() -> TestResult {
    let (f, _) = configured(2, 10, false, false, true).await?;
    let lead = f.claim().await?;
    run_script(
        &f,
        &lead,
        vec![turn(&[
            ("a", "team", assign("a")),
            ("b", "team", assign("b")),
            ("wait", "team", json!({"action":"wait"})),
        ])],
    )
    .await;
    let running = f.claim().await?;
    request_run_cancel(&f.pool, f.scope(), lead.fence.run_id).await?;
    tick(&f).await?;
    assert!(patina_store::execution::run_has_cancel_request(&f.pool, running.fence).await?);
    let late = run_script(&f, &running, vec![]).await;
    assert!(late.is_empty());
    tick(&f).await?;
    assert_eq!(f.snapshot(lead.fence.run_id).await?.status, "cancelled");
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT bool_and(status='cancelled') FROM run WHERE application_id=$1"
        )
        .bind(f.app.0)
        .fetch_one(&f.pool)
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn team_turn_cap_stops_ping_pong_and_leaves_unfunded_wake_in_inbox() -> TestResult {
    let (f, team) = configured(2, 3, true, false, true).await?;
    let lead = f.claim().await?;
    let calls = run_script(
        &f,
        &lead,
        vec![
            turn(&[("send", "team", send("a", "ping"))]),
            Message::assistant().with_text("done"),
        ],
    )
    .await;
    assert_eq!(calls.len(), 2);
    let a = f.claim().await?;
    let reply = run_script(
        &f,
        &a,
        vec![turn(&[("reply", "team", send("lead", "pong"))])],
    )
    .await;
    assert_eq!(reply.len(), 1);
    assert!(format!("{:?}", reply[0].messages).contains("ping"));
    assert!(matches!(
        f.submit_input(lead.session_id, 60000, "another", "new")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let later = finish(&f, &f.claim().await?, "received").await?;
    assert!(format!("{:?}", later[0].messages).contains("pong"));
    let (f, team2) = configured(2, 1, true, false, true).await?;
    let lead = f.claim().await?;
    run_script(&f, &lead, vec![turn(&[("q", "team", send("a", "later"))])]).await;
    assert!(matches!(
        f.submit(team2.members[1].session_id, 60000).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let pending = finish(&f, &f.claim().await?, "ok").await?;
    assert!(format!("{:?}", pending[0].messages).contains("later"));
    assert_eq!(a.session_id, team.members[1].session_id);
    Ok(())
}

#[tokio::test]
async fn team_human_input_pauses_both_deadlines_until_answer() -> TestResult {
    let (f, _) = configured(2, 10, false, false, true).await?;
    let parent = f.claim().await?;
    run_script(
        &f,
        &parent,
        vec![turn(&[
            ("a", "team", assign("a")),
            ("wait", "team", json!({"action":"wait"})),
        ])],
    )
    .await;
    let a = f.claim().await?;
    run_script(
        &f,
        &a,
        vec![turn(&[(
            "question",
            "ask_user",
            json!({"questions":[{"kind":"text","question":"Which city?"}]}),
        )])],
    )
    .await;
    let paused = || {
        sqlx::query_scalar::<_,bool>("SELECT j.paused_budget IS NOT NULL AND j.paused_budget=r.paused_budget AND r.execution_deadline_at IS NULL
        FROM run r JOIN team_job j USING(application_id,id) WHERE application_id=$1 AND id=$2")
        .bind(f.app.0).bind(parent.fence.run_id.0).fetch_one(&f.pool)
    };
    assert!(paused().await?);
    answer_city(&f, &a).await?;
    assert!(!paused().await?);
    finish(&f, &f.claim().await?, "Paris").await?;
    tick(&f).await?;
    finish(&f, &f.claim().await?, "done").await?;
    Ok(())
}

#[tokio::test]
async fn team_revoke_retires_a_reused_box_and_blocks_sends_without_erasing_history() -> TestResult {
    use patina_store::{
        box_capacity::{BoxHosting, Dispatch, release_box_preparation},
        execution::dispatch_run_with_session_host,
        session_boxes::SessionBoxHost,
    };
    let (f, team) = setup(2, 10, false).await?;
    let lead = f.claim().await?;
    let reader = team.members[1].session_id;
    assert!(matches!(
        teams::command(&f.pool, lead.fence, "a", &assign("a")).await?,
        Reply::Data(_)
    ));
    let child = f.claim().await?;
    finish(&f, &child, "preserve history").await?;
    finish(&f, &lead, "continued without waiting").await?;
    sqlx::query("UPDATE profile_revision SET settings=settings||'{\"sessionBox\":true,\"sandboxMode\":\"always\"}' WHERE profile_id=$1").bind(&f.profile.0).execute(&f.pool).await?;
    assert!(matches!(
        f.submit_input(lead.session_id, 60000, "box", "again")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let worker = f.registration(true).await?;
    let host = SessionBoxHost {
        name: "patina-test-/team".into(),
        incarnation: uuid::Uuid::now_v7(),
    };
    let reserve = || {
        dispatch_run_with_session_host(
            &f.pool,
            &worker,
            Some(f.app),
            60000,
            60000,
            Some(BoxHosting {
                max_lifetime_ms: 120_000,
                named_network: false,
            }),
            Some(host.clone()),
        )
    };
    let Dispatch::PrepareBox(first) = reserve().await? else {
        return Err("missing first box".into());
    };
    let retained = first.session_box.as_ref().unwrap();
    retained.stopped(&f.pool, "policy").await?;
    release_box_preparation(&f.pool, &first).await?;
    let Dispatch::PrepareBox(second) = reserve().await? else {
        return Err("missing reused box".into());
    };
    let reused = second.session_box.as_ref().unwrap();
    assert_eq!(reused.key.previous_policy.as_deref(), Some("policy"));
    assert!(teams::revoke(&f.pool, f.scope(), team.id, reader).await?);
    let renewed = reused.cover_lease(&f.pool, 1000, false).await?;
    let claim = |candidate| {
        patina_store::execution::claim_with_ready_box(
            &f.pool,
            &worker,
            Some(f.app),
            60000,
            60000,
            candidate,
        )
    };
    let claimed = claim(second.clone()).await?;
    assert!(
        !renewed && claimed.is_none(),
        "retired lease renewed={renewed}, claimed={}",
        claimed.is_some()
    );
    reused.stopped(&f.pool, "policy").await?;
    release_box_preparation(&f.pool, &second).await?;
    let Dispatch::PrepareBox(third) = reserve().await? else {
        return Err("missing new box".into());
    };
    assert_ne!(
        third.session_box.as_ref().unwrap().key.generation,
        retained.key.generation
    );
    let reservation = third.session_box.clone().ok_or("missing reservation")?;
    let active = claim(third).await?.ok_or("box claim")?;
    assert!(matches!(
        teams::command(&f.pool, active.fence, "post-revoke", &send("a", "message")).await?,
        Reply::Refused(_)
    ));
    assert!(reservation.cover_lease(&f.pool, 1000, false).await?);
    teams::revoke(&f.pool, f.scope(), team.id, team.members[2].session_id).await?;
    assert!(!reservation.cover_lease(&f.pool, 1000, false).await?);
    assert!(matches!(
        patina_store::execution::renew_lease(&f.pool, active.fence, 60000).await?,
        patina_store::execution::LeaseState::FenceLost
    ));
    let history:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM session_history_item h WHERE application_id=$1 AND session_id=$2 AND to_jsonb(h)::text LIKE '%preserve history%')").bind(f.app.0).bind(reader.0).fetch_one(&f.pool).await?;
    assert!(history);
    Ok(())
}

#[tokio::test]
async fn team_late_success_after_cancellation_cannot_requeue_the_lead() -> TestResult {
    use patina_contracts::v1::RunResult;
    use patina_store::execution::{FinishState, Finished, finish_run};
    let (f, _) = configured(2, 10, false, false, true).await?;
    let lead = f.claim().await?;
    run_script(
        &f,
        &lead,
        vec![turn(&[
            ("a", "team", assign("a")),
            ("join", "team", json!({"action":"wait"})),
        ])],
    )
    .await;
    let child = f.claim().await?;
    request_run_cancel(&f.pool, f.scope(), lead.fence.run_id).await?;
    // The provider returned before the driver propagated cancellation.
    assert!(matches!(
        finish_run(
            &f.pool,
            child.fence,
            Finished::Succeeded(RunResult::Text {
                text: "late".into(),
                citations: vec![]
            })
        )
        .await?,
        FinishState::Finished
    ));
    tick(&f).await?;
    assert_eq!(f.snapshot(child.fence.run_id).await?.status, "succeeded");
    assert_eq!(f.snapshot(lead.fence.run_id).await?.status, "cancelled");
    Ok(())
}

#[tokio::test]
async fn team_continue_without_waiting_caps_tasks_and_parallelism_across_workers() -> TestResult {
    for (parallel, members, reason) in [
        (3, &["a", "b", "a"][..], "Team execution limit reached."),
        (1, &["a", "b"][..], "Member busy or parallel limit reached."),
        (2, &["a", "missing"][..], "Member unavailable."),
    ] {
        let (f, team) = setup(parallel, 10, false).await?;
        let lead = f.claim().await?;
        let calls: Vec<_> = ["one", "two", "three"]
            .into_iter()
            .zip(members)
            .map(|(id, member)| (id, "team", assign(member)))
            .collect();
        let steps = run_script(
            &f,
            &lead,
            vec![turn(&calls), Message::assistant().with_text("independent")],
        )
        .await;
        let results = &steps[1].last_content().ok_or("tool results")?.content;
        assert_eq!(results.len(), calls.len());
        for result in results {
            assert_eq!(result.as_tool_response_text().as_deref(), Some(reason));
        }
        assert_eq!(f.snapshot(lead.fence.run_id).await?.status, "succeeded");
        let other = f.registration(true).await?;
        assert!(
            claim_run(&f.pool, &other, Some(f.app), 60000, 60000)
                .await?
                .is_none()
        );
        let view = teams::get(&f.pool, f.scope(), team.id)
            .await?
            .ok_or("team")?;
        assert!(view.tasks.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn team_assignments_across_a_wait_resume_once_in_their_original_slots() -> TestResult {
    let (f, team) = setup(2, 12, false).await?;
    let lead = f.claim().await?;
    run_script(
        &f,
        &lead,
        vec![turn(&[
            ("first", "team", assign("a")),
            ("join", "team", json!({"action":"wait"})),
            ("last", "team", assign("b")),
        ])],
    )
    .await;
    let a = f.claim().await?;
    let b = f.claim().await?;
    finish(&f, &a, "left").await?;
    finish(&f, &b, "right").await?;
    tick(&f).await?;
    let resumed = f.claim().await?;
    assert_eq!(resumed.fence.run_id, lead.fence.run_id);
    let steps = finish(&f, &resumed, "done").await?;
    let results = &steps[0].last_content().ok_or("tool results")?.content;
    for (index, run) in [(0, &a), (2, &b)] {
        let data: Value =
            serde_json::from_str(&results[index].as_tool_response_text().ok_or("assignment")?)?;
        assert_eq!(data["id"], json!(run.fence.run_id));
    }
    let view = teams::get(&f.pool, f.scope(), team.id)
        .await?
        .ok_or("team")?;
    assert_eq!(view.tasks.len(), 2);
    Ok(())
}

#[tokio::test]
async fn team_two_questions_reach_an_already_running_researcher_once() -> TestResult {
    let (f, team) = setup(2, 12, false).await?;
    let lead = f.claim().await?;
    assert!(matches!(
        f.submit(team.members[1].session_id, 60000).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let researcher = f.claim().await?;
    run_script(
        &f,
        &lead,
        vec![
            turn(&[
                ("one", "team", send("a", "first-question")),
                ("two", "team", send("a", "second-question")),
            ]),
            Message::assistant().with_text("sent"),
        ],
    )
    .await;
    let transcript = finish(&f, &researcher, "answered").await?;
    let history = format!("{:?}", transcript[0].messages);
    let first = history
        .find("first-question")
        .ok_or("missing first question")?;
    let second = history
        .find("second-question")
        .ok_or("missing second question")?;
    assert!(first < second);
    assert_eq!(history.matches("-question").count(), 2);
    assert_eq!(
        f.events(researcher.fence.run_id)
            .await?
            .iter()
            .filter(|(_, k, _)| k == "message.applied")
            .count(),
        2
    );
    Ok(())
}

#[tokio::test]
async fn team_expired_job_stops_children_after_lead_continues() -> TestResult {
    let (f, team) = configured(2, 12, false, false, true).await?;
    let lead = f.claim().await?;
    run_script(
        &f,
        &lead,
        vec![
            turn(&[("one", "team", assign("a"))]),
            Message::assistant().with_text("sent"),
        ],
    )
    .await;
    sqlx::query("UPDATE team_job SET deadline_at=clock_timestamp()-interval '1 second' WHERE application_id=$1 AND id=$2")
        .bind(f.app.0).bind(lead.fence.run_id.0).execute(&f.pool).await?;
    let worker = f.registration(true).await?;
    assert!(
        claim_run(&f.pool, &worker, Some(f.app), 60000, 60000)
            .await?
            .is_none()
    );
    tick(&f).await?;
    let view = teams::get(&f.pool, f.scope(), team.id)
        .await?
        .ok_or("team")?;
    assert_eq!(view.tasks[0].status, "cancelled");
    assert_eq!(f.snapshot(lead.fence.run_id).await?.status, "succeeded");
    Ok(())
}

#[tokio::test]
async fn team_mixed_inbox_respects_run_message_capacity() -> TestResult {
    use patina_store::run_messages::{EnqueueOutcome, enqueue};
    let (f, team) = setup(2, 12, false).await?;
    let lead = f.claim().await?;
    assert!(matches!(
        f.submit(team.members[1].session_id, 60000).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let a = f.claim().await?;
    for i in 0..16 {
        let delivery = enqueue(
            &f.pool,
            f.scope(),
            a.fence.run_id,
            &format!("msg-{i}"),
            &patina_contracts::v1::SendRunMessageRequest {
                text: "question".into(),
            },
        )
        .await?;
        assert!(matches!(delivery, EnqueueOutcome::Accepted(_)));
    }
    let action = send("a", "retry later");
    assert!(matches!(
        teams::command(&f.pool, lead.fence, "retry", &action).await?,
        Reply::Refused(_)
    ));
    finish(&f, &a, "answered").await?;
    assert!(matches!(
        teams::command(&f.pool, lead.fence, "retry", &action).await?,
        Reply::Data(_)
    ));
    Ok(())
}

#[tokio::test]
async fn team_overlapping_questions_keep_the_job_paused_until_the_last_answer() -> TestResult {
    let (f, _) = configured(2, 12, false, false, true).await?;
    let lead = f.claim().await?;
    let question = json!({"questions":[{"kind":"text","question":"Which city?"}]});
    run_script(
        &f,
        &lead,
        vec![turn(&[
            ("assign", "team", assign("a")),
            ("parent", "ask_user", question.clone()),
        ])],
    )
    .await;
    let a = f.claim().await?;
    run_script(&f, &a, vec![turn(&[("child", "ask_user", question)])]).await;
    let paused = || {
        sqlx::query_scalar::<_, bool>(
            "SELECT paused_budget IS NOT NULL FROM team_job WHERE application_id=$1 AND id=$2",
        )
        .bind(f.app.0)
        .bind(lead.fence.run_id.0)
        .fetch_one(&f.pool)
    };
    assert!(paused().await?);
    answer_city(&f, &a).await?;
    assert!(paused().await?);
    answer_city(&f, &lead).await?;
    assert!(!paused().await?);
    Ok(())
}

async fn answer_city(f: &Fixture, a: &ClaimedRun) -> TestResult {
    use patina_contracts::v1::{AnswerRunInputRequest, QuestionAnswer};
    use patina_store::run_inputs::{self, Decided};
    let id = sqlx::query_scalar(
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='open'",
    )
    .bind(f.app.0)
    .bind(a.fence.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(matches!(
        run_inputs::answer(
            &f.pool,
            f.scope(),
            a.fence.run_id,
            id,
            &AnswerRunInputRequest::Answer {
                value: QuestionAnswer::Single("Paris".into())
            }
        )
        .await?,
        Decided::Recorded(_)
    ));
    Ok(())
}

mod delivery;
mod regressions;
