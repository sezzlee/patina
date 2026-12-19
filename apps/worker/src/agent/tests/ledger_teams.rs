use super::*;
use crate::tests::{ledger_guards, tool_calls::turn};
use patina_contracts::v1::{
    FundingMode::{self, Metered, ServiceFunded},
    Team,
};
use patina_store::{
    admin::applications::{UpdateApplication, update_application},
    execution::recover_expired_runs,
    runs::AcceptRunOutcome,
    teams,
    workflows::advance_due_workflows,
};
use sqlx::{query, query_as};

async fn setup(
    mode: FundingMode,
    credit: i64,
    parallel: i32,
) -> TestResult<(Fixture, Team, ClaimedRun)> {
    let f = Fixture::new(None).await?;
    let worker = f.registration(true).await?;
    let defaults = json!({"executionPolicyVersion":"root-ledger-v2","rootDefaults":{
        "serviceLimit":credit,"serviceInputTokenRate":1,"serviceOutputTokenRate":1,
        "limits":{"credit":credit,"executionMs":60_000,"wallMs":120_000,"maxParallel":parallel,
        "maxDepth":3,"maxModelAttempts":16,"maxModelTurns":16}
    }});
    assert!(matches!(
        update_application(&f.pool, f.app, serde_json::from_value(defaults)?).await?,
        UpdateApplication::Updated(_)
    ));
    query("UPDATE profile_revision SET settings=settings||$2,capabilities='{\"tools\":true}' WHERE profile_id=$1")
        .bind(&f.profile.0).bind(json!({"callModels":["scripted"],"askUser":true})).execute(&f.pool).await?;
    query("UPDATE application SET max_web_search='off',max_active_runs=4 WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    if matches!(mode, Metered) {
        query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,
               max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
               VALUES ($1,'tenant',1,$2,1,1,1,0,false)")
            .bind(f.app.0).bind(credit).execute(&f.pool).await?;
    }
    let member = |name: &str| {
        json!({"name":name,"agent":{"type":"inline","definition":{
        "formatVersion":1,"profile":{"id":f.profile,"revision":1}}},
        "send":true,"wake":true,"assign":name=="lead"})
    };
    let team=teams::create(&f.pool,f.scope(),&serde_json::from_value(json!({
        "members":[member("lead"),member("a"),member("b")],
        "limits":{"maxParallel":2,"maxMessages":4,"maxTasks":2,"maxTurns":12,"credits":500,"durationMs":60_000}
    }))?).await?;
    let AcceptRunOutcome::Accepted(_) = f.submit(team.members[0].session_id, 60000).await? else {
        return Err("team root refused".into());
    };
    let claim = f.claim().await?;
    worker.expire(&f.pool).await?;
    Ok((f, team, claim))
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
    recover_expired_runs(&f.pool, Some(f.app)).await?;
    Ok(())
}

async fn play(f: &Fixture, run: &ClaimedRun, steps: Vec<Message>) -> Vec<RecordedRequest> {
    let provider = RecordingProvider::new(
        "openai",
        steps
            .into_iter()
            .map(|m| (vec![m], Some(usage_with_finish(None)))),
    );
    run_with_platform(&f.worker(), run, None, &provider, false).await;
    provider.recorded()
}

fn assignments(mode: &str) -> Message {
    turn(&[
        (
            "one",
            "team",
            json!({"action":"assign","member":"a","text":"report"}),
        ),
        (
            "two",
            "team",
            json!({"action":"assign","member":"b","text":"report"}),
        ),
        ("wait", "team", json!({"action":"wait","mode":mode})),
    ])
}

#[test]
fn ledger_opt_in_team_wait_any_then_all_delivers_once_from_one_pool() -> TestResult {
    ledger_guards::run(async {
        let (f, team, lead) = setup(Metered, 1000, 2).await?;
        let root = lead.fence.run_id;
        let first = play(&f, &lead, vec![assignments("any")]).await;
        assert_eq!(f.snapshot(root).await?.status, "waiting_mcp_task");
        let a = f.claim().await?;
        let b = f.claim().await?;
        assert_eq!(a.session_id, team.members[1].session_id);
        play(&f, &a, vec![Message::assistant().with_text("early-answer")]).await;
        tokio::try_join!(tick(&f), tick(&f))?;
        let resumed = f.claim().await?;
        assert_eq!(resumed.fence.run_id, root);
        let next = play(
            &f,
            &resumed,
            vec![turn(&[(
                "again",
                "team",
                json!({"action":"wait","mode":"all"}),
            )])],
        )
        .await;
        assert!(next[0].wire.starts_with(&first[0].wire));
        assert_eq!(
            format!("{:?}", next[0].messages.last())
                .matches("early-answer")
                .count(),
            1
        );
        play(&f, &b, vec![Message::assistant().with_text("late-answer")]).await;
        tick(&f).await?;
        let last = play(
            &f,
            &f.claim().await?,
            vec![Message::assistant().with_text("merged")],
        )
        .await;
        let answers = format!("{:?}", last[0].messages.last());
        assert_eq!(answers.matches("late-answer").count(), 1);
        assert!(!answers.contains("early-answer"));
        assert_eq!(f.snapshot(root).await?.status, "succeeded");
        tick(&f).await?;
        let totals:(i64,i64,bool)=query_as("SELECT count(*) FILTER (WHERE n.kind='team_assignment'),
            (SELECT sum(measured_credit)::bigint FROM execution_charge WHERE application_id=$1 AND root_id=$2 AND kind='model'),
            bool_and(j.closed AND n.released_at IS NOT NULL) FROM execution_node n JOIN team_job j
            ON (n.application_id,n.root_id)=(j.application_id,j.id) WHERE (n.application_id,n.root_id)=($1,$2)")
            .bind(f.app.0).bind(root.0).fetch_one(&f.pool).await?;
        assert_eq!(totals, (2, 60, true));
        let funding: (i64,i64)=query_as("SELECT held,committed FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant'")
            .bind(f.app.0).fetch_one(&f.pool).await?;
        assert_eq!(funding, (0, 60));
        Ok(())
    })
}

#[test]
fn ledger_opt_in_team_overshoot_preserves_join_and_wakes_each_waiter_once() -> TestResult {
    use patina_contracts::v1::ResumeRunRequest;
    use patina_store::limit_waits::{Authority, Resume, resume_execution};
    ledger_guards::run(async {
        let (f, _, lead) = setup(ServiceFunded, 19, 2).await?;
        let root = lead.fence.run_id;
        play(&f, &lead, vec![assignments("all")]).await;
        let a = f.claim().await?;
        let b = f.claim().await?;
        let first = play(&f, &a, vec![Message::assistant().with_text("saved-answer")]).await;
        assert_eq!(first.len(), 1);
        assert!(play(&f, &b, vec![]).await.is_empty());
        let parked = || {
            query_as::<_,(i64,i64,bool)>("SELECT count(*) FILTER(WHERE wait_kind='limit'),
            count(*) FILTER(WHERE wait_kind='children'),bool_and(j.paused_budget IS NULL)
            FROM execution_node n JOIN team_job j ON (n.application_id,n.root_id)=(j.application_id,j.id)
            WHERE n.application_id=$1").bind(f.app.0).fetch_one(&f.pool)
        };
        assert_eq!(parked().await?, (2, 1, true));
        let grant = async |key: &str, amount| {
            resume_execution(
                &f.pool,
                f.scope(),
                root.0,
                key,
                ResumeRunRequest {
                    extra_credit: Some(amount),
                    extra_model_calls: None,
                },
                Authority::Application,
            )
            .await
        };
        assert_eq!(
            grant("repay", 5).await?,
            Resume::WaitingOnCredit { replayed: false }
        );
        assert_eq!(parked().await?, (2, 1, true));
        assert_eq!(grant("resume", 25).await?, Resume::Accepted);
        assert_eq!(grant("resume", 25).await?, Resume::Replayed);
        assert_eq!(parked().await?, (0, 1, true));
        let mut seen = std::collections::HashSet::new();
        for _ in 0..2 {
            let next = f.claim().await?;
            assert!(seen.insert(next.fence.run_id.0));
            if next.fence.run_id == a.fence.run_id {
                assert!(play(&f, &next, vec![]).await.is_empty());
            } else {
                assert_eq!(next.fence.run_id, b.fence.run_id);
                assert_eq!(
                    play(
                        &f,
                        &next,
                        vec![Message::assistant().with_text("second-answer")]
                    )
                    .await
                    .len(),
                    1
                );
            }
            assert_eq!(f.snapshot(next.fence.run_id).await?.status, "succeeded");
        }
        tick(&f).await?;
        let lead = f.claim().await?;
        assert_eq!(lead.fence.run_id, root);
        let final_turn = play(&f, &lead, vec![Message::assistant().with_text("done")]).await;
        let results = format!("{:?}", final_turn[0].messages.last());
        for text in ["saved-answer", "second-answer"] {
            assert_eq!(results.matches(text).count(), 1);
        }
        let view = patina_store::ledger::resource_snapshot(
            &f.pool,
            patina_store::ledger::Reader::Actor(f.scope()),
            root.0,
            None,
            None,
        )
        .await?
        .unwrap();
        assert_eq!(view.resources.credit.root_consumed, 48);
        assert_eq!(view.resources.credit.outstanding_overshoot, Some(0));
        Ok(())
    })
}

#[test]
fn ledger_opt_in_team_one_slot_human_wait_uses_only_ledger_clocks() -> TestResult {
    use patina_contracts::v1::{AnswerRunInputRequest, QuestionAnswer};
    use patina_store::run_inputs::{self, Decided};
    ledger_guards::run(async {
        let (f, _, lead) = setup(ServiceFunded, 1000, 1).await?;
        let root = lead.fence.run_id;
        let assignment = json!({"action":"assign","member":"a","text":"report","key":"one"});
        play(&f, &lead, vec![assignments("all")]).await;
        // The pair exceeds maxParallel. The empty join can immediately return.
        tick(&f).await?;
        let again = f.claim().await?;
        assert_eq!(again.fence.run_id, root);
        let log = play(
            &f,
            &again,
            vec![turn(&[
                ("first", "team", assignment.clone()),
                ("duplicate", "team", assignment),
                ("join", "team", json!({"action":"wait"})),
            ])],
        )
        .await;
        assert_eq!(
            format!("{:?}", log[0].messages)
                .matches("Member busy or parallel limit reached.")
                .count(),
            2
        );
        let child = f.claim().await?;
        play(
            &f,
            &child,
            vec![turn(&[(
                "ask",
                "ask_user",
                json!({"questions":[{"kind":"text","question":"Which city?"}]}),
            )])],
        )
        .await;
        let (id, legacy_paused, wait): (uuid::Uuid, bool, String) = query_as(
            "SELECT i.id,j.paused_budget IS NOT NULL,n.wait_kind FROM run_input i
            JOIN execution_node n ON (n.application_id,n.id)=(i.application_id,i.run_id)
            JOIN team_job j ON (j.application_id,j.id)=(n.application_id,n.root_id)
            WHERE (i.application_id,i.run_id)=($1,$2) AND i.state='open'",
        )
        .bind(f.app.0)
        .bind(child.fence.run_id.0)
        .fetch_one(&f.pool)
        .await?;
        assert!(!legacy_paused);
        assert_eq!(wait, "human");
        assert!(matches!(
            run_inputs::answer(
                &f.pool,
                f.scope(),
                child.fence.run_id,
                id,
                &AnswerRunInputRequest::Answer {
                    value: QuestionAnswer::Single("Paris".into())
                }
            )
            .await?,
            Decided::Recorded(_)
        ));
        play(
            &f,
            &f.claim().await?,
            vec![Message::assistant().with_text("Paris")],
        )
        .await;
        tick(&f).await?;
        let parent = f.claim().await?;
        assert_eq!(parent.fence.run_id, root);
        play(&f, &parent, vec![Message::assistant().with_text("done")]).await;
        assert_eq!(f.snapshot(root).await?.status, "succeeded");
        Ok(())
    })
}
