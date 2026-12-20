use super::*;

async fn parallel(map: bool, budget: Option<i64>) -> TestResult<Scenario> {
    metered_parallel(map, budget, false, false).await
}

async fn metered_parallel(
    map: bool,
    budget: Option<i64>,
    tenant_only: bool,
    legacy: bool,
) -> TestResult<Scenario> {
    let (fixture, request) = if legacy {
        legacy_setup().await?
    } else {
        setup().await?
    };
    query("UPDATE application SET max_active_workflow_runs=8,max_active_runs=8,max_active_runs_per_tenant=8 WHERE id=$1")
        .bind(fixture.id.0).execute(&fixture.pool).await?;
    if let Some(limit) = budget {
        configure_credit(&fixture, limit).await?;
        if tenant_only {
            query("UPDATE application SET workflow_credit_limit=NULL WHERE id=$1")
                .bind(fixture.id.0)
                .execute(&fixture.pool)
                .await?;
            query("UPDATE credit_allocation SET ceiling=$2 WHERE application_id=$1")
                .bind(fixture.id.0)
                .bind(limit)
                .execute(&fixture.pool)
                .await?;
        }
    }
    let mut wire = serde_json::to_value(request)?;
    wire["limits"] = json!({"maxParallel":2,"maxAttempts":1,"maxInvocations":5});
    if map {
        wire["definition"]["definition"]["limits"] = wire["limits"].clone();
        wire["limits"]["maxParallel"] = json!(4);
        let root = &mut wire["definition"]["definition"]["root"];
        let mut body = root["branches"][1].take();
        body["prompt"] = json!([{"kind":"item","path":[]}]);
        *root = json!({"kind":"map","id":"docs","maxItems":5,"items":{"kind":"input","path":[]},"body":body});
        wire["input"] = json!(["a", "b", "c", "d", "e"]);
    }
    let id = accept(&fixture, &serde_json::from_value(wire)?).await?;
    Ok(Scenario {
        fixture,
        id,
        now: Utc::now() + TimeDelta::seconds(1),
    })
}

#[tokio::test]
async fn replay_after_recording_admits_each_branch_once_and_harvests_both() -> TestResult {
    let mut s = parallel(false, None).await?;
    let mut busy = s.fixture.pool.begin().await?;
    query("SELECT id FROM application WHERE id=$1 FOR SHARE")
        .bind(s.fixture.id.0)
        .execute(&mut *busy)
        .await?;
    assert_eq!(s.advance().await?, 0);
    assert_eq!(s.snapshot().await?.invocations.pending, 0);
    busy.rollback().await?;
    s.now += TimeDelta::seconds(1);
    let (a, b) = tokio::try_join!(s.advance(), s.advance())?;
    assert_eq!(a + b, 1);
    s.now += TimeDelta::seconds(1);
    let first = s.claim().await?;
    let second = s.claim().await?;
    s.tick().await?;
    assert_eq!(s.snapshot().await?.invocations.running, 2);
    assert_eq!(query_scalar::<_,i64>("SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id=$2 AND status='running'").bind(s.fixture.id.0).bind(s.id.0).fetch_one(&s.fixture.pool).await?,2);
    for run in [&second, &first] {
        let text = if run.input["text"] == "Read" {
            "{}"
        } else {
            "done"
        };
        s.finish(run, answer(text.into())).await?;
    }
    s.tick().await?;
    assert!(
        matches!(s.terminal(2).await?.status,WorkflowStatus::Succeeded{result} if result==json!([{},"done"]))
    );
    Ok(())
}

#[tokio::test]
async fn map_refills_one_slot_at_a_time_and_keeps_input_order() -> TestResult {
    let mut s = parallel(true, None).await?;
    s.tick().await?;
    let slow = s.claim().await?;
    for done in 0..4 {
        let counts = s.snapshot().await?.invocations;
        assert_eq!((counts.running, counts.succeeded), (2, done));
        let run = s.claim().await?;
        s.finish(
            &run,
            answer(run.input["text"].as_str().ok_or("text")?.into()),
        )
        .await?;
        s.tick().await?;
    }
    assert_eq!(s.snapshot().await?.invocations.running, 1);
    s.finish(
        &slow,
        answer(slow.input["text"].as_str().ok_or("text")?.into()),
    )
    .await?;
    s.tick().await?;
    assert!(
        matches!(s.terminal(5).await?.status,WorkflowStatus::Succeeded{result} if result==json!(["a","b","c","d","e"]))
    );
    Ok(())
}

#[tokio::test]
async fn sibling_reservations_delay_admission_until_credit_returns() -> TestResult {
    for limit in [20, 30] {
        let mut s = parallel(false, Some(limit)).await?;
        s.tick().await?;
        let first = s.claim().await?;
        s.tick().await?;
        let counts = s.snapshot().await?.invocations;
        assert_eq!((counts.running, counts.pending), (1, 1));
        assert_eq!(balance(&s.fixture).await?, (limit, 0));
        s.finish(&first, answer("{}".into())).await?;
        s.tick().await?;
        let second = s.claim().await?;
        s.finish(&second, answer("ok".into())).await?;
        s.tick().await?;
        assert!(matches!(
            s.terminal(2).await?.status,
            WorkflowStatus::Succeeded { .. }
        ));
    }
    Ok(())
}

#[tokio::test]
async fn cancel_drains_every_sibling_and_preserves_the_triggering_failure() -> TestResult {
    for user_cancel in [true, false] {
        let mut s = parallel(false, None).await?;
        s.tick().await?;
        let first = s.claim().await?;
        let second = s.claim().await?;
        if user_cancel {
            patina_store::workflows::cancel_workflow(
                &s.fixture.pool,
                s.fixture.scope("tenant"),
                s.id,
            )
            .await?
            .ok_or("missing workflow")?;
        } else {
            s.finish(&first, timeout()).await?;
        }
        s.tick().await?;
        assert!(matches!(
            s.snapshot().await?.status,
            WorkflowStatus::Running {}
        ));
        let cancelling:i64=query_scalar("SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id=$2 AND cancel_requested_at IS NOT NULL")
            .bind(s.fixture.id.0).bind(s.id.0).fetch_one(&s.fixture.pool).await?;
        assert_eq!(cancelling, if user_cancel { 2 } else { 1 });
        if user_cancel {
            s.finish(&first, Finished::Cancelled).await?;
        }
        s.finish(&second, Finished::NeedsAttention).await?;
        s.tick().await?;
        let status = s.terminal(2).await?.status;
        if user_cancel {
            assert!(matches!(status, WorkflowStatus::Cancelled {}));
        } else {
            let failed = if first.input["text"] == "Read" {
                "review/first"
            } else {
                "review/second"
            };
            assert!(
                matches!(status,WorkflowStatus::Failed{failure} if failure.code==WorkflowFailureCode::InvocationFailed && failure.path.as_deref()==Some(failed))
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn capped_backoff_precedes_catch_and_null_fallback() -> TestResult {
    use chrono::SubsecRound;

    let mut root = agent();
    root["retry"] =
        json!({"maxAttempts":3,"initialDelayMs":2000,"backoffRate":2,"maxDelayMs":3000});
    root["onFailure"] = json!("null");
    root["catch"] = json!([{"codes":["invocation_failed"],"then":{"kind":"value","id":"fallback","value":{"kind":"failure","path":[]}}}]);
    let mut s = Scenario::with_policy(root, None, 4, true).await?;
    // Force a retry instant that PostgreSQL would round up in a millisecond column.
    s.now = s.now.trunc_subsecs(3) + TimeDelta::microseconds(750);
    s.tick().await?;
    for seconds in [2, 3] {
        s.finish(&s.claim().await?, timeout()).await?;
        s.tick().await?;
        s.now += TimeDelta::seconds(seconds - 2);
        assert_eq!(s.advance().await?, 0);
        s.now += TimeDelta::seconds(1) - TimeDelta::microseconds(1);
        s.advance().await?;
        assert_eq!(s.snapshot().await?.invocations.pending, 1);
        s.now += TimeDelta::microseconds(1);
        s.tick().await?;
    }
    s.finish(&s.claim().await?, timeout()).await?;
    s.tick().await?;
    assert!(
        matches!(s.terminal(3).await?.status,WorkflowStatus::Succeeded{result} if result["code"]=="invocation_failed" && result["path"]=="review" && result["message"].is_string())
    );
    Ok(())
}

#[tokio::test]
async fn backoff_cannot_extend_an_absolute_workflow_deadline() -> TestResult {
    let mut root = agent();
    root["retry"] =
        json!({"maxAttempts":2,"initialDelayMs":7_200_000,"backoffRate":1,"maxDelayMs":7_200_000});
    let mut s = Scenario::new(root).await?;
    s.tick().await?;
    s.finish(&s.claim().await?, timeout()).await?;
    s.tick().await?;
    assert_eq!(s.snapshot().await?.invocations.pending, 1);
    s.now += TimeDelta::hours(1);
    s.tick().await?;
    assert!(
        matches!(s.terminal(1).await?.status, WorkflowStatus::Failed{failure} if failure.code==WorkflowFailureCode::DeadlineExceeded)
    );
    Ok(())
}

#[tokio::test]
async fn pre_run_refusal_routes_to_a_handler_without_creating_a_run() -> TestResult {
    let mut root = agent();
    root["catch"] = json!([{"codes":["invocation_failed"],"then":{
        "kind":"value","id":"fallback","value":{"kind":"failure","path":["code"]}}}]);
    let mut s = Scenario::legacy(root).await?;
    query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
        .bind(s.fixture.id.0)
        .bind(&s.fixture.profile.0)
        .execute(&s.fixture.pool)
        .await?;
    s.tick().await?;
    s.tick().await?;
    assert!(
        matches!(s.terminal(0).await?.status, WorkflowStatus::Succeeded{result} if result=="invocation_failed")
    );
    Ok(())
}

async fn ask(s: &Scenario, run: &ClaimedRun) -> TestResult<uuid::Uuid> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    let wait = patina_tools::InputWait::Questions(vec![patina_contracts::v1::Question::Text {
        header: None,
        question: "Which record?".into(),
    }]);
    assert_eq!(
        park_call(
            &s.fixture.pool,
            run.fence,
            uuid::Uuid::now_v7(),
            "checkpoint",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    Ok(query_scalar(
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='open'",
    )
    .bind(s.fixture.id.0)
    .bind(run.fence.run_id.0)
    .fetch_one(&s.fixture.pool)
    .await?)
}

async fn reply(
    s: &Scenario,
    run: &ClaimedRun,
    input: uuid::Uuid,
) -> TestResult<patina_store::run_inputs::Decided> {
    use patina_contracts::v1::{AnswerRunInputRequest, QuestionAnswer};
    use patina_store::run_inputs::{Decided, answer};
    let response = AnswerRunInputRequest::Answer {
        value: QuestionAnswer::Single("one".into()),
    };
    let receipt = answer(
        &s.fixture.pool,
        s.fixture.scope("tenant"),
        run.fence.run_id,
        input,
        &response,
    )
    .await?;
    assert!(matches!(receipt, Decided::Recorded(_)));
    Ok(receipt)
}

#[tokio::test]
async fn overlapping_questions_extend_the_workflow_once_from_first_pause_to_last_answer()
-> TestResult {
    use patina_store::workflows::database_now;
    let mut s = metered_parallel(false, None, false, true).await?;
    s.tick().await?;
    let first = s.claim().await?;
    let second = s.claim().await?;
    let pool = &s.fixture.pool;
    let original = s.snapshot().await?.deadline_at.parse::<DateTime<Utc>>()?;
    let start_before = database_now(pool).await?;
    let a = ask(&s, &first).await?;
    let start_after = database_now(pool).await?;
    let b = ask(&s, &second).await?;
    tokio::time::sleep(Duration::from_millis(80)).await;
    reply(&s, &first, a).await?;
    let intermediate = s.snapshot().await?.deadline_at.parse::<DateTime<Utc>>()?;
    assert!(intermediate > original);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(s.snapshot().await?.deadline_at.parse::<DateTime<Utc>>()? > intermediate);
    let end_before = database_now(pool).await?;
    reply(&s, &second, b).await?;
    let end_after = database_now(pool).await?;
    let extended = s.snapshot().await?.deadline_at.parse::<DateTime<Utc>>()?;
    // Bracket the two transitions with the database clock. The public
    // deadline has millisecond precision and must exclude duplicate overlap.
    let precision = TimeDelta::milliseconds(1);
    assert!(extended - original >= end_before - start_after - precision);
    assert!(extended - original <= end_after - start_before + precision);
    for _ in 0..2 {
        let resumed = s.claim().await?;
        assert!(resumed.resumed);
        s.finish(&resumed, answer("{}".into())).await?;
    }
    s.tick().await?;
    let done = s.terminal(2).await?;
    assert!(matches!(done.status, WorkflowStatus::Succeeded { .. }));
    assert_eq!(done.deadline_at.parse::<DateTime<Utc>>()?, extended);
    Ok(())
}

#[tokio::test]
async fn unanswered_question_expires_and_restarts_the_workflow_clock() -> TestResult {
    use patina_store::{mcp_tasks::take_resume, run_inputs::expire};
    let mut s = Scenario::legacy(agent()).await?;
    s.tick().await?;
    let run = s.claim().await?;
    let original = s.snapshot().await?.deadline_at.parse::<DateTime<Utc>>()?;
    query("UPDATE run SET input_wait_ms=1 WHERE application_id=$1 AND id=$2")
        .bind(s.fixture.id.0)
        .bind(run.fence.run_id.0)
        .execute(&s.fixture.pool)
        .await?;
    ask(&s, &run).await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    expire(&s.fixture.pool, Some(s.fixture.id)).await?;
    let extended = s.snapshot().await?.deadline_at.parse::<DateTime<Utc>>()?;
    assert!(extended > original);
    let resumed = s.claim().await?;
    assert_eq!(resumed.fence.run_id, run.fence.run_id);
    let resume = take_resume(&s.fixture.pool, resumed.fence)
        .await?
        .ok_or("missing question result")?;
    assert_eq!(
        serde_json::from_str::<Value>(&resume.outcome)?["answers"],
        json!([{"action":"no_answer"}])
    );
    s.finish(&resumed, answer("{}".into())).await?;
    s.tick().await?;
    assert_eq!(
        s.terminal(1).await?.deadline_at.parse::<DateTime<Utc>>()?,
        extended
    );
    Ok(())
}

#[tokio::test]
async fn parallel_authorization_waits_for_sibling_holds_without_an_extra_attempt() -> TestResult {
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::costs::{
        CallCreditEstimate, ModelCall, authorize_model_call, finish_model_call,
    };
    for tenant_only in [true, false] {
        for (large_first, small_estimate) in
            [(true, 5), (false, 5), (true, 20), (false, 20), (true, 25)]
        {
            let mut s = metered_parallel(false, Some(40), tenant_only, false).await?;
            s.tick().await?;
            let large = s.claim().await?;
            let small = s.claim().await?;
            let pool = &s.fixture.pool;
            let authorize = |run: &ClaimedRun, input_tokens| {
                authorize_model_call(
                    pool,
                    run.fence,
                    "gpt-4.1",
                    CallCreditEstimate {
                        input_tokens,
                        output_tokens: 0,
                        search_microusd: 0,
                    },
                )
            };
            let settle = async |call, cost| {
                finish_model_call(
                    pool,
                    call,
                    &ModelCallUsage {
                        input_tokens: Some(cost),
                        output_tokens: Some(0),
                        ..Default::default()
                    },
                )
                .await
            };
            if large_first {
                assert!(matches!(
                    authorize(&large, 25).await?,
                    ModelCall::CreditDeferred
                ));
            }
            let ModelCall::Started(second) = authorize(&small, small_estimate).await? else {
                return Err("the other branch should be able to progress".into());
            };
            let mut pending = authorize(&large, 25).await?;
            if small_estimate > 15 {
                assert!(matches!(pending, ModelCall::CreditDeferred));
            } else {
                assert!(matches!(pending, ModelCall::Started(_)));
            }
            settle(second, 5).await?;
            s.finish(&small, answer("{}".into())).await?;
            if matches!(pending, ModelCall::CreditDeferred) {
                pending = authorize(&large, 25).await?;
            }
            let ModelCall::Started(first) = pending else {
                return Err("the released credit should cover this call".into());
            };
            settle(first, 25).await?;
            s.finish(&large, answer("{}".into())).await?;
            s.tick().await?;
            assert!(matches!(
                s.terminal(2).await?.status,
                WorkflowStatus::Succeeded { .. }
            ));
            assert_eq!(balance(&s.fixture).await?, (0, 30));
            let calls: i64 =
                query_scalar("SELECT count(*) FROM operator_model_call WHERE application_id=$1")
                    .bind(s.fixture.id.0)
                    .fetch_one(&s.fixture.pool)
                    .await?;
            assert_eq!(calls, 2);
        }
    }
    Ok(())
}

#[tokio::test]
async fn sdk_cancellation_blocks_authorization_before_the_driver_ticks() -> TestResult {
    use patina_store::costs::{CallCreditEstimate, ModelCall, authorize_model_call};
    let mut s = Scenario::new(agent()).await?;
    s.tick().await?;
    let r = s.claim().await?;
    patina_store::workflows::cancel_workflow(&s.fixture.pool, s.fixture.scope("tenant"), s.id)
        .await?
        .ok_or("missing")?;
    assert!(matches!(
        authorize_model_call(
            &s.fixture.pool,
            r.fence,
            "gpt-4.1",
            CallCreditEstimate {
                input_tokens: 1,
                output_tokens: 1,
                search_microusd: 0
            }
        )
        .await?,
        ModelCall::CancelRequested
    ));
    Ok(())
}

#[tokio::test]
async fn retrying_answer_during_second_park_preserves_both_questions() -> TestResult {
    let mut s = Scenario::new(agent()).await?;
    s.tick().await?;
    let first = s.claim().await?;
    let input = ask(&s, &first).await?;
    let receipt = reply(&s, &first, input).await?;
    let next = s.claim().await?;
    let pool = &s.fixture.pool;
    assert!(
        patina_store::mcp_tasks::take_resume(pool, next.fence)
            .await?
            .is_some()
    );
    let mut barrier = pool.begin().await?;
    query("LOCK TABLE run_step IN SHARE MODE")
        .execute(&mut *barrier)
        .await?;
    let pid = query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *barrier)
        .await?;
    let race = async {
        let parking = blocked_by(pool, pid).await?;
        let release = async {
            blocked_by(pool, parking).await?;
            barrier.commit().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let (retry, released) = tokio::join!(reply(&s, &first, input), release);
        released?;
        retry
    };
    let (second, retry) = tokio::join!(ask(&s, &next), race);
    assert_eq!(retry?, receipt);
    assert_ne!(input, second?);
    Ok(())
}
