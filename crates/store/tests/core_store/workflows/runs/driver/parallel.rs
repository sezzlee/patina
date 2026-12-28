use super::*;

async fn parallel(map: bool) -> TestResult<Scenario> {
    let (fixture, request) = setup().await?;
    query("UPDATE application SET max_active_workflow_runs=8,max_active_runs=8,max_active_runs_per_tenant=8 WHERE id=$1")
        .bind(fixture.id.0).execute(&fixture.pool).await?;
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
    let mut s = parallel(false).await?;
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
    let mut s = parallel(true).await?;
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
async fn cancel_drains_every_sibling_and_preserves_the_triggering_failure() -> TestResult {
    for user_cancel in [true, false] {
        let mut s = parallel(false).await?;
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
    let mut s = Scenario::configured(root, 4).await?;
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
        // The driver takes a batch time, but spawn checks retry_at against the database clock.
        let due:DateTime<Utc>=query_scalar("SELECT retry_at FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2 AND status='pending'")
.bind(s.fixture.id.0).bind(s.id.0).fetch_one(&s.fixture.pool).await?;
        assert_eq!(due, s.now);
        query("UPDATE workflow_invocation SET retry_at=clock_timestamp() WHERE application_id=$1 AND workflow_id=$2 AND status='pending'").bind(s.fixture.id.0).bind(s.id.0).execute(&s.fixture.pool).await?;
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
async fn pre_run_revocation_cancels_the_workflow_before_its_handler() -> TestResult {
    let mut root = agent();
    root["catch"] = json!([{"codes":["invocation_failed"],"then":{
        "kind":"value","id":"fallback","value":{"kind":"failure","path":["code"]}}}]);
    let mut s = Scenario::new(root).await?;
    query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
        .bind(s.fixture.id.0)
        .bind(&s.fixture.profile.0)
        .execute(&s.fixture.pool)
        .await?;
    s.tick().await?;
    assert!(matches!(
        s.terminal(0).await?.status,
        WorkflowStatus::Cancelled {}
    ));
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
async fn overlapping_questions_preserve_the_absolute_workflow_deadline() -> TestResult {
    let mut s = parallel(false).await?;
    s.tick().await?;
    let first = s.claim().await?;
    let second = s.claim().await?;
    let original = s.snapshot().await?.deadline_at.parse::<DateTime<Utc>>()?;
    let a = ask(&s, &first).await?;
    let b = ask(&s, &second).await?;
    tokio::time::sleep(Duration::from_millis(80)).await;
    reply(&s, &first, a).await?;
    let intermediate = s.snapshot().await?.deadline_at.parse::<DateTime<Utc>>()?;
    assert_eq!(intermediate, original);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        s.snapshot().await?.deadline_at.parse::<DateTime<Utc>>()?,
        intermediate
    );
    reply(&s, &second, b).await?;
    let extended = s.snapshot().await?.deadline_at.parse::<DateTime<Utc>>()?;
    assert_eq!(extended, original);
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
    let mut s = Scenario::new(agent()).await?;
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
    assert_eq!(extended, original);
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
async fn sdk_cancellation_blocks_authorization_before_the_driver_ticks() -> TestResult {
    use patina_store::{
        costs::Purpose,
        ledger::{Outcome, provider::authorize},
        test_support::provider::{pending, request},
    };
    let mut s = Scenario::new(agent()).await?;
    s.tick().await?;
    let r = s.claim().await?;
    let mut input = request(r.fence, 1);
    input.generation = Purpose::WorkflowStep.generation(r.fence, 1, "");
    let decision = pending(&s.fixture.pool, r.fence, input).await?;
    patina_store::workflows::cancel_workflow(&s.fixture.pool, s.fixture.scope("tenant"), s.id)
        .await?
        .ok_or("missing")?;
    assert!(matches!(
        authorize(&s.fixture.pool, &decision).await?,
        Outcome::Stopped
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

async fn blocked_by(pool: &sqlx::PgPool, pid: i32) -> TestResult<i32> {
    Ok(tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiter = query_scalar(
                "SELECT pid FROM pg_stat_activity
                 WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid))",
            )
            .bind(pid)
            .fetch_optional(pool)
            .await?;
            if let Some(waiter) = waiter {
                return Ok::<_, sqlx::Error>(waiter);
            }
            tokio::task::yield_now().await;
        }
    })
    .await??)
}
