use super::*;
use patina_store::{
    costs::{CallCreditEstimate, ModelCall, authorize_model_call},
    execution::{Finished, finish_run},
    runs::cancel_run_in_transaction,
};
use uuid::Uuid;

#[tokio::test]
async fn team_worker_file_read_releases_admission_before_storage() -> TestResult {
    let (f, team) = setup(2, 10, false).await?;
    let lead = f.claim().await?;
    let source = team.members[1].session_id;
    sqlx::query(
        "INSERT INTO session_file(application_id,session_id,path,object_key,size,sha256,origin)
        VALUES ($1,$2,'report',$3,1,sha256('a'::bytea),'application')",
    )
    .bind(f.app.0)
    .bind(source.0)
    .bind(Uuid::now_v7().to_string())
    .execute(&f.pool)
    .await?;
    let id = teams::publish(
        &f.pool,
        f.scope(),
        team.id,
        &serde_json::from_value(json!({"sessionId":source,"path":"report"}))?,
    )
    .await?
    .ok_or("share failed")?;
    let Reply::File(file) = teams::command(
        &f.pool,
        lead.fence,
        "open",
        &json!({"action":"open","id":id}),
    )
    .await?
    else {
        return Err("missing file".into());
    };
    let lock = sqlx::query("SELECT FROM application WHERE id=$1 FOR NO KEY UPDATE NOWAIT")
        .bind(f.app.0)
        .execute(&f.pool)
        .await;
    lock?;
    assert!(file.current(&f.pool).await?);
    teams::revoke(&f.pool, f.scope(), team.id, lead.session_id).await?;
    assert!(!file.current(&f.pool).await?);
    Ok(())
}

async fn zero_call(cancel: bool) -> TestResult {
    let (f, _) = configured(2, 2, false, true, true).await?;
    let lead = f.claim().await?;
    run_script(
        &f,
        &lead,
        vec![
            turn(&[("assign", "team", assign("a"))]),
            Message::assistant().with_text("sent"),
        ],
    )
    .await;
    let child = f.claim().await?;
    if cancel {
        request_run_cancel(&f.pool, f.scope(), child.fence.run_id).await?;
        finish_run(&f.pool, child.fence, Finished::Cancelled).await?;
    } else {
        assert!(run_script(&f, &child, vec![]).await.is_empty());
    }
    tick(&f).await?;
    sqlx::query("UPDATE credit_reservation SET review_at=now()-interval '1 hour' WHERE application_id=$1 AND status='pending'")
        .bind(f.app.0).execute(&f.pool).await?;
    sqlx::query("SELECT expire_credit_reviews(100)")
        .execute(&f.pool)
        .await?;
    let balance: (i64, i64) = sqlx::query_as(
        "SELECT held,committed FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant'",
    )
    .bind(f.app.0)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(balance, (0, 24), "only the two lead calls should be billed");
    Ok(())
}

#[tokio::test]
async fn team_cancelled_unstarted_member_refunds_hold() -> TestResult {
    zero_call(true).await
}

#[tokio::test]
async fn team_refused_unstarted_member_refunds_hold() -> TestResult {
    zero_call(false).await
}

#[tokio::test]
async fn team_unfunded_wake_preserves_question_for_next_paid_turn() -> TestResult {
    let (f, team) = setup(1, 2, true).await?;
    let lead = f.claim().await?;
    run_script(
        &f,
        &lead,
        vec![
            turn(&[("send", "team", send("a", "deferred-question"))]),
            Message::assistant().with_text("done"),
        ],
    )
    .await;
    let a = f.claim().await?;
    assert!(run_script(&f, &a, vec![]).await.is_empty());
    assert!(matches!(
        f.submit(team.members[1].session_id, 60000).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let next = finish(&f, &f.claim().await?, "answered").await?;
    assert_eq!(
        format!("{:?}", next[0].messages)
            .matches("deferred-question")
            .count(),
        1
    );
    assert!(
        !f.events(a.fence.run_id)
            .await?
            .iter()
            .any(|(_, kind, _)| kind == "message.applied")
    );
    Ok(())
}

#[tokio::test]
async fn team_old_api_insert_requires_ownership_even_before_revocation() -> TestResult {
    let (f, team) = setup(2, 10, false).await?;
    let revoked = team.members[2].session_id;
    teams::revoke(&f.pool, f.scope(), team.id, revoked).await?;
    let mut accepted = Vec::new();
    for m in &team.members[1..] {
        // Previous API insert shape, without the team job, turn or reservations.
        let insert=sqlx::query("INSERT INTO run (application_id, session_id, idempotency_key, request_digest,input,
            deadline_ms,max_output_tokens,weight,last_event_seq,id,long_run_control,input_wait_ms,snapshot_id,execution_digest)
            SELECT s.application_id,s.id,$3,r.request_digest,r.input,r.deadline_ms,r.max_output_tokens,1,1,$4,true,
              r.input_wait_ms,s.snapshot_id,sha256('patina/run-execution/v1'::bytea || uuid_send(s.snapshot_id) || r.request_digest)
            FROM session s JOIN run r ON r.application_id=s.application_id AND r.session_id=$5
            WHERE (s.application_id,s.id)=($1,$2)")
            .bind(f.app.0).bind(m.session_id.0).bind(format!("legacy-{}",m.name)).bind(Uuid::now_v7()).bind(team.members[0].session_id.0)
            .execute(&f.pool).await;
        match insert {
            Ok(row) => {
                assert_eq!(row.rows_affected(), 1);
                accepted.push(&m.name);
            }
            Err(sqlx::Error::Database(e)) if e.is_check_violation() => (),
            Err(e) => return Err(e.into()),
        }
    }
    assert!(accepted.is_empty(), "old admission accepted {accepted:?}");
    Ok(())
}

#[tokio::test]
async fn team_revoked_sealed_result_is_withdrawn_before_consumption() -> TestResult {
    let (f, team) = setup(2, 10, false).await?;
    let lead = f.claim().await?;
    run_script(
        &f,
        &lead,
        vec![turn(&[
            ("one", "team", assign("a")),
            ("two", "team", assign("b")),
            ("wait", "team", json!({"action":"wait"})),
        ])],
    )
    .await;
    let a = f.claim().await?;
    finish(&f, &a, "withdrawn-result").await?;
    finish(&f, &f.claim().await?, "retained-result").await?;
    tick(&f).await?;
    assert_eq!(f.snapshot(lead.fence.run_id).await?.status, "queued");
    teams::revoke(&f.pool, f.scope(), team.id, a.session_id).await?;
    let requests = finish(&f, &f.claim().await?, "done").await?;
    let prompt = format!("{:?}", requests[0].messages);
    assert!(!prompt.contains("withdrawn-result"));
    assert!(
        prompt.contains("retained-result")
            && prompt.contains("revoked")
            && prompt.contains(&a.fence.run_id.0.to_string())
    );
    Ok(())
}

pub(super) fn estimate(tokens: i64) -> CallCreditEstimate {
    CallCreditEstimate {
        input_tokens: tokens,
        output_tokens: 1,
        search_microusd: 0,
    }
}

#[tokio::test]
async fn team_new_metering_cannot_charge_outside_root() -> TestResult {
    let (f, team) = configured(2, 10, false, false, true).await?;
    let lead = f.claim().await?;
    assert!(matches!(
        authorize_model_call(&f.pool, lead.fence, "scripted", estimate(5)).await?,
        ModelCall::Started(_)
    ));
    sqlx::query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
             VALUES ($1,'tenant',1,200000,100000,1,1,0,false)").bind(f.app.0).execute(&f.pool).await?;
    let result = authorize_model_call(
        &f.pool,
        lead.fence,
        "scripted",
        estimate(team.limits.credits + 1),
    )
    .await?;
    assert!(matches!(result, ModelCall::CreditExhausted(_)));
    Ok(())
}

#[tokio::test]
async fn team_share_recovery_returns_original_receipt() -> TestResult {
    let (f, team) = setup(2, 10, false).await?;
    let lead = f.claim().await?;
    let share = json!({"action":"share","text":"one finding"});
    let Reply::Data(id) = teams::command(&f.pool, lead.fence, "publish", &share).await? else {
        return Err("publish failed".into());
    };
    release_for_recovery(&f.pool, lead.fence).await?;
    recover_expired_runs(&f.pool, Some(f.app)).await?;
    let retry = f.claim().await?;
    let Reply::Data(replayed) = teams::command(&f.pool, retry.fence, "publish", &share).await?
    else {
        return Err("retry failed".into());
    };
    assert_eq!(id, replayed);
    assert!(matches!(
        teams::command(
            &f.pool,
            retry.fence,
            "publish",
            &json!({"action":"share","text":"different"})
        )
        .await?,
        Reply::Refused(_)
    ));
    assert_eq!(
        teams::get(&f.pool, f.scope(), team.id)
            .await?
            .ok_or("team")?
            .shares
            .len(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn team_list_keeps_roster_with_maximum_findings() -> TestResult {
    let (f, team) = setup(2, 10, false).await?;
    let lead = f.claim().await?;
    let mut ids = Vec::new();
    for i in 0..6 {
        let share = json!({"action":"share","text":"x".repeat(8192)});
        let Reply::Data(id) =
            teams::command(&f.pool, lead.fence, &format!("pub-{i}"), &share).await?
        else {
            return Err("share".into());
        };
        ids.push(id["id"].as_str().ok_or("id")?.to_owned());
    }
    let Reply::Data(first) =
        teams::command(&f.pool, lead.fence, "first", &json!({"action":"list"})).await?
    else {
        return Err("no first page".into());
    };
    let Reply::Data(second) = teams::command(
        &f.pool,
        lead.fence,
        "second",
        &json!({"action":"list","page":first["nextPage"]}),
    )
    .await?
    else {
        return Err("no second page".into());
    };
    assert_eq!(second["shares"][0]["id"], ids[1]);
    assert_eq!(second["shares"][1]["id"], ids[0]);
    assert!(second.get("nextPage").is_none());
    assert!(serde_json::to_vec(&second)?.len() <= 16 * 1024);
    let transcript = run_script(
        &f,
        &lead,
        vec![
            turn(&[("discover", "team", json!({"action":"list"}))]),
            Message::assistant().with_text("done"),
        ],
    )
    .await;
    let reply = format!("{:?}", transcript[1].messages.last());
    assert!(reply.contains(&team.members[1].session_id.0.to_string()));
    assert!(ids[2..].iter().all(|id| reply.contains(id)));
    assert!(!reply.contains(&ids[1]) && reply.contains("nextPage"));
    Ok(())
}

// Wait for a blocked transition, not an arbitrary scheduling delay. Only
// follow the lock chain rooted at this test's cancellation transaction.
pub(super) async fn blocked_by(f: &Fixture, blocker: i32) -> TestResult<i32> {
    Ok(tokio::time::timeout(Duration::from_secs(5),async{
        loop {
            if let Some(pid)=sqlx::query_scalar::<_,i32>(
                "SELECT pid FROM pg_locks WHERE NOT granted AND $1=ANY(pg_blocking_pids(pid)) LIMIT 1")
                .bind(blocker).fetch_optional(&f.pool).await? {return Ok::<_,sqlx::Error>(pid);}
            tokio::task::yield_now().await;
        }
    }).await??)
}

#[tokio::test]
async fn team_cancel_pause_and_authorize_have_no_lock_cycle() -> TestResult {
    let (f, _) = configured(2, 10, false, false, true).await?;
    let lead = f.claim().await?;
    run_script(
        &f,
        &lead,
        vec![turn(&[
            ("one", "team", assign("a")),
            ("two", "team", assign("b")),
            ("wait", "team", json!({"action":"wait"})),
        ])],
    )
    .await;
    let w1 = f.registration(true).await?;
    let w2 = f.registration(true).await?;
    let a = claim_run(&f.pool, &w1, Some(f.app), 60000, 60000)
        .await?
        .ok_or("first")?;
    let b = claim_run(&f.pool, &w2, Some(f.app), 60000, 60000)
        .await?
        .ok_or("second")?;
    let mut cancel = f.pool.begin().await?;
    let pid=sqlx::query_scalar("SELECT pg_backend_pid() FROM run WHERE application_id=$1 AND id=$2 AND status='waiting_mcp_task' FOR NO KEY UPDATE")
        .bind(f.app.0).bind(lead.fence.run_id.0).fetch_one(&mut *cancel).await?;
    // Exercise the actual pause trigger with the same run update as input parking.
    let pause=sqlx::query("UPDATE run SET paused_budget=execution_deadline_at-clock_timestamp(),execution_deadline_at=NULL
        WHERE application_id=$1 AND id=$2 AND fence=$3 AND status='running'")
        .bind(f.app.0).bind(a.fence.run_id.0).bind(a.fence.fence).execute(&f.pool);
    let race = async {
        let waiting = blocked_by(&f, pid).await?;
        let auth = authorize_model_call(&f.pool, b.fence, "second", estimate(1));
        tokio::pin!(auth);
        let early = tokio::select! {
            result=&mut auth=>Some(result?),
            blocker=blocked_by(&f,waiting)=>{blocker?;None},
        };
        let cancellation = async {
            cancel_run_in_transaction(&mut cancel, f.app, lead.fence.run_id).await?;
            cancel.commit().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let remaining = async {
            if early.is_none() {
                auth.await?;
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let (cancelled, authorized) = tokio::join!(cancellation, remaining);
        cancelled?;
        authorized?;
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (paused, cancelled) =
        tokio::time::timeout(Duration::from_secs(12), async { tokio::join!(pause, race) }).await?;
    assert_eq!(paused?.rows_affected(), 1);
    cancelled?;
    tick(&f).await?;
    assert_eq!(f.snapshot(lead.fence.run_id).await?.status, "cancelled");
    for child in [a, b] {
        assert!(patina_store::execution::run_has_cancel_request(&f.pool, child.fence).await?);
    }
    Ok(())
}

#[tokio::test]
async fn revocation_during_result_staging_does_not_deadlock() -> TestResult {
    use patina_store::run_results::{self, StageResult};
    let (f, team) = setup(2, 10, false).await?;
    let lead = f.claim().await?;
    assert!(matches!(
        teams::command(&f.pool, lead.fence, "one", &assign("a")).await?,
        Reply::Data(_)
    ));
    let a = f.claim().await?;
    let mut barrier = f.pool.begin().await?;
    sqlx::query("LOCK TABLE session IN SHARE MODE")
        .execute(&mut *barrier)
        .await?;
    let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *barrier)
        .await?;
    let race = async {
        let staging = blocked_by(&f, pid).await?;
        let release = async {
            blocked_by(&f, staging).await?;
            barrier.commit().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let (revoked, unlocked) = tokio::join!(
            teams::revoke(&f.pool, f.scope(), team.id, a.session_id),
            release
        );
        unlocked?;
        assert!(revoked?);
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (staged, revoked) = tokio::join!(
        run_results::stage(&f.pool, a.fence, a.session_id, "result", 1, &[1; 32]),
        race
    );
    revoked?;
    assert!(matches!(staged?, StageResult::Staged(_)));
    assert_eq!(
        run_results::publish(&f.pool, a.fence, a.session_id, "result").await?,
        run_results::PublishResult::Unavailable
    );
    Ok(())
}

#[tokio::test]
async fn deleted_member_returns_one_withdrawn_result_to_wait_any() -> TestResult {
    use patina_store::{
        retention::delete_pending_session_batch,
        sessions::{RequestSessionDeletionOutcome, request_session_deletion},
    };
    let (f, _) = setup(3, 12, false).await?;
    let lead = f.claim().await?;
    let wait = json!({"action":"wait","mode":"any"});
    run_script(
        &f,
        &lead,
        vec![turn(&[
            ("one", "team", assign("a")),
            ("two", "team", assign("b")),
            ("wait", "team", wait.clone()),
        ])],
    )
    .await;
    let a = f.claim().await?;
    let b = f.claim().await?;
    finish(&f, &a, "withdrawn-text").await?;
    assert_eq!(
        request_session_deletion(&f.pool, f.scope(), a.session_id).await?,
        RequestSessionDeletionOutcome::Accepted
    );
    while delete_pending_session_batch(&f.pool, Some(f.app), 100, 100).await? {}
    assert_eq!(
        patina_store::sessions::find_session_deletion_receipt(&f.pool, f.scope(), a.session_id)
            .await?,
        Some(patina_contracts::v1::SessionDeletionState::Removed)
    );
    tick(&f).await?;
    let requests = run_script(
        &f,
        &f.claim().await?,
        vec![turn(&[("again", "team", wait)])],
    )
    .await;
    let response = format!("{:?}", requests[0].messages.last());
    assert!(
        response.contains("revoked")
            && response.contains(&a.fence.run_id.0.to_string())
            && !response.contains("withdrawn-text")
    );
    let stored: Value = sqlx::query_scalar(
        "SELECT outcome FROM team_turn WHERE application_id=$1 AND run_id=$2 AND collected",
    )
    .bind(f.app.0)
    .bind(a.fence.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(
        stored,
        json!({"status":"revoked","runId":a.fence.run_id,"member":"a"})
    );
    tick(&f).await?;
    assert_eq!(
        f.snapshot(lead.fence.run_id).await?.status,
        "waiting_mcp_task"
    );
    finish(&f, &b, "remaining-result").await?;
    tick(&f).await?;
    let done = finish(&f, &f.claim().await?, "done").await?;
    let answer = format!("{:?}", done[0].messages.last());
    assert!(answer.contains("remaining-result") && !answer.contains("revoked"));
    Ok(())
}

#[tokio::test]
async fn team_serial_members_can_use_the_full_unspent_root() -> TestResult {
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::costs::finish_model_call;
    let (f, team) = configured(1, 3, false, true, true).await?;
    let lead = f.claim().await?;
    // The fixture charges 12 for the lead, leaving two equal speculative shares.
    sqlx::query("UPDATE credit_allocation SET max_attempt_charge=24994 WHERE application_id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    // Replaying both keys in one response must not consume any new slots.
    for (key, member) in [("one", "a"), ("two", "b")] {
        assert!(matches!(
            teams::command(&f.pool, lead.fence, key, &assign(member)).await?,
            Reply::Data(_)
        ));
    }
    run_script(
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
    for (member, charge) in [(1, 30000), (2, 15000)] {
        let run = f.claim().await?;
        assert_eq!(run.session_id, team.members[member].session_id);
        let ModelCall::Started(call) =
            authorize_model_call(&f.pool, run.fence, "scripted", estimate(charge - 1)).await?
        else {
            return Err("affordable team request denied".into());
        };
        finish_model_call(
            &f.pool,
            call,
            &ModelCallUsage {
                input_tokens: Some(charge - 1),
                output_tokens: Some(1),
                ..Default::default()
            },
        )
        .await?;
        finish_run(
            &f.pool,
            run.fence,
            Finished::Succeeded(RunResult::Text {
                text: "answer".into(),
                citations: vec![],
            }),
        )
        .await?;
    }
    let budget:(i64,i64,i32)=sqlx::query_as("SELECT held,committed,turns_left FROM credit_budget JOIN team_job USING(application_id) WHERE application_id=$1")
        .bind(f.app.0).fetch_one(&f.pool).await?;
    assert_eq!(budget, (4988, 45012, 0));
    Ok(())
}
