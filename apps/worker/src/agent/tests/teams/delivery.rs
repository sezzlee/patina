use super::{regressions::blocked_by, *};
use patina_store::{run_messages, run_steps};
use uuid::Uuid;

// Drop the worker future while it is waiting on the next transaction, leaving
// the preceding ledger write committed exactly as on process loss.
async fn interrupt(f: &Fixture, run: &ClaimedRun, after_tool: bool) -> TestResult {
    let mut lock = f.pool.begin().await?;
    let pid = sqlx::query_scalar(if after_tool {
        "SELECT pg_backend_pid() FROM application WHERE id=$1 FOR NO KEY UPDATE"
    } else {
        "SELECT pg_backend_pid() FROM team_job WHERE application_id=$1 FOR NO KEY UPDATE"
    })
    .bind(f.app.0)
    .fetch_one(&mut *lock)
    .await?;
    tokio::select! {
        result=blocked_by(f,pid)=>{result?;}
        _=run_script(f,run,vec![])=>return Err("unexpected completion".into())
    }
    lock.rollback().await?;
    let run_steps::LoadSteps::Active(steps) = run_steps::load(&f.pool, run.fence).await? else {
        return Err("lost claim".into());
    };
    if after_tool {
        assert!(
            steps
                .iter()
                .any(|s| s.kind == "tool_result"
                    && s.payload.to_string().contains("recorded-result"))
        );
    } else {
        assert!(steps.last().is_some_and(|s| matches!(
            s.kind.as_str(),
            "request_snapshot" | "model_request"
        ) && s.payload["phase"].is_null()));
    }
    Ok(())
}

#[tokio::test]
async fn saved_resume_survives_revocation() -> TestResult {
    recovered_wait("resume").await
}
#[tokio::test]
async fn recorded_tool_survives_revocation() -> TestResult {
    recovered_wait("tool").await
}
#[tokio::test]
async fn recorded_request_survives_revocation() -> TestResult {
    recovered_wait("request").await
}

async fn recovered_wait(boundary: &str) -> TestResult {
    let (f, team) = setup(2, 10, false).await?;
    let lead = f.claim().await?;
    let mut calls = vec![
        ("one", "team", assign("a")),
        ("two", "team", assign("b")),
        ("wait", "team", json!({"action":"wait"})),
    ];
    if boundary == "tool" {
        calls.push(("list", "team", json!({"action":"list"})));
    }
    run_script(&f, &lead, vec![turn(&calls)]).await;
    let a = f.claim().await?;
    finish(&f, &a, "recorded-result").await?;
    finish(&f, &f.claim().await?, "retained-result").await?;
    tick(&f).await?;
    let resumed = f.claim().await?;
    let original = if boundary == "resume" {
        let saved = patina_store::mcp_tasks::take_resume(&f.pool, resumed.fence)
            .await?
            .ok_or("no resume")?;
        assert!(saved.outcome.contains("recorded-result"));
        Some(saved.outcome)
    } else {
        interrupt(&f, &resumed, boundary == "tool").await?;
        None
    };
    release_for_recovery(&f.pool, resumed.fence).await?;
    recover_expired_runs(&f.pool, Some(f.app)).await?;
    teams::revoke(&f.pool, f.scope(), team.id, a.session_id).await?;
    let recovered = f.claim().await?;
    if let Some(original) = original {
        let saved = patina_store::mcp_tasks::take_resume(&f.pool, recovered.fence)
            .await?
            .ok_or("missing saved result")?;
        assert_eq!(*saved.outcome, *original);
    }
    let requests = finish(&f, &recovered, "done").await?;
    let prompt = format!("{:?}", requests[0].messages);
    assert!(prompt.contains("recorded-result"));
    assert!(prompt.contains("retained-result") && prompt.contains(&a.fence.run_id.0.to_string()));
    Ok(())
}

#[tokio::test]
async fn recorded_list_and_open_replay_verbatim_after_shares_are_removed() -> TestResult {
    use patina_object_store::ObjectStore as _;
    use sha2::{Digest, Sha256};
    // Legacy recovery retries an interrupted, unmetered provider dispatch.
    let (f, team) = setup(2, 10, false).await?;
    let lead = f.claim().await?;
    let source = team.members[1].session_id;
    let objects = std::sync::Arc::new(crate::tests::MemoryObjects::default());
    let data = bytes::Bytes::from_static(b"recorded file text");
    let upload = patina_store::session_files::prepare_session_file_upload(
        &f.pool,
        f.scope(),
        source,
        "report".to_owned().try_into()?,
        data.len(),
    )
    .await?
    .unwrap();
    objects.put(upload.object_key(), data.clone()).await?;
    upload.record(Sha256::digest(data).into()).await?.unwrap();
    let mut file = None;
    for share in [
        json!({"sessionId":source,"finding":"recorded finding"}),
        json!({"sessionId":source,"path":"report"}),
    ] {
        file = teams::publish(&f.pool, f.scope(), team.id, &serde_json::from_value(share)?).await?;
        assert!(file.is_some());
    }
    let open = json!({"action":"open","id":file});
    let calls = turn(&[
        ("list", "team", json!({"action":"list"})),
        ("open", "team", open.clone()),
    ]);
    let mut provider =
        RecordingProvider::new("openai", [(vec![calls], Some(usage_with_finish(None)))]);
    provider.pending = Some(tokio::sync::Notify::new());
    let worker = f.worker().with_object_store(Some(objects));
    tokio::select! {
        () = provider.pending.as_ref().unwrap().notified() => {}
        () = run_with_platform(&worker, &lead, None, &provider, false) => return Err("unexpected completion".into()),
    }
    let original = provider.recorded().pop().ok_or("missing request")?;
    let prompt = format!("{:?}", original.messages);
    assert!(prompt.contains("recorded finding") && prompt.contains("recorded file text"));
    release_for_recovery(&f.pool, lead.fence).await?;
    recover_expired_runs(&f.pool, Some(f.app)).await?;
    teams::revoke(&f.pool, f.scope(), team.id, source).await?;
    let recovered = f.claim().await?;
    assert!(matches!(
        teams::command(&f.pool, recovered.fence, "new", &open).await?,
        Reply::Refused(_)
    ));
    assert!(
        teams::get(&f.pool, f.scope(), team.id)
            .await?
            .unwrap()
            .shares
            .is_empty()
    );
    let replayed = finish(&f, &recovered, "done").await?;
    assert_eq!(replayed[0].wire, original.wire);
    Ok(())
}

#[tokio::test]
async fn revoke_skips_locked_session_already_marked_for_deletion() -> TestResult {
    use patina_store::sessions::{RequestSessionDeletionOutcome, request_session_deletion};
    let (f, team) = setup(2, 10, false).await?;
    let source = team.members[1].session_id;
    assert_eq!(
        request_session_deletion(&f.pool, f.scope(), source).await?,
        RequestSessionDeletionOutcome::Accepted
    );
    let mut lock = f.pool.begin().await?;
    sqlx::query("SELECT FROM session WHERE application_id=$1 AND id=$2 FOR UPDATE")
        .bind(f.app.0)
        .bind(source.0)
        .fetch_one(&mut *lock)
        .await?;
    assert!(
        tokio::time::timeout(
            Duration::from_secs(2),
            teams::revoke(&f.pool, f.scope(), team.id, source)
        )
        .await??
    );
    Ok(())
}

async fn inbox(f: &Fixture, lead: &ClaimedRun) -> TestResult<(ClaimedRun, ClaimedRun)> {
    for name in ["a", "b"] {
        assert!(matches!(
            teams::command(&f.pool, lead.fence, name, &assign(name)).await?,
            Reply::Data(_)
        ));
    }
    let a = f.claim().await?;
    let b = f.claim().await?;
    for (child, text) in [(&a, "first-question"), (&b, "kept-question")] {
        assert!(matches!(
            teams::command(&f.pool, child.fence, "send", &send("lead", text)).await?,
            Reply::Data(_)
        ));
    }
    Ok((a, b))
}

#[tokio::test]
async fn revoke_withdraws_only_unrecorded_mail_and_refuses_new_tasks() -> TestResult {
    let (f, team) = setup(3, 10, false).await?;
    let lead = f.claim().await?;
    let (a, _) = inbox(&f, &lead).await?;
    teams::revoke(&f.pool, f.scope(), team.id, a.session_id).await?;
    assert!(matches!(
        teams::command(&f.pool, lead.fence, "new", &assign("a")).await?,
        Reply::Refused("Member unavailable.")
    ));
    let requests = finish(&f, &lead, "done").await?;
    let prompt = format!("{:?}", requests[0].messages);
    assert!(!prompt.contains("first-question"));
    assert_eq!(prompt.matches("kept-question").count(), 1);
    Ok(())
}

#[tokio::test]
async fn withdrawn_only_question_spends_no_empty_wake() -> TestResult {
    let (f, team) = setup(3, 10, true).await?;
    let lead = f.claim().await?;
    teams::command(&f.pool, lead.fence, "task", &assign("a")).await?;
    let a = f.claim().await?;
    teams::command(&f.pool, a.fence, "wake", &send("b", "question")).await?;
    let b = f.claim().await?;
    teams::revoke(&f.pool, f.scope(), team.id, a.session_id).await?;
    assert!(
        run_script(&f, &b, vec![Message::assistant().with_text("empty")])
            .await
            .is_empty()
    );
    finish(&f, &lead, "still running").await?;
    Ok(())
}

#[tokio::test]
async fn continuation_keeps_the_question_that_reopened_the_turn() -> TestResult {
    let (f, team) = setup(2, 10, false).await?;
    let lead = f.claim().await?;
    teams::command(&f.pool, lead.fence, "task", &assign("a")).await?;
    let a = f.claim().await?;
    teams::command(&f.pool, a.fence, "ask", &send("lead", "continue-here")).await?;
    assert!(matches!(
        run_messages::close(&f.pool, lead.fence).await?,
        run_messages::CloseOutcome::Pending
    ));
    teams::revoke(&f.pool, f.scope(), team.id, a.session_id).await?;
    let requests = finish(&f, &lead, "continued").await?;
    assert!(format!("{:?}", requests[0].messages).contains("continue-here"));
    Ok(())
}

#[tokio::test]
async fn recorded_messages_survive_revocation_in_order_once() -> TestResult {
    let (f, team) = setup(3, 10, false).await?;
    let lead = f.claim().await?;
    let (a, b) = inbox(&f, &lead).await?;
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM run WHERE application_id=$1 AND execution_root_id=$2 AND execution_policy_version='root-ledger-v2'")
        .bind(f.app.0).bind(lead.fence.run_id.0).fetch_one(&f.pool).await?,3);
    assert!(matches!(
        run_messages::enqueue(
            &f.pool,
            f.scope(),
            lead.fence.run_id,
            "app",
            &patina_contracts::v1::SendRunMessageRequest {
                text: "app-message".into()
            }
        )
        .await?,
        run_messages::EnqueueOutcome::Accepted(_)
    ));
    interrupt(&f, &lead, false).await?;
    release_for_recovery(&f.pool, lead.fence).await?;
    recover_expired_runs(&f.pool, Some(f.app)).await?;
    teams::revoke(&f.pool, f.scope(), team.id, a.session_id).await?;
    let requests = finish(&f, &f.claim().await?, "done").await?;
    let prompt = format!("{:?}", requests[0].messages);
    assert_eq!(prompt.matches("first-question").count(), 1);
    assert!(prompt.find("first-question") < prompt.find("kept-question"));
    assert_eq!(prompt.matches("kept-question").count(), 1);
    assert_eq!(prompt.matches("app-message").count(), 1);
    assert!(prompt.find("kept-question") < prompt.find("app-message"));
    assert_eq!(
        f.events(lead.fence.run_id)
            .await?
            .iter()
            .filter(|(_, k, _)| k == "message.applied")
            .count(),
        3
    );
    tick(&f).await?;
    assert!(!patina_store::execution::run_has_cancel_request(&f.pool, b.fence).await?);
    finish(&f, &b, "still active").await?;
    Ok(())
}

#[tokio::test]
async fn metered_input_cancel_does_not_deadlock_sibling_authorization() -> TestResult {
    let (f, _) = setup(2, 10, false).await?;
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
    let b = f.claim().await?;
    let question = turn(&[(
        "ask",
        "ask_user",
        json!({"questions":[{"kind":"text","question":"Which city?"}]}),
    )]);
    let provider = RecordingProvider::new("openai", [(vec![question], None)]);
    run_with_platform(&f.worker(), &a, None, &provider, false).await;
    assert_eq!(f.snapshot(a.fence.run_id).await?.status, "waiting_mcp_task");
    let decision = sibling_decision(&f, &b).await?;
    let mut lock = f.pool.begin().await?;
    let pid=sqlx::query_scalar("SELECT pg_backend_pid() FROM execution_root WHERE application_id=$1 AND id=$2 FOR NO KEY UPDATE")
        .bind(f.app.0).bind(lead.fence.run_id.0).fetch_one(&mut *lock).await?;
    let race = async {
        let waiting = blocked_by(&f, pid).await?;
        let auth = patina_store::ledger::provider::authorize(&f.pool, &decision);
        tokio::pin!(auth);
        let early = tokio::select! {
            result=&mut auth=>Some(result?),
            blocked=blocked_by(&f,waiting)=>{blocked?;None}
        };
        lock.rollback().await?;
        assert!(matches!(
            match early {
                Some(result) => result,
                None => auth.await?,
            },
            patina_store::ledger::Outcome::Applied(_)
        ));
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (cancelled, authorized) =
        tokio::join!(request_run_cancel(&f.pool, f.scope(), a.fence.run_id), race);
    cancelled?;
    authorized?;
    assert_eq!(f.snapshot(a.fence.run_id).await?.status, "cancelled");
    Ok(())
}

#[tokio::test]
async fn dispatch_skips_team_without_capability() -> TestResult {
    let (f, _) = setup(2, 10, false).await?;
    let old = f.registration(true).await?;
    sqlx::query("UPDATE worker_registration SET adapters=adapters #- '{patina,teamVersion}' WHERE instance_id=$1")
        .bind(old.instance_id).execute(&f.pool).await?;
    let claimed = claim_run(&f.pool, &old, Some(f.app), 60000, 60000).await?;
    old.expire(&f.pool).await?;
    assert!(claimed.is_none());
    f.claim().await?;
    Ok(())
}

#[tokio::test]
async fn list_cursor_survives_withdrawal_and_publication() -> TestResult {
    for remove in [true, false] {
        let (f, team) = setup(2, 10, false).await?;
        let lead = f.claim().await?;
        let publish = async |index: usize| -> TestResult<Uuid> {
            let source = team.members[usize::from(index == 5)].session_id;
            teams::publish(
                &f.pool,
                f.scope(),
                team.id,
                &serde_json::from_value(
                    json!({"sessionId":source,"finding":format!("entry-{index}")}),
                )?,
            )
            .await?
            .ok_or("publish".into())
        };
        let mut ids = Vec::new();
        for i in 0..6 {
            ids.push(publish(i).await?);
        }
        let Reply::Data(first) =
            teams::command(&f.pool, lead.fence, "one", &json!({"action":"list"})).await?
        else {
            return Err("list".into());
        };
        assert_eq!(first["shares"][0]["id"], json!(ids[5]));
        if remove {
            teams::revoke(&f.pool, f.scope(), team.id, team.members[1].session_id).await?;
        } else {
            publish(6).await?;
        }
        let Reply::Data(second) = teams::command(
            &f.pool,
            lead.fence,
            "two",
            &json!({"action":"list","page":first["nextPage"]}),
        )
        .await?
        else {
            return Err("page".into());
        };
        let remaining: Vec<_> = second["shares"]
            .as_array()
            .ok_or("shares")?
            .iter()
            .map(|s| s["id"].clone())
            .collect();
        assert_eq!(remaining, [json!(ids[1]), json!(ids[0])]);
    }
    Ok(())
}

#[tokio::test]
async fn expired_during_authorization_preserves_inbox_and_last_turn() -> TestResult {
    use patina_store::{
        costs::Purpose,
        execution::{LeaseState, renew_lease},
        ledger::{
            Outcome,
            provider::{Checkpoint, Request, authorize, checkpoint},
        },
        run_steps::StepKind,
    };
    let (f, _) = setup(3, 1, false).await?;
    let lead = f.claim().await?;
    inbox(&f, &lead).await?;
    let pending = run_messages::pending(&f.pool, lead.fence).await?;
    assert_eq!(pending.len(), 2);
    assert!(matches!(
        run_messages::commit_request(
            &f.pool,
            lead.fence,
            StepKind::ModelRequest,
            &json!({}),
            1,
            &pending
        )
        .await?,
        run_messages::RequestCommit::Appended(run_steps::AppendStep::Committed)
    ));
    let request = Request {
        generation: Purpose::Main.generation(lead.fence, 1, ""),
        delegation: None,
        model: "scripted",
        subscription: false,
        recovery_input: Some(10),
        checkpoint: b"recorded request",
        context_remaining: Some(2000),
    };
    let Outcome::Applied(Checkpoint::Pending(decision)) =
        checkpoint(&f.pool, lead.fence, request).await?
    else {
        return Err("lead checkpoint refused".into());
    };
    assert!(matches!(
        renew_lease(&f.pool, lead.fence, 1500).await?,
        LeaseState::Active
    ));
    let mut hold = f.pool.begin().await?;
    let pid=sqlx::query_scalar("SELECT pg_backend_pid() FROM execution_root WHERE application_id=$1 AND id=$2 FOR NO KEY UPDATE")
        .bind(f.app.0).bind(lead.fence.run_id.0).fetch_one(&mut *hold).await?;
    let race = async {
        blocked_by(&f, pid).await?;
        sqlx::query("SELECT pg_sleep(greatest(0,extract(epoch FROM lease_expires_at-clock_timestamp()))) FROM run WHERE application_id=$1 AND id=$2")
            .bind(f.app.0).bind(lead.fence.run_id.0).execute(&mut *hold).await?;
        hold.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (auth, wait) = tokio::join!(authorize(&f.pool, &decision), race);
    wait?;
    assert!(matches!(auth?, Outcome::FenceLost));
    let left: i32 =
        sqlx::query_scalar("SELECT turns_left FROM team_job WHERE application_id=$1 AND id=$2")
            .bind(f.app.0)
            .bind(lead.fence.run_id.0)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(left, 1);
    assert!(
        !f.events(lead.fence.run_id)
            .await?
            .iter()
            .any(|(_, k, _)| k == "message.applied")
    );
    Ok(())
}
