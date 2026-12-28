use super::*;

async fn parked_question(f: &Fixture, expiry: bool) -> TestResult<(RunId, ClaimedRun, Uuid)> {
    use patina_store::{
        mcp_tasks::{Destination, Parked, park_call},
        sessions::create_agent_session,
        workflows::workflow_targets,
    };
    let agent = json!({"formatVersion":1,"profile":{"id":f.profile,"revision":1}});
    let workflow = json!({"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
        "root":{"kind":"agent","id":"read","agent":{"type":"inline","definition":agent},"prompt":["Read"]}}});
    let selector = serde_json::from_value(json!({"type":"inline","definition":{
        "formatVersion":1,"profile":agent["profile"],"tools":{"workflows":[workflow]}}}))?;
    let CreateSessionOutcome::Created(session) =
        create_agent_session(&f.pool, f.scope(), &selector, None).await?
    else {
        return Err("session refused".into());
    };
    allow_workflow_calls(f, session.id.0).await?;
    f.submit(session.id, 60000).await?;
    let parent = f.claim().await?.fence;
    let (snapshot, targets) = workflow_targets(&f.pool, parent)
        .await?
        .ok_or("missing targets")?;
    assert_eq!(
        park_call(
            &f.pool,
            parent,
            Uuid::now_v7(),
            "checkpoint",
            Destination::Workflow {
                snapshot,
                index: 0,
                digest: targets[0]["digest"].as_str().ok_or("missing digest")?,
                input: &Value::Null
            }
        )
        .await?,
        Parked::Parked
    );
    tick(f, 1).await?;
    let child = f.claim().await?;
    if expiry {
        query("UPDATE run SET input_wait_ms=1 WHERE application_id=$1 AND id=$2")
            .bind(f.app.0)
            .bind(child.fence.run_id.0)
            .execute(&f.pool)
            .await?;
    }
    let id = park_agent_question(f, &child).await?;
    Ok((parent.run_id, child, id))
}

#[tokio::test]
async fn parent_cancel_races_final_child_answer_and_expiry_without_deadlock() -> TestResult {
    use patina_contracts::v1::{AnswerRunInputRequest, QuestionAnswer};
    use patina_store::{
        run_inputs::{self, Decided},
        runs::cancel_run_in_transaction,
    };

    let f = Fixture::new(None).await?;
    query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    query("UPDATE application SET max_active_runs_per_tenant=3,max_active_workflow_runs=3 WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    for expiry in [false, true].into_iter().cycle().take(20) {
        let (parent, child, input) = parked_question(&f, expiry).await?;
        let run = child.fence.run_id;
        let workflow = child.workflow_id.ok_or("missing child")?;
        let mut tx = f.pool.begin().await?;
        query("SELECT id FROM execution_root WHERE application_id=$1 AND id=$2 FOR NO KEY UPDATE")
            .bind(f.app.0)
            .bind(parent.0)
            .execute(&mut *tx)
            .await?;
        if expiry {
            query(
                "SELECT pg_sleep(greatest(0,extract(epoch FROM expires_at-clock_timestamp())))
                   FROM run_input WHERE application_id=$1 AND run_id=$2 AND id=$3",
            )
            .bind(f.app.0)
            .bind(run.0)
            .bind(input)
            .execute(&mut *tx)
            .await?;
        }
        let cancel = async {
            while !query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM pg_locks WHERE transactionid=pg_current_xact_id()::xid AND NOT granted)")
                .fetch_one(&mut *tx).await? {}
            cancel_run_in_transaction(&mut tx, f.app, parent).await?;
            tx.commit().await?;
            Ok::<_, Box<dyn Error>>(())
        };
        let resolve = async {
            if expiry {
                run_inputs::expire(&f.pool, Some(f.app)).await?;
            } else {
                let answer = AnswerRunInputRequest::Answer {
                    value: QuestionAnswer::Single("here".into()),
                };
                assert!(matches!(
                    run_inputs::answer(&f.pool, f.scope(), run, input, &answer).await?,
                    Decided::Recorded(_) | Decided::Closed
                ));
            }
            Ok::<_, Box<dyn Error>>(())
        };
        timeout(Duration::from_secs(5), async {
            tokio::try_join!(cancel, resolve)
        })
        .await??;
        assert_eq!(f.snapshot(parent).await?.status, "cancelled");
        let worker = f.registration(true).await?;
        assert!(
            claim_run(&f.pool, &worker, Some(f.app), LEASE, QUEUE)
                .await?
                .is_none()
        );
        patina_store::ledger::drain(&f.pool, f.scope(), parent.0).await?;
        tick(&f, 3).await?;
        assert_eq!(f.snapshot(run).await?.status, "cancelled");
        assert!(matches!(
            get_workflow(&f.pool, f.scope(), workflow)
                .await?
                .ok_or("missing workflow")?
                .status,
            WorkflowStatus::Cancelled {}
        ));
        assert!(query_scalar::<_,bool>("SELECT c.state='abandoned' AND i.state <> 'open' AND w.paused_budget IS NULL
                   AND p.paused_budget IS NULL AND NOT workflow_cancel_pending(w.application_id,w.id)
            FROM workflow_call c JOIN run p ON (p.application_id,p.id)=(c.application_id,c.parent_run_id)
            JOIN workflow w ON (w.application_id,w.id)=(c.application_id,c.child_workflow_id)
            JOIN run_input i ON i.application_id=c.application_id AND i.run_id=$3 AND i.id=$4
            WHERE c.application_id=$1 AND c.parent_run_id=$2")
            .bind(f.app.0).bind(parent.0).bind(run.0).bind(input).fetch_one(&f.pool).await?);
    }
    Ok(())
}

#[tokio::test]
async fn direct_gateway_step_stops_when_caller_loses_profile_or_approval_forwarding() -> TestResult
{
    for revoke in [
        "DELETE FROM application_profile WHERE application_id=$1",
        "UPDATE application SET allow_approval_forwarding=false WHERE id=$1",
    ] {
        let (f, calls, server, workflow) = direct_fixture(Effect::Write, "saved").await?;
        let (parent, _) = park_gateway_workflow(&f, &server, workflow, 60).await?;
        tick(&f, 1).await?;
        let child = f.claim().await?;
        let deadline = async || {
            let mut tx = f.pool.begin().await?;
            patina_store::ledger::deadline(
                &mut tx,
                f.scope(),
                parent.fence.run_id.0,
                child.fence.run_id.0,
            )
            .await
        };
        assert!(matches!(
            deadline().await?,
            patina_store::ledger::Outcome::Applied(_)
        ));
        query(revoke).bind(f.app.0).execute(&f.pool).await?;
        assert_eq!(deadline().await?, patina_store::ledger::Outcome::Stopped);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[tokio::test]
async fn cancel_during_gateway_initialization_prevents_approved_write() -> TestResult {
    let mut sent = vec![];
    for mode in ["intent", "transferred", "sdk", "run"] {
        let gate = Arc::new(tool_calls::WorkflowGate::default());
        let (f, calls, server, workflow) =
            scripted_fixture(Effect::Write, "saved", Some(gate.clone()), None).await?;
        let (parent, _) = park_gateway_workflow(&f, &server, workflow, 60).await?;
        tick(&f, 1).await?;
        let child = f.claim().await?;
        dispatch_direct(&f, &child).await?;
        tool_calls::answer_write(
            &f,
            child.fence.run_id,
            patina_contracts::v1::AnswerRunInputRequest::Approve,
        )
        .await?;
        let approved = f.claim().await?;
        let gateways = crate::gateway::Gateways::default();
        let gateway = gateways
            .prepare(
                &f.pool,
                approved.fence,
                tokio::time::Instant::now() + Duration::from_secs(30),
            )
            .await
            .map_err(|_| "gateway preparation failed")?
            .ok_or("gateway not prepared")?;
        gate.armed.store(true, Ordering::SeqCst);
        let cancel = async {
            gate.entered.notified().await;
            match mode {
                "sdk" => {
                    patina_store::workflows::cancel_workflow(
                        &f.pool,
                        f.scope(),
                        child.workflow_id.ok_or("workflow")?,
                    )
                    .await?
                    .ok_or("cancel")?;
                }
                "run" => {
                    let mut tx = f.pool.begin().await?;
                    patina_store::runs::cancel_run_in_transaction(
                        &mut tx,
                        f.app,
                        child.fence.run_id,
                    )
                    .await?;
                    tx.commit().await?;
                }
                _ => {
                    request_run_cancel(&f.pool, f.scope(), parent.fence.run_id).await?;
                    if mode == "transferred" {
                        let mut lock = f.pool.begin().await?;
                        query("SELECT id FROM run WHERE application_id=$1 AND id=$2 FOR NO KEY UPDATE")
                            .bind(f.app.0).bind(child.fence.run_id.0).execute(&mut *lock).await?;
                        tick(&f, 3).await?;
                        lock.commit().await?;
                    }
                }
            }
            gate.release.notify_one();
            Ok::<_, Box<dyn Error>>(())
        };
        timeout(Duration::from_secs(8), async {
            tokio::try_join!(cancel, execute_prepared(&f, &approved, &gateway))
        })
        .await??;
        sent.push(calls.load(Ordering::SeqCst));
    }
    assert_eq!(sent, [0, 0, 0, 0]);
    Ok(())
}
