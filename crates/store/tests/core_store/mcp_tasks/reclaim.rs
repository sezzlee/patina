use super::*;

async fn approved_write_task(f: &Fixture) -> TestResult<(RunFence, Uuid)> {
    use super::external_oauth::{park_write, writing_run};
    use patina_store::gateway::external_writes::{self, ExternalWrite};
    use patina_store::run_inputs::{Decided, answer};

    let (initial, server) = writing_run(f).await?;
    query("UPDATE mcp_server SET allow_writes=true WHERE application_id=$1 AND id=$2")
        .bind(f.id.0)
        .bind(server)
        .execute(&f.pool)
        .await?;
    let call = Uuid::now_v7();
    let write = ExternalWrite {
        server_id: server,
        tool_call_id: call,
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    let pending = park_write(f, initial, write).await?;
    assert!(matches!(
        answer(
            &f.pool,
            f.scope("mine"),
            initial.run_id,
            pending.input_id.ok_or("missing input")?,
            &patina_contracts::v1::AnswerRunInputRequest::Approve,
        )
        .await?,
        Decided::Recorded(_)
    ));
    let run = super::external_mcp::claim(f).await?;
    assert!(take_resume(&f.pool, run).await?.is_some());
    assert!(external_writes::authorize(&f.pool, run, write, pending).await?);
    assert_eq!(
        park(
            &f.pool,
            run,
            parking(server, call, Some(pending.operation_id))
        )
        .await?,
        Parked::Parked
    );
    Ok((run, call))
}

#[tokio::test]
async fn unresolved_task_survives_revocation_and_cancelled_reclaim() -> TestResult {
    use patina_store::execution::{recover_expired_runs, release_for_recovery};
    for revoked in [true, false] {
        let f = Fixture::new(4, None).await?;
        let (run, call) = approved_write_task(&f).await?;
        let claim = only_claim(&f, "a").await?;
        let outcome = r#"{"kind":"ended","message":"Task expired"}"#;
        record_poll(&f.pool, &claim, "a", Poll::Ready { outcome }).await?;
        let worker = WorkerRegistration {
            instance_id: Uuid::now_v7(),
            slots: 1,
            provider_key_id: None,
            subscriptions_resolved: false,
        };
        worker.heartbeat(&f.pool, 60_000).await?;
        let dispatch = || claim_run(&f.pool, &worker, Some(f.id), 60_000, 30_000);
        if revoked {
            query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
                .bind(f.id.0)
                .bind(&f.profile.0)
                .execute(&f.pool)
                .await?;
            assert!(dispatch().await?.is_none());
            assert_eq!(status(&f, run).await?, "queued");
            request_run_cancel(&f.pool, f.scope("mine"), run.run_id).await?;
        } else {
            let next = dispatch().await?.ok_or("missing reclaim")?;
            request_run_cancel(&f.pool, f.scope("mine"), run.run_id).await?;
            release_for_recovery(&f.pool, next.fence).await?;
            recover_expired_runs(&f.pool, Some(f.id)).await?;
        }
        assert_eq!(status(&f, run).await?, "needs_attention");
        let events: Vec<serde_json::Value> = query_scalar(
            "SELECT payload FROM run_event
             WHERE application_id=$1 AND run_id=$2 AND type='tool.completed'",
        )
        .bind(f.id.0)
        .bind(run.run_id.0)
        .fetch_all(&f.pool)
        .await?;
        assert_eq!(
            events,
            [serde_json::json!({"toolCallId":call,"outcome":"uncertain"})]
        );
        assert!(dispatch().await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn reclaim_skips_initial_queue_timeout_and_keeps_the_root_deadline() -> TestResult {
    use patina_store::execution::{expire_queued_runs, recover_expired_runs, release_for_recovery};
    let f = Fixture::new(4, None).await?;
    let input = serde_json::json!({"kind":"text","text":"continue"});
    let mut admission = f.admission(f.session("tenant").await?, "unbounded", &[7; 32], &input);
    admission.deadline_ms = None;
    assert!(matches!(
        patina_store::runs::accept_run(&f.pool, &admission).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let first = claimed(&f).await?;
    let first_ms = first.deadline_ms.ok_or("missing root deadline")?;
    assert!((1..=3_600_000).contains(&first_ms));
    release_for_recovery(&f.pool, first.fence).await?;
    recover_expired_runs(&f.pool, Some(f.id)).await?;
    query("UPDATE run SET created_at=now()-interval '1 day' WHERE application_id=$1 AND id=$2")
        .bind(f.id.0)
        .bind(first.fence.run_id.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(expire_queued_runs(&f.pool, Some(f.id), 30_000).await?, 0);
    let resumed = claimed(&f).await?;
    assert!(resumed.resumed);
    assert_eq!(resumed.fence.run_id, first.fence.run_id);
    let remaining = resumed.deadline_ms.ok_or("missing resumed deadline")?;
    assert!((1..=first_ms).contains(&remaining));
    Ok(())
}

#[tokio::test]
async fn task_without_ttl_keeps_the_root_poll_cutoff() -> TestResult {
    use patina_store::runs::{RequestedTools, accept_run_with_tools};
    let f = Fixture::new(4, None).await?;
    let server = server(&f, "tasks").await?;
    let input = serde_json::json!({});
    let mut admission = f.admission(f.session("tasks").await?, "task", &[5; 32], &input);
    admission.deadline_ms = None;
    let tools = RequestedTools {
        mcp_servers: &[selection(server, None)],
        ..RequestedTools::default()
    };
    assert!(matches!(
        accept_run_with_tools(&f.pool, &admission, tools).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let run = claimed(&f).await?.fence;
    assert_eq!(
        park(&f.pool, run, parking(server, Uuid::now_v7(), None)).await?,
        Parked::Parked
    );
    let first = only_claim(&f, "one").await?;
    let expected: chrono::DateTime<chrono::Utc> = query_scalar(
        "UPDATE run_mcp_task SET claim_until=now()-interval '1 second'
        WHERE application_id=$1 AND run_id=$2 RETURNING (SELECT execution_deadline_at FROM run WHERE application_id=$1 AND id=$2)",
    )
    .bind(f.id.0)
    .bind(run.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(first.poll_until, expected);
    assert_eq!(only_claim(&f, "two").await?.poll_until, expected);
    Ok(())
}

#[tokio::test]
async fn write_consent_and_remote_cleanup_remain_bound_to_the_operation() -> TestResult {
    use super::external_oauth::{park_write, writing_run_with_policy};
    use patina_store::{
        admin::applications::{UpdateApplication, update_application},
        gateway::external_writes::{self, ExternalWrite, Permission},
        ledger,
        run_inputs::{Decided, answer},
    };
    use serde_json::json;
    let f = Fixture::new(4, None).await?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60_000).await?;
    query("UPDATE profile_revision SET deadline_ms=60000 WHERE profile_id=$1")
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    let settings = json!({"rootDefaults":{

        "limits":{"executionMs":60000,"wallMs":120_000,"maxParallel":1,"maxModelAttempts":4,"maxModelTurns":3}
    }});
    assert!(matches!(
        update_application(&f.pool, f.id, serde_json::from_value(settings)?).await?,
        UpdateApplication::Updated(_)
    ));
    let (initial, id) = writing_run_with_policy(&f, true).await?;
    let write = ExternalWrite {
        server_id: id,
        tool_call_id: Uuid::now_v7(),
        tool_name: "create_issue",
        definition_sha256: [1; 32],
        arguments_sha256: [2; 32],
    };
    let pending = park_write(&f, initial, write).await?;
    assert!(matches!(
        answer(
            &f.pool,
            f.scope("mine"),
            initial.run_id,
            pending.input_id.ok_or("missing consent")?,
            &patina_contracts::v1::AnswerRunInputRequest::Approve
        )
        .await?,
        Decided::Recorded(_)
    ));
    let run = super::external_mcp::claim(&f).await?;
    assert!(take_resume(&f.pool, run).await?.is_some());
    let next = ExternalWrite {
        tool_call_id: Uuid::now_v7(),
        ..write
    };
    assert!(matches!(
        external_writes::permission(&f.pool, run, next).await?,
        Permission::Ask
    ));
    for changed in [
        next,
        ExternalWrite {
            arguments_sha256: [3; 32],
            ..write
        },
    ] {
        assert!(!external_writes::authorize(&f.pool, run, changed, pending).await?);
    }
    assert!(external_writes::authorize(&f.pool, run, write, pending).await?);
    assert_eq!(
        park(
            &f.pool,
            run,
            parking(id, write.tool_call_id, Some(pending.operation_id))
        )
        .await?,
        Parked::Parked
    );
    let stale = only_claim(&f, "before").await?;
    let mut tx = f.pool.begin().await?;
    ledger::cancel(&mut tx, f.scope("mine"), run.run_id.0, run.run_id.0).await?;
    tx.commit().await?;
    assert_eq!(
        record_poll(&f.pool, &stale, "before", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Stale
    );
    for _ in 0..2 {
        ledger::drain(&f.pool, f.scope("mine"), run.run_id.0).await?;
        assert_eq!(status(&f, run).await?, "needs_attention");
    }
    assert!(only_claim(&f, "after").await?.cancel);
    super::gateway::assert_operation_root(&f, pending.operation_id, initial.run_id.0).await?;
    assert_cancelled_bearer_task_removed(&f).await?;
    Ok(())
}

async fn assert_cancelled_bearer_task_removed(f: &Fixture) -> TestResult {
    let bearer = server(f, "tasks").await?;
    let session = f.session("tasks").await?;
    assert!(matches!(
        submit(f, session, "tasks", &[selection(bearer, None)]).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let read = claimed(f).await?.fence;
    assert_eq!(
        park(&f.pool, read, parking(bearer, Uuid::now_v7(), None)).await?,
        Parked::Parked
    );
    request_run_cancel(&f.pool, f.scope("tasks"), read.run_id).await?;
    assert_eq!(status(f, read).await?, "cancelled");
    assert!(
        !query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM run_mcp_task WHERE (application_id,run_id)=($1,$2))"
        )
        .bind(f.id.0)
        .bind(read.run_id.0)
        .fetch_one(&f.pool)
        .await?
    );
    Ok(())
}
