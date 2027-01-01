use super::*;

#[tokio::test]
async fn box_start_failures_stop_at_three_and_ignore_stale_fences() -> TestResult {
    use patina_store::{
        box_capacity::{BoxBudget, BoxCandidate, record_box_start_failure},
        execution::RunFence,
    };
    let fixture = Fixture::new(4, None).await?;
    let input = json!({});
    let session = fixture.session("tenant").await?;
    let request = fixture.admission(session, "box-starts", &[8; 32], &input);
    let AcceptRunOutcome::Accepted(accepted) =
        patina_store::runs::accept_run(&fixture.pool, &request).await?
    else {
        return Err("run not accepted".into());
    };
    let run = RunFence {
        application_id: fixture.id,
        run_id: accepted.run.id,
        fence: 1,
    };
    let reserve = || async {
        let preparation_id = Uuid::now_v7();
        query(
            "UPDATE run SET box_preparation_id = $3,
                     box_preparation_expires_at = clock_timestamp() + interval '1 minute'
               WHERE application_id = $1 AND id = $2 AND status = 'queued'",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(preparation_id)
        .execute(&fixture.pool)
        .await?;
        Ok::<_, sqlx::Error>(BoxCandidate {
            identity: run,
            preparation_id,
            budget: BoxBudget::BeforeClaim(1_000),
            max_run_ms: 30_000,
            network_hosts: Vec::new(),
            session_box: None,
        })
    };
    let mut stale = reserve().await?;
    stale.identity.fence += 1;
    record_box_start_failure(&fixture.pool, &stale).await?;
    for _ in 0..2 {
        record_box_start_failure(&fixture.pool, &reserve().await?).await?;
    }
    let scope = fixture.scope("tenant");
    let get_run = || patina_store::runs::find_run(&fixture.pool, scope, run.run_id);
    assert_eq!(
        get_run().await?.ok_or("run missing")?.run.status,
        RunStatus::Queued
    );
    let candidate = reserve().await?;
    record_box_start_failure(&fixture.pool, &candidate).await?;
    record_box_start_failure(&fixture.pool, &candidate).await?;
    let failed = get_run().await?.ok_or("run missing")?;
    assert_eq!(failed.run.status, RunStatus::Failed);
    assert_eq!(failed.failure_code.as_deref(), Some("internal"));
    Ok(())
}

#[tokio::test]
async fn offline_box_with_native_tools_requests_gateway_write_approval() -> TestResult {
    use patina_store::{events::list_run_events, gateway::writes::WriteRequest};
    let (fixture, run, _) = write_gateway_fixture("tenant", true).await?;
    let args = [3; 32];
    let request = WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: args,
    };
    let pending = park_write(&fixture, run, request).await?;
    let events = list_run_events(&fixture.pool, run.application_id, run.run_id, 0, 100).await?;
    assert!(events.iter().any(|event| {
        event.r#type == "input.requested"
            && event
                .payload
                .to_string()
                .contains(&pending.input_id.unwrap().to_string())
    }));
    Ok(())
}

#[tokio::test]
async fn open_box_job_fences_recovery_and_marks_only_concurrent_workspace_copies() -> TestResult {
    use patina_execution::jobs::{JobId, JobState, JobStatus};
    use patina_store::{
        execution::{
            BoxMutationEvent, append_box_mutation_event, complete_resumed_call, jobs,
            recover_expired_runs, release_for_recovery,
        },
        run_steps::AppendStep,
        session_files::{load_run_workspace, record_session_workspace},
    };
    for lost in [false, true] {
        let (fixture, run, _) = write_gateway_fixture("tenant", true).await?;
        let pool = &fixture.pool;
        let id = Uuid::now_v7();
        append_box_mutation_event(
            pool,
            run,
            id,
            BoxMutationEvent::Requested,
            &json!({"name":"bash","toolCallId":id}),
        )
        .await?;
        assert_eq!(
            complete_resumed_call(
                pool,
                run,
                None,
                Some(jobs::JobCall {
                    id,
                    started: Some(1)
                }),
                &json!({"toolCallId":id,"outcome":"succeeded"}),
                &json!({})
            )
            .await?,
            AppendStep::Committed
        );
        let mut other = run;
        other.application_id = patina_contracts::ApplicationId(Uuid::now_v7());
        assert!(jobs::list(pool, other).await?.is_empty());
        let session = load_run_workspace(pool, run)
            .await?
            .ok_or("no workspace")?
            .session;
        let save = || record_session_workspace(pool, run, session, vec![], &[], vec![], || false);
        assert!(save().await?.ok_or("copy refused")?.during_job);
        let flags = || {
            sqlx::query_as::<_, (bool, bool)>(
                "SELECT workspace_during_job, box_mutation_in_flight IS NOT NULL
                 FROM run WHERE (application_id,id)=($1,$2)",
            )
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .fetch_one(pool)
        };
        assert_eq!(flags().await?, (true, true));
        assert_eq!(
            patina_store::limit_waits::park(
                pool,
                run,
                patina_contracts::v1::LimitReason::ModelCalls,
                None
            )
            .await?,
            patina_store::mcp_tasks::Parked::Refused
        );
        if lost {
            release_for_recovery(pool, run).await?;
            recover_expired_runs(pool, Some(fixture.id)).await?;
            let status: String =
                query_scalar("SELECT status::text FROM run WHERE (application_id,id)=($1,$2)")
                    .bind(run.application_id.0)
                    .bind(run.run_id.0)
                    .fetch_one(pool)
                    .await?;
            assert_eq!(status, "needs_attention");
        } else {
            let end = jobs::End {
                status: JobStatus {
                    id: JobId(id),
                    state: JobState::Stopped,
                    elapsed_ms: 42,
                    remaining_ms: 0,
                },
                streams: json!({}),
                reason: Some("worker moved"),
            };
            assert!(jobs::finish(pool, run, &[end]).await?);
            assert_eq!(flags().await?, (false, false));
            assert!(!save().await?.ok_or("copy refused")?.during_job);
        }
    }
    Ok(())
}
