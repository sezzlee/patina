// file-length-exemption: MCP recovery tests use parked read and write fixtures to check which effects survive takeover.
use patina_store::{
    execution::{ClaimedRun, RunFence, WorkerRegistration, claim_run},
    gateway::external,
    mcp_tasks::{
        Asking, Park, Parked, Poll, Recorded, TaskAnswers, TaskClaim, TaskServerLookup, answers,
        ask, claim_due, park, record_poll, report_progress, take_resume, task_server,
    },
    runs::{AcceptRunOutcome, request_run_cancel},
};
use sqlx::{query, query_as, query_scalar};
use std::time::Duration;
use uuid::Uuid;

use super::external_mcp::{selection, server, submit};
use super::{Fixture, TestResult};

const TASK_ID: &str = "task-7f3a";
const CHECKPOINT: &str = "{\"turn\":1}";
const OUTCOME: &str = "{\"content\":[]}";

async fn step_count(fixture: &Fixture, run: RunFence) -> TestResult<i64> {
    Ok(
        query_scalar("SELECT count(*) FROM run_step WHERE (application_id, run_id) = ($1, $2)")
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?,
    )
}

#[tokio::test]
async fn run_step_terminal_cleanup_and_oversized_step_attention() -> TestResult {
    use patina_store::{
        execution::{
            FinishState, Finished, expire_parked_runs, finish_run, recover_expired_runs,
            release_for_recovery,
        },
        run_steps::{AppendStep, MAX_STEP_BYTES, StepKind, append},
    };
    let Running { fixture, run, .. } = running(1).await?;
    assert!(step_count(&fixture, run).await? > 0);
    assert_eq!(
        finish_run(&fixture.pool, run, Finished::Cancelled).await?,
        FinishState::Finished
    );
    assert_eq!(step_count(&fixture, run).await?, 0);

    let Running { fixture, run, .. } = running(1).await?;
    let before = step_count(&fixture, run).await?;
    let oversized = serde_json::Value::String("x".repeat(usize::try_from(MAX_STEP_BYTES)?));
    assert_eq!(
        append(&fixture.pool, run, StepKind::ModelResponse, &oversized).await?,
        AppendStep::PayloadTooLarge
    );
    assert_eq!(step_count(&fixture, run).await?, before);
    assert_eq!(
        append(
            &fixture.pool,
            run,
            StepKind::ModelResponse,
            &serde_json::Value::Null
        )
        .await?,
        AppendStep::Committed
    );
    release_for_recovery(&fixture.pool, run).await?;
    recover_expired_runs(&fixture.pool, Some(run.application_id)).await?;
    let status: String =
        query_scalar("SELECT status::text FROM run WHERE (application_id, id) = ($1, $2)")
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(status, "needs_attention");
    assert_eq!(step_count(&fixture, run).await?, before + 1);
    query("UPDATE run SET attention_at = clock_timestamp() - interval '2 days' WHERE (application_id, id) = ($1, $2)")
        .bind(run.application_id.0).bind(run.run_id.0).execute(&fixture.pool).await?;
    expire_parked_runs(&fixture.pool, Some(run.application_id), 10).await?;
    assert_eq!(step_count(&fixture, run).await?, 0);
    Ok(())
}

#[tokio::test]
async fn recover_counts_crashes_and_exempts_graceful_release() -> TestResult {
    use patina_store::execution::{recover_expired_runs, release_for_recovery};
    let Running {
        fixture, mut run, ..
    } = running(1).await?;
    for graceful in [false, false, false, true, true, false] {
        if graceful {
            release_for_recovery(&fixture.pool, run).await?;
        } else {
            query("UPDATE run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE (application_id, id, fence) = ($1, $2, $3)")
                .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence)
                .execute(&fixture.pool).await?;
        }
        recover_expired_runs(&fixture.pool, Some(run.application_id)).await?;
        let (status, count): (String, i32) = sqlx::query_as(
            "SELECT status::text, recovery_count FROM run WHERE (application_id, id) = ($1, $2)",
        )
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .fetch_one(&fixture.pool)
        .await?;
        if status == "failed" {
            assert!(!graceful);
            assert_eq!(count, 3);
            return Ok(());
        }
        assert_eq!(status, "queued");
        let next = claimed(&fixture).await?;
        assert!(next.resumed);
        run = next.fence;
    }
    Err("fourth crashed lease should be terminal".into())
}

#[tokio::test]
async fn recover_requeues_only_when_the_ledger_has_no_pending_write() -> TestResult {
    use patina_store::{
        execution::{LeaseState, recover_expired_runs, release_for_recovery},
        run_steps::{AppendStep, StepKind, append},
    };
    use serde_json::json;

    let Running { fixture, run, .. } = running(1).await?;
    let state = append(
        &fixture.pool,
        run,
        StepKind::ToolResult,
        &json!({"index":0}),
    )
    .await?;
    assert_eq!(state, AppendStep::Committed);
    assert_eq!(
        release_for_recovery(&fixture.pool, run).await?,
        LeaseState::Active
    );
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(run.application_id)).await?,
        1
    );
    let retry = claimed(&fixture).await?;
    assert_eq!(retry.fence.run_id, run.run_id);
    assert!(retry.resumed);
    assert_eq!(
        append(&fixture.pool, run, StepKind::ToolResult, &json!({})).await?,
        AppendStep::FenceLost,
    );
    assert_eq!(
        append(&fixture.pool, retry.fence, StepKind::ToolIntent, &json!({})).await?,
        AppendStep::Committed,
    );
    release_for_recovery(&fixture.pool, retry.fence).await?;
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(run.application_id)).await?,
        1
    );
    let status: String =
        query_scalar("SELECT status::text FROM run WHERE (application_id, id) = ($1, $2)")
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(status, "needs_attention");
    Ok(())
}

#[tokio::test]
async fn run_result_is_visible_after_recovery_only_in_its_application_and_session() -> TestResult {
    use patina_contracts::SessionId;
    use patina_store::{
        execution::{Finished, finish_run, recover_expired_runs, release_for_recovery},
        run_results::{FindResult, PublishResult, StageResult, abandoned, find, publish, stage},
        run_steps::{StepKind, append},
    };

    let Running { fixture, run, .. } = running(1).await?;
    let session: Uuid =
        query_scalar("SELECT session_id FROM run WHERE (application_id, id) = ($1, $2)")
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    let session = SessionId(session);
    let name = format!("{}-4294967297.stdout", run.run_id.0);
    let StageResult::Staged(key) = stage(&fixture.pool, run, session, &name, 5, &[7; 32]).await?
    else {
        return Err("result stage failed".into());
    };
    assert!(matches!(
        find(&fixture.pool, run, session, Some(&name)).await?,
        FindResult::NotFound
    ));
    assert_eq!(
        publish(&fixture.pool, run, session, &name).await?,
        PublishResult::Published
    );
    append(
        &fixture.pool,
        run,
        StepKind::ToolResult,
        &serde_json::json!({ "content": format!("@results/{name}") }),
    )
    .await?;
    let orphan = format!("{}-4294967298.stdout", run.run_id.0);
    assert!(matches!(
        stage(&fixture.pool, run, session, &orphan, 5, &[8; 32]).await?,
        StageResult::Staged(_)
    ));
    assert_eq!(
        publish(&fixture.pool, run, session, &orphan).await?,
        PublishResult::Published
    );
    query(
        "UPDATE run_result SET created_at = clock_timestamp() - interval '2 hours'
         WHERE (application_id, session_id, run_id) = ($1, $2, $3)",
    )
    .bind(run.application_id.0)
    .bind(session.0)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    release_for_recovery(&fixture.pool, run).await?;
    recover_expired_runs(&fixture.pool, Some(run.application_id)).await?;
    let new_claim = claimed(&fixture).await?;
    let FindResult::Found(files) =
        find(&fixture.pool, new_claim.fence, session, Some(&name)).await?
    else {
        return Err("published result disappeared with its lease".into());
    };
    assert_eq!(files[0].object_key, key);
    let abandoned = abandoned(&fixture.pool, Some(run.application_id)).await?;
    assert!(
        abandoned.is_empty(),
        "a new fence still protects the live run's uploads"
    );
    let other_session = SessionId(Uuid::now_v7());
    assert!(matches!(
        find(&fixture.pool, new_claim.fence, other_session, Some(&name)).await?,
        FindResult::NotFound
    ));
    finish_run(&fixture.pool, new_claim.fence, Finished::Cancelled).await?;
    let abandoned =
        patina_store::run_results::abandoned(&fixture.pool, Some(run.application_id)).await?;
    assert_eq!(
        abandoned
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        [orphan.as_str()]
    );
    let other = running(1).await?;
    let other_session: Uuid =
        query_scalar("SELECT session_id FROM run WHERE (application_id, id) = ($1, $2)")
            .bind(other.run.application_id.0)
            .bind(other.run.run_id.0)
            .fetch_one(&other.fixture.pool)
            .await?;
    assert!(matches!(
        find(
            &other.fixture.pool,
            other.run,
            SessionId(other_session),
            Some(&name)
        )
        .await?,
        FindResult::NotFound
    ));
    Ok(())
}

#[tokio::test]
async fn run_result_publication_reserves_session_quota_and_survives_parking() -> TestResult {
    use patina_contracts::{SessionId, v1::SESSION_RESULTS_MAX_BYTES};
    use patina_store::run_results::{
        FindResult, PublishResult, StageResult, abandoned, find, publish, stage,
    };
    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    let session = SessionId(
        query_scalar("SELECT session_id FROM run WHERE (application_id, id) = ($1, $2)")
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?,
    );
    let name = format!("{}-4294967297.stdout", run.run_id.0);
    assert!(matches!(
        stage(
            &fixture.pool,
            run,
            session,
            &name,
            i32::try_from(SESSION_RESULTS_MAX_BYTES)?,
            &[7; 32]
        )
        .await?,
        StageResult::Staged(_)
    ));
    assert_eq!(
        publish(&fixture.pool, run, session, &name).await?,
        PublishResult::Published
    );
    let extra = format!("{}-4294967298.stdout", run.run_id.0);
    assert!(matches!(
        stage(&fixture.pool, run, session, &extra, 1, &[8; 32]).await?,
        StageResult::Staged(_)
    ));
    assert_eq!(
        publish(&fixture.pool, run, session, &extra).await?,
        PublishResult::SessionLimit
    );
    assert!(matches!(
        find(&fixture.pool, run, session, Some(&extra)).await?,
        FindResult::NotFound
    ));
    query("UPDATE run_result SET created_at = now() - interval '2 hours' WHERE (application_id, session_id) = ($1, $2)")
        .bind(run.application_id.0).bind(session.0).execute(&fixture.pool).await?;
    assert_eq!(
        park(&fixture.pool, run, parking(server, Uuid::now_v7(), None)).await?,
        Parked::Parked
    );
    assert!(
        abandoned(&fixture.pool, Some(run.application_id))
            .await?
            .is_empty()
    );
    Ok(())
}

async fn claimed(fixture: &Fixture) -> TestResult<ClaimedRun> {
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 10_000).await?;
    Ok(
        claim_run(&fixture.pool, &worker, Some(fixture.id), 10_000, 30_000)
            .await?
            .ok_or("expected the run to be claimed")?,
    )
}

struct Running {
    fixture: Fixture,
    run: RunFence,
    server: Uuid,
}

async fn running(application_limit: i32) -> TestResult<Running> {
    let fixture = Fixture::new(application_limit, None).await?;
    let server = server(&fixture, "tasks").await?;
    let session = fixture.session("tasks").await?;
    let outcome = submit(&fixture, session, "tasks", &[selection(server, None)]).await?;
    assert!(
        matches!(outcome, AcceptRunOutcome::Accepted(_)),
        "set the test GATEWAY_GRANT_KEY_HEX"
    );
    let run = claimed(&fixture).await?.fence;
    Ok(Running {
        fixture,
        run,
        server,
    })
}

fn parking(server: Uuid, tool_call: Uuid, operation: Option<Uuid>) -> Park<'static> {
    Park {
        tool_call_id: tool_call,
        server_id: server,
        server_url: "https://mcp.example.com/mcp",
        operation_id: operation,
        grant_generation: None,
        task_id: TASK_ID,
        expires_at: None,
        poll_after: Duration::ZERO,
        checkpoint: CHECKPOINT,
    }
}

async fn parked(application_limit: i32) -> TestResult<(Running, Uuid)> {
    park_running(running(application_limit).await?).await
}
async fn park_running(running: Running) -> TestResult<(Running, Uuid)> {
    let tool_call = Uuid::now_v7();
    assert_eq!(
        park(
            &running.fixture.pool,
            running.run,
            parking(running.server, tool_call, None)
        )
        .await?,
        Parked::Parked
    );
    Ok((running, tool_call))
}

async fn status(fixture: &Fixture, run: RunFence) -> TestResult<String> {
    Ok(
        query_scalar("SELECT status::text FROM run WHERE (application_id, id) = ($1, $2)")
            .bind(fixture.id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?,
    )
}

async fn last_event(fixture: &Fixture, run: RunFence) -> TestResult<(String, serde_json::Value)> {
    Ok(query_as(
        "SELECT type, payload FROM run_event WHERE (application_id, run_id) = ($1, $2)
         ORDER BY seq DESC LIMIT 1",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?)
}

async fn only_claim(fixture: &Fixture, owner: &str) -> TestResult<TaskClaim> {
    let mut claims = claim_due(
        &fixture.pool,
        Some(fixture.id),
        owner,
        8,
        Duration::from_secs(30),
    )
    .await?;
    assert_eq!(claims.len(), 1);
    Ok(claims.remove(0))
}

#[tokio::test]
async fn parking_gives_back_the_worker_but_keeps_the_quota_and_a_stale_fence_cannot_park()
-> TestResult {
    let (
        Running {
            fixture,
            run,
            server,
        },
        _,
    ) = parked(1).await?;
    assert_eq!(status(&fixture, run).await?, "waiting_mcp_task");
    let (lease, attempts_open): (Option<String>, i64) = query_as(
        "SELECT lease_owner, (SELECT count(*) FROM attempt a
                              WHERE a.run_id = r.id AND a.ended_at IS NULL)
         FROM run r WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!((lease, attempts_open), (None, 0));
    assert_eq!(
        last_event(&fixture, run).await?,
        (
            "status.changed".to_owned(),
            serde_json::json!({ "status": "waiting" })
        )
    );
    let stored: String = query_scalar(
        "SELECT sealed_task_id FROM run_mcp_task WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(!stored.contains(TASK_ID));
    assert_eq!(
        park(&fixture.pool, run, parking(server, Uuid::now_v7(), None)).await?,
        Parked::FenceLost
    );
    let other = fixture.session("other").await?;
    assert!(matches!(
        submit(&fixture, other, "second", &[]).await?,
        AcceptRunOutcome::CapacityExceeded(_)
    ));
    Ok(())
}

#[tokio::test]
async fn one_supervisor_holds_a_task_and_a_taken_over_claim_writes_nothing() -> TestResult {
    let (Running { fixture, run, .. }, tool_call) = parked(4).await?;
    let first = claim_due(&fixture.pool, Some(fixture.id), "a", 8, Duration::ZERO).await?;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].task_id.as_str(), TASK_ID);
    assert_eq!(first[0].tool_call_id, tool_call);
    let second = only_claim(&fixture, "b").await?;
    assert!(second.generation > first[0].generation);
    assert!(
        claim_due(&fixture.pool, Some(fixture.id), "c", 8, Duration::ZERO)
            .await?
            .is_empty()
    );
    assert_eq!(
        record_poll(
            &fixture.pool,
            &first[0],
            "a",
            Poll::Ready { outcome: OUTCOME }
        )
        .await?,
        Recorded::Stale
    );
    assert_eq!(status(&fixture, run).await?, "waiting_mcp_task");
    assert!(report_progress(&fixture.pool, &second, "b", "Halfway").await?);
    assert!(!report_progress(&fixture.pool, &second, "b", "Still halfway").await?);
    assert_eq!(last_event(&fixture, run).await?.0, "mcp.progress");
    assert_eq!(
        record_poll(
            &fixture.pool,
            &second,
            "b",
            Poll::Working {
                after: Duration::from_secs(60),
                expires_at: None,
            }
        )
        .await?,
        Recorded::Recorded
    );
    assert!(
        claim_due(&fixture.pool, Some(fixture.id), "c", 8, Duration::ZERO)
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn a_finished_task_wakes_the_run_which_resumes_its_turn_once() -> TestResult {
    let (Running { fixture, run, .. }, tool_call) = parked(4).await?;
    let claim = only_claim(&fixture, "a").await?;
    assert_eq!(
        record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Recorded
    );
    assert_eq!(status(&fixture, run).await?, "queued");
    assert_eq!(
        last_event(&fixture, run).await?,
        (
            "status.changed".to_owned(),
            serde_json::json!({ "status": "queued" })
        )
    );
    let resumed = claimed(&fixture).await?;
    assert!(resumed.resumed);
    assert!(resumed.fence.fence > run.fence);
    assert!(resumed.deadline_ms.is_some_and(|ms| ms <= 60_000));
    assert_eq!(
        last_event(&fixture, run).await?,
        (
            "status.changed".to_owned(),
            serde_json::json!({ "status": "running" })
        )
    );
    assert!(take_resume(&fixture.pool, run).await?.is_none());
    let resume = take_resume(&fixture.pool, resumed.fence)
        .await?
        .ok_or("the resumed run should take its turn")?;
    assert_eq!(resume.tool_call_id, tool_call);
    assert_eq!(resume.checkpoint.as_str(), CHECKPOINT);
    assert_eq!(resume.outcome.as_str(), OUTCOME);
    assert!(take_resume(&fixture.pool, resumed.fence).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn resume_reads_previous_release_parked_checkpoint() -> TestResult {
    let (Running { fixture, run, .. }, tool_call) = parked(4).await?;
    // Roll the fixture's checkpoint back to the representation written by the previous worker.
    query(
        "WITH old AS (
             DELETE FROM run_step WHERE (application_id, run_id) = ($1, $2)
             RETURNING application_id, run_id, fence, kind, payload->>'state' AS sealed_state
         ), cleared AS (
             UPDATE run SET durable_fence = NULL, step_sequence = 0 WHERE (application_id, id) = ($1, $2)
         )
         INSERT INTO run_agent_checkpoint (application_id, run_id, fence, sealed_state)
         SELECT application_id, run_id, fence, sealed_state FROM old WHERE kind = 'park'",
    )
    .bind(run.application_id.0).bind(run.run_id.0).execute(&fixture.pool).await?;
    let claim = only_claim(&fixture, "a").await?;
    assert_eq!(
        record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Recorded,
    );
    let resumed = claimed(&fixture).await?;
    assert!(resumed.resumed);
    let resume = take_resume(&fixture.pool, resumed.fence)
        .await?
        .ok_or("legacy checkpoint was lost")?;
    assert_eq!(resume.tool_call_id, tool_call);
    assert_eq!(resume.checkpoint.as_str(), CHECKPOINT);
    assert_eq!(resume.outcome.as_str(), OUTCOME);
    Ok(())
}

#[tokio::test]
async fn cancelling_a_parked_read_with_a_caller_bearer_ends_the_run_and_deletes_the_task()
-> TestResult {
    let (Running { fixture, run, .. }, tool_call) = parked(4).await?;
    request_run_cancel(&fixture.pool, fixture.scope("tasks"), run.run_id).await?;
    assert_eq!(status(&fixture, run).await?, "cancelled");
    let closed: serde_json::Value = query_scalar(
        "SELECT payload FROM run_event WHERE (application_id, run_id) = ($1, $2)
           AND type = 'tool.completed'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        closed,
        serde_json::json!({ "toolCallId": tool_call, "outcome": "failed" })
    );
    let checkpoints: i64 = query_scalar(
        "SELECT count(*) FROM run_agent_checkpoint WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(checkpoints, 0);
    let tasks: i64 =
        query_scalar("SELECT count(*) FROM run_mcp_task WHERE (application_id, run_id) = ($1, $2)")
            .bind(fixture.id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(tasks, 0);
    assert!(
        claim_due(&fixture.pool, Some(fixture.id), "a", 8, Duration::ZERO)
            .await?
            .is_empty()
    );
    Ok(())
}

async fn sent_write(fixture: &Fixture, run: RunFence, tool_call: Uuid) -> TestResult<Uuid> {
    let operation: Uuid = query_scalar(
        "INSERT INTO gateway_operation (application_id, run_id, fence, invocation_key, effect,
                                        state, tool_call_id)
         VALUES ($1, $2, $3, $4, 'read', 'sent', $5) RETURNING id",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(Uuid::now_v7())
    .bind(tool_call)
    .fetch_one(&fixture.pool)
    .await?;
    query("UPDATE run SET gateway_write_in_flight = $3 WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .bind(operation)
        .execute(&fixture.pool)
        .await?;
    Ok(operation)
}

async fn parked_write(fixture: &Fixture, run: RunFence, server: Uuid) -> TestResult<Uuid> {
    let tool_call = Uuid::now_v7();
    let operation = sent_write(fixture, run, tool_call).await?;
    assert_eq!(
        park(
            &fixture.pool,
            run,
            parking(server, tool_call, Some(operation))
        )
        .await?,
        Parked::Parked
    );
    let (state, in_flight): (String, Option<Uuid>) = query_as(
        "SELECT o.state, r.gateway_write_in_flight FROM gateway_operation o
         JOIN run r ON (r.application_id, r.id) = (o.application_id, o.run_id) WHERE o.id = $1",
    )
    .bind(operation)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!((state.as_str(), in_flight), ("task_pending", None));
    Ok(tool_call)
}

#[tokio::test]
async fn a_write_parks_with_its_own_box_mutation_in_flight_but_not_another() -> TestResult {
    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    let tool_call = Uuid::now_v7();
    let operation = sent_write(&fixture, run, tool_call).await?;
    query("UPDATE run SET box_mutation_in_flight = $3 WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .bind(Uuid::now_v7())
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        park(
            &fixture.pool,
            run,
            parking(server, tool_call, Some(operation))
        )
        .await?,
        Parked::Refused
    );
    query("UPDATE run SET box_mutation_in_flight = $3 WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.id.0)
        .bind(run.run_id.0)
        .bind(tool_call)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        park(
            &fixture.pool,
            run,
            parking(server, tool_call, Some(operation))
        )
        .await?,
        Parked::Parked
    );
    let (state, write, box_mutation): (String, Option<Uuid>, Option<Uuid>) = query_as(
        "SELECT o.state, r.gateway_write_in_flight, r.box_mutation_in_flight
         FROM gateway_operation o
         JOIN run r ON (r.application_id, r.id) = (o.application_id, o.run_id)
         WHERE (o.application_id, o.id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(operation)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        (state.as_str(), write, box_mutation),
        ("task_pending", None, None)
    );
    Ok(())
}

#[tokio::test]
async fn a_parked_write_whose_result_is_unknown_needs_attention_when_cancelled() -> TestResult {
    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    parked_write(&fixture, run, server).await?;
    request_run_cancel(&fixture.pool, fixture.scope("tasks"), run.run_id).await?;
    assert_eq!(status(&fixture, run).await?, "needs_attention");
    assert_eq!(
        last_event(&fixture, run).await?,
        (
            "status.changed".to_owned(),
            serde_json::json!({ "status": "needs_attention" })
        )
    );
    Ok(())
}

#[tokio::test]
async fn a_finished_write_not_yet_resumed_needs_attention_when_cancelled() -> TestResult {
    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    let tool_call = parked_write(&fixture, run, server).await?;
    let claim = only_claim(&fixture, "a").await?;
    assert_eq!(
        record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Recorded
    );
    assert_eq!(status(&fixture, run).await?, "queued");
    request_run_cancel(&fixture.pool, fixture.scope("tasks"), run.run_id).await?;
    assert_eq!(status(&fixture, run).await?, "needs_attention");
    let closed: serde_json::Value = query_scalar(
        "SELECT payload FROM run_event WHERE (application_id, run_id) = ($1, $2)
           AND type = 'tool.completed'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        closed,
        serde_json::json!({ "toolCallId": tool_call, "outcome": "uncertain" })
    );
    Ok(())
}

#[tokio::test]
async fn a_parked_run_that_runs_out_of_time_fails_and_its_tool_call_is_closed() -> TestResult {
    let (Running { fixture, run, .. }, tool_call) = park_running(running(4).await?).await?;
    query(
        "UPDATE execution_root SET execution_used_us=execution_limit_us
         WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        patina_store::ledger::sweep(&fixture.pool, Some(fixture.id)).await?,
        1
    );
    patina_store::ledger::drain(&fixture.pool, fixture.scope("tasks"), run.run_id.0).await?;
    assert!(
        claim_due(&fixture.pool, Some(fixture.id), "a", 8, Duration::ZERO)
            .await?
            .iter()
            .all(|claim| claim.cancel)
    );
    assert_eq!(status(&fixture, run).await?, "failed");
    let events: Vec<(String, serde_json::Value)> = query_as(
        "SELECT type, payload FROM run_event WHERE (application_id, run_id) = ($1, $2)
         ORDER BY seq DESC LIMIT 2",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(events[0].0, "run.failed");
    assert_eq!(events[0].1["failure"]["code"], "resource_exhausted");
    assert_eq!(events[0].1["failure"]["reason"], "execution");
    assert_eq!(
        events[1],
        (
            "tool.completed".to_owned(),
            serde_json::json!({ "toolCallId": tool_call, "outcome": "failed" })
        )
    );
    Ok(())
}

#[tokio::test]
async fn a_task_id_sealed_for_one_run_does_not_open_for_another() -> TestResult {
    let (
        Running {
            fixture,
            run,
            server,
        },
        _,
    ) = parked(4).await?;
    let session = fixture.session("thief").await?;
    submit(&fixture, session, "thief", &[selection(server, None)]).await?;
    let thief = claimed(&fixture).await?.fence;
    assert_eq!(
        park(&fixture.pool, thief, parking(server, Uuid::now_v7(), None)).await?,
        Parked::Parked
    );
    query(
        "UPDATE run_mcp_task SET sealed_task_id = (SELECT sealed_task_id FROM run_mcp_task
                                                   WHERE (application_id, run_id) = ($1, $2))
         WHERE (application_id, run_id) = ($1, $3)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .bind(thief.run_id.0)
    .execute(&fixture.pool)
    .await?;
    let remaining = only_claim(&fixture, "a").await?;
    assert_eq!(remaining.run_id, run.run_id);
    assert_eq!(status(&fixture, thief).await?, "failed");
    Ok(())
}

#[tokio::test]
async fn a_claimed_task_reaches_its_server_only_at_the_address_it_was_created_at() -> TestResult {
    let (
        Running {
            fixture, server, ..
        },
        _,
    ) = parked(4).await?;
    let claim = only_claim(&fixture, "a").await?;
    let TaskServerLookup::Available(found) = task_server(&fixture.pool, &claim, "a").await? else {
        return Err("the claimed task should reach its server".into());
    };
    assert_eq!(found.url, "https://mcp.example.com/mcp");
    assert!(matches!(
        task_server(&fixture.pool, &claim, "b").await?,
        TaskServerLookup::Stale
    ));
    query("UPDATE mcp_server SET url = 'https://moved.example.com/mcp' WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.id.0)
        .bind(server)
        .execute(&fixture.pool)
        .await?;
    assert!(matches!(
        task_server(&fixture.pool, &claim, "a").await?,
        TaskServerLookup::Stale
    ));
    Ok(())
}

#[tokio::test]
async fn an_expired_claim_cannot_open_or_consume_an_input_round() -> TestResult {
    let (Running { fixture, .. }, _) = parked(4).await?;
    let mut claims = claim_due(&fixture.pool, Some(fixture.id), "a", 8, Duration::ZERO).await?;
    let claim = claims.pop().ok_or("expected a due task")?;
    assert_eq!(
        ask(&fixture.pool, &claim, "a", &[], None).await?,
        Asking::Stale
    );
    assert!(matches!(
        answers(&fixture.pool, &claim, "a").await?,
        TaskAnswers::Stale
    ));
    assert!(matches!(
        task_server(&fixture.pool, &claim, "a").await?,
        TaskServerLookup::Stale
    ));
    assert!(!report_progress(&fixture.pool, &claim, "a", "Halfway").await?);
    assert_eq!(
        record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Stale
    );
    Ok(())
}

#[tokio::test]
async fn deleting_a_server_fails_its_parked_reads_and_closes_their_tool_calls() -> TestResult {
    let (
        Running {
            fixture,
            run,
            server,
        },
        tool_call,
    ) = parked(4).await?;
    assert_eq!(
        external::delete_server(&fixture.pool, fixture.id, server).await?,
        patina_store::gateway::external::ServerDeletion::Deleted
    );
    assert_eq!(status(&fixture, run).await?, "failed");
    assert_eq!(
        last_event(&fixture, run).await?.1["failure"]["code"],
        "tool_gateway_unavailable"
    );
    assert_eq!(
        closed_tool(&fixture, run).await?,
        serde_json::json!({
            "toolCallId": tool_call,
            "outcome": "failed"
        })
    );
    Ok(())
}

#[tokio::test]
async fn deleting_a_server_leaves_a_woken_write_in_need_of_attention() -> TestResult {
    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    let tool_call = parked_write(&fixture, run, server).await?;
    let claim = only_claim(&fixture, "a").await?;
    assert_eq!(
        record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?,
        Recorded::Recorded
    );
    assert_eq!(status(&fixture, run).await?, "queued");
    assert_eq!(
        external::delete_server(&fixture.pool, fixture.id, server).await?,
        patina_store::gateway::external::ServerDeletion::Deleted
    );
    assert_eq!(status(&fixture, run).await?, "needs_attention");
    assert_eq!(
        closed_tool(&fixture, run).await?,
        serde_json::json!({
            "toolCallId": tool_call,
            "outcome": "uncertain"
        })
    );
    Ok(())
}

async fn closed_tool(fixture: &Fixture, run: RunFence) -> TestResult<serde_json::Value> {
    Ok(query_scalar(
        "SELECT payload FROM run_event WHERE (application_id, run_id) = ($1, $2)
           AND type = 'tool.completed'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?)
}

#[tokio::test]
async fn a_resumed_run_that_fails_before_taking_back_its_parked_write_needs_attention() -> TestResult
{
    use patina_contracts::v1::{FailureCode, RunFailure};
    use patina_store::execution::{Finished, finish_run};

    let Running {
        fixture,
        run,
        server,
    } = running(4).await?;
    parked_write(&fixture, run, server).await?;
    let claim = only_claim(&fixture, "a").await?;
    record_poll(&fixture.pool, &claim, "a", Poll::Ready { outcome: OUTCOME }).await?;
    let resumed = claimed(&fixture).await?;
    finish_run(
        &fixture.pool,
        resumed.fence,
        Finished::Failed(RunFailure {
            code: FailureCode::UnsupportedCapability,
            message: "The selected server is disabled.".to_owned(),
            reason: None,
        }),
    )
    .await?;
    assert_eq!(
        status(&fixture, resumed.fence).await?,
        "needs_attention",
        "a write whose outcome is unknown must not end as a retryable failure"
    );
    Ok(())
}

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
    worker.expire(&f.pool).await?;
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
