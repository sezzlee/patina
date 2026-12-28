mod bindings;
mod expiry;
mod parking;
mod reclaim;
mod recovery;
mod results;
mod writes;

use crate::{external_mcp, external_oauth, gateway};
use patina_store::{
    execution::{ClaimedRun, RunFence, WorkerRegistration},
    gateway::external,
    mcp_tasks::{
        Asking, Park, Parked, Poll, Recorded, TaskAnswers, TaskClaim, TaskServerLookup, answers,
        ask, claim_due, park, record_poll, report_progress, take_resume, task_server,
    },
    runs::{AcceptRunOutcome, request_run_cancel},
    test_support::claim_run,
};
use sqlx::{query, query_as, query_scalar};
use std::time::Duration;
use uuid::Uuid;

use super::external_mcp::{selection, server, submit};
use super::{Fixture, TestResult};

const TASK_ID: &str = "task-7f3a";
const CHECKPOINT: &str = "{\"turn\":1}";
const OUTCOME: &str = "{\"content\":[]}";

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
