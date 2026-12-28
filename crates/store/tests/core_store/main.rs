mod access;
mod admin_profiles;
mod admission;
mod cache;
mod common;
mod events;
mod execution;
mod external_mcp;
mod external_oauth;
mod gateway;
mod ledger;
mod mcp_tasks;
mod partial_history;
mod pool;
mod provider_key_check;
mod run_messages;
mod session_files;
mod skills;
mod subscriptions;
mod workflows;

use std::time::Duration;

use patina_store::runs::{AcceptRunOutcome, accept_run, find_run, request_run_cancel};
use serde_json::json;
use sqlx::{query, query_scalar};

use common::{Fixture, TestResult};

const DB_TIMEOUT: Duration = Duration::from_secs(30);

async fn wait_for_row_waiters(blocker: &mut sqlx::PgConnection, expected: i64) -> TestResult {
    tokio::time::timeout(DB_TIMEOUT, async {
        loop {
            // Transaction ID locks have no database OID. Identify local waiters by their relation locks.
            let waiting: i64 = query_scalar(
                "WITH RECURSIVE local_pids AS (
                     SELECT pid FROM pg_locks
                     WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database())
                 ), chain(pid) AS (
                     SELECT pg_backend_pid() UNION
                     SELECT locks.pid FROM pg_locks locks JOIN chain
                       ON chain.pid = ANY(pg_blocking_pids(locks.pid))
                     WHERE locks.pid IN (SELECT pid FROM local_pids)
                       AND NOT locks.granted AND locks.locktype IN ('transactionid', 'tuple')
                 ) SELECT count(*) - 1 FROM chain",
            )
            .fetch_one(&mut *blocker)
            .await?;
            if waiting >= expected {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}
