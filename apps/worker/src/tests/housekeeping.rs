use std::time::Duration;

use patina_contracts::{RunId, v1::RunResult};
use patina_store::{
    execution::{
        FinishState, Finished, LeaseState, RunFence, append_run_event, expire_parked_runs,
        finish_run, recover_expired_runs,
    },
    retention::{delete_expired_runs, purge_expired_run_events},
    sessions::{RequestSessionDeletionOutcome, request_session_deletion},
    workflows::{SubmitWorkflowOutcome, submit_workflow},
};
use serde_json::json;
use sqlx::{query, query_as, query_scalar};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

use super::{Fixture, TestResult};
use patina_store::execution::{BoxMutationEvent, append_box_mutation_event, renew_lease};

#[tokio::test]
async fn cancel_preserves_uncertain_box_mutation_on_finish_and_recovery() -> TestResult {
    let fixture = super::tool_calls::sandbox_fixture("on_demand").await?;
    for (recover, mutation, uncertain, expected) in [
        (false, false, None, "needs_attention"),
        (true, true, None, "needs_attention"),
        (true, true, Some(true), "needs_attention"),
        (false, true, Some(true), "needs_attention"),
        (true, true, Some(false), "cancelled"),
        (true, false, None, "cancelled"),
        (false, false, None, "cancelled"),
    ] {
        let id = fixture.enqueue(10_000).await?;
        let run = fixture.claim().await?.fence;
        assert_eq!(id, run.run_id);
        assert_eq!(
            renew_lease(&fixture.pool, run, 30_000).await?,
            LeaseState::Active
        );
        let operation = uuid::Uuid::now_v7();
        let payload = json!({"toolCallId":operation,"name":patina_tools::box_tools::BASH});
        if mutation {
            assert_eq!(
                append_box_mutation_event(
                    &fixture.pool,
                    run,
                    operation,
                    BoxMutationEvent::Requested,
                    &payload
                )
                .await?,
                LeaseState::Active
            );
        }
        query(
            "UPDATE run SET cancel_requested_at = clock_timestamp()
               WHERE application_id = $1 AND id = $2",
        )
        .bind(fixture.app.0)
        .bind(id.0)
        .execute(&fixture.pool)
        .await?;
        if let Some(uncertain) = uncertain {
            let outcome = if uncertain { "uncertain" } else { "succeeded" };
            let payload = json!({"toolCallId": operation, "outcome": outcome});
            assert_eq!(
                append_box_mutation_event(
                    &fixture.pool,
                    run,
                    operation,
                    BoxMutationEvent::Completed { uncertain },
                    &payload
                )
                .await?,
                LeaseState::CancelRequested
            );
        }
        if recover {
            query(
                "UPDATE run SET lease_expires_at = clock_timestamp() - interval '1 second'
                   WHERE application_id = $1 AND id = $2",
            )
            .bind(fixture.app.0)
            .bind(id.0)
            .execute(&fixture.pool)
            .await?;
            assert_eq!(
                recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
                1
            );
        } else {
            let outcome = if expected == "needs_attention" {
                Finished::NeedsAttention
            } else {
                Finished::Cancelled
            };
            assert_eq!(
                finish_run(&fixture.pool, run, outcome).await?,
                FinishState::Finished
            );
        }
        let state: (String, bool, bool) = query_as(
            "SELECT status::text, attention_at IS NOT NULL, finished_at IS NOT NULL
             FROM run WHERE application_id = $1 AND id = $2",
        )
        .bind(fixture.app.0)
        .bind(id.0)
        .fetch_one(&fixture.pool)
        .await?;
        assert_eq!(
            state,
            (
                expected.to_owned(),
                expected == "needs_attention",
                expected == "cancelled"
            )
        );
        if expected == "needs_attention" {
            cancel_parked_run(&fixture, id).await?;
        }
    }
    Ok(())
}

async fn cancel_parked_run(fixture: &Fixture, id: RunId) -> TestResult {
    let mut tx = fixture.pool.begin().await?;
    patina_store::runs::cancel_run_in_transaction(&mut tx, fixture.app, id).await?;
    tx.commit().await?;
    assert_eq!(fixture.snapshot(id).await?.status, "cancelled");
    Ok(())
}

#[tokio::test]
async fn renewal_blocked_by_unchanged_row_cannot_revive_expired_fence() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let id = fixture.enqueue(15_000).await?;
    let run = fixture.claim().await?.fence;
    assert_eq!(
        renew_lease(&fixture.pool, run, 6_000).await?,
        LeaseState::Active
    );
    let mut locker = fixture.pool.begin().await?;
    let expires: chrono::DateTime<chrono::Utc> = query_scalar(
        "SELECT lease_expires_at FROM run WHERE application_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(fixture.app.0)
    .bind(id.0)
    .fetch_one(&mut *locker)
    .await?;
    let pool = fixture.pool.clone();
    let renewal = tokio::spawn(async move { renew_lease(&pool, run, 30_000).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let blocked: bool = query_scalar(
                "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND locktype = 'transactionid'
                                 AND transactionid = pg_current_xact_id()::text::xid)
                        AND clock_timestamp() < $1"
            ).bind(expires).fetch_one(&mut *locker).await?;
            if blocked {
                break Ok::<(), sqlx::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    }).await??;
    query("SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM ($1::timestamptz - clock_timestamp())))::double precision + 0.05)")
        .bind(expires)
        .execute(&mut *locker)
        .await?;
    locker.commit().await?;
    assert_eq!(renewal.await??, LeaseState::FenceLost);
    let after: chrono::DateTime<chrono::Utc> =
        query_scalar("SELECT lease_expires_at FROM run WHERE application_id = $1 AND id = $2")
            .bind(fixture.app.0)
            .bind(id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(after, expires);
    Ok(())
}

async fn park(fixture: &Fixture, age_hours: i32) -> TestResult<RunFence> {
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    assert_eq!(claimed.fence.run_id, run);
    query(
        "UPDATE run SET durable_fence = NULL, lease_expires_at = now() - interval '1 second'
         WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    query(
        "UPDATE run SET attention_at = now() - make_interval(hours => $3)
         WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .bind(age_hours)
    .execute(&fixture.pool)
    .await?;
    Ok(claimed.fence)
}

async fn finish(fixture: &Fixture, age_days: i32) -> TestResult<RunId> {
    let run = fixture.enqueue(10_000).await?;
    let claim = fixture.claim().await?;
    assert_eq!(claim.fence.run_id, run);
    assert_eq!(
        finish_run(
            &fixture.pool,
            claim.fence,
            Finished::Succeeded(RunResult::Text {
                text: "done".into(),
                citations: Vec::new(),
            }),
        )
        .await?,
        FinishState::Finished
    );
    query(
        "UPDATE run SET finished_at = now() - make_interval(days => $3)
         WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .bind(age_days)
    .execute(&fixture.pool)
    .await?;
    Ok(run)
}

#[tokio::test]
async fn attention_expiry_is_bounded_and_appends_one_terminal_event() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let pool = &fixture.pool;
    let app = Some(fixture.app);
    query("UPDATE application SET attention_timeout_hours = 2 WHERE id = $1")
        .bind(fixture.app.0)
        .execute(pool)
        .await?;
    let oldest = park(&fixture, 4).await?;
    let next = park(&fixture, 3).await?.run_id;
    let recent = park(&fixture, 1).await?.run_id;
    let parked_events = fixture.events(oldest.run_id).await?;

    assert_eq!(expire_parked_runs(pool, app, 1).await?, 1);
    let state: (String, bool, bool, i32) = query_as(
        "SELECT status::text, attention IS NULL AND attention_at IS NULL,
                finished_at IS NOT NULL, last_event_seq
         FROM run WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(oldest.run_id.0)
    .fetch_one(pool)
    .await?;
    let events = fixture.events(oldest.run_id).await?;
    let last = events.last().unwrap();
    assert_eq!(state, ("failed".into(), true, true, last.0));
    assert_eq!(events.len(), parked_events.len() + 1);
    assert_eq!(last.0, parked_events.last().unwrap().0 + 1);
    assert_eq!(last.1, "run.failed");
    assert_eq!(
        last.2,
        json!({"failure": {
            "code": "attention_expired",
            "message": "Nobody decided what to do with the run in time."
        }})
    );
    assert_eq!(
        fixture
            .snapshot(oldest.run_id)
            .await?
            .failure_code
            .as_deref(),
        Some("attention_expired")
    );
    assert_eq!(
        append_run_event(pool, oldest, "status.changed", &json!({})).await?,
        LeaseState::FenceLost
    );
    assert_eq!(fixture.snapshot(next).await?.status, "needs_attention");
    assert_eq!(expire_parked_runs(pool, app, 1).await?, 1);
    assert_eq!(expire_parked_runs(pool, app, 1).await?, 0);
    assert_eq!(fixture.snapshot(recent).await?.status, "needs_attention");
    assert_eq!(fixture.events(oldest.run_id).await?, events);
    Ok(())
}

#[tokio::test]
async fn retention_purges_ledgers_before_deleting_runs_in_batches() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let pool = &fixture.pool;
    let app = Some(fixture.app);
    query("UPDATE application SET event_retention_days = 2, run_retention_days = 4 WHERE id = $1")
        .bind(fixture.app.0)
        .execute(pool)
        .await?;
    let oldest = finish(&fixture, 7).await?;
    let next = finish(&fixture, 6).await?;
    let event_only = finish(&fixture, 3).await?;
    let recent = finish(&fixture, 1).await?;
    let seq = fixture.events(oldest).await?.last().unwrap().0;
    query(
        "INSERT INTO operator_reported_usage
         (application_id, idempotency_key, request_digest, service, quantity, unit, occurred_at,
          cost_usd, run_id, session_id, tags)
         SELECT application_id, 'usage-on-expired-run', decode(repeat('00', 32), 'hex'),
                'serper', 1, 'request', now(), 0.005, id, session_id, '{\"query\":\"private\"}'
         FROM run WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(oldest.0)
    .execute(pool)
    .await?;

    assert_eq!(delete_expired_runs(pool, app, 5).await?, 0);
    let mut locked = pool.begin().await?;
    query("SELECT id FROM run WHERE application_id = $1 AND id = $2 FOR UPDATE")
        .bind(fixture.app.0)
        .bind(oldest.0)
        .execute(&mut *locked)
        .await?;
    assert_eq!(purge_expired_run_events(pool, app, 1).await?, 1);
    assert!(fixture.events(next).await?.is_empty());
    assert!(!fixture.events(oldest).await?.is_empty());
    assert!(!fixture.events(event_only).await?.is_empty());
    locked.rollback().await?;

    assert_eq!(purge_expired_run_events(pool, app, 1).await?, 1);
    let purge_state: (i32, bool) = query_as(
        "SELECT last_event_seq, events_purged_at IS NOT NULL
         FROM run WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(oldest.0)
    .fetch_one(pool)
    .await?;
    assert_eq!(purge_state, (seq, true));
    assert!(fixture.events(oldest).await?.is_empty());
    assert_eq!(
        fixture.snapshot(oldest).await?.result,
        Some(json!({"kind": "text", "text": "done"}))
    );
    assert_eq!(purge_expired_run_events(pool, app, 1).await?, 1);
    assert_eq!(purge_expired_run_events(pool, app, 1).await?, 0);

    assert_eq!(delete_expired_runs(pool, app, 1).await?, 1);
    assert!(fixture.snapshot(next).await.is_ok());
    assert_eq!(delete_expired_runs(pool, app, 1).await?, 1);
    assert_eq!(delete_expired_runs(pool, app, 1).await?, 0);
    let remains: i64 =
        query_scalar("SELECT count(*) FROM run WHERE application_id = $1 AND id IN ($2, $3)")
            .bind(fixture.app.0)
            .bind(oldest.0)
            .bind(next.0)
            .fetch_one(pool)
            .await?;
    assert_eq!(remains, 0);
    assert!(
        query_scalar::<_, bool>(
            "SELECT run_id IS NULL AND session_id IS NULL AND tags IS NULL AND cost_usd = 0.005
             FROM operator_reported_usage WHERE application_id = $1 AND idempotency_key = 'usage-on-expired-run'",
        )
        .bind(fixture.app.0)
        .fetch_one(pool)
        .await?
    );
    assert!(fixture.events(event_only).await?.is_empty());
    assert!(fixture.snapshot(event_only).await.is_ok());
    assert!(!fixture.events(recent).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn worker_drives_workflows_across_batches_without_claiming_runs() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let now = chrono::Utc::now();
    let request = serde_json::from_value(json!({
        "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"value","id":"leaf","value":{"kind":"literal","value":1}}}},
        "limits":{"maxInvocations":1,"maxParallel":1},
        "deadlineAt":(now + chrono::TimeDelta::minutes(1)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    }))?;
    for key in ["first", "second"] {
        assert!(matches!(
            submit_workflow(&fixture.pool, fixture.scope(), key, &request, now).await?,
            SubmitWorkflowOutcome::Accepted(_)
        ));
    }
    let shutdown = CancellationToken::new();
    let worker = fixture.worker().for_application(fixture.app);
    let running = tokio::spawn(worker.run(shutdown.clone()));
    let finished = timeout(super::DB_TIMEOUT, async {
        loop {
            let count: i64 = query_scalar(
                "SELECT count(*) FROM workflow WHERE application_id = $1 AND rust_owned
                 AND status = 'succeeded' AND result = '1'::jsonb",
            )
            .bind(fixture.app.0)
            .fetch_one(&fixture.pool)
            .await?;
            if count == 2 {
                return Ok::<_, sqlx::Error>(());
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    shutdown.cancel();
    running.await??;
    finished??;
    Ok(())
}

#[tokio::test]
async fn worker_sweeps_attention_and_retention_at_startup() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let parked = park(&fixture, 25).await?.run_id;
    let expired = finish(&fixture, 31).await?;
    let marked = fixture.session().await?;
    assert_eq!(
        request_session_deletion(&fixture.pool, fixture.scope(), marked).await?,
        RequestSessionDeletionOutcome::Accepted
    );
    let shutdown = CancellationToken::new();
    let worker = fixture.worker().for_application(fixture.app);
    let running = tokio::spawn(worker.run(shutdown.clone()));
    let swept = timeout(super::DB_TIMEOUT, async {
        loop {
            let result: (bool, bool, bool) = query_as(
                "SELECT EXISTS (SELECT 1 FROM run
                                WHERE application_id = $1 AND id = $2
                                  AND failure_code = 'attention_expired'),
                        NOT EXISTS (SELECT 1 FROM run WHERE application_id = $1 AND id = $3),
                        NOT EXISTS (SELECT 1 FROM session WHERE application_id = $1 AND id = $4)",
            )
            .bind(fixture.app.0)
            .bind(parked.0)
            .bind(expired.0)
            .bind(marked.0)
            .fetch_one(&fixture.pool)
            .await?;
            if result == (true, true, true) {
                return Ok::<_, sqlx::Error>(());
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    shutdown.cancel();
    running.await??;
    swept??;
    Ok(())
}

#[tokio::test]
async fn cache_maintenance_logs_only_allowed_fields_once_after_recovery_and_late_usage()
-> TestResult {
    use crate::worker::warn_low_cache;
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::costs::{ModelCall, finish_model_call, start_model_call};
    use std::{
        io,
        sync::{Arc, Mutex},
    };

    struct Writer(Arc<Mutex<Vec<u8>>>);
    impl io::Write for Writer {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let fixture = Fixture::new(None).await?;
    let pool = &fixture.pool;
    let app = Some(fixture.app);
    let id = fixture.enqueue(60_000).await?;
    let run = fixture.claim().await?.fence;
    assert_eq!(renew_lease(pool, run, 60_000).await?, LeaseState::Active);
    let start = async || -> TestResult<_> {
        let ModelCall::Started(call) = start_model_call(pool, run, "private-model", false).await?
        else {
            return Err("expected call".into());
        };
        Ok(call)
    };
    let usage = ModelCallUsage {
        input_tokens: Some(100),
        cache_read_tokens: Some(20),
        ..Default::default()
    };
    for _ in 0..5 {
        finish_model_call(pool, start().await?, &usage).await?;
    }
    let late = start().await?;
    let bytes = Arc::new(Mutex::new(Vec::new()));
    let output = Arc::clone(&bytes);
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || Writer(Arc::clone(&output)))
        .json()
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    warn_low_cache(pool, app).await?;
    query("UPDATE run SET cancel_requested_at=clock_timestamp(),lease_expires_at=clock_timestamp()-interval '1 second'
           WHERE application_id=$1 AND id=$2")
        .bind(fixture.app.0).bind(id.0).execute(pool).await?;
    assert_eq!(recover_expired_runs(pool, app).await?, 1);
    assert_eq!(fixture.snapshot(id).await?.status, "cancelled");
    let events = fixture.events(id).await?;
    warn_low_cache(pool, app).await?;
    assert!(bytes.lock().unwrap().is_empty());
    finish_model_call(pool, late, &usage).await?;
    tokio::try_join!(warn_low_cache(pool, app), warn_low_cache(pool, app))?;
    warn_low_cache(pool, app).await?;
    for (read, status) in [(80, "ok"), (20, "low")] {
        query("UPDATE operator_model_call SET cache_read_tokens=$3 WHERE application_id=$1 AND run_id=$2")
            .bind(fixture.app.0).bind(id.0).bind(read).execute(pool).await?;
        let report = patina_store::costs::run_cost_report(pool, id)
            .await?
            .ok_or("missing report")?;
        assert_eq!(json!(report.cache_warning.status), status);
        warn_low_cache(pool, app).await?;
    }
    assert_eq!(events, fixture.events(id).await?);
    let event: serde_json::Value = serde_json::from_slice(&bytes.lock().unwrap())?;
    assert_eq!(event["level"], "WARN");
    assert_eq!(
        event["fields"],
        json!({
            "message":"low_prompt_cache", "run_id":id, "rule_version":1,
            "measured_calls":6, "eligible_calls":6, "input_tokens":600, "read_tokens":120,
            "share":0.2, "threshold":0.5
        })
    );
    Ok(())
}
