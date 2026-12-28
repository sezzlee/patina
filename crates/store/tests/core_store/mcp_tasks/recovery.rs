use super::*;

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
