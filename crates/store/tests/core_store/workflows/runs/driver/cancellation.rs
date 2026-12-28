use super::*;

#[tokio::test]
async fn deadline_waits_for_claimed_child() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    scenario.now += TimeDelta::hours(1);
    scenario.tick().await?;
    assert!(matches!(
        scenario.snapshot().await?.status,
        WorkflowStatus::Running {}
    ));
    scenario.now -= TimeDelta::seconds(1);
    assert_eq!(scenario.advance().await?, 0);
    scenario.now += TimeDelta::seconds(1);
    assert_eq!(
        finish_run(&scenario.fixture.pool, run.fence, answer("{}".into())).await?,
        FinishState::FenceLost
    );
    scenario.finish(&run, Finished::Cancelled).await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(1).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::DeadlineExceeded)
    );
    Ok(())
}

#[tokio::test]
async fn cancellation_waits_for_the_run_and_preserves_attention() -> TestResult {
    for attention in [false, true] {
        let mut scenario = Scenario::new(agent()).await?;
        scenario.tick().await?;
        let run = scenario.claim().await?;
        scenario.cancel().await?;
        scenario.tick().await?;
        assert!(matches!(
            scenario.snapshot().await?.status,
            WorkflowStatus::Running {}
        ));
        scenario
            .finish(
                &run,
                if attention {
                    Finished::NeedsAttention
                } else {
                    timeout()
                },
            )
            .await?;
        scenario.tick().await?;
        assert!(matches!(
            scenario.terminal(1).await?.status,
            WorkflowStatus::Cancelled {}
        ));
        let status: String = query_scalar("SELECT status::text FROM run WHERE application_id = $1 AND id = $2 AND cancel_requested_at IS NOT NULL")
            .bind(scenario.fixture.id.0).bind(run.fence.run_id.0).fetch_one(&scenario.fixture.pool).await?;
        assert_eq!(
            status,
            if attention {
                "needs_attention"
            } else {
                "cancelled"
            }
        );
    }
    Ok(())
}

#[tokio::test]
async fn deadline_cancels_queued_run_and_fails_workflow() -> TestResult {
    let mut scenario = Scenario::configured(agent(), 2).await?;
    scenario.tick().await?;
    scenario.now += TimeDelta::hours(1);
    let mut busy = scenario.fixture.pool.begin().await?;
    query("SELECT id FROM run WHERE application_id = $1 AND workflow_id = $2 FOR UPDATE")
        .bind(scenario.fixture.id.0)
        .bind(scenario.id.0)
        .execute(&mut *busy)
        .await?;
    tokio::time::timeout(crate::DB_TIMEOUT, scenario.tick()).await??;
    assert!(matches!(
        scenario.snapshot().await?.status,
        WorkflowStatus::Running {}
    ));
    busy.rollback().await?;
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(1).await?.status, WorkflowStatus::Failed { failure } if failure.code == WorkflowFailureCode::DeadlineExceeded)
    );

    assert!(
        query_scalar::<_, bool>(
            "SELECT status = 'cancelled' FROM run WHERE application_id = $1 AND workflow_id = $2"
        )
        .bind(scenario.fixture.id.0)
        .bind(scenario.id.0)
        .fetch_one(&scenario.fixture.pool)
        .await?
    );
    Ok(())
}
