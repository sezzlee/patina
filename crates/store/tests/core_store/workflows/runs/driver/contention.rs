use super::*;

#[tokio::test]
async fn locked_head_yields_to_another_application() -> TestResult {
    let first = Scenario::new(agent()).await?;
    let second = Scenario::new(agent()).await?;
    let now = Utc::now() - TimeDelta::days(10);
    for (scenario, due) in [
        (&first, now - TimeDelta::seconds(2)),
        (&second, now - TimeDelta::seconds(1)),
    ] {
        query("UPDATE workflow SET due_at=$3 WHERE application_id=$1 AND id=$2")
            .bind(scenario.fixture.id.0)
            .bind(scenario.id.0)
            .bind(due)
            .execute(&scenario.fixture.pool)
            .await?;
    }
    let mut busy = first.fixture.pool.begin().await?;
    query("SELECT id FROM workflow WHERE application_id=$1 AND id=$2 FOR SHARE")
        .bind(first.fixture.id.0)
        .bind(first.id.0)
        .execute(&mut *busy)
        .await?;
    assert_eq!(
        advance_due_workflows(&first.fixture.pool, None, now, 1, INTERVAL).await?,
        1
    );
    assert_eq!(second.snapshot().await?.invocations.running, 1);
    assert_eq!(first.snapshot().await?.invocations.running, 0);
    busy.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn maintenance_skips_a_locked_application_then_progresses() -> TestResult {
    let mut scenario = Scenario::new(json!({"kind":"map","id":"docs","maxItems":3,"items":{"kind":"input","path":[]},"body":agent()})).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    scenario.finish(&run, answer("{}".into())).await?;
    let lock = || async {
        let mut busy = scenario.fixture.pool.begin().await?;
        query("SELECT id FROM application WHERE id=$1 FOR SHARE")
            .bind(scenario.fixture.id.0)
            .execute(&mut *busy)
            .await?;
        Ok::<_, sqlx::Error>(busy)
    };
    let busy = lock().await?;
    assert_eq!(
        tokio::time::timeout(crate::DB_TIMEOUT, scenario.advance()).await??,
        0
    );
    let counts = scenario.snapshot().await?.invocations;
    assert_eq!((counts.succeeded, counts.running), (0, 1));
    busy.rollback().await?;
    scenario.now += TimeDelta::seconds(1);
    assert_eq!(scenario.advance().await?, 1);
    let run = scenario.claim().await?;
    scenario.cancel().await?;
    scenario.now += TimeDelta::seconds(1);
    let busy = lock().await?;
    assert_eq!(
        tokio::time::timeout(crate::DB_TIMEOUT, scenario.advance()).await??,
        0
    );
    busy.rollback().await?;
    assert_eq!(scenario.advance().await?, 1);
    assert!(
        query_scalar::<_, bool>(
            "SELECT cancel_requested_at IS NOT NULL FROM run WHERE application_id=$1 AND id=$2"
        )
        .bind(scenario.fixture.id.0)
        .bind(run.fence.run_id.0)
        .fetch_one(&scenario.fixture.pool)
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn busy_admission_and_workflow_rows_are_skipped_without_waiting() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    let mut busy = scenario.fixture.pool.begin().await?;
    query("SELECT id FROM application WHERE id = $1 FOR SHARE")
        .bind(scenario.fixture.id.0)
        .execute(&mut *busy)
        .await?;
    assert_eq!(
        tokio::time::timeout(crate::DB_TIMEOUT, scenario.advance()).await??,
        0
    );
    busy.rollback().await?;
    scenario.now += TimeDelta::seconds(1);
    let mut busy = scenario.fixture.pool.begin().await?;
    query("SELECT id FROM workflow WHERE application_id = $1 AND id = $2 FOR SHARE")
        .bind(scenario.fixture.id.0)
        .bind(scenario.id.0)
        .execute(&mut *busy)
        .await?;
    assert_eq!(
        tokio::time::timeout(crate::DB_TIMEOUT, scenario.advance()).await??,
        0
    );
    busy.rollback().await?;
    scenario.tick().await?;
    assert_eq!(scenario.snapshot().await?.invocations.running, 1);
    Ok(())
}

#[tokio::test]
async fn failed_workflow_tick_yields_the_next_batch() -> TestResult {
    let (fixture, request) = setup().await?;
    let broken = accept(&fixture, &request).await?;
    let ready = accept_for(&fixture, &request, "tenant", "ready").await?;
    let now = Utc::now() + TimeDelta::seconds(1);
    query("UPDATE workflow SET request = '{}', due_at = $3 WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0)
        .bind(broken.0)
        .bind(now - TimeDelta::minutes(1))
        .execute(&fixture.pool)
        .await?;
    let poll = |time| advance_due_workflows(&fixture.pool, Some(fixture.id), time, 1, INTERVAL);
    assert!(matches!(
        poll(now).await,
        Err(patina_store::workflows::WorkflowStoreError::Query(
            sqlx::Error::ColumnDecode { .. }
        ))
    ));
    assert_eq!(poll(now + TimeDelta::seconds(1)).await?, 1);
    let owner: uuid::Uuid = query_scalar("SELECT workflow_id FROM run WHERE application_id = $1")
        .bind(fixture.id.0)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(owner, ready.0);
    assert!(poll(now + TimeDelta::seconds(1)).await.is_err());
    Ok(())
}

#[tokio::test]
async fn capacity_wait_and_concurrent_drivers_consume_only_one_attempt() -> TestResult {
    let mut scenario = Scenario::new(agent()).await?;
    let capacity = |slots: i32| {
        query("UPDATE application SET max_active_workflow_runs = $2 WHERE id = $1")
            .bind(scenario.fixture.id.0)
            .bind(slots)
            .execute(&scenario.fixture.pool)
    };
    capacity(0).await?;
    assert_eq!(scenario.advance().await?, 1);
    assert_eq!(scenario.advance().await?, 0);
    assert_eq!(scenario.snapshot().await?.invocations.pending, 1);
    capacity(3).await?;
    scenario.now += TimeDelta::seconds(1);
    let (left, right) = tokio::try_join!(scenario.advance(), scenario.advance())?;
    assert_eq!(left + right, 1);
    let (attempts, runs): (i32, i64) = query_as(
        "SELECT attempts,
         (SELECT count(*) FROM run WHERE application_id = $1 AND workflow_id = $2)
         FROM workflow_invocation WHERE application_id = $1 AND workflow_id = $2",
    )
    .bind(scenario.fixture.id.0)
    .bind(scenario.id.0)
    .fetch_one(&scenario.fixture.pool)
    .await?;
    assert_eq!((attempts, runs), (1, 1));
    Ok(())
}

#[tokio::test]
async fn report_problem_takes_the_run_before_the_workflow() -> TestResult {
    use patina_contracts::v1::ProblemCategory;
    let mut scenario = Scenario::configured(agent(), 1).await?;
    scenario.tick().await?;
    let run = scenario.claim().await?;
    let pool = scenario.fixture.pool.clone();
    let mut decision = pool.begin().await?;
    query("SELECT id FROM run WHERE (application_id, id) = ($1, $2) FOR NO KEY UPDATE")
        .bind(scenario.fixture.id.0)
        .bind(run.fence.run_id.0)
        .execute(&mut *decision)
        .await?;
    let report = tokio::spawn({
        let pool = pool.clone();
        let fence = run.fence;
        async move {
            patina_store::workflows::report_problem(
                &pool,
                fence,
                "call",
                ProblemCategory::Other,
                "stuck".to_owned(),
            )
            .await
        }
    });
    crate::wait_for_row_waiters(&mut decision, 1).await?;
    query("SET LOCAL lock_timeout = '3s'")
        .execute(&mut *decision)
        .await?;
    query("SELECT id FROM workflow WHERE (application_id, id) = ($1, $2) FOR NO KEY UPDATE")
        .bind(scenario.fixture.id.0)
        .bind(scenario.id.0)
        .execute(&mut *decision)
        .await?;
    decision.commit().await?;
    report.await??;
    Ok(())
}
