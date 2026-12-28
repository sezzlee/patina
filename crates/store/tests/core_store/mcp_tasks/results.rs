use super::*;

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
