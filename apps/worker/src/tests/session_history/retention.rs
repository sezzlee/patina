use super::*;

#[tokio::test]
async fn session_cleanup_batches_remove_only_the_marked_session() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let pool = &fixture.pool;
    let app = fixture.app;
    let with_files = fixture.session().await?;
    let target = fixture.session().await?;
    let other = fixture.session().await?;
    let mut runs = Vec::new();
    for (session, key, seq) in [(target, "one", 0), (target, "two", 2), (other, "one", 0)] {
        assert!(matches!(
            fixture.submit_input(session, 10_000, key, "input").await?,
            AcceptRunOutcome::Accepted(_)
        ));
        let claim = fixture.claim().await?;
        assert_eq!(claim.session_id, session);
        assert_eq!(
            finish_run(pool, claim.fence, completed(&claim, seq, "done")).await?,
            FinishState::Finished
        );
        runs.push(claim.fence.run_id);
    }
    let [first, second, kept] = runs[..] else {
        panic!("expected three runs");
    };
    let events_before = fixture.events(first).await?;
    let second_events = fixture.events(second).await?;
    let kept_events = fixture.events(kept).await?;
    assert!(events_before.len() > 1);
    assert!(!kept_events.is_empty());

    query(
        "INSERT INTO session_file (application_id, session_id, path, object_key, size, sha256, origin)
         VALUES ($1, $2, 'fixture.txt', 'fixture-object', 0, $3, 'application')",
    )
    .bind(app.0)
    .bind(with_files.0)
    .bind([0_u8; 32].as_slice())
    .execute(pool)
    .await?;
    for session in [with_files, target] {
        assert_eq!(
            request_session_deletion(pool, fixture.scope(), session).await?,
            RequestSessionDeletionOutcome::Accepted
        );
    }

    assert!(delete_pending_session_batch(pool, Some(app), 1, 1).await?);
    assert_eq!(fixture.events(first).await?.len(), events_before.len() - 1);
    assert_eq!(fixture.events(second).await?, second_events);
    assert_eq!(load_history(pool, app, target).await?.unwrap().head_seq, 4);

    while delete_pending_session_batch(pool, Some(app), 1, 1).await? {}
    assert!(load_history(pool, app, target).await?.is_none());
    for run in [first, second] {
        assert!(fixture.snapshot(run).await.is_err());
        assert!(fixture.events(run).await?.is_empty());
    }

    let remaining: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM session_history WHERE application_id = $1 AND session_id = $2),
                (SELECT count(*) FROM session_history_turn WHERE application_id = $1 AND session_id = $2),
                (SELECT count(*) FROM session_history_item WHERE application_id = $1 AND session_id = $2),
                (SELECT COALESCE(sum(count), 0) FROM deleted_run_quota WHERE application_id = $1)",
    )
    .bind(app.0)
    .bind(target.0)
    .fetch_one(pool)
    .await?;
    assert_eq!(remaining, (0, 0, 0, 2));
    assert!(fixture.snapshot(kept).await.is_ok());
    assert_eq!(fixture.events(kept).await?, kept_events);
    assert_eq!(
        load_history(pool, app, other).await?.unwrap().items.len(),
        2
    );
    let file_remains: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM session_file WHERE application_id = $1 AND session_id = $2)",
    )
    .bind(app.0)
    .bind(with_files.0)
    .fetch_one(pool)
    .await?;
    assert!(file_remains);
    Ok(())
}

#[tokio::test]
async fn retention_preserves_history_and_session_deletion_cascades() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(10_000).await?;
    let run = fixture.claim().await?;
    assert_eq!(
        finish_run(&fixture.pool, run.fence, completed(&run, 0, "answer")).await?,
        FinishState::Finished
    );
    let other = Fixture::new(None).await?;
    assert!(
        load_history(&fixture.pool, other.app, run.session_id)
            .await?
            .is_none()
    );
    query(
        "UPDATE run SET finished_at = now() - interval '100 years'
           WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        purge_expired_run_events(&fixture.pool, Some(fixture.app), 10).await?,
        1
    );
    assert!(fixture.events(run_id).await?.is_empty());
    assert_eq!(
        delete_expired_runs(&fixture.pool, Some(fixture.app), 10).await?,
        1
    );
    assert_eq!(
        finish_run(&fixture.pool, run.fence, completed(&run, 0, "changed")).await?,
        FinishState::HistoryMismatch
    );
    assert_eq!(
        finish_run(&fixture.pool, run.fence, completed(&run, 0, "answer")).await?,
        FinishState::Finished
    );
    let history = load_history(&fixture.pool, fixture.app, run.session_id)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, 2);
    assert_eq!(history.items.len(), 2);
    assert_eq!(
        history.items[1].item["message"]["content"][0]["text"],
        "answer"
    );

    query("DELETE FROM session WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.session_id.0)
        .execute(&fixture.pool)
        .await?;
    assert!(
        load_history(&fixture.pool, fixture.app, run.session_id)
            .await?
            .is_none()
    );
    let rows: (i64, i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM session_history WHERE (application_id, session_id) = ($1, $2)),
                (SELECT count(*) FROM session_history_turn WHERE (application_id, session_id) = ($1, $2)),
                (SELECT count(*) FROM session_history_item WHERE (application_id, session_id) = ($1, $2))",
    )
    .bind(fixture.app.0)
    .bind(run.session_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(rows, (0, 0, 0));
    assert_eq!(
        finish_run(&fixture.pool, run.fence, completed(&run, 0, "answer")).await?,
        FinishState::FenceLost
    );
    Ok(())
}

#[tokio::test]
async fn history_load_keeps_the_newest_turns_within_its_bound() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let (session, _) = context_history(&fixture, "first question").await?;
    let next = context_claim(&fixture, session).await?;
    execute(
        &fixture.worker(),
        &next,
        &CancellationToken::new(),
        &FakeProvider::recording([Script::Text]),
    )
    .await;
    let full = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(
        (full.head_seq, full.items.len(), full.turns_omitted),
        (6, 6, 0)
    );

    let bounded = load_history_within(&fixture.pool, fixture.app, session, 1)
        .await?
        .unwrap();
    assert_eq!(bounded.head_seq, 6);
    assert_eq!(bounded.turns_omitted, 1);
    assert_eq!(bounded.items.len(), 3);
    assert!(bounded.items.iter().all(|item| item.turn_first_seq == 4));
    Ok(())
}
