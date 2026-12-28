use super::*;

fn compacted(run: &ClaimedRun, base_seq: i64, handoff: &str) -> Finished {
    let Finished::SucceededWithHistory(result, mut turn) = completed(run, base_seq, "answer")
    else {
        panic!("expected successful history turn");
    };
    let mut summary = Message::user().with_text(handoff);
    summary.created = 0;
    summary.metadata.compaction_summary = true;
    turn.compaction = Some(vec![
        turn.items[0].clone(),
        json!({"version": 1, "message": summary}),
        turn.items[1].clone(),
    ]);
    Finished::SucceededWithHistory(result, turn)
}

#[tokio::test]
async fn invalid_fence_or_expired_lease_discards_history() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(10_000).await?;
    let run = fixture.claim().await?;
    let wrong_fence = RunFence {
        fence: run.fence.fence + 1,
        ..run.fence
    };
    assert_eq!(
        finish_run(
            &fixture.pool,
            wrong_fence,
            compacted(&run, 0, "uncommitted summary")
        )
        .await?,
        FinishState::FenceLost
    );
    assert_empty_history(&fixture, run.session_id).await?;
    query(
        "UPDATE run SET lease_expires_at = now() - interval '1 second'
           WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        finish_run(&fixture.pool, run.fence, completed(&run, 0, "answer")).await?,
        FinishState::FenceLost
    );
    assert_empty_history(&fixture, run.session_id).await?;
    assert_eq!(fixture.snapshot(run_id).await?.status, "running");
    Ok(())
}

#[tokio::test]
async fn session_history_compaction_commit_retries_match_the_summary_digest() -> TestResult {
    let fixture = Fixture::new(None).await?;
    fixture.enqueue(10_000).await?;
    let run = fixture.claim().await?;
    for _ in 0..2 {
        assert_eq!(
            finish_run(&fixture.pool, run.fence, compacted(&run, 0, "summary")).await?,
            FinishState::Finished
        );
    }
    let replay = load_history(&fixture.pool, fixture.app, run.session_id)
        .await?
        .unwrap();
    assert_eq!(replay.head_seq, 2);
    assert_eq!(replay.items.len(), 3);
    assert_eq!(
        replay.items[1].item["message"]["content"][0]["text"],
        "summary"
    );
    assert_eq!(
        finish_run(
            &fixture.pool,
            run.fence,
            compacted(&run, 0, "different summary")
        )
        .await?,
        FinishState::HistoryMismatch
    );
    Ok(())
}

#[tokio::test]
async fn retry_verifies_digest_and_stale_head_fails_run() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(10_000).await?;
    let first = fixture.claim().await?;
    for _ in 0..2 {
        assert_eq!(
            finish_run(&fixture.pool, first.fence, completed(&first, 0, "answer")).await?,
            FinishState::Finished
        );
    }
    assert_eq!(
        finish_run(
            &fixture.pool,
            first.fence,
            completed(&first, 0, "different")
        )
        .await?,
        FinishState::HistoryMismatch
    );
    assert_eq!(
        fixture
            .events(run_id)
            .await?
            .iter()
            .filter(|event| event.1 == "run.succeeded")
            .count(),
        1
    );
    assert!(matches!(
        fixture
            .submit_input(first.session_id, 10_000, "next", "follow-up")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let second = fixture.claim().await?;
    assert_eq!(
        finish_run(&fixture.pool, second.fence, completed(&second, 0, "stale")).await?,
        FinishState::Finished
    );
    let failed = fixture.snapshot(second.fence.run_id).await?;
    assert_eq!(failed.status, "failed");
    assert_eq!(failed.failure_code.as_deref(), Some("internal"));
    let history = load_history(&fixture.pool, fixture.app, first.session_id)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, 2);
    assert_eq!(history.items.len(), 2);
    assert_eq!(
        history.items[1].item["message"]["content"][0]["text"],
        "answer"
    );
    Ok(())
}

async fn assert_empty_history(fixture: &Fixture, session: SessionId) -> TestResult {
    let history = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(history.head_seq, 0);
    assert!(history.items.is_empty());
    Ok(())
}
