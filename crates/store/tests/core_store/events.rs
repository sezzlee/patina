use super::*;
use patina_contracts::RunStatus;
use patina_store::{
    events::{RunProgressOutcome, find_run_progress, list_run_events},
    sessions::blocking_run,
};

#[tokio::test]
async fn postgres_notifications_deliver_committed_dispatch_event_and_cancel_hints() -> TestResult {
    use patina_store::{
        execution::{RunFence, WorkerRegistration, run_has_cancel_request},
        notifications::{DISPATCH, RUN_CANCEL, RUN_EVENT},
        test_support::claim_run,
    };
    use sqlx::postgres::PgListener;

    let fixture = Fixture::new(4, None).await?;
    let scope = fixture.scope("tenant");
    let session = fixture.session(scope.tenant_id).await?;
    let input = json!({});
    let request = fixture.admission(session, "notify", &[1; 32], &input);
    let mut listener = PgListener::connect_with(&fixture.pool).await?;
    listener
        .listen_all([DISPATCH, RUN_EVENT, RUN_CANCEL])
        .await?;

    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &request).await? else {
        return Err("expected acceptance".into());
    };
    let run_id = accepted.run.id;
    let payload = run_id.0.to_string();
    tokio::time::timeout(DB_TIMEOUT, async {
        let mut seen = std::collections::HashSet::new();
        while seen.len() < 2 {
            let hint = listener.recv().await?;
            if hint.payload() == payload {
                seen.insert(hint.channel().to_owned());
            }
        }
        assert_eq!(seen, [DISPATCH.to_owned(), RUN_EVENT.to_owned()].into());
        Ok::<_, sqlx::Error>(())
    })
    .await??;

    let worker = WorkerRegistration {
        instance_id: uuid::Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 30_000).await?;
    let claimed = claim_run(&fixture.pool, &worker, Some(fixture.id), 60_000, 30_000)
        .await?
        .ok_or("expected claim")?;
    worker.expire(&fixture.pool).await?;
    assert_eq!(claimed.fence.run_id, run_id);
    assert!(!run_has_cancel_request(&fixture.pool, claimed.fence).await?);
    assert!(
        request_run_cancel(&fixture.pool, scope, run_id)
            .await?
            .is_some()
    );
    tokio::time::timeout(DB_TIMEOUT, async {
        loop {
            let hint = listener.recv().await?;
            if hint.channel() == RUN_CANCEL && hint.payload() == payload {
                return Ok::<_, sqlx::Error>(());
            }
        }
    })
    .await??;
    assert!(run_has_cancel_request(&fixture.pool, claimed.fence).await?);
    let stale = RunFence {
        fence: claimed.fence.fence - 1,
        ..claimed.fence
    };
    assert!(!run_has_cancel_request(&fixture.pool, stale).await?);
    Ok(())
}

#[tokio::test]
async fn queued_cancel_closes_the_run_and_the_event_is_visible_after_a_cursor() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let scope = fixture.scope("tenant");
    let session = fixture.session(scope.tenant_id).await?;
    let input = json!({});
    let request = fixture.admission(session, "key", &[1; 32], &input);
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &request).await? else {
        return Err("expected acceptance".into());
    };
    let run = accepted.run.id;
    let mut conn = fixture.pool.acquire().await?;
    assert_eq!(
        blocking_run(&mut conn, fixture.id, session).await?,
        Some(run)
    );
    let cancelled = request_run_cancel(&fixture.pool, scope, run)
        .await?
        .ok_or("run not found")?;
    assert_eq!(cancelled.run.status, RunStatus::Cancelled);
    assert!(cancelled.finished_at.is_some());
    assert_eq!(blocking_run(&mut conn, fixture.id, session).await?, None);
    request_run_cancel(&fixture.pool, scope, run).await?;
    let events = list_run_events(&fixture.pool, fixture.id, run, 1, 10).await?;
    assert_eq!(events.len(), 1);
    assert_eq!(
        (events[0].seq, events[0].r#type.as_str()),
        (2, "run.cancelled")
    );
    let RunProgressOutcome::Found(progress) =
        find_run_progress(&fixture.pool, fixture.id, run).await?
    else {
        return Err("missing run progress".into());
    };
    assert_eq!(
        (progress.status, progress.last_event_seq),
        (RunStatus::Cancelled, 2)
    );
    Ok(())
}
