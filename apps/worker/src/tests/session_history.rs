use patina_contracts::v1::{RunEvent, RunResult};
use patina_store::{
    retention::{delete_expired_runs, delete_pending_session_batch, purge_expired_run_events},
    session_history::{HistoryTurn, load_history, load_history_within},
    sessions::{RequestSessionDeletionOutcome, request_session_deletion},
};

use super::*;

mod commit;
mod context_pressure;
mod replay;
mod retention;

fn completed(run: &ClaimedRun, base_seq: i64, text: &str) -> Finished {
    let stored = |mut message: Message| {
        message.created = 0;
        json!({"version": 1, "message": message})
    };
    Finished::SucceededWithHistory(
        RunResult::Text {
            text: text.into(),
            citations: Vec::new(),
        },
        HistoryTurn {
            compaction: None,
            session_id: run.session_id,
            base_seq,
            provider: "test".into(),
            model: "scripted".into(),
            items: vec![
                stored(Message::user().with_text("one")),
                stored(Message::assistant().with_text(text)),
            ],
        },
    )
}

async fn context_history(
    fixture: &Fixture,
    text: &str,
) -> TestResult<(SessionId, patina_store::session_history::SessionHistory)> {
    let session = fixture.session().await?;
    assert!(matches!(
        fixture.submit_input(session, 10_000, "first", text).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let first = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &first,
        &CancellationToken::new(),
        &FakeProvider::recording([Script::TextWithThinking]),
    )
    .await;
    let old = load_history(&fixture.pool, fixture.app, session)
        .await?
        .unwrap();
    assert_eq!(old.head_seq, 3);
    Ok((session, old))
}

async fn context_claim(fixture: &Fixture, session: SessionId) -> TestResult<ClaimedRun> {
    assert!(matches!(
        fixture
            .submit_input(session, 10_000, "context-next", "follow-up")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    fixture.claim().await
}
