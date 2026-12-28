use super::*;
pub(super) use crate::agent::resources::is_observation;
use patina_store::execution::{recover_expired_runs, release_for_recovery};

#[tokio::test]
async fn resource_snapshots_keep_wire_prefix_through_takeover_recovery_and_next_turn() -> TestResult
{
    let fixture = Fixture::new(None).await?;
    sqlx::query("UPDATE profile_revision SET max_model_calls=4 WHERE profile_id=$1")
        .bind(&fixture.profile.0)
        .execute(&fixture.pool)
        .await?;
    let run = fixture.enqueue(60_000).await?;
    let claim = fixture.claim().await?;
    let worker = fixture.worker();
    let mut first = RecordingProvider::new("openai", []);
    first.pending = Some(tokio::sync::Notify::new());
    tokio::select! {
        () = run_agent(&worker, &claim, &first) => return Err("stream did not start".into()),
        () = first.pending.as_ref().unwrap().notified() => {}
    }
    let original = first.recorded();
    release_for_recovery(&fixture.pool, claim.fence).await?;
    recover_expired_runs(&fixture.pool, Some(fixture.app)).await?;
    let retry = fixture.claim().await?;
    assert!(retry.resumed);
    let answer = || {
        (
            vec![Message::assistant().with_text("done")],
            Some(usage_with_finish(Some("stop"))),
        )
    };
    let provider = RecordingProvider::new(
        "openai",
        [
            (
                vec![Message::assistant().with_text("draft")],
                Some(usage_with_finish(Some("length"))),
            ),
            answer(),
            answer(),
        ],
    );
    run_agent(&worker, &retry, &provider).await;
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    fixture
        .submit_input(claim.session_id, None, "next", "continue")
        .await?;
    run_agent(&worker, &fixture.claim().await?, &provider).await;
    let tree = patina_store::evidence::tree(
        &fixture.pool,
        patina_store::evidence::Access::Actor(fixture.scope()),
        run.0,
    )
    .await?
    .unwrap();
    let mut chats: Vec<_> = tree
        .spans
        .iter()
        .filter(|s| s.name == "chat")
        .map(|s| &s.attributes)
        .collect();
    chats.sort_by_key(|a| a["patina.request.ordinal"].as_i64());
    assert_eq!(chats.len(), 3);
    assert_ne!(chats[0]["patina.attempt.id"], chats[1]["patina.attempt.id"]);
    for (index, chat) in chats.iter().enumerate() {
        assert_eq!(
            chat["patina.generation.id"],
            chats[0]["patina.generation.id"]
        );
        assert_eq!(chat["patina.generation.attempt"], index + 1);
    }
    assert_eq!(chats[2]["patina.prefix.change"], "extended");
    let requests = provider.recorded();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].wire, original[0].wire);
    for pair in requests.windows(2) {
        assert!(pair[1].wire.starts_with(&pair[0].wire));
    }
    for (index, calls) in [4, 2, 4].into_iter().enumerate() {
        let wire = std::str::from_utf8(&requests[index].wire)?;
        assert_eq!(wire.matches("Resources at decision").count(), index + 1);
        assert!(!wire.contains("root-ledger-v2"));
        let last = requests[index].messages.last().unwrap();
        assert!(!last.metadata.user_visible);
        let note = last.content[0].as_text().unwrap();
        assert!(note.contains(&format!("Model attempts remaining: {calls}")));
        assert!(note.contains("Max output tokens per generation: 128"));
        assert!(note.contains("Execution time remaining:"));
        assert!(!note.contains("credits"));
    }
    Ok(())
}
