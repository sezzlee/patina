use super::*;
use patina_contracts::v1::ContextTrimmed;
use patina_store::{
    execution::finish_run_with_history,
    session_history::{HistoryTurn, PartialTurn, load_history},
};
use rmcp::model::{CallToolResult, ContentBlock};

const OMITTED: &str = "Result omitted: the provider rejected the request that contained it.";
const CANCELLED: &str = "This turn ended without an answer: the run was cancelled.";
const IMAGE: &str = "bm90LWFuLWltYWdl";

fn rejection() -> Result<Message, ProviderError> {
    Err(ProviderError::InvalidValue("invalid image".into()))
}

fn answer() -> Message {
    Message::assistant().with_text("recovered")
}

async fn claim(f: &Fixture, session: SessionId, text: &str) -> TestResult<ClaimedRun> {
    assert!(matches!(
        f.submit_input(session, 60_000, text, text).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    f.claim().await
}

// The current worker normally strips tool images on save. Exercise a stored
// image through the same fenced partial-turn commit used by a stopped run.
async fn interrupted_image(f: &Fixture, provider: &str) -> TestResult<SessionId> {
    query("UPDATE profile_revision SET capabilities = '{\"imageInput\":true}' WHERE profile_id=$1")
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    let session = f.session().await?;
    let run = claim(f, session, "Inspect").await?;
    let result = CallToolResult::success(vec![
        ContentBlock::text("bad payload"),
        ContentBlock::image(IMAGE, "image/png"),
    ]);
    let items = [
        Message::user().with_text("Inspect"),
        turn(&[("image", "test_tool", json!({"argument":"inspect"}))]),
        Message::user().with_tool_response("image", Ok(result)),
    ]
    .into_iter()
    .map(|message| json!({"version":1, "message":message}))
    .collect();
    let partial = PartialTurn::from_answer(HistoryTurn {
        session_id: session,
        base_seq: 0,
        provider: provider.into(),
        model: "scripted".into(),
        items,
        compaction: None,
    });
    request_run_cancel(&f.pool, f.scope(), run.fence.run_id).await?;
    assert_eq!(
        finish_run_with_history(
            &f.pool,
            run.fence,
            Finished::Cancelled,
            ContextTrimmed::default(),
            Some(partial)
        )
        .await?,
        FinishState::Finished
    );
    Ok(session)
}

async fn follow(
    f: &Fixture,
    session: SessionId,
    input: &str,
    steps: impl IntoIterator<Item = Result<Message, ProviderError>>,
) -> TestResult<(RunRow, Vec<RecordedPrompt>)> {
    let run = claim(f, session, input).await?;
    let catalog = catalog(false);
    let provider = ProviderScript::new(&catalog, steps);
    run_with_tools(
        f,
        &run,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &FakeTools::default(),
        None,
    )
    .await;
    let row = f.snapshot(run.fence.run_id).await?;
    Ok((row, provider.prompts.into_inner().unwrap()))
}

#[tokio::test]
async fn accepted_repair_replays_the_wire_prefix_and_success_stops_recovery() -> TestResult {
    let f = Fixture::new(None).await?;
    let session = interrupted_image(&f, "openai").await?;
    let (row, requests) = follow(&f, session, "Continue", [rejection(), Ok(answer())]).await?;
    assert_eq!(row.status, "succeeded");
    let [first, retry] = requests.as_slice() else {
        panic!("expected one retry")
    };
    assert!(std::str::from_utf8(&first.wire)?.contains(IMAGE));
    let wire = std::str::from_utf8(&retry.wire)?;
    assert!(!wire.contains(IMAGE) && !wire.contains("bad payload"));
    assert!(wire.contains(OMITTED) && wire.contains(CANCELLED) && wire.contains("Continue"));
    assert_eq!(first.messages[3..], retry.messages[3..]);
    let (row, next) = follow(&f, session, "Again", [Ok(answer())]).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(next.len(), 1);
    assert!(next[0].wire.starts_with(&retry.wire));

    let (row, rejected) = follow(&f, session, "Invalid", [rejection(), Ok(answer())]).await?;
    assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
    assert_eq!(rejected.len(), 1);
    Ok(())
}

#[tokio::test]
async fn second_rejection_leaves_the_interrupted_history_unchanged() -> TestResult {
    let f = Fixture::new(None).await?;
    let session = interrupted_image(&f, "openai").await?;
    let history = async || -> TestResult<_> {
        let saved = load_history(&f.pool, f.app, session).await?.unwrap();
        Ok((
            saved.head_seq,
            saved.items.into_iter().map(|m| m.item).collect::<Vec<_>>(),
        ))
    };
    let before = history().await?;
    let (row, requests) = follow(
        &f,
        session,
        "Continue",
        [rejection(), rejection(), Ok(answer())],
    )
    .await?;
    assert_eq!(requests.len(), 2);
    assert!(std::str::from_utf8(&requests[1].wire)?.contains(OMITTED));
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
    assert_eq!(history().await?, before);
    Ok(())
}

#[tokio::test]
async fn cancelled_after_acceptance_commits_repair_and_pending_outcomes() -> TestResult {
    let f = Fixture::new(None).await?;
    let session = interrupted_image(&f, "anthropic").await?;
    let claim = claim(&f, session, "Continue").await?;
    let catalog = catalog(false);
    let provider = ProviderScript::new(
        &catalog,
        [
            rejection(),
            Ok(turn(&[
                ("b", "test_tool", json!({"argument":"second"})),
                ("c", "test_tool", json!({"argument":"last"})),
            ])),
        ],
    );
    let id = claim.fence.run_id;
    run_with_tools(
        &f,
        &claim,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &CancelDuringCall(&f, id),
        None,
    )
    .await;
    assert_eq!(f.snapshot(id).await?.status, "cancelled");
    let (row, next) = follow(&f, session, "Again", [Ok(answer())]).await?;
    assert_eq!(row.status, "succeeded");
    let wire = std::str::from_utf8(&next[0].wire)?;
    assert_eq!(wire.matches(CANCELLED).count(), 2);
    assert!(wire.contains("Outcome unknown:") && wire.contains("Not run:"));
    assert!(wire.contains(OMITTED) && !wire.contains(IMAGE));
    Ok(())
}

#[tokio::test]
async fn one_retry_repairs_both_consecutive_interruptions() -> TestResult {
    let f = Fixture::new(None).await?;
    let session = interrupted_image(&f, "openai").await?;
    let second = claim(&f, session, "Read page").await?;
    let catalog = catalog(false);
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[(
                "page",
                "test_tool",
                json!({"argument":"inspect"}),
            )])),
            Err(ProviderError::ServerError("unavailable".into())),
        ],
    );
    let images = ImageTools {
        image_data: IMAGE.into(),
        failed_image_data: String::new(),
    };
    run_with_tools(
        &f,
        &second,
        &CancellationToken::new(),
        &provider,
        &catalog,
        &images,
        None,
    )
    .await;
    assert_eq!(f.snapshot(second.fence.run_id).await?.status, "failed");
    let (row, requests) = follow(&f, session, "Continue", [rejection(), Ok(answer())]).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(requests.len(), 2);
    let first = std::str::from_utf8(&requests[0].wire)?;
    assert!(first.contains(IMAGE) && first.contains("page caption"));
    let retry = std::str::from_utf8(&requests[1].wire)?;
    assert_eq!(retry.matches(OMITTED).count(), 2);
    assert!(!retry.contains(IMAGE) && !retry.contains("page caption"));
    assert!(retry.contains(CANCELLED) && retry.contains("the run failed."));
    Ok(())
}

#[tokio::test]
async fn repair_waits_for_call_budget_and_resumes_with_the_edited_request() -> TestResult {
    use patina_contracts::v1::ResumeRunRequest;
    use patina_store::limit_waits::{self, Resume};
    let f = Fixture::new(None).await?;
    query("UPDATE profile_revision SET max_model_calls=1 WHERE profile_id=$1")
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    let session = interrupted_image(&f, "openai").await?;
    let run = claim(&f, session, "Continue").await?;
    let id = run.fence.run_id;
    let catalog = catalog(false);
    let provider = ProviderScript::new(&catalog, [rejection(), Ok(answer())]);
    let stop = CancellationToken::new();
    let tools = FakeTools::default();
    run_with_tools(&f, &run, &stop, &provider, &catalog, &tools, None).await;
    assert_eq!(provider.prompts.lock().unwrap().len(), 1);
    assert_eq!(
        f.events(id).await?.last().unwrap().2["limit"]["reason"],
        "model_calls"
    );
    assert_eq!(
        limit_waits::resume(
            &f.pool,
            f.scope(),
            id,
            "retry",
            ResumeRunRequest {
                extra_model_calls: Some(1),
                extra_usd: None,
            }
        )
        .await?,
        Resume::Accepted
    );
    run_with_tools(
        &f,
        &f.claim().await?,
        &stop,
        &provider,
        &catalog,
        &tools,
        None,
    )
    .await;
    assert_eq!(f.snapshot(id).await?.status, "succeeded");
    let requests = provider.prompts.into_inner().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(std::str::from_utf8(&requests[1].wire)?.contains(OMITTED));
    Ok(())
}
