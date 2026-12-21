use super::*;
use oi_kit_provider_types::conversation::message::Message;
use patina_contracts::{
    SessionId,
    v1::{ContextTrimmed, FailureCode, LimitReason, RunFailure},
};
use patina_store::{
    execution::{FinishState, Finished, RunFence, expire_parked_runs, finish_run_with_history},
    limit_waits,
    mcp_tasks::Parked,
    session_history::{HistoryTurn, PartialTurn, PendingTool, load_history},
};
use rmcp::model::{CallToolRequestParams, CallToolResult, ContentBlock};

async fn claim(f: &Fixture) -> TestResult<(RunFence, SessionId)> {
    let run = run_messages::claimed(f).await?;
    let record = find_run(&f.pool, f.scope("tenant"), run.run_id)
        .await?
        .ok_or("missing run")?;
    Ok((run, record.run.session_id))
}

fn interrupted(session_id: SessionId, text: &str) -> PartialTurn {
    let mut assistant = Message::assistant().with_text(text);
    for id in ["done", "sent", "later"] {
        assistant = assistant.with_tool_request(id, Ok(CallToolRequestParams::new("lookup")));
    }
    let mut response = Message::user();
    for id in ["done", "sent", "later"] {
        response = response.with_tool_response(
            id,
            Ok(CallToolResult::success(vec![ContentBlock::text(
                if id == "done" { "settled" } else { "reserved" },
            )])),
        );
    }
    let items: Vec<_> = [Message::user().with_text("request"), assistant, response]
        .into_iter()
        .map(|mut message| {
            message.created = 1;
            json!({"version":1,"message":message})
        })
        .collect();
    PartialTurn {
        turn: HistoryTurn {
            session_id,
            base_seq: 0,
            provider: "openai".into(),
            model: "fixture".into(),
            compaction: Some(items.clone()),
            items,
        },
        pending: vec![
            PendingTool {
                index: 1,
                id: "sent".into(),
                started: true,
            },
            PendingTool {
                index: 2,
                id: "later".into(),
                started: false,
            },
        ],
    }
}

fn failed() -> Finished {
    Finished::Failed(RunFailure {
        code: FailureCode::ProviderError,
        message: "provider failed".into(),
        reason: None,
    })
}

#[tokio::test]
async fn cancellation_wins_failure_and_commits_one_paired_turn_by_digest() -> TestResult {
    let f = Fixture::new(4, None).await?;
    let (run, session) = claim(&f).await?;
    request_run_cancel(&f.pool, f.scope("tenant"), run.run_id).await?;
    for (text, expected) in [
        ("kept", FinishState::Finished),
        ("kept", FinishState::Finished),
        ("different", FinishState::HistoryMismatch),
    ] {
        assert_eq!(
            finish_run_with_history(
                &f.pool,
                run,
                failed(),
                ContextTrimmed::default(),
                Some(interrupted(session, text))
            )
            .await?,
            expected
        );
    }
    let history = load_history(&f.pool, f.id, session).await?.unwrap();
    assert_eq!(history.head_seq, 4);
    assert_eq!(history.items.len(), 4);
    assert_eq!(
        history.items[1].item["message"]["content"][0]["text"],
        "kept"
    );
    let results = history.items[2].item.to_string();
    assert!(results.contains("settled"));
    assert!(results.contains("Outcome unknown: the run ended while this call was in progress."));
    assert!(results.contains("Not run: the run was cancelled before this call started."));
    assert!(!results.contains("reserved"));
    assert_eq!(
        history.items[3].item["message"]["content"][0]["text"],
        "This turn ended without an answer: the run was cancelled."
    );
    Ok(())
}

#[tokio::test]
async fn only_a_live_fence_with_completed_steps_can_append_a_failure() -> TestResult {
    let f = Fixture::new(4, None).await?;
    let (run, session) = claim(&f).await?;
    let stale = RunFence {
        fence: run.fence + 1,
        ..run
    };
    assert_eq!(
        finish_run_with_history(
            &f.pool,
            stale,
            failed(),
            ContextTrimmed::default(),
            Some(interrupted(session, "stale"))
        )
        .await?,
        FinishState::FenceLost
    );
    assert_eq!(
        load_history(&f.pool, f.id, session)
            .await?
            .unwrap()
            .head_seq,
        0
    );
    assert_eq!(
        finish_run_with_history(
            &f.pool,
            run,
            failed(),
            ContextTrimmed::default(),
            Some(interrupted(session, "saved"))
        )
        .await?,
        FinishState::Finished
    );
    let history = load_history(&f.pool, f.id, session).await?.unwrap();
    assert_eq!(
        history.items[3].item["message"]["content"][0]["text"],
        "This turn ended without an answer: the run failed."
    );
    let (empty, other) = claim(&f).await?;
    assert_eq!(
        finish_run_with_history(
            &f.pool,
            empty,
            Finished::Cancelled,
            ContextTrimmed::default(),
            None
        )
        .await?,
        FinishState::Finished
    );
    assert_eq!(
        load_history(&f.pool, f.id, other).await?.unwrap().head_seq,
        0
    );
    Ok(())
}

#[tokio::test]
async fn attention_and_limit_wait_publish_only_on_expiry() -> TestResult {
    for attention in [false, true] {
        let f = Fixture::new(4, None).await?;
        let (run, session) = claim(&f).await?;
        let partial = interrupted(session, "saved");
        if attention {
            assert_eq!(
                finish_run_with_history(
                    &f.pool,
                    run,
                    Finished::NeedsAttention,
                    ContextTrimmed::default(),
                    Some(partial)
                )
                .await?,
                FinishState::Finished
            );
        } else {
            assert_eq!(
                limit_waits::park_with_history(
                    &f.pool,
                    run,
                    LimitReason::ModelCalls,
                    None,
                    Some(&partial)
                )
                .await?,
                Parked::Parked
            );
        }
        assert_eq!(
            load_history(&f.pool, f.id, session)
                .await?
                .unwrap()
                .head_seq,
            0
        );
        query("UPDATE run r SET attention_at=attention_at-make_interval(hours=>a.attention_timeout_hours+1),
            limit_wait_at=limit_wait_at-make_interval(hours=>a.attention_timeout_hours+1)
            FROM application a WHERE (r.application_id,r.id)=($1,$2) AND a.id=r.application_id")
            .bind(f.id.0).bind(run.run_id.0).execute(&f.pool).await?;
        if attention {
            assert_eq!(expire_parked_runs(&f.pool, Some(f.id), 1).await?, 1);
        } else {
            assert_eq!(limit_waits::maintain(&f.pool, Some(f.id), 1).await?, 1);
        }
        let history = load_history(&f.pool, f.id, session).await?.unwrap();
        assert_eq!(
            history.items[3].item["message"]["content"][0]["text"],
            "This turn ended without an answer: the run expired."
        );
        assert!(
            history.items[2]
                .item
                .to_string()
                .contains("Not run: the run expired before this call started.")
        );
    }
    Ok(())
}
