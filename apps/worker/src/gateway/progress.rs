use std::{future::Future, time::Duration};

use patina_store::execution::{LeaseState, RunFence, append_run_event};
use patina_tools::mcp::Progress;
use serde_json::{Map, Value, json};
use sqlx::PgPool;
use tokio::{
    sync::watch,
    time::{Instant, sleep_until},
};
use uuid::Uuid;

const INTERVAL: Duration = Duration::from_secs(1);
/// Events one call may publish; a long call keeps running, its later progress unreported.
const MAX_EVENTS: u32 = 600;

/// Drives one external tool call and publishes the server's progress as `mcp.progress`
/// events, at most one per `INTERVAL` and `MAX_EVENTS` in all, and always the latest.
///
/// Events are written between polls of the call, never beside it, so none can land after
/// the call returns and its `tool.completed` is written. Progress does not extend the call's
/// deadline, and a run that lost its fence or is being cancelled stops reporting.
pub(crate) async fn report<T>(
    pool: &PgPool,
    run: RunFence,
    tool_call: Option<Uuid>,
    mut updates: watch::Receiver<Option<Progress>>,
    call: impl Future<Output = T>,
) -> T {
    let mut call = std::pin::pin!(call);
    let mut reporting = tool_call.is_some();
    let mut next = Instant::now();
    let mut due: Option<Instant> = None;
    let mut published = 0;
    loop {
        tokio::select! {
            biased;
            output = &mut call => return output,
            () = sleep_until(due.unwrap_or(next)), if due.is_some() => {
                due = None;
                next = Instant::now() + INTERVAL;
                let Some(update) = updates.borrow_and_update().clone() else {
                    continue;
                };
                let Some(tool_call) = tool_call else { continue };
                published += 1;
                if published >= MAX_EVENTS {
                    reporting = false;
                }
                if !matches!(
                    append_run_event(pool, run, "mcp.progress", &event(tool_call, &update)).await,
                    Ok(LeaseState::Active)
                ) {
                    reporting = false;
                }
            }
            changed = updates.changed(), if reporting && due.is_none() => {
                if changed.is_ok() {
                    due = Some(next.max(Instant::now()));
                } else {
                    reporting = false;
                }
            }
        }
    }
}

fn event(tool_call: Uuid, update: &Progress) -> Value {
    let mut event = Map::from_iter([
        ("toolCallId".to_owned(), json!(tool_call)),
        ("progress".to_owned(), json!(update.progress)),
    ]);
    if let Some(total) = update.total {
        event.insert("total".into(), json!(total));
    }
    if let Some(message) = &update.message {
        event.insert("message".into(), json!(message));
    }
    Value::Object(event)
}
