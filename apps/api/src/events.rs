#[cfg(feature = "openapi")]
pub(super) mod openapi;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
    vec,
};

use axum::{
    Extension,
    body::{Body, Bytes},
    extract::{Path, RawQuery, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use futures_util::stream::try_unfold;
use patina_contracts::{
    ApplicationId, RunId, RunStatus,
    admin::AdminRunEvent,
    v1::{ErrorCode, InvalidRunEvent, RunEvent},
};
use patina_store::{
    StoreError,
    events::{
        EventAccess, RunEvent as StoredEvent, RunProgress, RunProgressOutcome,
        deliver_terminal_event, find_operator_run_progress, find_run_progress_with_access,
        list_run_events_with_access,
    },
    notifications::{RunWake, RunWakeups},
    runs::find_run,
};
use serde::Serialize;
use sqlx::PgPool;
use thiserror::Error;
use tokio::time::{Instant, sleep_until};

use crate::{
    error::ApiError,
    extract::{ResourceId, Scope},
    resources::timestamp,
    runs::run_not_found,
    ui_projection,
};

const PAGE_SIZE: i64 = 200;
const HEARTBEAT: Duration = Duration::from_secs(15);
const MAX_STREAMS: usize = 1_024;
const MAX_APPLICATION_STREAMS: usize = 128;

#[derive(Clone)]
pub(crate) struct StreamWakeups(pub Duration, pub RunWakeups);

/// Open event streams per API process.
#[derive(Clone, Default)]
pub(crate) struct StreamPermits(Arc<Mutex<OpenStreams>>);

#[derive(Default)]
struct OpenStreams {
    total: usize,
    by_application: HashMap<ApplicationId, usize>,
}

struct StreamPermit {
    permits: StreamPermits,
    application_id: ApplicationId,
}

impl StreamPermits {
    fn acquire(&self, application_id: ApplicationId) -> Option<StreamPermit> {
        let mut open = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let application = open
            .by_application
            .get(&application_id)
            .copied()
            .unwrap_or(0);
        if open.total >= MAX_STREAMS || application >= MAX_APPLICATION_STREAMS {
            return None;
        }
        open.total += 1;
        open.by_application.insert(application_id, application + 1);
        Some(StreamPermit {
            permits: self.clone(),
            application_id,
        })
    }
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        let mut open = self
            .permits
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        open.total = open.total.saturating_sub(1);
        if let Some(count) = open.by_application.get_mut(&self.application_id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                open.by_application.remove(&self.application_id);
            }
        }
    }
}

pub(crate) async fn events(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(run_id): ResourceId,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    Extension(wakeups): Extension<StreamWakeups>,
    Extension(permits): Extension<StreamPermits>,
) -> Result<Response, ApiError> {
    let cursor = parse_cursor(query.as_deref(), &headers)?;
    stream_run(
        pool,
        &permits,
        StreamScope::Application(&scope),
        RunId(run_id),
        &wakeups,
        cursor,
        StreamFormat::Canonical,
    )
    .await
}

pub(crate) async fn ui_stream(
    State(pool): State<PgPool>,
    scope: Scope,
    ResourceId(run_id): ResourceId,
    Extension(wakeups): Extension<StreamWakeups>,
    Extension(permits): Extension<StreamPermits>,
    Path(message_id): Path<String>,
) -> Result<Response, ApiError> {
    stream_run(
        pool,
        &permits,
        StreamScope::Application(&scope),
        RunId(run_id),
        &wakeups,
        0,
        StreamFormat::Ui {
            opening_id: Some(message_id),
        },
    )
    .await
}

pub(crate) enum StreamFormat {
    Canonical,
    Operator,
    Ui { opening_id: Option<String> },
}

impl StreamFormat {
    const fn access(&self) -> EventAccess {
        match self {
            Self::Operator => EventAccess::Operator,
            Self::Canonical | Self::Ui { .. } => EventAccess::Application,
        }
    }
}

enum StreamScope<'a> {
    Application(&'a Scope),
    Operator,
}

pub(crate) async fn admin_events(
    State(pool): State<PgPool>,
    ResourceId(run_id): ResourceId,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    Extension(wakeups): Extension<StreamWakeups>,
    Extension(permits): Extension<StreamPermits>,
) -> Result<Response, ApiError> {
    let cursor = parse_cursor(query.as_deref(), &headers)?;
    stream_run(
        pool,
        &permits,
        StreamScope::Operator,
        RunId(run_id),
        &wakeups,
        cursor,
        StreamFormat::Operator,
    )
    .await
}

pub(crate) async fn operator_progress(
    pool: &PgPool,
    run_id: RunId,
) -> Result<RunProgress, ApiError> {
    match find_operator_run_progress(pool, run_id).await? {
        RunProgressOutcome::Found(progress) => Ok(progress),
        RunProgressOutcome::Missing => Err(run_not_found()),
    }
}

async fn stream_run(
    pool: PgPool,
    permits: &StreamPermits,
    scope: StreamScope<'_>,
    run_id: RunId,
    wakeups: &StreamWakeups,
    cursor: i32,
    format: StreamFormat,
) -> Result<Response, ApiError> {
    let progress = match scope {
        StreamScope::Application(scope) => {
            let scope = scope.as_store_scope();
            let run = find_run(&pool, scope, run_id)
                .await?
                .ok_or_else(run_not_found)?;
            RunProgress {
                application_id: scope.application_id,
                status: run.run.status,
                last_event_seq: run.last_event_seq,
                events_purged: run.events_purged_at.is_some(),
            }
        }
        StreamScope::Operator => operator_progress(&pool, run_id).await?,
    };
    let ui = matches!(format, StreamFormat::Ui { .. });
    if progress.events_purged && (ui || cursor < progress.last_event_seq) {
        return Err(cursor_expired());
    }
    let cache_control = if matches!(format, StreamFormat::Operator) {
        "no-store, no-transform"
    } else {
        "no-cache, no-transform"
    };

    let permit = permits.acquire(progress.application_id).ok_or_else(|| {
        ApiError::retry(
            ErrorCode::CapacityExceeded,
            "Too many event streams are open; close one or retry later.",
            5,
        )
    })?;
    let replay = Replay {
        _permit: permit,
        pool,
        application_id: progress.application_id,
        run_id,
        format,
        cursor,
        terminal_seq: is_terminal(progress.status).then_some(progress.last_event_seq),
        page: Vec::new().into_iter(),
        wake: wakeups.1.subscribe(run_id),
        poll_interval: wakeups.0,
        next_poll: Instant::now(),
        last_write: Instant::now(),
    };
    let stream = try_unfold(Some(replay), |replay| async move {
        let Some(mut replay) = replay else {
            return Ok(None);
        };
        match replay.next_chunk().await.inspect_err(|error| {
            tracing::error!(run_id = %replay.run_id.0, %error, "run event stream failed");
        })? {
            Some(chunk) => Ok(Some((chunk, Some(replay)))),
            None if matches!(replay.format, StreamFormat::Ui { .. }) => Ok(Some((
                Bytes::from_static(ui_projection::DONE.as_bytes()),
                None,
            ))),
            None => Ok::<_, StreamError>(None),
        }
    });
    let mut response = (
        [
            ("content-type", "text/event-stream; charset=utf-8"),
            ("cache-control", cache_control),
            ("connection", "keep-alive"),
            ("x-accel-buffering", "no"),
        ],
        Body::from_stream(stream),
    )
        .into_response();
    if ui {
        response.headers_mut().insert(
            "x-vercel-ai-ui-message-stream",
            HeaderValue::from_static("v1"),
        );
    }
    Ok(response)
}

fn parse_cursor(query: Option<&str>, headers: &HeaderMap) -> Result<i32, ApiError> {
    let invalid = || ApiError::validation("request");
    let mut after = url::form_urlencoded::parse(query.unwrap_or_default().as_bytes())
        .filter(|(key, _)| key == "after");
    if let Some((_, value)) = after.next() {
        if after.next().is_some() {
            return Err(invalid());
        }
        return cursor_number(&value).ok_or_else(invalid);
    }
    let mut values = headers.get_all("last-event-id").iter();
    let Some(value) = values.next() else {
        return Ok(0);
    };
    if values.next().is_some() {
        return Err(invalid());
    }
    value
        .to_str()
        .ok()
        .and_then(cursor_number)
        .ok_or_else(invalid)
}

pub(crate) fn cursor_number(value: &str) -> Option<i32> {
    if !(1..=9).contains(&value.len()) || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok()
}

pub(crate) fn cursor_expired() -> ApiError {
    ApiError::new(
        StatusCode::GONE,
        ErrorCode::CursorExpired,
        "The events of this run are no longer stored; read the run for its outcome.",
    )
}

pub(crate) fn is_terminal(status: RunStatus) -> bool {
    matches!(
        status,
        RunStatus::Succeeded | RunStatus::Failed | RunStatus::Cancelled
    )
}

pub(crate) async fn wait_for_terminal(
    pool: &PgPool,
    application_id: ApplicationId,
    run_id: RunId,
    wakeups: &StreamWakeups,
) -> Result<bool, StoreError> {
    let mut wake = wakeups.1.subscribe(run_id);
    loop {
        match find_run_progress_with_access(pool, application_id, EventAccess::Application, run_id)
            .await?
        {
            RunProgressOutcome::Found(progress) if is_terminal(progress.status) => return Ok(true),
            RunProgressOutcome::Found(_) => {
                tokio::select! {
                    biased;
                    () = wake.changed() => {}
                    () = sleep_until(Instant::now() + wakeups.0) => {}
                }
            }
            RunProgressOutcome::Missing => return Ok(false),
        }
    }
}

#[derive(Debug, Error)]
enum StreamError {
    #[error("event store read failed")]
    Store(#[from] StoreError),
    #[error("run disappeared during replay")]
    RunMissing,
    #[error("event ledger has a gap after sequence {0}")]
    Gap(i32),
    #[error(transparent)]
    InvalidEvent(#[from] InvalidRunEvent),
    #[error("event serialization failed")]
    Serialization(#[from] serde_json::Error),
}

struct Replay {
    _permit: StreamPermit,
    pool: PgPool,
    application_id: ApplicationId,
    run_id: RunId,
    format: StreamFormat,
    cursor: i32,
    terminal_seq: Option<i32>,
    page: vec::IntoIter<StoredEvent>,
    poll_interval: Duration,
    wake: RunWake,
    next_poll: Instant,
    last_write: Instant,
}

impl Replay {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>, StreamError> {
        if let StreamFormat::Ui { opening_id } = &mut self.format
            && let Some(message_id) = opening_id.take()
        {
            self.last_write = Instant::now();
            return Ok(Some(ui_projection::start(&message_id)?.into()));
        }
        let mut settled_seq = None;
        loop {
            if let Some(mut record) = self.page.next() {
                deliver_terminal_event(&self.pool, &mut record).await?;
                let chunk = self.event_chunk(record)?;
                if chunk.is_empty() {
                    continue;
                }
                return Ok(Some(chunk));
            }

            tokio::select! {
                biased;
                () = self.wake.changed() => {}
                () = sleep_until(self.next_poll) => {}
            }
            self.next_poll = Instant::now();
            self.page = list_run_events_with_access(
                &self.pool,
                self.application_id,
                self.format.access(),
                self.run_id,
                self.cursor,
                PAGE_SIZE,
            )
            .await?
            .into_iter();
            if !self.page.as_slice().is_empty() {
                settled_seq = None;
                continue;
            }
            if self.terminal_seq.is_some_and(|seq| self.cursor >= seq) {
                return Ok(None);
            }
            if let Some(seq) = settled_seq {
                return if self.cursor < seq {
                    Err(StreamError::Gap(self.cursor))
                } else {
                    Ok(None)
                };
            }

            let RunProgressOutcome::Found(progress) = find_run_progress_with_access(
                &self.pool,
                self.application_id,
                self.format.access(),
                self.run_id,
            )
            .await?
            else {
                return Err(StreamError::RunMissing);
            };
            if is_terminal(progress.status) {
                self.terminal_seq = Some(progress.last_event_seq);
            }
            if self.terminal_seq.is_some()
                || progress.status == RunStatus::NeedsAttention
                || (matches!(self.format, StreamFormat::Ui { .. })
                    && self.cursor < progress.last_event_seq)
            {
                // An event can land between the empty page and this status read.
                settled_seq = Some(progress.last_event_seq);
                continue;
            }

            let now = Instant::now();
            self.next_poll = now + self.poll_interval;
            if now.duration_since(self.last_write) >= HEARTBEAT {
                self.last_write = now;
                return Ok(Some(Bytes::from_static(b": ping\n\n")));
            }
        }
    }

    fn event_chunk(&mut self, record: StoredEvent) -> Result<Bytes, StreamError> {
        if self.cursor.checked_add(1) != Some(record.seq) {
            return Err(StreamError::Gap(self.cursor));
        }
        let seq = record.seq;
        let (chunk, terminal) = if matches!(self.format, StreamFormat::Operator) {
            let event = operator_event(record);
            let terminal = matches!(
                event.r#type.as_str(),
                "run.succeeded" | "run.failed" | "run.cancelled"
            );
            (sse_event(seq, &event.r#type, &event)?, terminal)
        } else {
            let event = RunEvent::from_payload(
                record.run_id,
                seq,
                timestamp(record.created_at),
                &record.r#type,
                record.payload,
            )?;
            let chunk = if matches!(self.format, StreamFormat::Ui { .. }) {
                ui_projection::project(&event)?.into()
            } else {
                sse_event(seq, &record.r#type, &event)?
            };
            (chunk, event.is_terminal())
        };
        self.cursor = seq;
        if terminal {
            self.terminal_seq = Some(seq);
        }
        self.last_write = Instant::now();
        Ok(chunk)
    }
}

pub(crate) fn operator_event(record: StoredEvent) -> AdminRunEvent {
    AdminRunEvent {
        v: 1,
        run_id: record.run_id,
        seq: record.seq,
        at: timestamp(record.created_at),
        r#type: record.r#type,
        payload: record.payload,
    }
}

fn sse_event(seq: i32, kind: &str, event: &impl Serialize) -> Result<Bytes, serde_json::Error> {
    let data = serde_json::to_string(event)?;
    Ok(format!("id: {seq}\nevent: {kind}\ndata: {data}\n\n").into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_permits_cap_each_application_and_return_on_drop() {
        let permits = StreamPermits::default();
        let busy = ApplicationId(uuid::Uuid::from_u128(1));
        let other = ApplicationId(uuid::Uuid::from_u128(2));
        let held: Vec<_> = (0..MAX_APPLICATION_STREAMS)
            .map_while(|_| permits.acquire(busy))
            .collect();
        assert_eq!(held.len(), MAX_APPLICATION_STREAMS);
        assert!(permits.acquire(busy).is_none());
        assert!(permits.acquire(other).is_some());
        drop(held);
        assert!(permits.acquire(busy).is_some());
        assert_eq!(
            permits
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .total,
            0
        );
    }
}
