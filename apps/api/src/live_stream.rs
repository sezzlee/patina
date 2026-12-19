use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Extension,
    body::{Body, Bytes},
    extract::State,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use futures_util::stream::try_unfold;
use patina_contracts::{
    RunId,
    admin::{
        LiveBoard, LiveBoardRun, LiveCapacityUpdate, LiveProviderScope, LiveRunsDelta,
        LiveStreamEvent, LiveWorker,
    },
    v1::ErrorCode,
};
use patina_store::admin::live;
use sqlx::PgPool;
use tokio::{
    sync::{Notify, watch},
    time::{Instant, sleep, sleep_until},
};

use crate::error::ApiError;

const DEBOUNCE: Duration = Duration::from_millis(250);
const FALLBACK_TICK: Duration = Duration::from_secs(3);
const KEEP_ALIVE: Duration = Duration::from_secs(15);
const CAPACITY_REFRESH: Duration = Duration::from_secs(10);
const SLOW_CLIENT: Duration = Duration::from_secs(30);
const MAX_STREAMS: usize = 16;

type Frame = Option<(Arc<LiveBoard>, u64)>;

#[derive(Clone)]
pub struct LiveBoardHub(Arc<Hub>);

struct Hub {
    debounce: Duration,
    tick: Duration,
    changed: Notify,
    capacity_revision: AtomicU64,
    frames: watch::Sender<Frame>,
    shutdown: watch::Sender<bool>,
    state: Mutex<HubState>,
}

#[derive(Default)]
struct HubState {
    refreshing: bool,
    streams: usize,
}

impl Default for LiveBoardHub {
    fn default() -> Self {
        Self::with_timing(DEBOUNCE, FALLBACK_TICK)
    }
}

impl LiveBoardHub {
    #[must_use]
    pub fn with_timing(debounce: Duration, tick: Duration) -> Self {
        Self(Arc::new(Hub {
            debounce,
            tick,
            changed: Notify::new(),
            capacity_revision: AtomicU64::new(0),
            frames: watch::channel(None).0,
            shutdown: watch::channel(false).0,
            state: Mutex::default(),
        }))
    }

    pub fn notify(&self) {
        self.0.changed.notify_one();
    }

    // The panel reads box hosts from the filtered snapshot. Its capacity event
    // must survive coalesced frames even when worker and permit counts match.
    pub fn notify_capacity(&self) {
        self.0.capacity_revision.fetch_add(1, Ordering::Relaxed);
        self.notify();
    }

    pub fn shutdown(&self) {
        self.0.shutdown.send_replace(true);
    }

    fn subscribe(&self, pool: &PgPool) -> Option<Subscription> {
        let mut state = self.0.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.streams >= MAX_STREAMS {
            return None;
        }
        state.streams += 1;
        if !state.refreshing {
            state.refreshing = true;
            tokio::spawn(refresh(Arc::clone(&self.0), pool.clone()));
        }
        drop(state);
        self.notify();
        Some(Subscription {
            hub: Arc::clone(&self.0),
            frames: self.0.frames.subscribe(),
            shutdown: self.0.shutdown.subscribe(),
        })
    }
}

// One task per process loads the board for every open stream. It stops when the
// last stream closes; the stream count and the flag share one lock so a stream
// that opens during the stop either sees the flag cleared and restarts it, or
// is counted before the task looks.
async fn refresh(hub: Arc<Hub>, pool: PgPool) {
    let mut shutdown = hub.shutdown.subscribe();
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            () = hub.changed.notified() => sleep(hub.debounce).await,
            () = sleep(hub.tick) => {}
            _ = shutdown.changed() => continue,
        }
        {
            let mut state = hub.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.streams == 0 {
                state.refreshing = false;
                return;
            }
        }
        let revision = hub.capacity_revision.load(Ordering::Relaxed);
        match live::board(&pool).await {
            Ok(board) => {
                hub.frames.send_replace(Some((Arc::new(board), revision)));
            }
            Err(error) => tracing::warn!(%error, "live board refresh failed"),
        }
    }
    hub.state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .refreshing = false;
}

struct Subscription {
    hub: Arc<Hub>,
    frames: watch::Receiver<Frame>,
    shutdown: watch::Receiver<bool>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut state = self
            .hub
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.streams = state.streams.saturating_sub(1);
    }
}

pub(crate) async fn board(State(pool): State<PgPool>) -> Result<impl IntoResponse, ApiError> {
    Ok(crate::no_store(axum::Json(live::board(&pool).await?)))
}

pub(crate) async fn stream(
    State(pool): State<PgPool>,
    Extension(hub): Extension<LiveBoardHub>,
) -> Result<Response, ApiError> {
    let subscription = hub.subscribe(&pool).ok_or_else(|| {
        ApiError::retry(
            ErrorCode::CapacityExceeded,
            "Too many live streams are open; close one or retry later.",
            5,
        )
    })?;
    let revision = hub.0.capacity_revision.load(Ordering::Relaxed);
    let board = live::board(&pool).await?;
    let client = Client::open(subscription, board, revision).map_err(|error| {
        tracing::error!(%error, "live board could not be encoded");
        ApiError::internal()
    })?;
    let body = try_unfold(client, |mut client| async move {
        Ok::<_, StreamError>(client.next_chunk().await?.map(|chunk| (chunk, client)))
    });
    Ok((
        [
            ("content-type", "text/event-stream; charset=utf-8"),
            ("cache-control", "no-store, no-transform"),
            ("connection", "keep-alive"),
            ("x-accel-buffering", "no"),
        ],
        Body::from_stream(body),
    )
        .into_response())
}

#[derive(Debug, thiserror::Error)]
enum StreamError {
    #[error("live event could not be encoded")]
    Encode(#[from] serde_json::Error),
}

struct Client {
    subscription: Subscription,
    opening: Option<Bytes>,
    sent: HashMap<RunId, LiveBoardRun>,
    capacity: (Vec<LiveWorker>, Vec<LiveProviderScope>),
    capacity_sent_at: Instant,
    capacity_revision: u64,
    truncated: bool,
    snapshot_at: DateTime<Utc>,
    next_keep_alive: Instant,
    yielded_at: Instant,
}

impl Client {
    fn open(
        subscription: Subscription,
        board: LiveBoard,
        capacity_revision: u64,
    ) -> Result<Self, StreamError> {
        let now = Instant::now();
        let snapshot_at = board.snapshot_at;
        let truncated = board.truncated;
        let capacity = steady_capacity(&board);
        let sent = board
            .runs
            .iter()
            .map(|run| (run.run_id, run.clone()))
            .collect();
        let opening = sse_frame("board", &LiveStreamEvent::Board(board))?;
        Ok(Self {
            subscription,
            opening: Some(opening),
            sent,
            capacity,
            capacity_sent_at: now,
            capacity_revision,
            truncated,
            snapshot_at,
            next_keep_alive: now + KEEP_ALIVE,
            yielded_at: now,
        })
    }

    async fn next_chunk(&mut self) -> Result<Option<Bytes>, StreamError> {
        // The body is polled again as soon as the previous chunk is written, so
        // a long gap means the peer stopped reading. Ending the stream frees the
        // slot; the panel reconnects and receives a fresh board.
        if self.yielded_at.elapsed() > SLOW_CLIENT {
            tracing::warn!("live stream closed because the client stopped reading");
            return Ok(None);
        }
        let chunk = match self.opening.take() {
            Some(opening) => Some(opening),
            None => self.wait_for_chunk().await?,
        };
        let now = Instant::now();
        self.yielded_at = now;
        self.next_keep_alive = now + KEEP_ALIVE;
        Ok(chunk)
    }

    async fn wait_for_chunk(&mut self) -> Result<Option<Bytes>, StreamError> {
        loop {
            if *self.subscription.shutdown.borrow() {
                return Ok(None);
            }
            tokio::select! {
                changed = self.subscription.frames.changed() => {
                    if changed.is_err() {
                        return Ok(None);
                    }
                    let frame = self.subscription.frames.borrow_and_update().clone();
                    if let Some((board, revision)) = frame
                        && let Some(chunk) = self.diff(&board, revision)?
                    {
                        return Ok(Some(chunk));
                    }
                }
                () = sleep_until(self.next_keep_alive) => {
                    return Ok(Some(Bytes::from_static(b": ping\n\n")));
                }
                _ = self.subscription.shutdown.changed() => {}
            }
        }
    }

    fn diff(&mut self, board: &LiveBoard, revision: u64) -> Result<Option<Bytes>, StreamError> {
        // A frame computed before this stream's opening board is older than it.
        if board.snapshot_at <= self.snapshot_at {
            return Ok(None);
        }
        self.snapshot_at = board.snapshot_at;
        let mut out = Vec::new();

        let upserted: Vec<LiveBoardRun> = board
            .runs
            .iter()
            .filter(|run| self.sent.get(&run.run_id) != Some(run))
            .cloned()
            .collect();
        for run in &upserted {
            self.sent.insert(run.run_id, run.clone());
        }
        let present: HashSet<RunId> = board.runs.iter().map(|run| run.run_id).collect();
        let removed: Vec<RunId> = self
            .sent
            .keys()
            .filter(|id| !present.contains(id))
            .copied()
            .collect();
        for id in &removed {
            self.sent.remove(id);
        }
        if !upserted.is_empty() || !removed.is_empty() || board.truncated != self.truncated {
            self.truncated = board.truncated;
            out.extend_from_slice(&sse_frame(
                "runs",
                &LiveStreamEvent::Runs(LiveRunsDelta {
                    snapshot_at: board.snapshot_at,
                    upserted,
                    removed,
                    truncated: board.truncated,
                }),
            )?);
        }

        let capacity = steady_capacity(board);
        if revision != self.capacity_revision
            || capacity != self.capacity
            || self.capacity_sent_at.elapsed() >= CAPACITY_REFRESH
        {
            self.capacity_revision = revision;
            self.capacity = capacity;
            self.capacity_sent_at = Instant::now();
            out.extend_from_slice(&sse_frame(
                "capacity",
                &LiveStreamEvent::Capacity(LiveCapacityUpdate {
                    snapshot_at: board.snapshot_at,
                    workers: board.workers.clone(),
                    provider_scopes: board.provider_scopes.clone(),
                }),
            )?);
        }
        Ok((!out.is_empty()).then(|| Bytes::from(out)))
    }
}

// Ages advance on every load; only a change in what they describe is news.
fn steady_capacity(board: &LiveBoard) -> (Vec<LiveWorker>, Vec<LiveProviderScope>) {
    let workers = board
        .workers
        .iter()
        .cloned()
        .map(|mut worker| {
            worker.registration_age_seconds = 0;
            worker.last_heartbeat_age_seconds = None;
            worker.admission_sample_age_seconds = None;
            worker
        })
        .collect();
    (workers, board.provider_scopes.clone())
}

fn sse_frame(event: &str, payload: &LiveStreamEvent) -> Result<Bytes, serde_json::Error> {
    let data = serde_json::to_string(payload)?;
    Ok(format!("event: {event}\ndata: {data}\n\n").into())
}
