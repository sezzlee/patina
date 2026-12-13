//! The task supervisor: polls the external MCP tasks that parked runs wait on, and queues a run
//! again once its task has something for it.

use std::{collections::BTreeMap, time::Duration};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures_util::future::{BoxFuture, join_all};
use patina_contracts::ApplicationId;
use patina_store::{
    StoreError,
    gateway::credential,
    mcp_tasks::{self, Asking, Poll, TaskAnswers, TaskClaim, TaskServerLookup},
};
use patina_tools::mcp::{self, Endpoint, GatewayError, Session, TaskState};
use rmcp::model::CallToolResult;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::time::timeout;
use tracing::warn;

const CONCURRENT_TASKS: i64 = 8;
const CLAIM: Duration = Duration::from_secs(60);
/// How long a task waits for a free slot on its server; the rest of the claim is for its
/// requests.
const SLOT_WAIT: Duration = Duration::from_secs(10);
const CONNECT: Duration = Duration::from_secs(20);
const REQUEST: Duration = Duration::from_secs(30);
const CANCEL: Duration = Duration::from_secs(5);
const MIN_POLL: Duration = Duration::from_secs(1);
const DEFAULT_POLL: Duration = Duration::from_secs(2);
const MAX_RETRY: Duration = Duration::from_secs(60);
const MAX_FAILURES: u16 = 10;
const SERVER_UNAVAILABLE: &str = "The task's server is no longer available to this run.";
const TASK_EXPIRED: &str = "The task ran out of time before it finished.";
const ANSWERS_UNCONFIRMED: &str = "The task's server did not confirm the end user's answers.";
/// How often a task whose questions wait for the end user checks for their answers.
const ANSWER_POLL: Duration = Duration::from_secs(1);

/// What a parked call's task produced, as the resumed run reads it.
#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum TaskOutcome {
    Completed { result: CallToolResult },
    Failed { message: String },
    Ended { message: String },
}

pub(super) fn poll_after(interval_ms: Option<u64>) -> Duration {
    interval_ms
        .map_or(DEFAULT_POLL, Duration::from_millis)
        .clamp(MIN_POLL, MAX_RETRY)
}

pub(crate) fn task_expiry(created_at: &str, ttl: Option<Duration>) -> Option<DateTime<Utc>> {
    let ttl = ChronoDuration::from_std(ttl?).ok()?;
    let created_at = DateTime::parse_from_rfc3339(created_at)
        .map_or_else(|_| Utc::now(), |created_at| created_at.to_utc());
    created_at.checked_add_signed(ttl)
}

enum SessionIssue {
    Stale,
    Unavailable,
    Request(GatewayError),
}

/// Opens a session to an external MCP server.
pub(crate) type Connect =
    for<'a> fn(&'a str, &'a str) -> BoxFuture<'a, Result<Session, GatewayError>>;

pub(super) fn pinned<'a>(
    url: &'a str,
    token: &'a str,
) -> BoxFuture<'a, Result<Session, GatewayError>> {
    Box::pin(Session::connect(
        Endpoint::External,
        url,
        token,
        mcp::DISCOVERY_BYTES,
    ))
}

/// Polls up to eight due tasks once, each in its own session.
pub(crate) async fn poll_due(
    pool: &PgPool,
    application: Option<ApplicationId>,
    owner: &str,
    limits: &super::Gateways,
) {
    poll_due_with(pool, application, owner, limits, pinned).await;
}

pub(crate) async fn poll_due_with(
    pool: &PgPool,
    application: Option<ApplicationId>,
    owner: &str,
    limits: &super::Gateways,
    connect: Connect,
) {
    let Ok(claims) = mcp_tasks::claim_due(pool, application, owner, CONCURRENT_TASKS, CLAIM).await
    else {
        warn!("MCP task claim failed");
        return;
    };
    let tasks = Tasks {
        pool,
        owner,
        limits,
        connect,
    };
    join_all(claims.iter().map(|claim| tasks.poll_one(claim))).await;
}

struct Tasks<'a> {
    pool: &'a PgPool,
    owner: &'a str,
    limits: &'a super::Gateways,
    connect: Connect,
}

impl Tasks<'_> {
    /// Works on one claimed task while holding a slot of its server's concurrency limit, which
    /// task requests share with the tool calls of every run on this worker.
    async fn poll_one(&self, claim: &TaskClaim) {
        let Some(_permit) = self.slot(claim).await else {
            return;
        };
        let result = if claim.cancel {
            self.cancel(claim).await
        } else if claim.answer_update_pending {
            self.end_unconfirmed_answers(claim).await
        } else if claim.poll_until <= Utc::now() {
            ready(self.pool, claim, self.owner, &ended(TASK_EXPIRED)).await
        } else if claim.asking {
            self.send_answers(claim).await
        } else {
            self.observe(claim).await
        };
        if result.is_err() {
            warn!(server = %claim.server_id, "MCP task poll failed");
        }
    }

    /// A slot for the task's server, waiting at most until the claim runs out; `None` leaves the
    /// task for a later sweep. A server that is gone takes no slot: the task ends without a
    /// request to it.
    async fn slot(&self, claim: &TaskClaim) -> Option<Option<tokio::sync::OwnedSemaphorePermit>> {
        let size = match mcp_tasks::task_server(self.pool, claim, self.owner).await {
            Ok(TaskServerLookup::Available(server)) => server.max_concurrent_calls,
            Ok(_) => return Some(None),
            Err(_) => return None,
        };
        let limit = self
            .limits
            .external_limit(claim.server_id, super::external::concurrent_calls(size));
        let deadline = tokio::time::Instant::now() + SLOT_WAIT;
        limit.acquire(deadline).await.ok().map(Some)
    }

    async fn session(
        &self,
        claim: &TaskClaim,
    ) -> Result<Result<Session, SessionIssue>, StoreError> {
        let server = match mcp_tasks::task_server(self.pool, claim, self.owner).await? {
            TaskServerLookup::Available(server) => server,
            TaskServerLookup::Stale => return Ok(Err(SessionIssue::Stale)),
            TaskServerLookup::Unavailable => return Ok(Err(SessionIssue::Unavailable)),
        };
        let connected = timeout(CONNECT, async {
            let credential =
                credential::resolve(self.pool, claim.application_id, &server.credential)
                    .await
                    .map_err(|error| match error {
                        credential::CredentialError::Reauthorize => SessionIssue::Unavailable,
                        credential::CredentialError::Unavailable => {
                            SessionIssue::Request(GatewayError::Transport)
                        }
                    })?;
            let mut session = (self.connect)(&server.url, &credential.token)
                .await
                .map_err(SessionIssue::Request)?;
            session.enable_tasks();
            session.initialize().await.map_err(SessionIssue::Request)?;
            Ok(session)
        })
        .await;
        Ok(connected.unwrap_or(Err(SessionIssue::Request(GatewayError::Transport))))
    }

    async fn cancel_remote(&self, claim: &TaskClaim, session: &mut Session) {
        if matches!(
            mcp_tasks::task_server(self.pool, claim, self.owner).await,
            Ok(TaskServerLookup::Available(_))
        ) {
            let _ = timeout(
                CANCEL,
                session.cancel_task(&claim.task_id, mcp::DISCOVERY_BYTES),
            )
            .await;
        }
    }

    async fn cancel(&self, claim: &TaskClaim) -> Result<(), StoreError> {
        match self.session(claim).await? {
            Ok(mut session) => {
                self.cancel_remote(claim, &mut session).await;
                super::close(session).await;
            }
            Err(SessionIssue::Stale) => return Ok(()),
            Err(SessionIssue::Unavailable | SessionIssue::Request(_)) => {}
        }
        mcp_tasks::forget(self.pool, claim, self.owner).await?;
        Ok(())
    }

    async fn connection_failed(
        &self,
        claim: &TaskClaim,
        issue: SessionIssue,
    ) -> Result<(), StoreError> {
        match issue {
            SessionIssue::Stale => Ok(()),
            SessionIssue::Unavailable => {
                ready(self.pool, claim, self.owner, &ended(SERVER_UNAVAILABLE)).await
            }
            SessionIssue::Request(error) => self.request_failed(claim, None, error).await,
        }
    }

    async fn request_failed(
        &self,
        claim: &TaskClaim,
        session: Option<Session>,
        error: GatewayError,
    ) -> Result<(), StoreError> {
        let outcome = match error {
            GatewayError::TaskNotFound => ended("The server no longer knows the task."),
            GatewayError::Transport | GatewayError::RateLimited(_) => {
                if claim.poll_failures < MAX_FAILURES - 1 {
                    if let Some(session) = session {
                        super::close(session).await;
                    }
                    let backoff = (MIN_POLL * (1 << claim.poll_failures)).min(MAX_RETRY);
                    let after = match error {
                        GatewayError::RateLimited(Some(retry)) => backoff.max(retry),
                        _ => backoff,
                    };
                    mcp_tasks::record_poll(self.pool, claim, self.owner, Poll::Retry { after })
                        .await?;
                    return Ok(());
                }
                ended("The task's server did not respond after repeated attempts.")
            }
            _ => ended("The task's server returned a permanent error."),
        };
        if let Some(mut session) = session {
            if !matches!(error, GatewayError::TaskNotFound) {
                self.cancel_remote(claim, &mut session).await;
            }
            super::close(session).await;
        }
        ready(self.pool, claim, self.owner, &outcome).await
    }

    async fn send_answers(&self, claim: &TaskClaim) -> Result<(), StoreError> {
        let (pool, owner) = (self.pool, self.owner);
        // Connect before consuming the answers so a transient connect failure can be retried.
        let mut session = match self.session(claim).await? {
            Ok(session) => session,
            Err(issue) => return self.connection_failed(claim, issue).await,
        };
        // Connecting can take long enough for the operator to disable the server or the end
        // user to disconnect; the answers leave only while the task's server is still theirs.
        match mcp_tasks::task_server(pool, claim, owner).await? {
            TaskServerLookup::Available(_) => {}
            TaskServerLookup::Stale => {
                super::close(session).await;
                return Ok(());
            }
            TaskServerLookup::Unavailable => {
                super::close(session).await;
                return self
                    .connection_failed(claim, SessionIssue::Unavailable)
                    .await;
            }
        }
        let answers = match mcp_tasks::answers(pool, claim, owner).await? {
            TaskAnswers::Waiting => {
                super::close(session).await;
                return wait(pool, claim, owner, ANSWER_POLL).await;
            }
            TaskAnswers::Stale => {
                super::close(session).await;
                return Ok(());
            }
            TaskAnswers::NoOpenRound => {
                super::close(session).await;
                return wait(pool, claim, owner, MIN_POLL).await;
            }
            TaskAnswers::Answered(answers) => answers.into_iter().collect::<BTreeMap<_, _>>(),
        };
        let sent = timeout(
            REQUEST,
            session.update_task(&claim.task_id, &answers, mcp::DISCOVERY_BYTES),
        )
        .await;
        if matches!(sent, Ok(Ok(()))) {
            super::close(session).await;
            mcp_tasks::record_poll(pool, claim, owner, Poll::Answered { after: MIN_POLL }).await?;
            return Ok(());
        }
        self.cancel_remote(claim, &mut session).await;
        super::close(session).await;
        ready(pool, claim, owner, &ended(ANSWERS_UNCONFIRMED)).await
    }

    async fn end_unconfirmed_answers(&self, claim: &TaskClaim) -> Result<(), StoreError> {
        match self.session(claim).await? {
            Ok(mut session) => {
                self.cancel_remote(claim, &mut session).await;
                super::close(session).await;
            }
            Err(SessionIssue::Stale) => return Ok(()),
            Err(SessionIssue::Unavailable | SessionIssue::Request(_)) => {}
        }
        ready(self.pool, claim, self.owner, &ended(ANSWERS_UNCONFIRMED)).await
    }

    async fn observe(&self, claim: &TaskClaim) -> Result<(), StoreError> {
        let (pool, owner) = (self.pool, self.owner);
        let mut session = match self.session(claim).await? {
            Ok(session) => session,
            Err(issue) => return self.connection_failed(claim, issue).await,
        };
        let polled = timeout(
            REQUEST,
            session.get_task(&claim.task_id, None, mcp::RESULT_BYTES),
        )
        .await
        .map_err(|_| GatewayError::Transport)
        .flatten();
        let outcome = match polled {
            Ok(snapshot) => {
                if let Some(message) = &snapshot.task.status_message {
                    mcp_tasks::report_progress(pool, claim, owner, message).await?;
                }
                match snapshot.state {
                    TaskState::Working => {
                        super::close(session).await;
                        let after = poll_after(snapshot.task.poll_interval_ms);
                        let expires_at = task_expiry(
                            &snapshot.task.created_at,
                            snapshot.task.ttl_ms.map(Duration::from_millis),
                        );
                        mcp_tasks::record_poll(
                            pool,
                            claim,
                            owner,
                            Poll::Working { after, expires_at },
                        )
                        .await?;
                        return Ok(());
                    }
                    TaskState::Completed(result) => TaskOutcome::Completed { result },
                    TaskState::InputRequired(requests) => {
                        let expires_at = task_expiry(
                            &snapshot.task.created_at,
                            snapshot.task.ttl_ms.map(Duration::from_millis),
                        );
                        match mcp_tasks::ask(pool, claim, owner, &requests, expires_at).await? {
                            Asking::Waiting { new_round } => {
                                super::close(session).await;
                                let after = if new_round {
                                    ANSWER_POLL
                                } else {
                                    poll_after(snapshot.task.poll_interval_ms)
                                };
                                return wait(pool, claim, owner, after).await;
                            }
                            Asking::Stale => {
                                super::close(session).await;
                                return Ok(());
                            }
                            Asking::Refused => self.cancel_remote(claim, &mut session).await,
                        }
                        ended("The task asked the end user for input, which this run cannot ask.")
                    }
                    TaskState::Failed { .. } => TaskOutcome::Failed {
                        message: "The task failed.".to_owned(),
                    },
                    TaskState::Cancelled => ended("The task was cancelled by its server."),
                }
            }
            Err(error) => return self.request_failed(claim, Some(session), error).await,
        };
        super::close(session).await;
        ready(pool, claim, owner, &outcome).await
    }
}

async fn wait(
    pool: &PgPool,
    claim: &TaskClaim,
    owner: &str,
    after: Duration,
) -> Result<(), patina_store::StoreError> {
    mcp_tasks::record_poll(pool, claim, owner, Poll::Waiting { after }).await?;
    Ok(())
}

fn ended(message: &str) -> TaskOutcome {
    TaskOutcome::Ended {
        message: message.to_owned(),
    }
}

async fn ready(
    pool: &PgPool,
    claim: &TaskClaim,
    owner: &str,
    outcome: &TaskOutcome,
) -> Result<(), patina_store::StoreError> {
    let outcome = serde_json::to_string(outcome)?;
    mcp_tasks::record_poll(pool, claim, owner, Poll::Ready { outcome: &outcome }).await?;
    Ok(())
}
