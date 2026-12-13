use std::{
    collections::VecDeque,
    env,
    error::Error,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::Duration,
};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::stream;
use oi_kit_provider_types::{
    base::{MessageStream, Provider},
    conversation::{
        message::{Message, MessageContentBlock},
        token_usage::{ProviderUsage, Usage},
    },
    errors::ProviderError,
    model::ModelConfig,
};
use patina_contracts::{ApplicationId, ProfileId, RunId, SessionId, admin::SubscriptionProvider};
use patina_store::{
    connect,
    execution::{
        ClaimedRun, FinishState, Finished, LeaseState, RunFence, WorkerBoxCapacity,
        WorkerRegistration, append_run_event, claim_run, expire_queued_runs,
        fail_unhostable_box_runs, finish_run, recover_expired_runs, renew_lease,
    },
    migrate,
    runs::{AcceptRunOutcome, RunAdmission, accept_run, request_run_cancel},
    sessions::{ActorScope, CreateSessionOutcome, create_session},
};
use rmcp::model::{CallToolRequestParams, Tool};
use serde_json::{Value, json};
use sqlx::{PgPool, query, query_as, query_scalar};
use tokio::{sync::Notify, task::JoinSet, time::timeout};

#[tokio::test]
async fn single_step_native_none_claims_without_a_launcher() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query("UPDATE application SET max_native_tools = 'full' WHERE id = $1")
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    query("UPDATE profile_revision SET settings = settings || '{\"rustBoxRequired\":true,\"tools\":\"full\"}'
           WHERE profile_id = $1")
        .bind(&fixture.profile.0).execute(&fixture.pool).await?;
    let session = fixture.session().await?;
    let tools = serde_json::from_value(json!({"native":"none", "webSearch":{"mode":"off"}}))?;
    let outcome = accept_run(
        &fixture.pool,
        &RunAdmission {
            application_id: fixture.app,
            session_id: session,
            idempotency_key: "single-step",
            request_digest: &[0; 32],
            limit_aware_digest: Some(&[0; 32]),
            include_receipt: false,
            input: &json!({"kind":"text", "text":"classify"}),
            instructions: None,
            output_schema: None,
            deadline_ms: 30_000,
            max_output_tokens: 128,
            model: None,
            weight: 1,
            unsupported_limit: None,
            options: patina_store::runs::RunOptions {
                tools: Some(&tools),
                ..patina_store::runs::RunOptions::default()
            },
        },
    )
    .await?;
    let AcceptRunOutcome::Accepted(_) = outcome else {
        return Err("expected queued run".into());
    };
    let run = fixture.claim().await?;
    assert_eq!(run.session_id, session);
    assert!(matches!(
        run.box_tools,
        patina_store::execution::BoxToolAccess::None
    ));
    assert!(matches!(
        run.web_search,
        patina_store::execution::EffectiveWebSearch::Off
    ));
    Ok(())
}
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::{Timing, Worker, drain_runs};

const SEALED_KEY: &str =
    include_str!("../../../crates/providers/tests/fixtures/provider-key-v1.base64");

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn Error>>;

mod api_keys;
mod external_mcp;
mod operator_costs;
mod session_files;
mod session_history;
mod streamed_text;
mod tool_calls;
pub(crate) use tool_calls::MemoryObjects;
mod parity;
mod web_fetch_visual;
mod workflows;

const LEASE: i32 = 3_000;
const QUEUE: i32 = 60_000;
const DB_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) struct Fixture {
    pub(crate) pool: PgPool,
    pub(crate) app: ApplicationId,
    pub(crate) profile: ProfileId,
}

impl Fixture {
    pub(crate) async fn new(credential: Option<&str>) -> TestResult<Self> {
        let url = env::var("TEST_DATABASE_URL").map_err(|_| "TEST_DATABASE_URL is required")?;
        let pool = connect(&url)
            .await
            .map_err(|_| "worker test database connection failed")?;
        migrate(&pool).await?;
        let name = format!("worker-{}", Uuid::now_v7());
        let mut tx = pool.begin().await?;
        let app = ApplicationId(
            query_scalar(
                "INSERT INTO application (name, allow_subscription) VALUES ($1, $2) RETURNING id",
            )
            .bind(&name)
            .bind(
                credential.is_some_and(|value| {
                    SubscriptionProvider::split_credential_ref(value).is_some()
                }),
            )
            .fetch_one(&mut *tx)
            .await?,
        );
        query("INSERT INTO profile (id, display_name) VALUES ($1, $1)")
            .bind(&name)
            .execute(&mut *tx)
            .await?;
        query(
            "INSERT INTO provider_key (name, provider, sealed_secret, key_id, hint, updated_at)
               VALUES ($1, 'openai', $2, 'fixture-v1', 'fixture', clock_timestamp())",
        )
        .bind(&name)
        .bind(STANDARD.decode(SEALED_KEY.trim())?)
        .execute(&mut *tx)
        .await?;
        let credential_ref = credential.map_or_else(
            || format!("apikey:{name}"),
            |credential| format!("{credential}{name}"),
        );
        query(
            "INSERT INTO profile_revision (profile_id, revision, adapter_kind, adapter,
                    capabilities, settings, credential_ref, deadline_ms, max_output_tokens)
               VALUES ($1, 1, 'agent', 'patina', '{}', '{\"model\":\"scripted\"}', $2, 60000, 128)",
        )
        .bind(&name)
        .bind(credential_ref)
        .execute(&mut *tx)
        .await?;
        query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
            .bind(app.0)
            .bind(&name)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Self {
            pool,
            app,
            profile: ProfileId(name),
        })
    }

    pub(crate) fn scope(&self) -> ActorScope<'static> {
        ActorScope {
            application_id: self.app,
            tenant_id: "tenant",
            actor_id: "actor",
        }
    }

    pub(crate) async fn session(&self) -> TestResult<SessionId> {
        self.session_with_policy(None).await
    }

    pub(crate) async fn session_with_policy(
        &self,
        policy: Option<&Value>,
    ) -> TestResult<SessionId> {
        let CreateSessionOutcome::Created(session) =
            create_session(&self.pool, self.scope(), &self.profile, None, policy).await?
        else {
            return Err("could not create test session".into());
        };
        Ok(session.id)
    }

    pub(crate) async fn submit(
        &self,
        session_id: SessionId,
        deadline_ms: i32,
    ) -> TestResult<AcceptRunOutcome> {
        self.submit_input(session_id, deadline_ms, "run", "current input")
            .await
    }

    pub(crate) async fn submit_input(
        &self,
        session_id: SessionId,
        deadline_ms: i32,
        idempotency_key: &str,
        text: &str,
    ) -> TestResult<AcceptRunOutcome> {
        let request = RunAdmission {
            application_id: self.app,
            session_id,
            idempotency_key,
            request_digest: &[1; 32],
            limit_aware_digest: None,
            include_receipt: true,
            input: &json!({"kind": "text", "text": text}),
            instructions: Some(
                &json!({"system": "system instruction", "developer": "developer instruction"}),
            ),
            output_schema: None,
            deadline_ms,
            max_output_tokens: 128,
            model: None,
            weight: 1,
            unsupported_limit: None,
            options: patina_store::runs::RunOptions::default(),
        };
        Ok(accept_run(&self.pool, &request).await?)
    }

    pub(crate) async fn enqueue(&self, deadline_ms: i32) -> TestResult<RunId> {
        self.enqueue_with_policy(deadline_ms, None).await
    }

    pub(crate) async fn enqueue_with_policy(
        &self,
        deadline_ms: i32,
        policy: Option<&Value>,
    ) -> TestResult<RunId> {
        let AcceptRunOutcome::Accepted(run) = self
            .submit(self.session_with_policy(policy).await?, deadline_ms)
            .await?
        else {
            return Err("could not enqueue worker test run".into());
        };
        Ok(run.run.id)
    }

    pub(crate) async fn registration(&self, can_open_keys: bool) -> TestResult<WorkerRegistration> {
        let worker = WorkerRegistration {
            instance_id: Uuid::now_v7(),
            slots: 1,
            provider_key_id: can_open_keys.then(|| "fixture-v1".to_owned()),
            subscriptions_resolved: false,
        };
        worker.heartbeat(&self.pool, 60_000).await?;
        Ok(worker)
    }

    pub(crate) async fn claim(&self) -> TestResult<ClaimedRun> {
        let worker = self.registration(true).await?;
        Ok(claim_run(&self.pool, &worker, Some(self.app), LEASE, QUEUE)
            .await?
            .ok_or("test run was not claimed")?)
    }

    pub(crate) async fn snapshot(&self, run: RunId) -> TestResult<RunRow> {
        Ok(query_as(
            "SELECT status::text, failure_code, attention, result, input_tokens, output_tokens
                     FROM run WHERE application_id = $1 AND id = $2",
        )
        .bind(self.app.0)
        .bind(run.0)
        .fetch_one(&self.pool)
        .await?)
    }

    pub(crate) async fn events(&self, run: RunId) -> TestResult<Vec<(i32, String, Value)>> {
        Ok(query_as(
            "SELECT seq, type, payload FROM run_event
                     WHERE application_id = $1 AND run_id = $2 ORDER BY seq",
        )
        .bind(self.app.0)
        .bind(run.0)
        .fetch_all(&self.pool)
        .await?)
    }

    pub(crate) fn worker(&self, max_steps: u32) -> Worker {
        self.worker_with_key(max_steps, None)
    }

    pub(crate) fn worker_with_key(
        &self,
        max_steps: u32,
        key: Option<crate::ProviderKey>,
    ) -> Worker {
        self.worker_with_grace(max_steps, key, Duration::from_millis(150))
    }

    fn worker_with_grace(
        &self,
        _legacy_step_limit: u32,
        key: Option<crate::ProviderKey>,
        abort_grace: Duration,
    ) -> Worker {
        Worker::new(self.pool.clone(), Self::timing(abort_grace), key)
    }

    fn timing(abort_grace: Duration) -> Timing {
        Timing {
            concurrency: 1,
            lease_ms: LEASE,
            queue_ms: QUEUE,
            poll: Duration::from_millis(50),
            workflow_poll: Duration::from_millis(100),
            workflow_batch: 1,
            heartbeat_ms: 1000,
            drain: Duration::from_millis(50),
            abort_grace,
        }
    }
}

#[derive(sqlx::FromRow)]
pub(crate) struct RunRow {
    pub(crate) status: String,
    pub(crate) failure_code: Option<String>,
    pub(crate) attention: Option<String>,
    pub(crate) result: Option<Value>,
    pub(crate) input_tokens: Option<i32>,
    pub(crate) output_tokens: Option<i32>,
}

enum Script {
    Text,
    Stream(MessageStream),
    TextWithThinking,
    Replay,
    Tool,
    Error,
    Slow,
    SlowText,
    Unreported,
    RateLimited(Duration),
    ContextLengthExceeded { reports_usage: bool },
}

struct FakeProvider {
    script: Mutex<VecDeque<Script>>,
    model: String,
    requests: Option<Mutex<Vec<Vec<Message>>>>,
    started: Notify,
    dropped: Arc<AtomicBool>,
    saw_tool_error: AtomicBool,
}

impl FakeProvider {
    fn new(script: impl IntoIterator<Item = Script>) -> Self {
        Self {
            script: Mutex::new(script.into_iter().collect()),
            requests: None,
            started: Notify::new(),
            dropped: Arc::new(AtomicBool::new(false)),
            model: "scripted".to_owned(),
            saw_tool_error: AtomicBool::new(false),
        }
    }

    fn recording(script: impl IntoIterator<Item = Script>) -> Self {
        Self {
            requests: Some(Mutex::default()),
            ..Self::new(script)
        }
    }

    fn slow_stream(&self, mut send_text: bool) -> MessageStream {
        self.started.notify_one();
        let marker = DropMarker(self.dropped.clone());
        Box::pin(stream::poll_fn(move |_| {
            let _marker = &marker;
            if std::mem::take(&mut send_text) {
                Poll::Ready(Some(Ok((
                    Some(Message::assistant().with_text("working")),
                    None,
                ))))
            } else {
                Poll::Pending
            }
        }))
    }
}

struct DropMarker(Arc<AtomicBool>);

impl Drop for DropMarker {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl Provider for FakeProvider {
    fn get_name(&self) -> &'static str {
        "test"
    }

    async fn stream(
        &self,
        model: &ModelConfig,
        system: &str,
        messages: &[Message],
        tools: &[Tool],
    ) -> Result<MessageStream, ProviderError> {
        assert_eq!(model.model_name, self.model);
        assert_eq!(system, "system instruction\n\ndeveloper instruction");
        assert!(tools.is_empty());
        if let Some(requests) = &self.requests {
            requests.lock().unwrap().push(messages.to_vec());
        } else {
            assert_eq!(messages[0].content[0].as_text(), Some("current input"));
        }
        if let Some(MessageContentBlock::ToolResponse(response)) =
            messages.last().and_then(|message| message.content.last())
        {
            let result = serde_json::to_value(response).unwrap();
            assert!(result.to_string().contains("no tools available"));
            assert!(result.to_string().contains("call-one"));
            self.saw_tool_error.store(true, Ordering::SeqCst);
        }
        let report = || {
            ProviderUsage::new(
                "scripted".to_owned(),
                Usage::new(Some(11), Some(3), Some(14)),
            )
        };
        match self
            .script
            .lock()
            .unwrap()
            .pop_front()
            .expect("unscripted model request")
        {
            Script::RateLimited(retry_delay) => Err(ProviderError::RateLimitExceeded {
                details: "scripted rate limit".into(),
                retry_delay: Some(retry_delay),
            }),
            Script::Text => Ok(Box::pin(stream::iter([
                Ok((Some(Message::assistant().with_text("final ")), None)),
                Ok((Some(Message::assistant().with_text("answer")), None)),
                Ok((None, Some(report()))),
            ]))),
            Script::Stream(stream) => Ok(stream),
            Script::TextWithThinking => Ok(Box::pin(stream::iter([Ok((
                Some(
                    Message::assistant()
                        .with_text("final ")
                        .with_thinking("private reasoning", "opaque signature")
                        .with_text("answer"),
                ),
                Some(report()),
            ))]))),
            Script::Replay => {
                assert_eq!(messages.len(), 3);
                assert_eq!(messages[1].content[0].as_text(), Some("final "));
                let MessageContentBlock::Thinking(thinking) = &messages[1].content[1] else {
                    panic!("expected thinking block");
                };
                assert_eq!(thinking.signature, "opaque signature");
                assert_eq!(messages[1].content[2].as_text(), Some("answer"));
                assert_eq!(messages[2].content[0].as_text(), Some("follow-up"));
                Ok(Box::pin(stream::iter([Ok((
                    Some(Message::assistant().with_text("second answer")),
                    Some(report()),
                ))])))
            }
            Script::Tool => Ok(Box::pin(stream::iter([Ok((
                Some(
                    Message::assistant()
                        .with_text("I'll check.")
                        .with_tool_request(
                            "call-one",
                            Ok(CallToolRequestParams::new("unavailable")),
                        ),
                ),
                Some(report()),
            ))]))),
            Script::Error => Ok(Box::pin(stream::iter([Err(ProviderError::RequestFailed(
                "private error".to_owned(),
            ))]))),
            Script::ContextLengthExceeded { reports_usage } => Ok(Box::pin(stream::iter([
                Ok((
                    Some(Message::assistant().with_text("discarded")),
                    reports_usage.then(report),
                )),
                Err(ProviderError::ContextLengthExceeded("private error".into())),
            ]))),
            Script::Slow => Ok(self.slow_stream(false)),
            Script::SlowText => Ok(self.slow_stream(true)),
            Script::Unreported => Ok(Box::pin(stream::iter([Ok((
                Some(Message::assistant().with_text("answer")),
                None,
            ))]))),
        }
    }
}

async fn execute(
    worker: &Worker,
    run: &ClaimedRun,
    interrupt: &CancellationToken,
    provider: &FakeProvider,
) {
    worker
        .supervise(run, interrupt, |agent| async move {
            agent
                .execute(crate::agent::ModelSource::ApiKey(provider))
                .await
        })
        .await;
}

#[tokio::test]
async fn api_key_rate_limit_uses_provider_delay_and_retries_same_attempt() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claim = fixture.claim().await?;
    let provider = FakeProvider::new([
        Script::Tool,
        Script::RateLimited(Duration::from_secs(4)),
        Script::Text,
    ]);
    let started = std::time::Instant::now();
    execute(
        &fixture.worker(2),
        &claim,
        &CancellationToken::new(),
        &provider,
    )
    .await;
    assert!(started.elapsed() >= Duration::from_secs(4));
    assert!(provider.saw_tool_error.load(Ordering::SeqCst));
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    let recorded: (String, i64) = sqlx::query_as(
        "SELECT lim.cooldown_reason, (SELECT count(*) FROM attempt WHERE run_id = $2)
         FROM provider_credential_limit mapped
         JOIN provider_limit_scope lim ON lim.id = mapped.scope_id
         JOIN provider_key key ON key.id = mapped.provider_key_id WHERE key.name = $1",
    )
    .bind(&fixture.profile.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(recorded, ("provider_rate_limited".to_owned(), 1));
    Ok(())
}

#[tokio::test]
async fn only_one_worker_claims_and_dispatch_is_consumed() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(5_000).await?;
    let a = fixture.registration(true).await?;
    let b = fixture.registration(true).await?;
    let (a, b) = tokio::try_join!(
        claim_run(&fixture.pool, &a, Some(fixture.app), LEASE, QUEUE),
        claim_run(&fixture.pool, &b, Some(fixture.app), LEASE, QUEUE),
    )?;
    assert_ne!(a.is_some(), b.is_some());
    let claimed = a.or(b).unwrap();
    assert_eq!(claimed.fence.run_id, run);
    assert_eq!(claimed.fence.fence, 1);
    let (attempts, dispatch): (i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM attempt a WHERE a.run_id = r.id),
                (SELECT count(*) FROM outbox o WHERE o.run_id = r.id AND o.topic = 'run.dispatch')
         FROM run r WHERE r.application_id = $1 AND r.id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!((attempts, dispatch), (1, 0));
    let stale = RunFence {
        fence: 0,
        ..claimed.fence
    };
    assert_eq!(
        append_run_event(
            &fixture.pool,
            stale,
            "text.started",
            &json!({"partId":"stale"})
        )
        .await?,
        LeaseState::FenceLost
    );
    assert_eq!(
        renew_lease(&fixture.pool, stale, LEASE).await?,
        LeaseState::FenceLost
    );
    assert_eq!(
        finish_run(&fixture.pool, stale, Finished::Cancelled).await?,
        FinishState::FenceLost
    );
    assert_eq!(fixture.events(run).await?.len(), 2);
    finish_run(&fixture.pool, claimed.fence, Finished::Cancelled).await?;
    Ok(())
}

#[tokio::test]
async fn missing_private_key_leaves_keyed_run_queued() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(5_000).await?;
    let worker = fixture.registration(false).await?;
    assert!(
        claim_run(&fixture.pool, &worker, Some(fixture.app), LEASE, QUEUE)
            .await?
            .is_none()
    );
    assert_eq!(fixture.snapshot(run).await?.status, "queued");
    let claimed = fixture.claim().await?;
    finish_run(&fixture.pool, claimed.fence, Finished::Cancelled).await?;
    Ok(())
}

#[tokio::test]
async fn revoked_key_does_not_defer_the_claim() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    query("UPDATE provider_key SET revoked_at = now(), sealed_secret = NULL, key_id = NULL WHERE name = $1")
        .bind(&fixture.profile.0)
        .execute(&fixture.pool)
        .await?;
    let claim = fixture.claim().await?;
    assert_eq!(claim.fence.run_id, run);
    let unbound: bool = query_scalar(
        "SELECT provider_key_id IS NULL AND subscription_account_id IS NULL
         FROM attempt WHERE run_id = $1 AND fence = $2",
    )
    .bind(run.0)
    .bind(claim.fence.fence)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(unbound);
    finish_run(&fixture.pool, claim.fence, Finished::Cancelled).await?;
    Ok(())
}

mod housekeeping;
pub(crate) mod subscription;

#[tokio::test]
async fn success_writes_ordered_events_and_usage() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(4),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Text]),
    )
    .await;
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(
        row.result,
        Some(json!({"kind":"text","text":"final answer"}))
    );
    assert_eq!((row.input_tokens, row.output_tokens), (Some(11), Some(3)));
    let events = fixture.events(run).await?;
    assert_eq!(
        events.iter().map(|event| event.0).collect::<Vec<_>>(),
        (1..=7).collect::<Vec<_>>()
    );
    assert_eq!(
        events
            .iter()
            .map(|event| event.1.as_str())
            .collect::<Vec<_>>(),
        [
            "status.changed",
            "run.started",
            "usage.reported",
            "text.started",
            "text.delta",
            "text.completed",
            "run.succeeded",
        ]
    );
    assert_eq!(
        events[4].2,
        json!({"partId":events[3].2["partId"],"delta":"final answer"})
    );
    assert_eq!(events[3].2, events[5].2);
    assert!(events[3].2["partId"].is_string());
    let attempt_ended: bool = query_scalar(
        "SELECT a.ended_at IS NOT NULL FROM attempt a JOIN run r ON r.id = a.run_id
         WHERE r.application_id = $1 AND r.id = $2 AND a.fence = r.fence",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(attempt_ended);
    Ok(())
}

#[tokio::test]
async fn tool_call_feeds_error_back_and_loop_can_finish() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    let provider = FakeProvider::new([Script::Tool, Script::Text]);
    execute(
        &fixture.worker(4),
        &claimed,
        &CancellationToken::new(),
        &provider,
    )
    .await;
    assert!(provider.saw_tool_error.load(Ordering::SeqCst));
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!((row.input_tokens, row.output_tokens), (Some(22), Some(6)));
    assert_eq!(
        row.result,
        Some(json!({"kind":"text","text":"final answer"}))
    );
    let events = fixture.events(run).await?;
    streamed_text::assert_parts(&events, &["I'll check.", "final answer"]);
    Ok(())
}

#[tokio::test]
async fn provider_error_is_sanitized_and_unreported_usage_is_null() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(4),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Error]),
    )
    .await;
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
    assert!(
        !fixture
            .events(run)
            .await?
            .last()
            .unwrap()
            .2
            .to_string()
            .contains("private error")
    );

    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(4),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Unreported]),
    )
    .await;
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!((row.input_tokens, row.output_tokens), (None, None));
    Ok(())
}

#[tokio::test]
async fn output_schema_mismatch_records_provider_error_and_reason() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let mismatch = "The final answer did not match the output schema.";
    for (retention, message, delivery) in
        [(None, mismatch, None), (Some("none"), "", Some(mismatch))]
    {
        let run = fixture.enqueue(10_000).await?;
        query(
            "UPDATE run SET output_schema = '{\"type\":\"object\"}', retention = $3
               WHERE (application_id, id) = ($1, $2)",
        )
        .bind(fixture.app.0)
        .bind(run.0)
        .bind(retention)
        .execute(&fixture.pool)
        .await?;
        let claimed = fixture.claim().await?;
        execute(
            &fixture.worker(4),
            &claimed,
            &CancellationToken::new(),
            &FakeProvider::new([Script::Unreported]),
        )
        .await;
        let row = fixture.snapshot(run).await?;
        assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
        let events = fixture.events(run).await?;
        assert_eq!(
            events.last().ok_or("missing terminal event")?.1,
            "run.failed"
        );
        let expected = if retention.is_some() {
            &[][..]
        } else {
            &["answer"][..]
        };
        streamed_text::assert_parts(&events, expected);
        let failure = &events.last().ok_or("missing terminal event")?.2["failure"];
        assert_eq!(
            *failure,
            json!({"code":"provider_error", "reason":"output_schema_mismatch", "message":message})
        );
        let (reason, stored_message, delivery_message): (String, String, Option<String>) =
            sqlx::query_as(
                "SELECT failure_reason, failure_message, delivery_failure_message
                 FROM run WHERE (application_id, id) = ($1, $2)",
            )
            .bind(fixture.app.0)
            .bind(run.0)
            .fetch_one(&fixture.pool)
            .await?;
        assert_eq!(reason, "output_schema_mismatch");
        assert_eq!(stored_message, message);
        assert_eq!(delivery_message.as_deref(), delivery);
    }
    Ok(())
}

#[tokio::test]
async fn non_retained_cancel_keeps_redacted_event_sequence() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    query("UPDATE run SET retention = 'none' WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
    let claimed = fixture.claim().await?;
    append_run_event(
        &fixture.pool,
        claimed.fence,
        "text.delta",
        &json!({"partId":"response","delta":"secret"}),
    )
    .await?;
    request_run_cancel(&fixture.pool, fixture.scope(), run).await?;
    finish_run(&fixture.pool, claimed.fence, Finished::Cancelled).await?;
    let events = fixture.events(run).await?;
    let delta = events
        .iter()
        .find(|(_, kind, _)| kind == "text.delta")
        .ok_or("missing delta")?;
    let terminal = events.last().ok_or("missing terminal event")?;
    assert_eq!(delta.2, json!({"partId":"response","delta":""}));
    assert_eq!(terminal.1, "run.cancelled");
    assert_eq!(delta.0 + 1, terminal.0);
    assert!(
        query_scalar::<_, bool>(
            "SELECT result IS NULL AND delivery_result IS NULL AND delivery_failure_message IS NULL
             FROM run WHERE (application_id, id) = ($1, $2)",
        )
        .bind(fixture.app.0)
        .bind(run.0)
        .fetch_one(&fixture.pool)
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn non_retained_lease_expiry_redacts_schema_before_housekeeping() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    query(
        "UPDATE run SET retention = 'none', output_schema = '{\"description\":\"private\"}'
         WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    let claimed = fixture.claim().await?;
    append_run_event(
        &fixture.pool,
        claimed.fence,
        "text.delta",
        &json!({"partId":"response","delta":"secret"}),
    )
    .await?;
    query("UPDATE run SET lease_expires_at = now() - interval '1 second' WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let events = fixture.events(run).await?;
    assert_eq!(
        events.last().ok_or("missing state event")?.2["status"],
        "needs_attention"
    );
    assert!(
        !events
            .iter()
            .any(|(_, _, payload)| payload.to_string().contains("secret"))
    );
    let schema: Value =
        query_scalar("SELECT output_schema FROM run WHERE (application_id, id) = ($1, $2)")
            .bind(fixture.app.0)
            .bind(run.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(schema, json!({"redacted":true,"jsonBytes":26}));
    Ok(())
}

#[tokio::test]
async fn running_cancel_stops_stream_and_finishes_cancelled() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(60_000).await?;
    let claimed = fixture.claim().await?;
    let provider = FakeProvider::new([Script::SlowText]);
    let worker = fixture.worker(4);
    let interrupt = CancellationToken::new();
    let cancel = async {
        timeout(DB_TIMEOUT, async {
            provider.started.notified().await;
            loop {
                if fixture
                    .events(run)
                    .await?
                    .iter()
                    .any(|event| event.1 == "text.delta")
                {
                    return Ok::<_, Box<dyn Error>>(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await??;
        request_run_cancel(&fixture.pool, fixture.scope(), run).await?;
        Ok::<_, Box<dyn Error>>(())
    };
    let ((), result) = tokio::join!(execute(&worker, &claimed, &interrupt, &provider), cancel);
    result?;
    assert!(provider.dropped.load(Ordering::SeqCst));
    assert_eq!(fixture.snapshot(run).await?.status, "cancelled");
    let history =
        patina_store::session_history::load_history(&fixture.pool, fixture.app, claimed.session_id)
            .await?
            .unwrap();
    assert!(history.items.is_empty());
    let events = fixture.events(run).await?;
    assert_eq!(
        events
            .iter()
            .map(|event| event.1.as_str())
            .collect::<Vec<_>>(),
        [
            "status.changed",
            "run.started",
            "text.started",
            "text.delta",
            "run.cancelled"
        ]
    );
    assert_eq!(
        events[3].2,
        json!({"partId":events[2].2["partId"],"delta":"working"})
    );
    Ok(())
}

#[tokio::test]
async fn deadline_stops_a_slow_stream() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(200).await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(4),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Slow]),
    )
    .await;
    assert_eq!(
        fixture.snapshot(run).await?.failure_code.as_deref(),
        Some("deadline_exceeded")
    );
    Ok(())
}

#[tokio::test]
async fn expired_legacy_lease_needs_attention_and_old_fence_is_closed() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    query(
        "UPDATE run SET durable_fence = NULL, lease_expires_at = clock_timestamp() - interval '1 second'
           WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.status, "needs_attention");
    assert_eq!(row.attention.as_deref(), Some("recovery_unsupported"));
    assert_eq!(
        fixture.events(run).await?.last().unwrap().2,
        json!({"status":"needs_attention"})
    );
    assert_eq!(
        finish_run(&fixture.pool, claimed.fence, Finished::Cancelled).await?,
        FinishState::FenceLost
    );
    Ok(())
}

#[tokio::test]
async fn resume_repeats_and_accounts_for_an_uncommitted_provider_call() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(120_000).await?;
    query(
        "INSERT INTO operator_model_price
             (provider, model, effective_from, uncached_input, cache_read, cache_write, output)
         VALUES ('openai', $1, clock_timestamp(), 10, 10, 10, 10)",
    )
    .bind(format!("estimate-{}", run.0))
    .execute(&fixture.pool)
    .await?;
    query("UPDATE run SET model = $3 WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.0)
        .bind(format!("estimate-{}", run.0))
        .execute(&fixture.pool)
        .await?;
    let first = fixture.claim().await?;
    let mut provider = FakeProvider::new([Script::SlowText]);
    provider.model = format!("estimate-{}", run.0);
    let stop = CancellationToken::new();
    let worker = fixture.worker(4);
    let mut attempt = Box::pin(execute(&worker, &first, &stop, &provider));
    tokio::select! {
        () = &mut attempt => return Err("worker finished before the provider call could be interrupted".into()),
        () = provider.started.notified() => {}
    }
    // Simulate process loss by dropping the execution and its possible in-flight renewal.
    drop(attempt);
    assert_eq!(
        patina_store::execution::release_for_recovery(&fixture.pool, first.fence).await?,
        LeaseState::Active,
    );
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let retry = fixture.claim().await?;
    assert!(retry.resumed);
    let mut next = FakeProvider::new([Script::SlowText]);
    next.model.clone_from(&provider.model);
    let mut attempt = Box::pin(execute(&worker, &retry, &stop, &next));
    tokio::select! {
        () = &mut attempt => return Err("recovered worker skipped the uncommitted call".into()),
        () = next.started.notified() => {}
    }
    drop(attempt);
    let report = patina_store::costs::run_cost_report(&fixture.pool, run)
        .await?
        .ok_or("missing cost report")?;
    assert_eq!(report.calls.len(), 2);
    assert_ne!(report.calls[0].attempt_id, report.calls[1].attempt_id);
    assert_eq!(
        report.totals.unknown_usage_calls + report.totals.unknown_price_calls,
        1
    );
    assert!(report.totals.known_token_cost_usd.parse::<f64>()? > 0.0);
    Ok(())
}

#[tokio::test]
async fn expired_queue_entry_fails_without_an_attempt() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    query(
        "UPDATE run SET created_at = clock_timestamp() - interval '1 hour'
           WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        expire_queued_runs(&fixture.pool, Some(fixture.app), QUEUE).await?,
        1
    );
    assert_eq!(
        fixture.snapshot(run).await?.failure_code.as_deref(),
        Some("queue_timeout")
    );
    assert_eq!(fixture.events(run).await?.last().unwrap().1, "run.failed");
    Ok(())
}

#[tokio::test]
async fn profile_queue_timeout_keeps_a_run_waiting_past_the_worker_default() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query(
        "UPDATE profile_revision SET settings = settings || '{\"queueTimeoutMs\":86400000}'
           WHERE profile_id = $1",
    )
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    let run = fixture.enqueue(10_000).await?;
    query(
        "UPDATE run SET created_at = clock_timestamp() - interval '1 hour'
           WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;

    assert_eq!(
        expire_queued_runs(&fixture.pool, Some(fixture.app), QUEUE).await?,
        0
    );
    let worker = fixture.registration(true).await?;
    let claimed = claim_run(&fixture.pool, &worker, Some(fixture.app), LEASE, QUEUE).await?;
    assert_eq!(claimed.map(|claim| claim.fence.run_id), Some(run));
    Ok(())
}

#[tokio::test]
async fn box_run_longer_than_every_launcher_fails_without_waiting() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let plain_fixture = Fixture::new(None).await?;
    let plain = plain_fixture.enqueue(10_000).await?;
    query(
        "UPDATE profile_revision SET settings = settings || '{\"rustBoxRequired\":true}'
           WHERE profile_id = $1",
    )
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    let long = fixture.enqueue(10_000).await?;
    let short = fixture.enqueue(4_000).await?;

    assert_eq!(
        fail_unhostable_box_runs(&fixture.pool, Some(fixture.app)).await?,
        0,
        "without published box capacity runs keep waiting"
    );

    let worker = fixture.registration(true).await?;
    worker
        .publish_box_capacity(
            &fixture.pool,
            WorkerBoxCapacity {
                max_run_ms: Some(5_000),
                named_network: false,
                available: Some(false),
            },
            60_000,
        )
        .await?;
    let failed = fail_unhostable_box_runs(&fixture.pool, Some(fixture.app)).await;
    let plain_failed = fail_unhostable_box_runs(&fixture.pool, Some(plain_fixture.app)).await;
    worker.expire(&fixture.pool).await?;
    assert_eq!(failed?, 1);
    assert_eq!(plain_failed?, 0);

    let row = fixture.snapshot(long).await?;
    assert_eq!(row.status, "failed");
    assert_eq!(row.failure_code.as_deref(), Some("unsupported_capability"));
    let events = fixture.events(long).await?;
    let last = events.last().unwrap();
    assert_eq!(last.1, "run.failed");
    assert_eq!(last.2["failure"]["code"], "unsupported_capability");
    let dispatch: i64 =
        query_scalar("SELECT count(*) FROM outbox WHERE run_id = $1 AND topic = 'run.dispatch'")
            .bind(long.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(dispatch, 0);

    assert_eq!(fixture.snapshot(short).await?.status, "queued");
    assert_eq!(plain_fixture.snapshot(plain).await?.status, "queued");
    Ok(())
}

#[tokio::test]
async fn box_run_needing_named_hosts_fails_when_no_launcher_allows_them() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query(
        "UPDATE profile_revision SET settings = settings || '{\"rustBoxRequired\":true}'
           WHERE profile_id = $1",
    )
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    let networked = fixture.enqueue(4_000).await?;
    let offline = fixture.enqueue(4_000).await?;
    query(
        "UPDATE session SET execution_policy = $2
         WHERE id = (SELECT session_id FROM run WHERE id = $1)",
    )
    .bind(networked.0)
    .bind(serde_json::json!({
        "version": 1,
        "tools": {"native": "full", "gateway": {"mode": "allowlist", "tools": []}},
        "network": {"allow": ["example.com"]}
    }))
    .execute(&fixture.pool)
    .await?;

    let worker = fixture.registration(true).await?;
    worker
        .publish_box_capacity(
            &fixture.pool,
            WorkerBoxCapacity {
                max_run_ms: Some(5_000),
                named_network: true,
                available: Some(false),
            },
            60_000,
        )
        .await?;
    let allowed = fail_unhostable_box_runs(&fixture.pool, Some(fixture.app)).await;
    worker
        .publish_box_capacity(
            &fixture.pool,
            WorkerBoxCapacity {
                max_run_ms: Some(5_000),
                named_network: false,
                available: Some(false),
            },
            60_000,
        )
        .await?;
    let refused = fail_unhostable_box_runs(&fixture.pool, Some(fixture.app)).await;
    worker.expire(&fixture.pool).await?;
    assert_eq!(allowed?, 0);
    assert_eq!(refused?, 1);

    let row = fixture.snapshot(networked).await?;
    assert_eq!(row.failure_code.as_deref(), Some("unsupported_capability"));
    let events = fixture.events(networked).await?;
    assert_eq!(
        events.last().unwrap().2["failure"]["message"],
        "No worker offers a sandbox with named network hosts."
    );
    assert_eq!(fixture.snapshot(offline).await?.status, "queued");
    Ok(())
}

#[tokio::test]
async fn shutdown_drain_hands_a_straggler_back_to_the_queue() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(60_000).await?;
    let claimed = fixture.claim().await?;
    let worker = fixture.worker(4);
    let interrupt = CancellationToken::new();
    let run_interrupt = interrupt.clone();
    let provider = Arc::new(FakeProvider::new([Script::Slow]));
    let run_provider = provider.clone();
    let mut runs = JoinSet::new();
    runs.spawn(async move { execute(&worker, &claimed, &run_interrupt, &run_provider).await });
    timeout(DB_TIMEOUT, provider.started.notified()).await?;
    drain_runs(
        &mut runs,
        Duration::from_millis(50),
        &interrupt,
        Duration::from_secs(2),
    )
    .await;
    assert!(provider.dropped.load(Ordering::SeqCst));
    assert_eq!(
        patina_store::execution::recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
        1
    );
    let handed_over = fixture.snapshot(run).await?;
    assert_eq!(
        (handed_over.status.as_str(), handed_over.failure_code),
        ("queued", None)
    );
    Ok(())
}
