use base64::{Engine, engine::general_purpose::STANDARD};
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
    query(
        "UPDATE profile_revision SET settings = settings || '{\"sandboxMode\":\"always\"}'
           WHERE profile_id = $1",
    )
    .bind(&fixture.profile.0)
    .execute(&fixture.pool)
    .await?;
    let session = fixture.session().await?;
    let tools = serde_json::from_value(json!({"native":"none", "webSearch":{"mode":"off"}}))?;
    let outcome = accept_run(
        &fixture.pool,
        &RunAdmission {
            application_id: fixture.app,
            session_id: session,
            idempotency_key: "single-step",
            request_digest: &[0; 32],
            include_receipt: false,
            input: &json!({"kind":"text", "text":"classify"}),
            instructions: None,
            output_schema: None,
            deadline_ms: Some(30_000),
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

const TEST_PUBLIC_KEY: &str =
    "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=";

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn Error>>;

mod api_keys;
mod external_mcp;
mod operator_costs;
mod session_files;
pub(crate) use session_files::RecordingStore;
mod session_history;
mod streamed_text;
pub(crate) mod tool_calls;
pub(crate) use tool_calls::MemoryObjects;
mod parity;
mod web_fetch_visual;
pub(crate) mod workflows;

const LEASE: i32 = 30_000;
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
        patina_store::execution::WorkerRegistration {
            instance_id: Uuid::nil(),
            slots: 1,
            provider_key_id: None,
            subscriptions_resolved: false,
        }
        .heartbeat(&pool, 120_000)
        .await?;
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
        .bind(
            patina_providers::provider_key::ProviderKeySealer::parse(TEST_PUBLIC_KEY)?
                .seal(&name, "fixture-key")?,
        )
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
            create_session(&self.pool, self.scope(), &self.profile, 1, policy).await?
        else {
            return Err("could not create test session".into());
        };
        Ok(session.id)
    }

    pub(crate) async fn submit(
        &self,
        session_id: SessionId,
        deadline_ms: impl Into<Option<i32>>,
    ) -> TestResult<AcceptRunOutcome> {
        self.submit_input(session_id, deadline_ms, "run", "current input")
            .await
    }

    pub(crate) async fn submit_input(
        &self,
        session_id: SessionId,
        deadline_ms: impl Into<Option<i32>>,
        idempotency_key: &str,
        text: &str,
    ) -> TestResult<AcceptRunOutcome> {
        self.submit_with_options(
            session_id,
            deadline_ms,
            idempotency_key,
            text,
            patina_store::runs::RunOptions::default(),
        )
        .await
    }

    pub(crate) async fn submit_with_options(
        &self,
        session_id: SessionId,
        deadline_ms: impl Into<Option<i32>>,
        idempotency_key: &str,
        text: &str,
        options: patina_store::runs::RunOptions<'_>,
    ) -> TestResult<AcceptRunOutcome> {
        let request = RunAdmission {
            application_id: self.app,
            session_id,
            idempotency_key,
            request_digest: &[1; 32],
            include_receipt: true,
            input: &json!({"kind": "text", "text": text}),
            instructions: Some(
                &json!({"system": "system instruction", "developer": "developer instruction"}),
            ),
            output_schema: None,
            deadline_ms: deadline_ms.into(),
            max_output_tokens: 128,
            model: None,
            weight: 1,
            unsupported_limit: None,
            options,
        };
        Ok(accept_run(&self.pool, &request).await?)
    }

    pub(crate) async fn enqueue(&self, deadline_ms: impl Into<Option<i32>>) -> TestResult<RunId> {
        self.enqueue_with_policy(deadline_ms, None).await
    }

    pub(crate) async fn enqueue_with_policy(
        &self,
        deadline_ms: impl Into<Option<i32>>,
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

    pub(crate) async fn legacy() -> TestResult<Self> {
        let fixture = Self::new(None).await?;
        fixture.pin_legacy().await?;
        Ok(fixture)
    }

    pub(crate) async fn pin_legacy(&self) -> TestResult {
        query("UPDATE application SET execution_policy_version='legacy-v1' WHERE id=$1")
            .bind(self.app.0)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub(crate) async fn neutral(&self, overrides: Value) -> TestResult {
        query("UPDATE application SET execution_policy_version='harness-v2' WHERE id=$1")
            .bind(self.app.0)
            .execute(&self.pool)
            .await?;
        query("UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1 AND revision=1")
            .bind(&self.profile.0).bind(overrides).execute(&self.pool).await?;
        Ok(())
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

    pub(crate) fn worker(&self) -> Worker {
        self.worker_with_key(None)
    }

    pub(crate) fn worker_with_key(&self, key: Option<crate::ProviderKey>) -> Worker {
        self.worker_with_grace(key, Duration::from_millis(150))
    }

    fn worker_with_grace(&self, key: Option<crate::ProviderKey>, abort_grace: Duration) -> Worker {
        Worker::new(self.pool.clone(), Self::timing(abort_grace), key)
    }

    fn timing(abort_grace: Duration) -> Timing {
        Timing {
            concurrency: 1,
            lease_ms: 3_000,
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

/// Serialize the cacheable sections in provider order. Only breakpoint placement
/// moves as messages are appended. Keep every other byte, including JSON key order.
pub(crate) fn wire_prompt(
    provider: &str,
    config: &ModelConfig,
    system: &str,
    messages: &[Message],
    tools: &[Tool],
) -> Vec<u8> {
    use oi_kit_provider_types::formats::{anthropic, openai_responses};
    let (mut body, input) = match provider {
        "anthropic" | "claude" => (
            anthropic::create_request(
                "anthropic",
                config,
                system,
                messages,
                tools,
                anthropic::AnthropicFormatOptions::default(),
            )
            .unwrap(),
            "messages",
        ),
        "openai" => (
            openai_responses::create_responses_request(config, system, messages, tools).unwrap(),
            "input",
        ),
        "google" => (
            oi_kit_provider_types::formats::google::create_request(config, system, messages, tools)
                .unwrap(),
            "contents",
        ),
        _ => panic!("missing wire formatter"),
    };
    patina_providers::prefix::record(&body);
    if input == "messages" {
        let mut markers = Vec::new();
        for field in ["tools", "system", "messages"] {
            let Some(items) = body.get_mut(field).and_then(Value::as_array_mut) else {
                continue;
            };
            for item in items {
                let blocks = if field == "messages" {
                    item["content"].as_array_mut().unwrap().as_mut_slice()
                } else {
                    std::slice::from_mut(item)
                };
                for block in blocks {
                    if let Some(marker) = block.as_object_mut().unwrap().remove("cache_control") {
                        markers.push(marker);
                    }
                }
            }
        }
        assert!((1..=4).contains(&markers.len()));
        for marker in markers {
            assert_eq!(marker["ttl"], "1h");
        }
    }
    let mut bytes = Vec::new();
    for field in [
        "tools",
        "system",
        "instructions",
        "model",
        "thinking",
        "reasoning",
        "output_config",
        "text",
        "max_tokens",
        "max_output_tokens",
        "prompt_cache_key",
    ] {
        serde_json::to_writer(&mut bytes, &body[field]).unwrap();
    }
    for item in body[input].as_array().unwrap() {
        serde_json::to_writer(&mut bytes, item).unwrap();
    }
    bytes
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
                    Some(ProviderUsage::new(
                        "scripted".into(),
                        Usage::new(Some(17), None, None),
                    )),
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
        if let Some(MessageContentBlock::ToolResponse(response)) = messages
            .iter()
            .rev()
            .find(|m| !crate::agent::resources::is_observation(m))
            .and_then(|message| message.content.last())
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
                retry_delay: (!retry_delay.is_zero()).then_some(retry_delay),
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
                let messages: Vec<_> = messages
                    .iter()
                    .filter(|m| !crate::agent::resources::is_observation(m))
                    .collect();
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
async fn api_key_rate_limit_without_reset_retries_same_attempt() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(10_000).await?;
    let claim = fixture.claim().await?;
    let provider = FakeProvider::new([
        Script::Tool,
        Script::RateLimited(Duration::ZERO),
        Script::RateLimited(Duration::ZERO),
        Script::RateLimited(Duration::ZERO),
        Script::Text,
    ]);
    execute(
        &fixture.worker(),
        &claim,
        &CancellationToken::new(),
        &provider,
    )
    .await;

    assert!(provider.saw_tool_error.load(Ordering::SeqCst));
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    let trace = patina_store::evidence::tree(
        &fixture.pool,
        patina_store::evidence::Access::Operator(fixture.app),
        run.0,
    )
    .await?
    .unwrap();
    let mut chats: Vec<_> = trace
        .spans
        .iter()
        .filter(|s| s.name == "chat")
        .map(|s| &s.attributes)
        .collect();
    chats.sort_by_key(|a| a["patina.request.ordinal"].as_i64());
    assert_eq!(chats.len(), 5);
    assert_ne!(
        chats[0]["patina.generation.id"],
        chats[1]["patina.generation.id"]
    );
    for (index, chat) in chats[1..].iter().enumerate() {
        assert_eq!(
            chat["patina.generation.id"],
            chats[1]["patina.generation.id"]
        );
        assert_eq!(chat["patina.generation.attempt"], index + 1);
    }
    let detections: Vec<_> = fixture
        .events(run)
        .await?
        .into_iter()
        .filter(|(_, kind, _)| kind == "anomaly.detected")
        .map(|(_, _, body)| body)
        .collect();
    assert_eq!(
        detections,
        [json!({"kind":"retry_storm","action":"report","step":2})]
    );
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
    assert_eq!(recorded, ("transient".to_owned(), 1));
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
    fixture.pin_legacy().await?;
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
        &fixture.worker(),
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
        (1..=8).collect::<Vec<_>>()
    );
    assert_eq!(
        events
            .iter()
            .map(|event| event.1.as_str())
            .collect::<Vec<_>>(),
        [
            "status.changed",
            "run.started",
            "spend.updated",
            "usage.reported",
            "text.started",
            "text.delta",
            "text.completed",
            "run.succeeded",
        ]
    );
    assert_eq!(
        events[5].2,
        json!({"partId":events[4].2["partId"],"delta":"final answer"})
    );
    assert_eq!(events[4].2, events[6].2);
    assert!(events[4].2["partId"].is_string());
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
        &fixture.worker(),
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
    fixture.pin_legacy().await?;
    let run = fixture.enqueue(10_000).await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(),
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
        &fixture.worker(),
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
    let run = fixture.enqueue(10_000).await?;
    query(
        "UPDATE run SET output_schema = '{\"type\":\"object\"}'
               WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Text]),
    )
    .await;
    let row = fixture.snapshot(run).await?;
    assert_eq!(row.failure_code.as_deref(), Some("provider_error"));
    let events = fixture.events(run).await?;
    assert_eq!(
        events.last().ok_or("missing terminal event")?.1,
        "run.failed"
    );
    streamed_text::assert_parts(&events, &["final answer"]);
    assert_eq!(
        events.last().ok_or("missing terminal event")?.2["failure"],
        json!({"code":"provider_error", "reason":"output_schema_mismatch", "message":mismatch})
    );
    let failure: (String, String) = query_as(
        "SELECT failure_message, failure_reason FROM run WHERE (application_id, id) = ($1, $2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(failure, (mismatch.into(), "output_schema_mismatch".into()));
    Ok(())
}

async fn interrupted_chat(
    fixture: &Fixture,
    run: RunId,
) -> TestResult<std::collections::BTreeMap<String, Value>> {
    use patina_store::evidence::{Access, tree};
    let trace = tree(&fixture.pool, Access::Operator(fixture.app), run.0)
        .await?
        .unwrap();
    let mut chats = trace.spans.into_iter().filter(|span| span.name == "chat");
    let call = chats.next().unwrap().attributes;
    assert!(chats.next().is_none());
    assert_eq!(call["patina.stop_reason"], "interrupted");
    Ok(call)
}

#[tokio::test]
async fn running_cancel_stops_stream_and_finishes_cancelled() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run = fixture.enqueue(60_000).await?;
    let claimed = fixture.claim().await?;
    let provider = FakeProvider::new([Script::SlowText]);
    let worker = fixture.worker();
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
    let call = interrupted_chat(&fixture, run).await?;
    assert_eq!(call["gen_ai.usage.input_tokens"], 17);
    assert!(call["patina.usage.estimated_input_tokens"].is_null());
    assert!(
        call["patina.usage.estimated_output_tokens"]
            .as_i64()
            .unwrap()
            > 0
    );
    assert_eq!(call["patina.usage.complete"], false);
    assert!(call["gen_ai.usage.output_tokens"].is_null());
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
            "spend.updated",
            "usage.reported",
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
async fn last_model_call_records_cooldown_without_waiting_for_a_retry() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query("UPDATE profile_revision SET max_model_calls=1 WHERE profile_id=$1")
        .bind(&fixture.profile.0)
        .execute(&fixture.pool)
        .await?;
    let run = fixture.enqueue(30_000).await?;
    let claimed = fixture.claim().await?;
    tokio::time::timeout(
        Duration::from_secs(10),
        execute(
            &fixture.worker(),
            &claimed,
            &CancellationToken::new(),
            &FakeProvider::new([Script::RateLimited(Duration::from_secs(60))]),
        ),
    )
    .await?;
    let wait = fixture.events(run).await?.pop().unwrap().2;
    assert_eq!(wait["waitReason"], "limit");
    assert_eq!(wait["limit"]["reason"], "model_calls");
    assert!(wait["limit"]["resetsAt"].is_string());
    let cooling: bool = sqlx::query_scalar(
        "SELECT lim.cooldown_until > clock_timestamp()
         FROM provider_credential_limit mapped
         JOIN provider_limit_scope lim ON lim.id = mapped.scope_id
         JOIN provider_key key ON key.id = mapped.provider_key_id WHERE key.name = $1",
    )
    .bind(&fixture.profile.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(cooling);
    Ok(())
}

#[tokio::test]
async fn deadline_stops_a_slow_stream() -> TestResult {
    let fixture = Fixture::new(None).await?;
    fixture.pin_legacy().await?;
    // Long enough for the model call to start before the deadline interrupts it.
    let run = fixture.enqueue(2_000).await?;
    let claimed = fixture.claim().await?;
    execute(
        &fixture.worker(),
        &claimed,
        &CancellationToken::new(),
        &FakeProvider::new([Script::Slow]),
    )
    .await;
    assert_eq!(
        fixture.snapshot(run).await?.failure_code.as_deref(),
        Some("deadline_exceeded")
    );
    assert_eq!(
        fixture.events(run).await?.last().unwrap().2["failure"]["reason"],
        "deadline"
    );
    let call = interrupted_chat(&fixture, run).await?;
    assert_eq!(call["patina.usage.complete"], false);
    assert!(call["gen_ai.usage.input_tokens"].is_null());
    assert!(
        call["patina.usage.estimated_input_tokens"]
            .as_i64()
            .unwrap()
            > 0
    );
    assert!(call["patina.usage.estimated_output_tokens"].is_null());
    assert!(call["gen_ai.usage.output_tokens"].is_null());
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
    fixture.pin_legacy().await?;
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
    let worker = fixture.worker();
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
        "UPDATE profile_revision SET settings = settings || '{\"sandboxMode\":\"always\"}'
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
                sample: None,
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
        "UPDATE profile_revision SET settings = settings || '{\"sandboxMode\":\"always\"}'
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
                sample: None,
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
                sample: None,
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
    let worker = fixture.worker();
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

#[tokio::test]
async fn offline_box_dispatch_skips_a_backlog_of_named_network_requests() -> TestResult {
    use patina_store::{
        box_capacity::{BoxHosting, Dispatch},
        execution::dispatch_run,
    };
    let f = Fixture::new(None).await?;
    query("UPDATE profile_revision SET settings=settings||'{\"sandboxMode\":\"always\"}' WHERE profile_id=$1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    query("UPDATE application SET box_network_hosts=ARRAY['example.com'], max_queued_runs=2000,max_queued_runs_per_tenant=2000 WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    let offline = f.enqueue(60_000).await?;
    f.pin_legacy().await?;
    query("WITH sessions AS (
        INSERT INTO session(application_id,tenant_id,actor_id,profile_id,profile_revision,execution_policy)
        SELECT s.application_id,s.tenant_id,s.actor_id,s.profile_id,s.profile_revision,$3 FROM session s
        JOIN run r ON (r.application_id,r.session_id)=(s.application_id,s.id)
        CROSS JOIN generate_series(1,1024) WHERE r.application_id=$1 AND r.id=$2 RETURNING id
    ), queued AS (
        INSERT INTO run(application_id,session_id,idempotency_key,request_digest,input,deadline_ms,max_output_tokens)
        SELECT $1,id,id::text,sha256(uuid_send(id)),'{}',60000,128 FROM sessions RETURNING id
    ) INSERT INTO outbox(run_id,topic,eligible_at) SELECT id,'run.dispatch',now()-interval '10 seconds' FROM queued")
        .bind(f.app.0).bind(offline.0).bind(json!({"version":1,"network":{"allow":["example.com"]}})).execute(&f.pool).await?;
    let full = f.registration(true).await?;
    full.publish_box_capacity(
        &f.pool,
        WorkerBoxCapacity {
            sample: None,
            max_run_ms: Some(60_000),
            named_network: true,
            available: Some(false),
        },
        60_000,
    )
    .await?;
    let worker = f.registration(true).await?;
    let dispatch = dispatch_run(
        &f.pool,
        &worker,
        Some(f.app),
        LEASE,
        QUEUE,
        Some(BoxHosting {
            max_lifetime_ms: 60_000,
            named_network: false,
        }),
    )
    .await;

    // The live board computes global totals even for an application-filtered
    // sample. Retire this fixture's workers and remove its synthetic queue.
    full.expire(&f.pool).await?;
    worker.expire(&f.pool).await?;
    let mut tx = f.pool.begin().await?;
    query("DELETE FROM run WHERE application_id = $1")
        .bind(f.app.0)
        .execute(&mut *tx)
        .await?;
    query("DELETE FROM session WHERE application_id = $1")
        .bind(f.app.0)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;

    let Dispatch::PrepareBox(candidate) = dispatch? else {
        return Err("offline work starved".into());
    };
    assert_eq!(candidate.identity.run_id, offline);
    Ok(())
}

#[tokio::test]
async fn mixed_policy_registrations_preserve_pin_through_lease_loss() -> TestResult {
    let f = Fixture::new(None).await?;
    query("UPDATE application SET max_active_runs=3 WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    f.pin_legacy().await?;
    let legacy = f.enqueue(120_000).await?;
    let old = f.registration(true).await?;
    let other = f.registration(true).await?;
    query("UPDATE worker_registration SET adapters=jsonb_set(adapters,'{patina,executionPolicyVersions}',jsonb_build_array('legacy-v1','root-ledger-v1','root-ledger-v2')) WHERE instance_id=$1")
        .bind(old.instance_id).execute(&f.pool).await?;
    query("UPDATE worker_registration SET adapters=jsonb_set(adapters,'{patina,executionPolicyVersions}',jsonb_build_array('harness-v2','root-ledger-v1','root-ledger-v2')) WHERE instance_id=$1")
        .bind(other.instance_id).execute(&f.pool).await?;
    assert!(
        claim_run(&f.pool, &other, Some(f.app), LEASE, QUEUE)
            .await?
            .is_none()
    );
    query("UPDATE application SET execution_policy_version='harness-v2' WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    let future = f.enqueue(120_000).await?;
    let first = claim_run(&f.pool, &old, Some(f.app), LEASE, QUEUE)
        .await?
        .ok_or("legacy claim")?;
    assert_eq!(first.fence.run_id, legacy);
    patina_store::execution::release_for_recovery(&f.pool, first.fence).await?;
    recover_expired_runs(&f.pool, Some(f.app)).await?;
    let legacy_only = f.registration(true).await?;
    query("UPDATE worker_registration SET adapters=jsonb_set(adapters,'{patina,executionPolicyVersions}',jsonb_build_array('legacy-v1','root-ledger-v1','root-ledger-v2')) WHERE instance_id=$1")
        .bind(legacy_only.instance_id).execute(&f.pool).await?;
    let resumed = claim_run(&f.pool, &legacy_only, Some(f.app), LEASE, QUEUE)
        .await?
        .ok_or("legacy reclaim")?;
    assert_eq!(resumed.fence.run_id, legacy);
    assert!(resumed.resumed);
    assert!(
        claim_run(&f.pool, &old, Some(f.app), LEASE, QUEUE)
            .await?
            .is_none()
    );
    let matched = claim_run(
        &f.pool,
        &f.registration(true).await?,
        Some(f.app),
        LEASE,
        QUEUE,
    )
    .await?
    .ok_or("compatible claim")?;
    assert_eq!(matched.fence.run_id, future);
    Ok(())
}
