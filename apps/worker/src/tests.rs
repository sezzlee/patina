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
        WorkerRegistration, append_run_event, expire_queued_runs, fail_unhostable_box_runs,
        finish_run, recover_expired_runs, renew_lease,
    },
    runs::{AcceptRunOutcome, RunAdmission, accept_run, request_run_cancel},
    sessions::{ActorScope, CreateSessionOutcome, create_session},
    test_support::claim_run,
};
use rmcp::model::{CallToolRequestParams, Tool};
use serde_json::{Value, json};
use sqlx::{PgPool, query, query_as, query_scalar};
use tokio::{sync::Notify, task::JoinSet, time::timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::{Timing, Worker, drain_runs};

mod api_keys;
mod box_capacity;
mod dispatch;
mod external_mcp;
mod housekeeping;
mod interruption;
mod operator_costs;
mod outcomes;
mod parity;
mod queue_expiry;
mod rate_limits;
mod recovery;
mod session_files;
mod session_history;
mod streamed_text;
pub(crate) mod subscription;
pub(crate) mod tool_calls;
mod web_fetch_visual;
pub(crate) mod workflows;

pub(crate) use session_files::RecordingStore;

const TEST_PUBLIC_KEY: &str =
    "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=";

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn Error>>;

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
        let pool = connect(patina_store::test_database::url().await?)
            .await
            .map_err(|_| "worker test database connection failed")?;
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
        self.submit_with_tools(
            session_id,
            deadline_ms,
            idempotency_key,
            text,
            options,
            patina_store::runs::RequestedTools::default(),
        )
        .await
    }
    async fn submit_with_tools(
        &self,
        session_id: SessionId,
        deadline_ms: impl Into<Option<i32>>,
        idempotency_key: &str,
        text: &str,
        options: patina_store::runs::RunOptions<'_>,
        tools: patina_store::runs::RequestedTools<'_>,
    ) -> TestResult<AcceptRunOutcome> {
        let input = json!({"kind": "text", "text": text});
        let request = RunAdmission {
            idempotency_key,
            instructions: Some(
                &json!({"system": "system instruction", "developer": "developer instruction"}),
            ),
            deadline_ms: deadline_ms.into(),
            options,
            ..self.admission(session_id, &input)
        };
        Ok(patina_store::runs::accept_run_with_tools(&self.pool, &request, tools).await?)
    }

    fn admission<'a>(&self, session_id: SessionId, input: &'a Value) -> RunAdmission<'a> {
        RunAdmission {
            application_id: self.app,
            session_id,
            idempotency_key: "run",
            request_digest: &[1; 32],
            include_receipt: true,
            input,
            instructions: None,
            output_schema: None,
            deadline_ms: Some(60_000),
            max_output_tokens: 128,
            model: None,
            weight: 1,
            unsupported_limit: None,
            options: patina_store::runs::RunOptions::default(),
        }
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

    pub(crate) async fn neutral(&self, overrides: Value) -> TestResult {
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
                anthropic::AnthropicFormatOptions {
                    mid_conversation_system: provider == "anthropic",
                    ..anthropic::AnthropicFormatOptions::default()
                },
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
                    item["content"]
                        .as_array_mut()
                        .map_or(&mut [][..], Vec::as_mut_slice)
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

/// The last transaction that locked the run's root. A claim skips a locked root.
async fn root_locker(fixture: &Fixture, run: RunId) -> TestResult<String> {
    Ok(query_scalar(
        "SELECT e.xmax::text FROM execution_root e JOIN run r
           ON (r.application_id,r.execution_root_id)=(e.application_id,e.id)
         WHERE (r.application_id,r.id)=($1,$2)",
    )
    .bind(fixture.app.0)
    .bind(run.0)
    .fetch_one(&fixture.pool)
    .await?)
}

#[derive(Default)]
pub(crate) struct MemoryObjects(std::sync::Mutex<std::collections::HashMap<String, bytes::Bytes>>);

#[async_trait::async_trait]
impl patina_object_store::ObjectStore for MemoryObjects {
    async fn probe(&self) -> Result<(), patina_object_store::ObjectStoreError> {
        Ok(())
    }

    async fn put(
        &self,
        key: &str,
        bytes: bytes::Bytes,
    ) -> Result<(), patina_object_store::ObjectStoreError> {
        self.0.lock().unwrap().insert(key.to_owned(), bytes);
        Ok(())
    }

    async fn get(
        &self,
        key: &str,
    ) -> Result<Option<bytes::Bytes>, patina_object_store::ObjectStoreError> {
        Ok(self.0.lock().unwrap().get(key).cloned())
    }

    async fn delete(&self, key: &str) -> Result<(), patina_object_store::ObjectStoreError> {
        self.0.lock().unwrap().remove(key);
        Ok(())
    }

    async fn delete_prefix(
        &self,
        prefix: &str,
    ) -> Result<(), patina_object_store::ObjectStoreError> {
        self.0
            .lock()
            .unwrap()
            .retain(|key, _| !key.starts_with(prefix));
        Ok(())
    }
}
