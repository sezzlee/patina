use std::collections::VecDeque;

use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use oi_kit_provider_types::{
    conversation::{
        message::{
            InferenceMetadata, ServerToolResultContent, ServerToolUseContent, WebCitationContent,
        },
        token_usage::{ProviderUsage, Usage, observe_stream_usage},
    },
    formats::{anthropic, google},
    model::{WebSearchMode, WebSearchParam},
};
use patina_contracts::v1::{RunEvent, RunFailure, RunResult};
use patina_store::{
    execution::{EffectiveSearchMode, EffectiveWebSearch},
    session_history::SessionHistory,
};
use patina_tools::NoTools;
use rmcp::model::{CallToolRequestParams, ContentBlock, Tool};
use serde::Deserialize;

use crate::{
    gateway::{
        GatewayTools,
        platform::{PlatformMcpConfig, PlatformServer},
    },
    tests::{Fixture, TestResult},
};

use super::{
    history::{HISTORY_VERSION, encode_history},
    request::native_web_search_param,
    response::MAX_TEXT_BYTES,
    step::workflow_note,
    *,
};

mod children;
mod delegation;
mod harness_golden;
mod history;
mod history_compaction;
mod ledger_delegates;
mod ledger_provider;
mod ledger_teams;
mod manifest;
pub(super) mod provider_request;
mod resources;
mod skill_announcements;
mod teams;
mod web_fetch;
mod web_search;
mod workflow_calls;
mod workflow_limits;

#[test]
fn provider_rejection_keeps_the_existing_application_failure() {
    use hyper::StatusCode;

    for (status, source, expected) in [
        (
            StatusCode::BAD_REQUEST,
            ProviderError::RequestFailed(String::new()),
            failure(
                FailureCode::ProviderError,
                "The model provider could not complete the request.",
            ),
        ),
        (
            StatusCode::UNAUTHORIZED,
            ProviderError::Authentication(String::new()),
            failure(
                FailureCode::ProviderAuthExpired,
                "The model provider did not accept the credential.",
            ),
        ),
        (
            StatusCode::NOT_FOUND,
            ProviderError::RequestFailed(String::new()),
            failure(
                FailureCode::ProviderError,
                "The model provider could not complete the request.",
            ),
        ),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            ProviderError::ServerError(String::new()),
            failure(
                FailureCode::ProviderUnavailable,
                "The model provider could not be reached.",
            ),
        ),
    ] {
        let error = ProviderError::Http {
            status,
            error_type: None,
            error_code: None,
            message: Some("provider-only detail".into()),
            source: Box::new(source),
        };
        let error = RunError::from_provider(error, "openai", "gpt-5.4-mini");
        assert_eq!(
            matches!(error, RunError::RequestRejected(..)),
            status == StatusCode::BAD_REQUEST
        );
        let (RunError::ProviderFailed(failure, detail)
        | RunError::RequestRejected(failure, detail)) = error
        else {
            panic!("expected a provider failure");
        };
        assert_eq!(json!(failure), json!(expected));
        assert_eq!(detail.http_status, Some(status.as_u16()));
        assert_eq!(detail.message.as_deref(), Some("provider-only detail"));
    }
}

struct RecordedRequest {
    wire: Vec<u8>,
    config: ModelConfig,
    messages: Vec<Message>,
    tools: Vec<String>,
}

impl RecordedRequest {
    fn last_content(&self) -> Option<&Message> {
        self.messages
            .iter()
            .rev()
            .find(|m| !super::resources::is_observation(m))
    }
}

struct RecordingProvider {
    name: &'static str,
    pending: Option<tokio::sync::Notify>,
    responses: Mutex<VecDeque<(Vec<Message>, Option<ProviderUsage>)>>,
    requests: Mutex<Vec<RecordedRequest>>,
}

impl RecordingProvider {
    fn new(
        name: &'static str,
        responses: impl IntoIterator<Item = (Vec<Message>, Option<ProviderUsage>)>,
    ) -> Self {
        Self {
            name,
            responses: Mutex::new(responses.into_iter().collect()),
            pending: None,
            requests: Mutex::new(Vec::new()),
        }
    }

    fn recorded(&self) -> Vec<RecordedRequest> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

#[async_trait]
impl Provider for RecordingProvider {
    fn get_name(&self) -> &'static str {
        self.name
    }

    async fn stream(
        &self,
        model: &ModelConfig,
        system: &str,
        messages: &[Message],
        tools: &[Tool],
    ) -> Result<MessageStream, ProviderError> {
        self.requests.lock().unwrap().push(RecordedRequest {
            wire: crate::tests::wire_prompt(self.name, model, system, messages, tools),
            config: model.clone(),
            messages: messages.to_vec(),
            tools: tools.iter().map(|tool| tool.name.to_string()).collect(),
        });
        let Some((chunks, usage)) = self.responses.lock().unwrap().pop_front() else {
            self.pending
                .as_ref()
                .expect("unscripted model request")
                .notify_one();
            return Ok(Box::pin(stream::pending()));
        };
        let mut items: Vec<Result<(Option<Message>, Option<ProviderUsage>), ProviderError>> =
            chunks
                .into_iter()
                .map(|msg| Ok((Some(msg), None)))
                .collect();
        if let Some(usage) = usage.or_else(|| {
            tools
                .iter()
                .any(|t| t.name == "resources")
                .then(|| usage_with_finish(None))
        }) {
            items.push(Ok((None, Some(usage))));
        }
        Ok(Box::pin(stream::iter(items)))
    }
}

#[tokio::test]
async fn one_hour_anthropic_cache_writes_use_double_input_price() -> TestResult {
    for (model, tokens, expected) in [
        ("claude-sonnet-4-5-20250929", 10_000, "0.06"),
        ("claude-sonnet-4-6", 100_000, "0.6"),
    ] {
        let f = Fixture::new(None).await?;
        sqlx::query("UPDATE provider_key SET provider='anthropic' WHERE name=$1")
            .bind(&f.profile.0)
            .execute(&f.pool)
            .await?;
        sqlx::query("UPDATE profile_revision SET settings=jsonb_build_object('model',$2::text) WHERE profile_id=$1")
            .bind(&f.profile.0).bind(model).execute(&f.pool).await?;
        f.enqueue(60_000).await?;
        let run = f.claim().await?;
        let mut usage = usage_with_finish(Some("stop"));
        usage.model = model.into();
        usage.usage = Usage::new(Some(tokens), Some(0), Some(tokens))
            .with_cache_tokens(Some(0), Some(tokens));
        let provider = RecordingProvider::new(
            "anthropic",
            [(vec![Message::assistant().with_text("done")], Some(usage))],
        );
        run_with_platform(&f.worker(), &run, None, &provider, false).await;
        // RecordingProvider checks the one-hour markers on the serialized request.
        assert_eq!(provider.recorded().len(), 1);
        let report = patina_store::costs::run_cost_report(&f.pool, run.fence.run_id)
            .await?
            .ok_or("missing costs")?;
        assert_eq!(report.calls[0].cost_usd.as_deref(), Some(expected));
    }
    Ok(())
}

async fn price_scripted(f: &Fixture) -> TestResult {
    sqlx::query("INSERT INTO operator_model_price(provider,model,effective_from,uncached_input,cache_read,cache_write,output)
            VALUES ('openai','scripted-usd','2000-01-01',1000000,1000000,1000000,1000000)
            ON CONFLICT (provider,model,effective_from) DO NOTHING").execute(&f.pool).await?;
    sqlx::query(
        "UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1 AND revision=1",
    )
    .bind(&f.profile.0)
    .bind(json!({"model":"scripted-usd","callModels":["scripted-usd"]}))
    .execute(&f.pool)
    .await?;
    Ok(())
}

fn usage_with_finish(reason: Option<&str>) -> ProviderUsage {
    let mut usage = ProviderUsage::new(
        "scripted".to_owned(),
        Usage::new(Some(8), Some(4), Some(12)),
    );
    usage.finish_reasons = reason.map(|value| vec![value.to_owned()]);
    usage
}

fn web_search_policy(web_search: &Value) -> Value {
    json!({
        "version": 1,
        "tools": {
            "native": "none",
            "gateway": { "mode": "allowlist", "tools": [] },
            "webSearch": web_search,
        }
    })
}

async fn run_agent(
    worker: &crate::worker::Worker,
    claim: &ClaimedRun,
    provider: &RecordingProvider,
) {
    worker
        .supervise(claim, &CancellationToken::new(), |agent| async move {
            agent.execute(ModelSource::ApiKey(provider)).await
        })
        .await;
}

async fn run_with_platform(
    worker: &crate::worker::Worker,
    claim: &ClaimedRun,
    gateway: Option<&GatewayTools<'_>>,
    provider: &dyn Provider,
    expect_platform: bool,
) {
    worker
        .supervise(claim, &CancellationToken::new(), |agent| async move {
            let platform = worker.prepare_platform(claim, &agent).await?;
            assert_eq!(platform.is_some(), expect_platform);
            agent
                .execute_for_box(
                    ModelSource::ApiKey(provider),
                    None,
                    RemoteTools {
                        gateway,
                        external: None,
                        platform: platform.as_ref(),
                    },
                )
                .await
        })
        .await;
}

async fn publish_invoice_skill(
    fixture: &Fixture,
    objects: &crate::tests::MemoryObjects,
    body: &'static str,
) -> TestResult<uuid::Uuid> {
    use patina_object_store::ObjectStore as _;
    use patina_store::skills::{
        NewSkillFile, NewSkillVersion, SkillOwner, record_skill_version, skill_object_key,
    };
    use sha2::Digest as _;

    let owner = SkillOwner::Application(fixture.app);
    let digest: [u8; 32] = sha2::Sha256::digest(body.as_bytes()).into();
    let skill = patina_store::skills::ensure_skill(&fixture.pool, owner, "invoice")
        .await?
        .ok_or("application missing")?;
    objects
        .put(&skill_object_key(skill, &digest), bytes::Bytes::from(body))
        .await?;
    record_skill_version(
        &fixture.pool,
        owner,
        &NewSkillVersion {
            name: "invoice",
            description: "Read invoices.",
            manifest: &json!({ "name": "invoice" }),
            source: &json!({ "kind": "upload" }),
            sha256: digest,
            files: &[NewSkillFile {
                path: "SKILL.md",
                sha256: digest,
                size_bytes: i32::try_from(body.len())?,
            }],
            make_default: true,
        },
    )
    .await?;
    Ok(skill)
}

async fn workflow_fixture() -> TestResult<(Fixture, ClaimedRun, patina_contracts::WorkflowId)> {
    let (fixture, id) = queued_workflow(false).await?;
    let claim = fixture.claim().await?;
    Ok((fixture, claim, id))
}

async fn queued_workflow(delegate: bool) -> TestResult<(Fixture, patina_contracts::WorkflowId)> {
    use patina_store::workflows::{SubmitWorkflowOutcome, advance_due_workflows, submit_workflow};
    let fixture = Fixture::new(None).await?;
    if delegate {
        sqlx::query("UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1")
            .bind(&fixture.profile.0)
            .bind(json!({"delegate":true,"callModels":["scripted"],"askUser":true}))
            .execute(&fixture.pool)
            .await?;
    }
    let now = chrono::Utc::now();
    sqlx::query(
        "UPDATE application SET max_active_workflow_runs=1,
                     max_web_search='off' WHERE id=$1",
    )
    .bind(fixture.app.0)
    .execute(&fixture.pool)
    .await?;
    let request = serde_json::from_value(json!({
        "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"agent","id":"read","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}}},"prompt":["Review"]}}},
        "limits":{"maxInvocations":1,"maxParallel":1,"maxAttempts":2},
        "deadlineAt":(now + chrono::TimeDelta::minutes(1)).to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
    }))?;
    let SubmitWorkflowOutcome::Accepted(workflow) =
        submit_workflow(&fixture.pool, fixture.scope(), "report", &request, now).await?
    else {
        return Err("not accepted".into());
    };
    advance_due_workflows(
        &fixture.pool,
        Some(fixture.app),
        now + chrono::TimeDelta::seconds(1),
        1,
        Duration::from_secs(1),
    )
    .await?;
    Ok((fixture, workflow.id))
}

async fn check_problem_counts(
    fixture: &Fixture,
    claim: &ClaimedRun,
    workflow: patina_contracts::WorkflowId,
    count: i64,
) -> TestResult {
    let counts: Vec<i64> = sqlx::query_scalar(
        "SELECT occurrences FROM run_problem_summary
            WHERE application_id=$1 AND run_id=$2 AND first_at<=last_at
            UNION ALL SELECT occurrences FROM workflow_problem_summary
            WHERE application_id=$1 AND workflow_id=$3 AND first_at<=last_at",
    )
    .bind(fixture.app.0)
    .bind(claim.fence.run_id.0)
    .bind(workflow.0)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(counts, [count, count]);
    Ok(())
}
