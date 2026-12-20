use std::sync::atomic::{AtomicUsize, Ordering};

use hyper::{Method, StatusCode};
use patina_store::session_history::load_history;
use patina_tools::{DispatchContext, DispatchOutcome, Dispatcher, ToolImage};
use rmcp::model::ContentBlock;
use tokio::time::Instant;

use super::subscription::{Server, response};
use super::*;
use crate::{
    agent::{ModelSource, RemoteTools},
    gateway::{
        RunTools,
        platform::{PlatformMcpConfig, PlatformPreparation, PlatformServer},
    },
};

struct RecordingProvider {
    steps: Mutex<VecDeque<Message>>,
    recorded: Mutex<Vec<Vec<Message>>>,
}

impl RecordingProvider {
    fn new(steps: impl IntoIterator<Item = Message>) -> Self {
        Self {
            steps: Mutex::new(steps.into_iter().collect()),
            recorded: Mutex::new(Vec::new()),
        }
    }

    fn recorded(&self) -> Vec<Vec<Message>> {
        self.recorded.lock().unwrap().clone()
    }
}

#[async_trait]
impl Provider for RecordingProvider {
    fn get_name(&self) -> &'static str {
        "openai"
    }

    async fn stream(
        &self,
        _model: &ModelConfig,
        _system: &str,
        messages: &[Message],
        _tools: &[Tool],
    ) -> Result<MessageStream, ProviderError> {
        self.recorded.lock().unwrap().push(messages.to_vec());
        let next = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model request");
        let usage = ProviderUsage::new(
            "scripted".to_owned(),
            Usage::new(Some(10), Some(5), Some(15)),
        );
        Ok(Box::pin(stream::iter([Ok((Some(next), Some(usage)))])))
    }
}

struct FakeFirecrawl {
    _server: Server,
    url: String,
    calls: Arc<AtomicUsize>,
}

impl FakeFirecrawl {
    async fn start(replies: Vec<Value>) -> TestResult<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = Arc::clone(&calls);
        let server = Server::serve(listener, move |request, body| {
            let reply = if request.method() == Method::DELETE {
                response(StatusCode::NO_CONTENT, "application/json", "")
            } else {
                let message: Value = serde_json::from_slice(&body).unwrap_or_default();
                let result = match message["method"].as_str() {
                    Some("initialize") => json!({
                        "protocolVersion": "2025-11-25",
                        "capabilities": { "tools": {} },
                        "serverInfo": { "name": "firecrawl", "version": "1" }
                    }),
                    Some("notifications/initialized") => {
                        return std::future::ready(response(
                            StatusCode::ACCEPTED,
                            "application/json",
                            "",
                        ));
                    }
                    Some("tools/list") => json!({
                        "tools": [{
                            "name": "firecrawl_scrape",
                            "description": "Scrape a single webpage",
                            "inputSchema": {
                                "type": "object",
                                "properties": { "url": { "type": "string" } },
                                "required": ["url"]
                            }
                        }]
                    }),
                    Some("tools/call") => {
                        calls_ref.fetch_add(1, Ordering::SeqCst);
                        queue
                            .lock()
                            .unwrap()
                            .pop_front()
                            .expect("unexpected firecrawl tools/call")
                    }
                    _ => {
                        return std::future::ready(response(
                            StatusCode::NOT_FOUND,
                            "application/json",
                            "",
                        ));
                    }
                };
                let body = json!({ "jsonrpc": "2.0", "id": message["id"], "result": result });
                response(StatusCode::OK, "application/json", body.to_string())
            };
            std::future::ready(reply)
        });
        let url = format!("{}/mcp", server.base);
        Ok(Self {
            _server: server,
            url,
            calls,
        })
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

fn minimal_jpeg(width: u16, height: u16) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(28);
    bytes.extend_from_slice(&[0xff, 0xd8]);
    bytes.extend_from_slice(&[0xff, 0xe0, 0x00, 0x08, b'J', b'F', b'I', b'F', 0x00, 0x01]);
    bytes.extend_from_slice(&[0xff, 0xc0, 0x00, 0x0b, 0x08]);
    bytes.extend_from_slice(&height.to_be_bytes());
    bytes.extend_from_slice(&width.to_be_bytes());
    bytes.extend_from_slice(&[0x01, 0x01, 0x11, 0x00, 0xff, 0xd9]);
    bytes
}

fn web_fetch_turn(call_id: &str, url: &str) -> Message {
    let mut call = CallToolRequestParams::new("web_fetch");
    call.arguments = json!({ "url": url }).as_object().cloned();
    Message::assistant().with_tool_request(call_id, Ok(call))
}

fn live_policy(domains: &[&str]) -> Value {
    json!({
        "version": 1,
        "tools": {
            "native": "none",
            "gateway": { "mode": "allowlist", "tools": [] },
            "webSearch": { "mode": "live", "domains": domains },
        }
    })
}

async fn set_image_input(fixture: &Fixture, enabled: bool) -> TestResult {
    query("UPDATE profile_revision SET capabilities = $2 WHERE profile_id = $1 AND revision = 1")
        .bind(&fixture.profile.0)
        .bind(json!({ "imageInput": enabled }))
        .execute(&fixture.pool)
        .await?;
    Ok(())
}

async fn run_live_with_platform(
    worker: &Worker,
    claim: &ClaimedRun,
    provider: &RecordingProvider,
    test_context_limit: Option<usize>,
) {
    worker
        .supervise(claim, &CancellationToken::new(), |mut agent| async move {
            agent.test_context_limit = test_context_limit;
            let platform = worker.prepare_platform(claim, &agent).await?;
            assert!(platform.is_some(), "expected live run to prepare platform");
            agent
                .execute_for_box(
                    ModelSource::ApiKey(provider),
                    None,
                    RemoteTools {
                        gateway: None,
                        external: None,
                        platform: platform.as_ref(),
                    },
                )
                .await
        })
        .await;
}

#[tokio::test]
async fn run_tools_permits_and_dispatches_web_fetch_by_domain_not_mcp_prefix() -> TestResult {
    let target = "https://example.com/article";
    let firecrawl = FakeFirecrawl::start(vec![json!({
        "structuredContent": {
            "markdown": "# Example\nEnough text content so no visual fallback triggers here.",
            "metadata": {
                "sourceURL": target,
                "url": target,
                "statusCode": 200,
                "contentType": "text/html"
            }
        }
    })])
    .await?;
    let server = PlatformServer::new(
        PlatformMcpConfig::new(&firecrawl.url, None, None, None).map_err(|_| "config")?,
    );
    let domains = vec!["example.com".to_owned()];
    let PlatformPreparation::Ready(platform) = server
        .prepare(&domains, Instant::now() + Duration::from_secs(10), true)
        .await
    else {
        return Err("expected platform ready".into());
    };
    let tools = RunTools {
        reporting: None,
        workspace: None,
        gateway: None,
        external: None,
        platform: Some(&platform),
        skills: None,
        delivery: None,
    };

    assert!(tools.permits("web_fetch", &json!({ "url": target })));
    assert!(!tools.permits("web_fetch", &json!({ "url": "https://evil.org/page" })));

    let cancel = CancellationToken::new();
    let off_domain = tools
        .dispatch(
            "web_fetch",
            &json!({ "url": "https://evil.org/page" }),
            &DispatchContext::new(&cancel),
        )
        .await;
    assert!(matches!(off_domain, DispatchOutcome::Rejected));
    assert_eq!(firecrawl.call_count(), 0);

    let allowed = tools
        .dispatch(
            "web_fetch",
            &json!({ "url": target }),
            &DispatchContext::new(&cancel),
        )
        .await;
    assert!(matches!(allowed, DispatchOutcome::Succeeded(_)));
    assert_eq!(firecrawl.call_count(), 1);
    Ok(())
}

#[tokio::test]
async fn web_fetch_visual_fallback_delivers_image_redacts_events_and_strips_history() -> TestResult
{
    let target = "https://example.com/invoice.pdf";
    let jpeg = minimal_jpeg(64, 64);
    let expected_b64 = STANDARD.encode(&jpeg);

    let debug = format!(
        "{:?}",
        ToolImage {
            data: expected_b64.clone(),
            mime_type: "image/jpeg".to_owned(),
        }
    );
    assert!(debug.contains("image/jpeg"));
    assert!(!debug.contains(&expected_b64));

    let fixture = Fixture::new(None).await?;
    set_image_input(&fixture, true).await?;
    let session_id = fixture
        .session_with_policy(Some(&live_policy(&["example.com"])))
        .await?;
    let AcceptRunOutcome::Accepted(accepted) = fixture.submit(session_id, 15_000).await? else {
        return Err("could not enqueue visual fallback run".into());
    };
    let run_id = accepted.run.id;
    let claim = fixture.claim().await?;
    assert!(claim.image_input);

    let firecrawl = FakeFirecrawl::start(vec![
        json!({
            "isError": true,
            "content": [{
                "type": "text",
                "text": "SCRAPE_ALL_ENGINES_FAILED -- Engines tried: [pdf]"
            }]
        }),
        json!({
            "structuredContent": {
                "screenshot": format!("data:image/jpeg;base64,{expected_b64}"),
                "metadata": {
                    "sourceURL": target,
                    "url": target,
                    "statusCode": 200,
                    "contentType": "application/pdf",
                    "numPages": 2,
                    "totalPages": 4
                }
            }
        }),
    ])
    .await?;
    let worker = fixture.worker().with_platform(Some(PlatformServer::new(
        PlatformMcpConfig::new(&firecrawl.url, None, None, None).map_err(|_| "config")?,
    )));
    let provider = RecordingProvider::new([
        web_fetch_turn("fetch-pdf", target),
        Message::assistant().with_text("Invoice total is $42."),
    ]);
    run_live_with_platform(&worker, &claim, &provider, None).await;

    assert_eq!(fixture.snapshot(run_id).await?.status, "succeeded");
    assert_eq!(firecrawl.call_count(), 2);

    let recorded = provider.recorded();
    assert_eq!(recorded.len(), 2);
    let tool_turn = recorded[1]
        .iter()
        .rev()
        .find(|m| !crate::agent::resources::is_observation(m))
        .ok_or("missing tool response message")?;
    let MessageContentBlock::ToolResponse(response) = &tool_turn.content[0] else {
        return Err("expected tool response block".into());
    };
    let tool_result = response.tool_result.as_ref().unwrap();
    assert!(!tool_result.is_error.unwrap_or_default());
    assert!(
        tool_result.content[0]
            .as_text()
            .unwrap()
            .text
            .contains("Rendered pages 1..=2 of 4.")
    );
    let ContentBlock::Image(image) = &tool_result.content[1] else {
        return Err("expected image block in web_fetch tool response".into());
    };
    assert_eq!(image.mime_type, "image/jpeg");
    assert_eq!(image.data, expected_b64);

    assert_redacted_events_and_stripped_history(&fixture, run_id, session_id, &expected_b64)
        .await?;
    Ok(())
}

async fn assert_redacted_events_and_stripped_history(
    fixture: &Fixture,
    run_id: RunId,
    session_id: SessionId,
    expected_b64: &str,
) -> TestResult {
    let events = fixture.events(run_id).await?;
    let completed: Vec<_> = events
        .iter()
        .filter(|(_, kind, _)| kind == "tool.completed")
        .collect();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].2["outcome"], "succeeded");
    assert_eq!(completed[0].2["output"], "[redacted]");
    let serialized_events = serde_json::to_string(&events)?;
    assert!(!serialized_events.contains(expected_b64));
    assert!(!serialized_events.contains("image/jpeg"));

    let history = load_history(&fixture.pool, fixture.app, session_id)
        .await?
        .ok_or("missing committed session history")?;
    let history_items: Vec<_> = history.items.iter().map(|item| &item.item).collect();
    let history_json = serde_json::to_string(&history_items)?;
    assert!(!history_json.contains(expected_b64));
    assert!(history_json.contains(
        "[page image omitted from saved session history; \
         call web_fetch again if you need to re-inspect the page]"
    ));
    assert!(history_json.contains("Invoice total is $42."));
    Ok(())
}

#[tokio::test]
async fn prepare_platform_disables_visual_fallback_when_profile_lacks_image_input() -> TestResult {
    let target = "https://example.com/scan";
    let fixture = Fixture::new(None).await?;
    set_image_input(&fixture, false).await?;
    let run_id = fixture
        .enqueue_with_policy(15_000, Some(&live_policy(&["example.com"])))
        .await?;
    let claim = fixture.claim().await?;
    assert!(!claim.image_input);

    let firecrawl = FakeFirecrawl::start(vec![json!({
        "structuredContent": {
            "markdown": "",
            "metadata": { "url": target, "statusCode": 200, "contentType": "text/html" }
        }
    })])
    .await?;
    let worker = fixture.worker().with_platform(Some(PlatformServer::new(
        PlatformMcpConfig::new(&firecrawl.url, None, None, None).map_err(|_| "config")?,
    )));
    let provider = RecordingProvider::new([
        web_fetch_turn("fetch-no-vision", target),
        Message::assistant().with_text("Cannot view images."),
    ]);
    run_live_with_platform(&worker, &claim, &provider, None).await;

    assert_eq!(fixture.snapshot(run_id).await?.status, "succeeded");
    assert_eq!(firecrawl.call_count(), 1);
    let tool_turn = provider.recorded()[1]
        .iter()
        .rev()
        .find(|m| !crate::agent::resources::is_observation(m))
        .unwrap()
        .clone();
    assert!(
        tool_turn.content[0]
            .as_tool_response_text()
            .unwrap()
            .contains("does not support image input")
    );
    Ok(())
}

#[tokio::test]
async fn web_fetch_visual_fallback_degrades_when_context_budget_cannot_fit_image() -> TestResult {
    let target = "https://example.com/scan";
    let jpeg = minimal_jpeg(64, 64);
    let expected_b64 = STANDARD.encode(&jpeg);

    let fixture = Fixture::new(None).await?;
    set_image_input(&fixture, true).await?;
    let run_id = fixture
        .enqueue_with_policy(15_000, Some(&live_policy(&["example.com"])))
        .await?;
    let claim = fixture.claim().await?;
    let firecrawl = FakeFirecrawl::start(vec![
        json!({
            "structuredContent": {
                "markdown": "",
                "metadata": { "url": target, "statusCode": 200, "contentType": "text/html" }
            }
        }),
        json!({
            "structuredContent": {
                "screenshot": format!("data:image/jpeg;base64,{expected_b64}"),
                "metadata": { "url": target, "statusCode": 200, "contentType": "text/html" }
            }
        }),
    ])
    .await?;
    let worker = fixture.worker().with_platform(Some(PlatformServer::new(
        PlatformMcpConfig::new(&firecrawl.url, None, None, None).map_err(|_| "config")?,
    )));
    let provider = RecordingProvider::new([
        web_fetch_turn("fetch-tight", target),
        Message::assistant().with_text("Continued without image."),
    ]);
    run_live_with_platform(&worker, &claim, &provider, Some(6_144)).await;

    let row = fixture.snapshot(run_id).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!(
        row.result,
        Some(json!({ "kind": "text", "text": "Continued without image." }))
    );

    let recorded = provider.recorded();
    assert_eq!(recorded.len(), 2);
    let tool_turn = recorded[1]
        .iter()
        .rev()
        .find(|m| !crate::agent::resources::is_observation(m))
        .ok_or("missing tool response message")?;
    let MessageContentBlock::ToolResponse(response) = &tool_turn.content[0] else {
        return Err("expected tool response".into());
    };
    let tool_result = response.tool_result.as_ref().unwrap();
    assert!(
        tool_result
            .content
            .iter()
            .all(|block| !matches!(block, ContentBlock::Image(_)))
    );
    assert!(
        tool_turn.content[0]
            .as_tool_response_text()
            .unwrap()
            .contains("exceeds the remaining context budget")
    );
    Ok(())
}
