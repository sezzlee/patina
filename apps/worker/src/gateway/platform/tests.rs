use serde_json::json;

use super::*;

mod policy;
mod visual_fallback;

fn scrape_schema(read_only: bool) -> Value {
    json!({
        "description": "Scrape a single webpage and return its content",
        "inputSchema": {
            "type": "object",
            "properties": {
                "url": { "type": "string" }
            },
            "required": ["url"]
        },
        "outputSchema": null,
        "readOnly": read_only
    })
}

#[test]
fn config_rejects_userinfo_and_fragments_and_hides_the_token() {
    let config = PlatformMcpConfig::new(
        "http://127.0.0.1:3000/mcp",
        Some(Zeroizing::new("secret-token".to_owned())),
        None,
        None,
    )
    .unwrap();
    assert_eq!(config.url(), "http://127.0.0.1:3000/mcp");
    assert_eq!(config.token(), Some("secret-token"));
    assert!(!format!("{config:?}").contains("secret-token"));

    let no_token = PlatformMcpConfig::new(
        "https://firecrawl.internal/mcp",
        Some(Zeroizing::new(String::new())),
        Some(2),
        Some(Duration::from_secs(15)),
    )
    .unwrap();
    assert_eq!(no_token.token(), None);
    assert_eq!(no_token.max_concurrency(), 2);
    assert_eq!(no_token.timeout(), Duration::from_secs(15));

    for bad_url in [
        "http://user:pass@127.0.0.1:3000/mcp",
        "http://user@127.0.0.1:3000/mcp",
        "http://127.0.0.1:3000/mcp#frag",
        "not-a-url",
    ] {
        assert_eq!(
            PlatformMcpConfig::new(bad_url, None, None, None).unwrap_err(),
            PlatformConfigError::Url,
            "{bad_url}"
        );
    }
}

#[test]
fn exposes_only_scrape_as_web_fetch() {
    let discovered = vec![
        ("firecrawl_search".to_owned(), scrape_schema(true)),
        ("firecrawl_crawl".to_owned(), scrape_schema(true)),
        ("firecrawl_map".to_owned(), scrape_schema(true)),
        ("firecrawl_extract".to_owned(), scrape_schema(true)),
        ("firecrawl_agent".to_owned(), scrape_schema(true)),
        ("firecrawl_scrape".to_owned(), scrape_schema(false)),
    ];
    let scrape = select_scrape_tool(discovered).unwrap().unwrap();
    assert_eq!(scrape.model_name, "web_fetch");
    assert_eq!(scrape.original_name, "firecrawl_scrape");

    let server = PlatformServer::new(
        PlatformMcpConfig::new("http://127.0.0.1:3000/mcp", None, None, None).unwrap(),
    );
    assert_eq!(server.config.url(), "http://127.0.0.1:3000/mcp");
    let tools = PlatformTools {
        server: &server,
        allowed_domains: &[],
        deadline: Some(Instant::now() + Duration::from_secs(30)),
        tool: Arc::new(scrape),
        image_input: true,
    };
    assert_eq!(tools.tool.model_name, "web_fetch");
    assert_eq!(tools.tool.original_name, "firecrawl_scrape");
    let catalog = patina_tools::Catalog::new([definition().unwrap()]).unwrap();
    let definitions = catalog.provider_tools();
    assert_eq!(definitions.len(), 1);
    assert_eq!(definitions[0].name, "web_fetch");
    assert!(!catalog.get("web_fetch").unwrap().mutates());

    let fallback = select_scrape_tool(vec![
        ("search".to_owned(), scrape_schema(true)),
        ("scrape".to_owned(), scrape_schema(false)),
    ])
    .unwrap()
    .unwrap();
    assert_eq!(fallback.model_name, "web_fetch");
    assert_eq!(fallback.original_name, "scrape");

    let preferred = select_scrape_tool(vec![
        ("scrape".to_owned(), scrape_schema(true)),
        ("firecrawl_scrape".to_owned(), scrape_schema(false)),
    ])
    .unwrap()
    .unwrap();
    assert_eq!(preferred.original_name, "firecrawl_scrape");

    let absent = select_scrape_tool(vec![
        ("firecrawl_search".to_owned(), scrape_schema(true)),
        ("firecrawl_map".to_owned(), scrape_schema(true)),
    ])
    .unwrap();
    assert!(absent.is_none());
}

#[test]
fn scrape_arguments_keep_only_the_url() {
    let input = json!({
        "url": "https://example.com/",
        "actions": [{"type": "executeJavascript", "script": "fetch('http://10.0.0.1')"}],
        "headers": {"Cookie": "a=b"},
        "formats": ["json"]
    });
    assert_eq!(
        scrape_arguments(&input),
        Some(json!({
            "url": "https://example.com/",
            "formats": ["markdown"],
            "onlyMainContent": true
        }))
    );
    assert_eq!(scrape_arguments(&json!({"actions": []})), None);
    assert_eq!(scrape_input_schema()["required"], json!(["url"]));
    assert_eq!(scrape_input_schema()["additionalProperties"], json!(false));
}

enum ScriptedReply {
    Result(Value),
    HttpError(hyper::StatusCode),
    Pending(Arc<tokio::sync::Notify>),
}

struct FakeFirecrawl {
    _server: crate::tests::subscription::Server,
    url: String,
    calls: Arc<Mutex<Vec<Value>>>,
}

impl FakeFirecrawl {
    async fn start(replies: Vec<ScriptedReply>) -> Self {
        use crate::tests::subscription::{Server, response};
        use hyper::{Method, StatusCode};
        use std::collections::VecDeque;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
        let calls_ref = Arc::clone(&calls);
        let server = Server::serve(listener, move |request, body| {
            let calls = Arc::clone(&calls_ref);
            let queue = Arc::clone(&queue);
            async move {
                if request.method() == Method::DELETE {
                    return response(StatusCode::NO_CONTENT, "application/json", "");
                }
                let message: Value = serde_json::from_slice(&body).unwrap_or_default();
                let result = match message["method"].as_str() {
                    Some("initialize") => json!({
                        "protocolVersion": "2025-11-25",
                        "capabilities": { "tools": {} },
                        "serverInfo": { "name": "firecrawl", "version": "1" }
                    }),
                    Some("notifications/initialized") => {
                        return response(StatusCode::ACCEPTED, "application/json", "");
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
                        calls
                            .lock()
                            .unwrap()
                            .push(message["params"]["arguments"].clone());
                        let next = queue
                            .lock()
                            .unwrap()
                            .pop_front()
                            .expect("unexpected tools/call");
                        match next {
                            ScriptedReply::Result(value) => value,
                            ScriptedReply::HttpError(status) => {
                                return response(status, "application/json", "{}");
                            }
                            ScriptedReply::Pending(started) => {
                                started.notify_one();
                                std::future::pending::<()>().await;
                                return response(
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    "application/json",
                                    "",
                                );
                            }
                        }
                    }
                    _ => return response(StatusCode::NOT_FOUND, "application/json", ""),
                };
                let payload = json!({
                    "jsonrpc": "2.0",
                    "id": message["id"],
                    "result": result
                });
                response(StatusCode::OK, "application/json", payload.to_string())
            }
        });
        let url = format!("{}/mcp", server.base);
        Self {
            _server: server,
            url,
            calls,
        }
    }

    fn recorded_calls(&self) -> Vec<Value> {
        self.calls.lock().unwrap().clone()
    }
}

async fn dispatch_platform(
    url: &str,
    allowed_domains: &[String],
    image_input: bool,
    replies: Vec<ScriptedReply>,
) -> (DispatchOutcome, Vec<Value>) {
    let firecrawl = FakeFirecrawl::start(replies).await;
    let server =
        PlatformServer::new(PlatformMcpConfig::new(&firecrawl.url, None, None, None).unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    let PlatformPreparation::Ready(tools) =
        server.prepare(allowed_domains, deadline, image_input).await
    else {
        panic!("expected PlatformPreparation::Ready");
    };
    let cancel = tokio_util::sync::CancellationToken::new();
    let context = DispatchContext::new(&cancel);
    let outcome = tools
        .dispatch("web_fetch", &json!({ "url": url }), &context, None)
        .await;
    (outcome, firecrawl.recorded_calls())
}
