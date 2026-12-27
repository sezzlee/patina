use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::{BodyExt as _, Full};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use oi_kit_provider_types::{
    base::Provider, conversation::message::Message, errors::ProviderError, model::ModelConfig,
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};

use super::{ChatGptAuth, ChatGptBackend, ChatGptError, ChatGptProvider, ChatGptTokens};

async fn mock_server(responses: Vec<Response<Full<Bytes>>>) -> MockServer {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let responses = Arc::new(Mutex::new(VecDeque::from(responses)));
    let (sender, requests) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let responses = responses.clone();
            let sender = sender.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<Incoming>| {
                    let responses = responses.clone();
                    let sender = sender.clone();
                    async move {
                        let (parts, body) = request.into_parts();
                        sender
                            .send(CapturedRequest {
                                method: parts.method,
                                path: parts.uri.path().to_owned(),
                                query: parts.uri.query().map(str::to_owned),
                                headers: parts.headers,
                                body: body.collect().await.unwrap().to_bytes(),
                            })
                            .unwrap();
                        let response = responses.lock().unwrap().pop_front().unwrap();
                        Ok::<_, Infallible>(response)
                    }
                });
                http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service)
                    .await
                    .unwrap();
            });
        }
    });
    MockServer {
        base,
        requests,
        task,
    }
}

struct MockServer {
    base: String,
    requests: mpsc::UnboundedReceiver<CapturedRequest>,
    task: JoinHandle<()>,
}

impl MockServer {
    fn request(&mut self, path: &str) -> CapturedRequest {
        let request = self.requests.try_recv().unwrap();
        assert_eq!(request.method, Method::POST);
        assert_eq!(request.path, path);
        request
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct CapturedRequest {
    method: Method,
    path: String,
    query: Option<String>,
    headers: HeaderMap,
    body: Bytes,
}

impl CapturedRequest {
    fn json(&self) -> Value {
        assert_eq!(self.headers[CONTENT_TYPE], "application/json");
        serde_json::from_slice(&self.body).unwrap()
    }

    fn form(&self) -> HashMap<String, String> {
        assert_eq!(
            self.headers[CONTENT_TYPE],
            "application/x-www-form-urlencoded"
        );
        let mut url = reqwest::Url::parse("http://127.0.0.1").unwrap();
        url.set_query(Some(std::str::from_utf8(&self.body).unwrap()));
        url.query_pairs().into_owned().collect()
    }
}

fn response(
    status: StatusCode,
    content_type: &str,
    body: impl Into<Bytes>,
) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, content_type)
        .body(Full::new(body.into()))
        .unwrap()
}

fn json_response(status: StatusCode, body: &Value) -> Response<Full<Bytes>> {
    response(status, "application/json", body.to_string())
}

fn jwt(claims: &Value) -> String {
    let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
    format!("e30.{payload}.test-signature")
}

fn tokens() -> ChatGptTokens {
    ChatGptTokens {
        access_token: "test-access-secret".into(),
        refresh_token: "test-refresh-secret".into(),
        id_token: Some("test-id-secret".into()),
        account_id: "test-chatgpt-account".into(),
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    }
}

#[tokio::test]
async fn models_send_codex_headers_and_keep_visible_entries_in_priority_order() {
    let mut models = vec![
        json!({
            "slug": "gpt-later", "visibility": "list", "priority": 5, "future_field": true,
        }),
        json!({
            "context_window":272_000,"max_context_window":872_000,"slug": "gpt-first", "display_name": "First", "visibility": "list", "priority": 2,
            "supported_reasoning_levels": [{"effort": "high", "description": "High"}],
        }),
        json!({"slug": "gpt-hidden", "visibility": "hide", "priority": 1}),
        json!({"slug": "gpt-none", "visibility": "none", "priority": 0}),
    ];
    models.extend((0..100).map(|i| json!({"slug": format!("gpt-{i}"), "visibility": "list"})));
    let mut server = mock_server(vec![json_response(
        StatusCode::OK,
        &json!({"models": models}),
    )])
    .await;
    let backend =
        ChatGptBackend::with_backend(&format!("{}/backend-api/codex", server.base)).unwrap();
    let models = backend.list_models(&tokens().access()).await.unwrap();
    assert_eq!(models.len(), 102);
    assert_eq!(
        serde_json::to_value(&models[..2]).unwrap(),
        json!([
            {"id": "gpt-first", "displayName": "First", "efforts": ["high"],"capabilities":{
                "contextWindow":272_000,"maxContextWindow":872_000,"thinkingSupported":true,"thinkingMode":"level","reasoningEfforts":["high"]
            }},
            {"id": "gpt-later", "displayName": null, "efforts": []},
        ])
    );
    let request = server.requests.try_recv().unwrap();
    assert_eq!(request.method, Method::GET);
    assert_eq!(request.path, "/backend-api/codex/models");
    assert_eq!(request.query.as_deref(), Some("client_version=0.169.0"));
    assert_eq!(request.headers["version"], "0.169.0");
    assert_metadata_headers(&request);
}

#[tokio::test]
async fn usage_sends_backend_headers_and_serializes_the_usage_response() {
    let mut server = mock_server(vec![json_response(
        StatusCode::OK,
        &json!({
            "plan_type": "pro",
            "rate_limit": {
                "allowed": false,
                "limit_reached": true,
                "primary_window": {
                    "used_percent": 100,
                    "limit_window_seconds": 18000,
                    "reset_at": 1_893_456_000,
                },
                "secondary_window": {"used_percent": 12},
            },
            "future_field": {"ignore": true},
        }),
    )])
    .await;
    let backend =
        ChatGptBackend::with_backend(&format!("{}/backend-api/codex", server.base)).unwrap();
    let usage = backend.read_usage(&tokens().access()).await.unwrap();
    assert_eq!(usage.plan_type.as_deref(), Some("pro"));
    let limits = usage.rate_limits.unwrap();
    chrono::DateTime::parse_from_rfc3339(&limits.checked_at).unwrap();
    assert_eq!(
        serde_json::to_value(&limits).unwrap(),
        json!({
            "primary": {"usedPercent": 100.0, "windowMinutes": 300, "resetsAt": "2030-01-01T00:00:00.000Z"},
            "secondary": {"usedPercent": 12.0, "windowMinutes": null, "resetsAt": null},
            "ordinaryUsageAllowed": false,
            "checkedAt": limits.checked_at,
        })
    );
    let request = server.requests.try_recv().unwrap();
    assert_eq!(request.method, Method::GET);
    assert_eq!(request.path, "/backend-api/wham/usage");
    assert_eq!(request.query, None);
    assert_metadata_headers(&request);
}

fn assert_metadata_headers(request: &CapturedRequest) {
    assert_eq!(
        request.headers["authorization"],
        "Bearer test-access-secret"
    );
    assert_eq!(
        request.headers["chatgpt-account-id"],
        "test-chatgpt-account"
    );
    assert_eq!(request.headers["originator"], "codex_cli_rs");
    assert_eq!(request.headers["user-agent"], "codex_cli_rs/0.169.0");
    assert_eq!(request.headers["accept"], "application/json");
}

#[tokio::test]
async fn device_login_polls_until_approved_and_exchanges_the_code() {
    let id_token =
        jwt(&json!({"https://api.openai.com/auth": {"chatgpt_account_id": "account-1"}}));
    let mut server = mock_server(vec![
        json_response(
            StatusCode::OK,
            &json!({
                "device_auth_id": "test-device-id",
                "user_code": "TEST-CODE",
                "interval": "1"
            }),
        ),
        json_response(StatusCode::FORBIDDEN, &json!({})),
        json_response(
            StatusCode::OK,
            &json!({
                "authorization_code": "test-approval",
                "code_verifier": "test-verifier"
            }),
        ),
        json_response(
            StatusCode::OK,
            &json!({
                "access_token": "test-access-token",
                "refresh_token": "test-refresh-token",
                "id_token": id_token,
                "expires_in": 3600
            }),
        ),
    ])
    .await;
    let auth = ChatGptAuth::with_issuer(&server.base).unwrap();
    let login = auth.start_device_login().await.unwrap();
    assert_eq!(login.user_code(), "TEST-CODE");
    assert_eq!(
        login.verification_url(),
        format!("{}/codex/device", server.base)
    );
    let debug = format!("{login:?}");
    assert!(!debug.contains("TEST-CODE"));
    assert!(!debug.contains("test-device-id"));
    let start = server.request("/api/accounts/deviceauth/usercode").json();
    assert_eq!(start["client_id"], "app_EMoamEEZ73f0CkXaXp7hrann");

    let credentials = auth.complete_device_login(login).await.unwrap();
    assert_eq!(credentials.account_id, "account-1");
    assert_eq!(credentials.access_token, "test-access-token");
    assert_eq!(credentials.refresh_token, "test-refresh-token");
    assert_eq!(credentials.id_token.as_deref(), Some(id_token.as_str()));
    assert!(credentials.expires_at > SystemTime::now());

    for _ in 0..2 {
        let poll = server.request("/api/accounts/deviceauth/token").json();
        assert_eq!(
            poll,
            json!({"device_auth_id": "test-device-id", "user_code": "TEST-CODE"})
        );
    }
    let exchange = server.request("/oauth/token").form();
    assert_eq!(
        exchange,
        HashMap::from([
            ("grant_type".into(), "authorization_code".into()),
            ("client_id".into(), "app_EMoamEEZ73f0CkXaXp7hrann".into()),
            ("code".into(), "test-approval".into()),
            ("code_verifier".into(), "test-verifier".into()),
            (
                "redirect_uri".into(),
                format!("{}/deviceauth/callback", server.base)
            ),
        ])
    );
}

#[tokio::test]
async fn refresh_rotates_credentials_and_uses_access_token_expiry() {
    let expiry = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 1800;
    let access_token = jwt(&json!({"exp": expiry, "chatgpt_account_id": "test-chatgpt-account"}));
    let mut server = mock_server(vec![
        json_response(
            StatusCode::OK,
            &json!({
                "access_token": access_token,
                "refresh_token": "test-rotated-refresh"
            }),
        ),
        json_response(
            StatusCode::OK,
            &json!({
                "access_token": "test-new-access",
                "expires_in": 900
            }),
        ),
    ])
    .await;
    let auth = ChatGptAuth::with_issuer(&server.base).unwrap();
    let current = tokens();
    let updated = auth.refresh(&current).await.unwrap();
    assert_eq!(updated.access_token, access_token);
    assert_eq!(updated.refresh_token, "test-rotated-refresh");
    assert_eq!(updated.account_id, current.account_id);
    assert_eq!(updated.id_token, current.id_token);
    assert_eq!(
        updated.expires_at,
        SystemTime::UNIX_EPOCH + Duration::from_secs(expiry)
    );

    let refreshed_again = auth.refresh(&updated).await.unwrap();
    assert_eq!(refreshed_again.refresh_token, updated.refresh_token);
    assert_eq!(refreshed_again.account_id, updated.account_id);
    let refresh = server.request("/oauth/token").form();
    assert_eq!(
        refresh,
        HashMap::from([
            ("grant_type".into(), "refresh_token".into()),
            ("client_id".into(), "app_EMoamEEZ73f0CkXaXp7hrann".into()),
            ("refresh_token".into(), current.refresh_token),
        ])
    );
    assert_eq!(
        server.request("/oauth/token").form()["refresh_token"],
        updated.refresh_token
    );
}

#[tokio::test]
async fn refresh_failure_does_not_expose_the_issuer_body() {
    let current = tokens();
    let server = mock_server(vec![json_response(
        StatusCode::UNAUTHORIZED,
        &json!({"error": "invalid_grant", "error_description": current.refresh_token}),
    )])
    .await;
    let auth = ChatGptAuth::with_issuer(&server.base).unwrap();
    let error = auth.refresh(&current).await.unwrap_err();
    assert!(matches!(error, ChatGptError::RefreshRefused));
    assert!(!error.to_string().contains(&current.refresh_token));
    assert!(!format!("{error:?}").contains(&current.refresh_token));
}

#[tokio::test]
async fn provider_sends_account_and_bearer_headers_and_collects_responses() {
    let sse = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"sequence_number\":1,\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"delta\":\"Hello\"}\n\n",
        "data: {\"type\":\"response.completed\",\"sequence_number\":2,\"response\":{\"id\":\"resp_1\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-5.5\",\"usage\":{\"input_tokens\":2,\"output_tokens\":1,\"total_tokens\":3}}}\n\n",
    );
    let mut server = mock_server(vec![response(StatusCode::OK, "text/event-stream", sse)]).await;
    let backend = format!("{}/backend-api/codex/", server.base);
    let provider = ChatGptProvider::with_backend(tokens(), &backend).unwrap();
    let provider: &dyn Provider = &provider;
    let cache_key = "a".repeat(64);
    let mut config = ModelConfig::new("gpt-5.5").with_merged_request_params(HashMap::from([(
        "prompt_cache_key".into(),
        json!(cache_key),
    )]));
    config.max_tokens = Some(100);
    let (message, usage) = provider
        .complete(
            &config,
            "Be concise.",
            &[Message::user().with_text("Hi")],
            &[],
        )
        .await
        .unwrap();
    assert_eq!(message.as_concat_text(), "Hello");
    assert_eq!(usage.usage.total_tokens, Some(3));

    let request = server.request("/backend-api/codex/responses");
    assert_eq!(request.headers[AUTHORIZATION], "Bearer test-access-secret");
    assert_eq!(
        request.headers["chatgpt-account-id"],
        "test-chatgpt-account"
    );
    assert_eq!(request.headers[ACCEPT], "text/event-stream");
    assert_eq!(request.headers["session-id"], cache_key);
    let body = request.json();
    assert_eq!(body["prompt_cache_key"], cache_key);
    assert_eq!(body["instructions"], "Be concise.");
    assert_eq!(body["store"], false);
    assert_eq!(body["stream"], true);
    assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
    assert_eq!(body["input"][0]["content"][0]["text"], "Hi");
    assert!(body.get("max_output_tokens").is_none());
}

#[tokio::test]
async fn provider_classifies_context_rejections_without_exposing_details() {
    let error = json!({"code": "context_length_exceeded", "message": "private prompt"});
    let server = mock_server(vec![json_response(
        StatusCode::BAD_REQUEST,
        &json!({"error": error}),
    )])
    .await;
    let provider = ChatGptProvider::with_backend(tokens(), &server.base).unwrap();
    let config = ModelConfig::new("gpt-5.5");
    let messages = [Message::user().with_text("private prompt")];
    let result = Provider::stream(&provider, &config, "", &messages, &[]).await;
    let Err(ProviderError::Http {
        status: StatusCode::BAD_REQUEST,
        message: None,
        error_code: Some(error_code),
        source,
        ..
    }) = result
    else {
        panic!("expected a sanitized context rejection");
    };
    assert_eq!(error_code, "context_length_exceeded");
    assert!(matches!(*source, ProviderError::ContextLengthExceeded(_)));

    let event = json!({"type": "response.failed", "response": {"error": error}});
    let body = format!("data: {event}\n\n");
    let server = mock_server(vec![response(StatusCode::OK, "text/event-stream", body)]).await;
    let provider = ChatGptProvider::with_backend(tokens(), &server.base).unwrap();
    let result = provider.complete(&config, "", &messages, &[]).await;
    assert!(
        matches!(result, Err(ProviderError::ContextLengthExceeded(message))
        if !message.contains("private prompt"))
    );
}

#[tokio::test]
async fn expired_credentials_are_rejected_before_the_request() {
    let mut server = mock_server(vec![]).await;
    let mut expired = tokens();
    expired.expires_at = SystemTime::UNIX_EPOCH;
    let provider = ChatGptProvider::with_backend(expired, &server.base).unwrap();
    let config = ModelConfig::new("gpt-5.5");
    let result = provider.stream(&config, "", &[], &[]).await;
    assert!(matches!(result, Err(ChatGptError::AccessTokenExpired)));
    let result = Provider::stream(&provider, &config, "", &[], &[]).await;
    assert!(matches!(result, Err(ProviderError::Authentication(_))));
    assert!(server.requests.try_recv().is_err());
}

#[test]
fn debug_redacts_credentials() {
    let tokens = tokens();
    let provider = ChatGptProvider::new(tokens.clone()).unwrap();
    for debug in [format!("{tokens:?}"), format!("{provider:?}")] {
        assert!(!debug.contains(&tokens.access_token));
        assert!(!debug.contains(&tokens.refresh_token));
        assert!(!debug.contains(tokens.id_token.as_deref().unwrap()));
        assert!(!debug.contains(&tokens.account_id));
    }
}

#[tokio::test]
async fn ledger_fallback_chatgpt_preserves_unguarded_resend_and_stops_on_refusal() {
    let server = crate::test_server::Server::start(|_| {
        crate::test_server::Reply::json(
            StatusCode::BAD_REQUEST,
            &json!({"error":{"message":"encrypted content could not be verified"}}),
        )
    })
    .await;
    let provider = ChatGptProvider::with_backend(tokens(), &server.base).unwrap();
    let config = ModelConfig::new("gpt-5.2");
    let mut assistant = Message::assistant().with_thinking("", "opaque");
    assistant.metadata.inference = Some(
        oi_kit_provider_types::conversation::message::InferenceMetadata {
            provider: "chatgpt".into(),
            requested_model: config.model_name.clone(),
            resolved_model: None,
            provider_session_id: None,
        },
    );
    let messages = [Message::user().with_text("Hello"), assistant];
    let send = || provider.stream(&config, "", &messages, &[]);
    assert!(send().await.is_err());
    let requests = server.seen();
    assert_eq!(requests.len(), 2);
    let reasoning = |body: &Value| {
        body["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["type"] == "reasoning")
    };
    assert!(reasoning(&requests[0].body));
    assert!(!reasoning(&requests[1].body));
    let result = crate::fallback::guard(send(), (), |()| async { Err("unavailable") }).await;
    assert!(matches!(result, Err("unavailable")));
    assert_eq!(server.seen().len(), 3);
}
