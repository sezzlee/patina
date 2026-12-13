use std::{collections::HashMap, convert::Infallible};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::{BodyExt as _, Full};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{net::TcpListener, task::JoinHandle};

use super::{AntigravityAuth, AntigravityError, auth::parse_callback};

#[test]
fn authorize_url_carries_the_google_parameters_and_pkce_challenge() {
    let auth = AntigravityAuth::new("fake-client-id".into(), "fake-client-secret".into()).unwrap();
    let pending = auth.start_login().unwrap();
    assert_eq!(
        pending.authorize_url.host_str(),
        Some("accounts.google.com")
    );
    assert_eq!(pending.authorize_url.path(), "/o/oauth2/v2/auth");
    let params: HashMap<_, _> = pending.authorize_url.query_pairs().into_owned().collect();
    assert_eq!(params.len(), 9);
    assert_eq!(params["client_id"], "fake-client-id");
    assert_eq!(params["response_type"], "code");
    assert_eq!(
        params["redirect_uri"],
        "http://localhost:51121/oauth-callback"
    );
    assert_eq!(
        params["scope"],
        [
            "aicode",
            "cloud-platform",
            "userinfo.email",
            "userinfo.profile",
            "cclog",
            "experimentsandconfigs",
        ]
        .map(|scope| format!("https://www.googleapis.com/auth/{scope}"))
        .join(" ")
    );
    assert_eq!(params["code_challenge_method"], "S256");
    assert_eq!(
        params["code_challenge"],
        URL_SAFE_NO_PAD.encode(Sha256::digest(pending.verifier.as_bytes()))
    );
    assert_eq!(params["state"], pending.state);
    assert_ne!(pending.state, auth.start_login().unwrap().state);
    assert_eq!(params["access_type"], "offline");
    assert_eq!(params["prompt"], "consent");
    assert!(!pending.authorize_url.as_str().contains(&pending.verifier));
}

#[test]
fn accepts_a_pasted_redirect_or_query_and_validates_the_callback() {
    for pasted in [
        "http://localhost:51121/oauth-callback?code=fake%2Bcode&state=fake-state",
        "?code=fake%2Bcode&state=fake-state",
        "code=fake%2Bcode&state=fake-state",
    ] {
        assert_eq!(parse_callback(pasted, "fake-state").unwrap(), "fake+code");
    }
    assert!(matches!(
        parse_callback("code=fake-code&state=wrong", "fake-state"),
        Err(AntigravityError::StateMismatch)
    ));
    assert!(matches!(
        parse_callback("state=fake-state", "fake-state"),
        Err(AntigravityError::MissingCode)
    ));
    assert!(matches!(
        parse_callback("error=&code=fake-code&state=fake-state", "fake-state"),
        Err(AntigravityError::CallbackRefused)
    ));
    assert!(matches!(
        parse_callback(
            "https://example.invalid/?code=fake-code&state=fake-state",
            "fake-state"
        ),
        Err(AntigravityError::InvalidCallback)
    ));
}

#[tokio::test]
async fn exchanges_code_and_retains_refresh_token_when_google_omits_it() {
    let (base, _server) = mock(|request, body| {
        assert_eq!(request.uri().path(), "/token");
        let mut form = reqwest::Url::parse("https://example.invalid").unwrap();
        form.set_query(Some(std::str::from_utf8(&body).unwrap()));
        let form: HashMap<_, _> = form.query_pairs().into_owned().collect();
        assert_eq!(form["client_id"], "fake-client-id");
        assert_eq!(form["client_secret"], "fake-client-secret");
        match form["grant_type"].as_str() {
            "authorization_code" => {
                assert_eq!(form["code"], "fake-code");
                assert_eq!(form["code_verifier"].len(), 43);
                assert_eq!(form["redirect_uri"], "http://localhost:51121/oauth-callback");
                json!({"access_token": "fake-access", "refresh_token": "fake-refresh", "expires_in": 3600})
            }
            "refresh_token" => {
                assert_eq!(form["refresh_token"], "fake-refresh");
                json!({"access_token": "fake-new-access", "expires_in": 3600})
            }
            _ => panic!("unexpected grant"),
        }
    }).await;
    let auth = mock_auth(&base, &[&base]);
    let pending = auth.start_login().unwrap();
    let tokens = auth
        .complete_login(&pending, &format!("code=fake-code&state={}", pending.state))
        .await
        .unwrap();
    assert_eq!(tokens.access_token, "fake-access");
    assert!(tokens.expires_at > chrono::Utc::now());
    let refreshed = auth.refresh(&tokens.refresh_token).await.unwrap();
    assert_eq!(refreshed.access_token, "fake-new-access");
    assert_eq!(refreshed.refresh_token, "fake-refresh");
}

#[tokio::test]
async fn discovers_project_on_fallback_host_via_load_code_assist() {
    let (base, _server) = mock(|request, body| match request.uri().path() {
        "/oauth2/v1/userinfo" => json!({"email": "fake@example.invalid"}),
        "/v1internal:loadCodeAssist" => {
            assert_eq!(request.headers()["authorization"], "Bearer fake-access");
            assert!(
                request.headers()["user-agent"]
                    .as_bytes()
                    .starts_with(b"antigravity/cli/")
            );
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"metadata": {"ideType": "ANTIGRAVITY"}})
            );
            json!({"cloudaicompanionProject": {"id": "fake-discovered-project"}})
        }
        path => panic!("unexpected path {path}"),
    })
    .await;
    let unavailable = format!("{base}/unavailable");
    let project = mock_auth(&base, &[&unavailable, &base])
        .project("fake-access")
        .await;
    assert_eq!(project.id, "fake-discovered-project");
    assert_eq!(project.email.as_deref(), Some("fake@example.invalid"));
    assert!(project.discovered);
}

#[tokio::test]
async fn reports_a_fallback_project_as_not_discovered() {
    let (base, _server) = mock(|request, _| match request.uri().path() {
        "/oauth2/v1/userinfo" => json!({"email": "fake@example.invalid"}),
        path => panic!("unexpected path {path}"),
    })
    .await;
    let unavailable = format!("{base}/unavailable");
    let project = mock_auth(&base, &[&unavailable])
        .project("fake-access")
        .await;
    assert!(!project.discovered);
    assert!(!project.id.is_empty());
}

#[tokio::test]
async fn onboards_when_load_code_assist_has_no_project() {
    let (base, _server) = mock(|request, body| match request.uri().path() {
        "/oauth2/v1/userinfo" => json!({}),
        "/v1internal:loadCodeAssist" => {
            json!({"allowedTiers": [{"id": "fake-tier", "isDefault": true}]})
        }
        "/v1internal:onboardUser" => {
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"tierId": "fake-tier", "metadata": {"ideType": "ANTIGRAVITY"}})
            );
            json!({"name": "operations/fake-onboarding"})
        }
        "/v1internal/operations/fake-onboarding" => {
            assert_eq!(*request.method(), hyper::Method::GET);
            json!({"done": true, "response": {"cloudaicompanionProject": "fake-onboarded-project"}})
        }
        path => panic!("unexpected path {path}"),
    })
    .await;
    let project = mock_auth(&base, &[&base]).project("fake-access").await;
    assert_eq!(project.id, "fake-onboarded-project");
    assert!(project.email.is_none());
}

fn mock_auth(base: &str, projects: &[&str]) -> AntigravityAuth {
    AntigravityAuth::with_test_endpoints(
        "fake-client-id".into(),
        "fake-client-secret".into(),
        base,
        projects,
    )
    .unwrap()
}

struct MockServer(JoinHandle<()>);

impl Drop for MockServer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn mock(
    reply: impl Fn(Request<()>, Bytes) -> Value + Send + Sync + 'static,
) -> (String, MockServer) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let reply = std::sync::Arc::new(reply);
    let server = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let reply = reply.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<Incoming>| {
                    let reply = reply.clone();
                    async move {
                        let (parts, body) = request.into_parts();
                        let body = body.collect().await.unwrap().to_bytes();
                        let status = if parts.uri.path().starts_with("/unavailable/") {
                            StatusCode::SERVICE_UNAVAILABLE
                        } else {
                            StatusCode::OK
                        };
                        let json = if status.is_success() {
                            reply(Request::from_parts(parts, ()), body)
                        } else {
                            json!({})
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(status)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(json.to_string())))
                                .unwrap(),
                        )
                    }
                });
                http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service)
                    .await
                    .unwrap();
            });
        }
    });
    (base, MockServer(server))
}
