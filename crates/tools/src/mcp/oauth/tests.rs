use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    body::{Body, Bytes, to_bytes},
    extract::Request,
    http::{HeaderMap, Method, Uri, header},
    response::{IntoResponse, Response},
};
use base64::{Engine as _, prelude::BASE64_STANDARD};
use serde_json::{Value, json};
use tokio::{net::TcpListener, task::JoinHandle};
use url::form_urlencoded;

use super::*;
use super::{
    authorization::pkce_challenge,
    client::MAX_CLIENT_ID_BYTES,
    discovery::{OPENID_METADATA, RESOURCE_METADATA, SERVER_METADATA},
    transport::{RESPONSE_BYTES, check_addresses},
};
use crate::mcp::http::client_builder;

mod authorization;
mod client_registration;
mod discovery;
mod redaction;
mod resource_validation;
mod tokens;

const CODE: &str = "fixture/code+value";
const VERIFIER: &str = "fixture-verifier-dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW";
const TOKEN: &str = "fixture/token+value";
const SECRET: &str = "fixture:secret +%";

struct Call {
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    form: HashMap<String, String>,
    body: Bytes,
}

struct Fixture {
    origin: String,
    calls: Arc<Mutex<Vec<Call>>>,
    task: JoinHandle<()>,
}

impl Fixture {
    async fn start(
        handler: impl Fn(&str, &Call) -> Response + Clone + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new().fallback({
            let origin = origin.clone();
            let calls = Arc::clone(&calls);
            move |request: Request| {
                let handler = handler.clone();
                let origin = origin.clone();
                let calls = Arc::clone(&calls);
                async move {
                    let (parts, body) = request.into_parts();
                    let body = to_bytes(body, RESPONSE_BYTES).await.unwrap();
                    let call = Call {
                        method: parts.method,
                        uri: parts.uri,
                        headers: parts.headers,
                        form: form_urlencoded::parse(&body).into_owned().collect(),
                        body,
                    };
                    let response = handler(&origin, &call);
                    calls.lock().unwrap().push(call);
                    response
                }
            }
        });
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            origin,
            calls,
            task,
        }
    }

    fn paths(&self) -> Vec<String> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|call| call.uri.path().to_owned())
            .collect()
    }

    fn resource(&self) -> ResourceUri {
        ResourceUri::parse(&format!("{}/tenant/mcp?mode=read", self.origin)).unwrap()
    }

    fn issuer(&self, path: &str) -> Issuer {
        Issuer::parse(&format!("{}{path}", self.origin)).unwrap()
    }

    async fn server(&self) -> AuthorizationServer {
        discover_authorization_server(&OAuthHttp::default(), &self.issuer(""))
            .await
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn server_metadata(origin: &str, issuer_path: &str) -> Value {
    json!({
        "issuer": format!("{origin}{issuer_path}"),
        "authorization_endpoint": format!("{origin}/authorize?tenant=demo"),
        "token_endpoint": format!("{origin}/token"),
        "revocation_endpoint": format!("{origin}/revoke"),
        "registration_endpoint": format!("{origin}/register"),
        "code_challenge_methods_supported": ["S256", "plain"],
        "authorization_response_iss_parameter_supported": true,
        "client_id_metadata_document_supported": true,
        "scopes_supported": ["read", "admin", "offline_access"],
    })
}

fn registration(secret: Option<&str>) -> ClientIdentity {
    ClientIdentity::Registered {
        client_id: ClientId::new("fixture:id +%").unwrap(),
        secret: secret.map(|secret| Zeroizing::new(secret.to_owned())),
        auth_method: if secret.is_some() {
            TokenEndpointAuthMethod::ClientSecretBasic
        } else {
            TokenEndpointAuthMethod::None
        },
    }
}

fn redirect_uri() -> Url {
    Url::parse("https://router.example/oauth/callback?app=fixture").unwrap()
}

fn test_server() -> AuthorizationServer {
    AuthorizationServer {
        issuer: Issuer::parse("https://auth.example").unwrap(),
        authorization_endpoint: Url::parse("https://auth.example/authorize?tenant=demo").unwrap(),
        token_endpoint: Url::parse("https://auth.example/token").unwrap(),
        revocation_endpoint: None,
        registration_endpoint: None,
        authorization_response_iss_parameter_supported: true,
        client_id_metadata_document_supported: true,
        token_endpoint_auth_methods_supported: Vec::new(),
        scopes_supported: Vec::new(),
    }
}

fn query(issuer: &str, state: &str, result: &[(&str, &str)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .append_pair("iss", issuer)
        .append_pair("state", state)
        .extend_pairs(result.iter().copied())
        .finish()
}
