// file-length-exemption: OAuth tests share a recording HTTP fixture for discovery, registration and token requests.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use axum::{
    Json, Router,
    body::{Body, Bytes, to_bytes},
    extract::Request,
    http::{HeaderMap, Method, Uri, header},
    response::{IntoResponse, Response},
};
use base64::prelude::BASE64_STANDARD;
use tokio::{net::TcpListener, task::JoinHandle};

use super::*;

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

fn resource_metadata(origin: &str) -> Value {
    json!({
        "resource": format!("{origin}/tenant/mcp?mode=read"),
        "authorization_servers": [format!("{origin}/issuer")],
        "scopes_supported": ["read", "list"],
    })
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

fn test_resource() -> ResourceUri {
    ResourceUri::parse("https://mcp.example/tenant/mcp?mode=read").unwrap()
}

fn token_response(refresh_token: Option<&str>) -> Value {
    let mut token =
        json!({"access_token": TOKEN, "expires_in": 60, "scope": "read", "token_type": "bEaReR"});
    if let Some(refresh_token) = refresh_token {
        token["refresh_token"] = json!(refresh_token);
    }
    token
}

#[test]
fn challenge_handles_multiple_schemes_escapes_and_quoted_commas() {
    let header = r#"Negotiate abc==, Basic realm="other, realm", bEaReR ReSoUrCe_MeTaDaTa="https://mcp.example/prm?a=1,2", scope = "one,two quote\"d", error=insufficient_scope, Digest realm="ignored", scope="also ignored""#;
    let challenge = parse_bearer_challenge(header);
    assert_eq!(
        challenge.resource_metadata.as_deref(),
        Some("https://mcp.example/prm?a=1,2")
    );
    assert_eq!(challenge.scope.as_deref(), Some("one,two quote\"d"));
    assert_eq!(challenge.error.as_deref(), Some("insufficient_scope"));
    assert!(parse_bearer_challenge("Basic scope=wrong").scope.is_none());
    assert!(
        parse_bearer_challenge(r#"Bearer scope="unterminated"#)
            .scope
            .is_none()
    );
}

#[tokio::test]
async fn resource_discovery_prefers_challenge_then_path_then_root() {
    let fixture = Fixture::start(|origin, call| match call.uri.path() {
        "/challenge" => {
            assert_eq!(call.uri.query(), Some("a=1,2"));
            Json(resource_metadata(origin)).into_response()
        }
        RESOURCE_METADATA => {
            assert!(call.uri.query().is_none());
            Json(resource_metadata(origin)).into_response()
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;
    let http = OAuthHttp::default();
    let resource = fixture.resource();
    let challenge = parse_bearer_challenge(&format!(
        r#"Bearer resource_metadata="{}/challenge?a=1,2", scope="outside:supported""#,
        fixture.origin
    ));
    let discovered = discover_resource(&http, &resource, Some(&challenge))
        .await
        .unwrap();
    assert_eq!(discovered.resource.as_str(), resource.as_str());
    assert_eq!(
        discovered.authorization_servers,
        [fixture.issuer("/issuer")]
    );
    assert_eq!(
        discovered.initial_scope(Some(&challenge)).as_deref(),
        Some("outside:supported")
    );
    assert_eq!(discovered.initial_scope(None).as_deref(), Some("read list"));
    assert_eq!(fixture.paths(), ["/challenge"]);

    discover_resource(&http, &resource, None).await.unwrap();
    assert_eq!(
        fixture.paths(),
        [
            "/challenge",
            "/.well-known/oauth-protected-resource/tenant/mcp",
            RESOURCE_METADATA
        ]
    );
}

#[tokio::test]
async fn resource_discovery_fails_closed_on_mismatch_empty_issuers_and_redirect() {
    let fixture = Fixture::start(|origin, call| {
        let mut metadata = resource_metadata(origin);
        match call.uri.path() {
            "/mismatch" => metadata["resource"] = json!(format!("{origin}/tenant/mcp")),
            "/none" => {
                metadata["authorization_servers"] =
                    json!(["http://auth.example", "https://10.0.0.1"]);
            }
            "/redirect" => {
                return (
                    StatusCode::TEMPORARY_REDIRECT,
                    [(header::LOCATION, "/sink")],
                )
                    .into_response();
            }
            _ => panic!("unexpected resource metadata request"),
        }
        Json(metadata).into_response()
    })
    .await;
    for (path, expected) in [
        ("/mismatch", OAuthError::ResourceMismatch),
        ("/none", OAuthError::Discovery),
        ("/redirect", OAuthError::Discovery),
    ] {
        let challenge = Challenge {
            resource_metadata: Some(format!("{}{path}", fixture.origin)),
            ..Challenge::default()
        };
        let err = discover_resource(&OAuthHttp::default(), &fixture.resource(), Some(&challenge))
            .await
            .err();
        assert_eq!(err, Some(expected));
    }
    assert_eq!(fixture.paths(), ["/mismatch", "/none", "/redirect"]);
}

#[tokio::test]
async fn the_published_spelling_of_a_resource_is_the_audience_and_bad_issuers_are_skipped() {
    let fixture = Fixture::start(|origin, _| {
        Json(json!({
            "resource": origin,
            "authorization_servers": ["http://auth.example", format!("{origin}/issuer")],
        }))
        .into_response()
    })
    .await;
    let challenge = Challenge {
        resource_metadata: Some(format!("{}/meta", fixture.origin)),
        ..Challenge::default()
    };
    let registered = ResourceUri::parse(&format!("{}/", fixture.origin)).unwrap();
    let found = discover_resource(&OAuthHttp::default(), &registered, Some(&challenge))
        .await
        .unwrap();
    assert_eq!(found.resource.as_str(), fixture.origin, "no slash is added");
    assert_eq!(found.authorization_servers, [fixture.issuer("/issuer")]);
}

#[tokio::test]
async fn authorization_server_discovery_uses_both_well_known_orders() {
    let fixture = Fixture::start(|origin, call| match call.uri.path() {
        "/tenant/.well-known/openid-configuration" => {
            Json(server_metadata(origin, "/tenant/")).into_response()
        }
        OPENID_METADATA => Json(server_metadata(origin, "")).into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;
    let issuer = fixture.issuer("/tenant/");
    let server = discover_authorization_server(&OAuthHttp::default(), &issuer)
        .await
        .unwrap();
    assert_eq!(server.issuer(), &issuer);
    assert!(server.authorization_response_iss_parameter_supported());
    assert!(server.client_id_metadata_document_supported());
    assert!(server.revocation_endpoint().is_some());
    assert_eq!(
        server.scopes_supported(),
        ["read", "admin", "offline_access"]
    );
    fixture.server().await;
    assert_eq!(
        fixture.paths(),
        [
            "/.well-known/oauth-authorization-server/tenant",
            "/.well-known/openid-configuration/tenant",
            "/tenant/.well-known/openid-configuration",
            SERVER_METADATA,
            OPENID_METADATA,
        ]
    );
}

#[tokio::test]
async fn authorization_server_requires_exact_issuer_s256_and_iss_support() {
    let fixture = Fixture::start(|origin, call| {
        let path = call.uri.path().strip_prefix(SERVER_METADATA).unwrap();
        let mut metadata = server_metadata(origin, path);
        match path {
            "/issuer" => metadata["issuer"] = json!(format!("{origin}{path}/")),
            "/plain" => metadata["code_challenge_methods_supported"] = json!(["plain"]),
            "/no-methods" => {
                metadata
                    .as_object_mut()
                    .unwrap()
                    .remove("code_challenge_methods_supported");
            }
            "/no-iss" => {
                metadata
                    .as_object_mut()
                    .unwrap()
                    .remove("authorization_response_iss_parameter_supported");
            }
            "/private-endpoint" => metadata["token_endpoint"] = json!("https://127.0.0.1/token"),
            _ => panic!("unexpected authorization server metadata request"),
        }
        Json(metadata).into_response()
    })
    .await;
    for (path, expected) in [
        ("/issuer", OAuthError::IssuerMismatch),
        ("/plain", OAuthError::MissingS256),
        ("/no-methods", OAuthError::MissingS256),
        ("/private-endpoint", OAuthError::AddressRefused),
    ] {
        let err = discover_authorization_server(&OAuthHttp::default(), &fixture.issuer(path))
            .await
            .err();
        assert_eq!(err, Some(expected));
    }
    let no_iss = discover_authorization_server(&OAuthHttp::default(), &fixture.issuer("/no-iss"))
        .await
        .unwrap();
    assert!(!no_iss.authorization_response_iss_parameter_supported());
    assert_eq!(fixture.paths().len(), 5);
}

#[test]
fn addresses_must_be_public_https_and_without_credentials_or_fragments() {
    for url in [
        "http://8.8.8.8",
        "https://[::1]",
        "https://10.0.0.1",
        "https://user:secret@example.com",
        "https://example.com/#fragment",
    ] {
        assert_eq!(
            ResourceUri::parse(url).err(),
            Some(OAuthError::AddressRefused)
        );
    }
    let url = Url::parse("https://mcp.example/").unwrap();
    let addresses = [
        "8.8.8.8:443".parse().unwrap(),
        "127.0.0.1:443".parse().unwrap(),
    ];
    assert!(check_addresses(&url, &addresses[..1]).is_ok());
    assert_eq!(
        check_addresses(&url, &addresses),
        Err(OAuthError::AddressRefused)
    );
    assert_eq!(check_addresses(&url, &[]), Err(OAuthError::AddressRefused));
}

#[tokio::test]
async fn client_selection_prefers_registration_and_binds_to_issuer() {
    let server = test_server();
    let other = AuthorizationServer {
        issuer: Issuer::parse("https://other.example").unwrap(),
        client_id_metadata_document_supported: false,
        ..test_server()
    };
    let cimd_url = Url::parse("https://router.example/oauth/client.json").unwrap();
    let registered =
        choose_identity(Some(registration(None)), Some(cimd_url.clone()), &server).unwrap();
    assert_eq!(registered.client_id(), "fixture:id +%");
    let cimd = choose_identity(None, Some(cimd_url.clone()), &server).unwrap();
    assert_eq!(cimd.client_id(), cimd_url.as_str());
    assert_eq!(
        choose_identity(None, None, &server).err(),
        Some(OAuthError::NoClientIdentity)
    );
    assert_eq!(
        choose_identity(None, Some(cimd_url.clone()), &other).err(),
        Some(OAuthError::NoClientIdentity)
    );
    let pathless = Url::parse("https://router.example/").unwrap();
    assert_eq!(
        choose_identity(None, Some(pathless), &server).err(),
        Some(OAuthError::InvalidClientIdentity)
    );
    let redirect = redirect_uri();
    assert_eq!(
        client_metadata_document(&cimd_url, "Patina", &redirect),
        json!({
            "client_id": "https://router.example/oauth/client.json",
            "client_name": "Patina",
            "redirect_uris": [redirect.as_str()],
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": "none",
        })
    );
    let resource = test_resource();
    let pkce = Pkce::generate().unwrap();
    assert_eq!(
        authorization_url(
            &other,
            &registered,
            &redirect,
            "state",
            &pkce,
            &resource,
            None
        ),
        Err(OAuthError::ClientIssuerMismatch)
    );
    assert_eq!(
        refresh(&OAuthHttp::default(), &other, &cimd, TOKEN, &resource, None)
            .await
            .err(),
        Some(OAuthError::ClientIssuerMismatch)
    );
}

#[test]
fn pkce_uses_rfc7636_s256_and_generates_fresh_verifiers() {
    let vector = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
    assert_eq!(
        pkce_challenge(vector),
        "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
    );
    let first = Pkce::generate().unwrap();
    let second = Pkce::generate().unwrap();
    assert_ne!(first.verifier(), second.verifier());
    assert!((43..=128).contains(&first.verifier().len()));
    assert!(
        first
            .verifier()
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._~".contains(&byte))
    );
    assert_eq!(first.challenge(), pkce_challenge(first.verifier()));
}

#[test]
fn authorization_url_preserves_provider_query_and_sends_pkce_and_resource() {
    let server = test_server();
    let identity = choose_identity(Some(registration(Some(SECRET))), None, &server).unwrap();
    let pkce = Pkce::generate().unwrap();
    let redirect = redirect_uri();
    let resource = test_resource();
    let state = "test+state+%20";
    let url = authorization_url(
        &server,
        &identity,
        &redirect,
        state,
        &pkce,
        &resource,
        Some("read list"),
    )
    .unwrap();
    let query: HashMap<String, String> = url.query_pairs().into_owned().collect();
    for (key, value) in [
        ("tenant", "demo"),
        ("response_type", "code"),
        ("client_id", identity.client_id()),
        ("redirect_uri", redirect.as_str()),
        ("state", state),
        ("code_challenge", pkce.challenge()),
        ("code_challenge_method", "S256"),
        ("resource", resource.as_str()),
        ("scope", "read list"),
    ] {
        assert_eq!(query[key], value);
    }
    assert_eq!(query.len(), 9);
    let url =
        authorization_url(&server, &identity, &redirect, state, &pkce, &resource, None).unwrap();
    assert!(!url.query_pairs().any(|(key, _)| key == "scope"));
}

fn query(issuer: &str, state: &str, result: &[(&str, &str)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .append_pair("iss", issuer)
        .append_pair("state", state)
        .extend_pairs(result.iter().copied())
        .finish()
}

#[test]
fn callback_authenticates_issuer_and_state_before_code_or_error() {
    let issuer = Issuer::parse("https://auth.example/a%2Fb").unwrap();
    let state = "state+%20";
    let result = [("code", CODE)];
    assert_eq!(
        *verify_callback(&query(issuer.as_str(), state, &result), &issuer, state).unwrap(),
        CODE
    );
    for wrong in [
        "https://auth.example/a/b",
        "https://Auth.example/a%2Fb",
        "https://auth.example/a%252Fb",
    ] {
        assert_eq!(
            verify_callback(
                &query(wrong, state, &[("error", "access_denied")]),
                &issuer,
                state
            )
            .err(),
            Some(OAuthError::CallbackIssuerMismatch)
        );
    }
    assert_eq!(
        verify_callback("state=wrong&error=access_denied", &issuer, state).err(),
        Some(OAuthError::CallbackIssuerMismatch)
    );
    assert_eq!(
        verify_callback(&query(issuer.as_str(), "wrong", &result), &issuer, state).err(),
        Some(OAuthError::CallbackStateMismatch)
    );
    assert_eq!(
        verify_callback(
            &query(
                issuer.as_str(),
                state,
                &[("error", "access_denied"), ("error_description", SECRET)]
            ),
            &issuer,
            state
        )
        .err(),
        Some(OAuthError::Provider(ProviderErrorCode::AccessDenied))
    );
    assert_eq!(
        verify_callback(
            &query(
                issuer.as_str(),
                state,
                &[("code", CODE), ("%", "unused"), ("code", "extra")]
            ),
            &issuer,
            state
        )
        .err(),
        Some(OAuthError::InvalidCallback)
    );
}

#[test]
fn client_authentication_forms_keep_the_basic_header_sensitive() {
    let server = test_server();
    let client = client_builder().build().unwrap();
    let request = || client.post(server.token_endpoint().clone());
    let fields = [("grant_type", "authorization_code"), ("code", CODE)];
    let confidential = choose_identity(Some(registration(Some(SECRET))), None, &server).unwrap();
    let request_with_header = confidential.post_form(request(), &fields).build().unwrap();
    let authorization = &request_with_header.headers()[header::AUTHORIZATION];
    assert!(authorization.is_sensitive());
    let basic = authorization
        .to_str()
        .unwrap()
        .strip_prefix("Basic ")
        .unwrap();
    assert_eq!(
        BASE64_STANDARD.decode(basic).unwrap(),
        b"fixture%3Aid+%2B%25:fixture%3Asecret+%2B%25"
    );
    let body = request_with_header.body().unwrap().as_bytes().unwrap();
    let form: Vec<_> = form_urlencoded::parse(body).collect();
    assert!(
        form.iter()
            .map(|(key, value)| (key.as_ref(), value.as_ref()))
            .eq(fields)
    );

    let public = choose_identity(Some(registration(None)), None, &server).unwrap();
    let request_without_header = public.post_form(request(), &fields).build().unwrap();
    assert!(
        !request_without_header
            .headers()
            .contains_key(header::AUTHORIZATION)
    );
    let body = request_without_header.body().unwrap().as_bytes().unwrap();
    let form: Vec<_> = form_urlencoded::parse(body).collect();
    assert!(
        form.iter()
            .map(|(key, value)| (key.as_ref(), value.as_ref()))
            .eq([
                ("grant_type", "authorization_code"),
                ("code", CODE),
                ("client_id", public.client_id())
            ])
    );
}

#[tokio::test]
async fn token_forms_keep_resource_and_authenticate_confidential_and_public_clients() {
    let fixture = Fixture::start(|origin, call| match call.uri.path() {
        SERVER_METADATA => Json(server_metadata(origin, "")).into_response(),
        "/token" => {
            assert_eq!(call.method, Method::POST);
            assert_eq!(
                call.headers[header::CONTENT_TYPE],
                "application/x-www-form-urlencoded"
            );
            assert_eq!(
                call.form["resource"],
                format!("{origin}/tenant/mcp?mode=read")
            );
            match call.form["grant_type"].as_str() {
                "authorization_code" => {
                    assert_eq!(call.form["code"], CODE);
                    assert_eq!(call.form["code_verifier"], VERIFIER);
                    assert_eq!(call.form["redirect_uri"], redirect_uri().as_str());
                    assert!(!call.form.contains_key("client_id"));
                    assert!(!call.form.contains_key("client_secret"));
                    let basic = call.headers[header::AUTHORIZATION]
                        .to_str()
                        .unwrap()
                        .strip_prefix("Basic ")
                        .unwrap();
                    assert_eq!(
                        BASE64_STANDARD.decode(basic).unwrap(),
                        b"fixture%3Aid+%2B%25:fixture%3Asecret+%2B%25"
                    );
                    Json(token_response(Some("initial-refresh"))).into_response()
                }
                "refresh_token" => {
                    assert_eq!(call.form["refresh_token"], "initial-refresh");
                    assert!(!call.headers.contains_key(header::AUTHORIZATION));
                    assert!(call.headers.get(header::COOKIE).is_none());
                    if call.form["client_id"] == "fixture:id +%" {
                        assert!(!call.form.contains_key("scope"));
                        Json(token_response(None)).into_response()
                    } else {
                        assert_eq!(
                            call.form["client_id"],
                            "https://router.example/oauth/client.json"
                        );
                        assert_eq!(call.form["scope"], "read");
                        Json(token_response(Some("rotated-refresh"))).into_response()
                    }
                }
                _ => panic!("unexpected token grant"),
            }
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;
    let server = fixture.server().await;
    let http = OAuthHttp::default();
    let resource = fixture.resource();
    let confidential = choose_identity(Some(registration(Some(SECRET))), None, &server).unwrap();
    let public = choose_identity(Some(registration(None)), None, &server).unwrap();
    let cimd = choose_identity(
        None,
        Some(Url::parse("https://router.example/oauth/client.json").unwrap()),
        &server,
    )
    .unwrap();
    let token = exchange_code(
        &http,
        &server,
        &confidential,
        CODE,
        VERIFIER,
        &redirect_uri(),
        &resource,
    )
    .await
    .unwrap();
    assert_eq!(token.token_type, TokenType::Bearer);
    assert_eq!(*token.access_token, TOKEN);
    assert_eq!(token.expires_in, Some(Duration::from_secs(60)));
    assert_eq!(token.scope.as_deref(), Some("read"));
    let refresh_token = token.refresh_token.unwrap();
    assert!(
        refresh(&http, &server, &public, &refresh_token, &resource, None)
            .await
            .unwrap()
            .refresh_token
            .is_none()
    );
    let rotated = refresh(
        &http,
        &server,
        &cimd,
        &refresh_token,
        &resource,
        Some("read"),
    )
    .await
    .unwrap();
    assert_eq!(*rotated.refresh_token.unwrap(), "rotated-refresh");
}

#[tokio::test]
async fn token_responses_reject_unsupported_types_and_both_oversize_body_forms() {
    let fixture = Fixture::start(|origin, call| {
        if call.uri.path() == SERVER_METADATA {
            return Json(server_metadata(origin, "")).into_response();
        }
        match call.form["refresh_token"].as_str() {
            "type" => {
                let mut token = token_response(None);
                token["token_type"] = json!("DPoP");
                Json(token).into_response()
            }
            "fixed" => vec![b'x'; RESPONSE_BYTES + 1].into_response(),
            "stream" => Response::new(Body::from_stream(futures_util::stream::iter([
                Ok::<_, std::io::Error>(Bytes::from(vec![b'a'; RESPONSE_BYTES])),
                Ok(Bytes::from_static(b"b")),
            ]))),
            "redirect" => (
                StatusCode::TEMPORARY_REDIRECT,
                [(header::LOCATION, "/sink")],
            )
                .into_response(),
            _ => panic!("unexpected token request"),
        }
    })
    .await;
    let server = fixture.server().await;
    let identity = choose_identity(Some(registration(None)), None, &server).unwrap();
    for (token, expected) in [
        ("type", OAuthError::InvalidTokenResponse),
        ("fixed", OAuthError::ResponseTooLarge),
        ("stream", OAuthError::ResponseTooLarge),
        (
            "redirect",
            OAuthError::HttpStatus(StatusCode::TEMPORARY_REDIRECT),
        ),
    ] {
        let err = refresh(
            &OAuthHttp::default(),
            &server,
            &identity,
            token,
            &fixture.resource(),
            None,
        )
        .await
        .err();
        assert_eq!(err, Some(expected));
    }
    assert_eq!(
        fixture.paths(),
        [SERVER_METADATA, "/token", "/token", "/token", "/token"]
    );
}

#[tokio::test]
async fn revocation_distinguishes_success_unavailable_and_missing_endpoints() {
    let fixture = Fixture::start(|origin, call| match call.uri.path() {
        SERVER_METADATA => Json(server_metadata(origin, "")).into_response(),
        "/.well-known/oauth-authorization-server/no-revoke" => {
            let mut metadata = server_metadata(origin, "/no-revoke");
            metadata
                .as_object_mut()
                .unwrap()
                .remove("revocation_endpoint");
            Json(metadata).into_response()
        }
        "/revoke" => {
            assert_eq!(call.method, Method::POST);
            assert_eq!(call.form["token"], TOKEN);
            assert_eq!(call.form["client_id"], "fixture:id +%");
            match call.form["token_type_hint"].as_str() {
                "refresh_token" => StatusCode::OK.into_response(),
                "access_token" => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                _ => panic!("unexpected revocation hint"),
            }
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;
    let server = fixture.server().await;
    let identity = choose_identity(Some(registration(None)), None, &server).unwrap();
    let http = OAuthHttp::default();
    assert_eq!(
        revoke(
            &http,
            &server,
            &identity,
            TOKEN,
            Some(TokenHint::RefreshToken)
        )
        .await
        .unwrap(),
        RevokeOutcome::Revoked
    );
    assert_eq!(
        revoke(
            &http,
            &server,
            &identity,
            TOKEN,
            Some(TokenHint::AccessToken)
        )
        .await
        .unwrap(),
        RevokeOutcome::StillAlive
    );
    let without_endpoint = discover_authorization_server(&http, &fixture.issuer("/no-revoke"))
        .await
        .unwrap();
    let identity = choose_identity(Some(registration(None)), None, &without_endpoint).unwrap();
    assert_eq!(
        revoke(&http, &without_endpoint, &identity, TOKEN, None)
            .await
            .unwrap(),
        RevokeOutcome::NoEndpoint
    );
    assert_eq!(
        fixture.paths(),
        [
            SERVER_METADATA,
            "/revoke",
            "/revoke",
            "/.well-known/oauth-authorization-server/no-revoke"
        ]
    );
}

#[tokio::test]
async fn errors_never_format_provider_text_urls_or_secrets() {
    let fixture = Fixture::start(|origin, call| {
        if call.uri.path() == SERVER_METADATA {
            return Json(server_metadata(origin, "")).into_response();
        }
        let error = if call.form["code"] == CODE { "invalid_grant" } else { SECRET };
        (StatusCode::BAD_REQUEST, Json(json!({"error": error, "error_description": format!("{TOKEN} {CODE} {VERIFIER} {SECRET} {}", call.uri)}))).into_response()
    }).await;
    let http = OAuthHttp::default();
    let server = fixture.server().await;
    let identity = choose_identity(Some(registration(Some(SECRET))), None, &server).unwrap();
    let resource = fixture.resource();
    let redirect = redirect_uri();
    let grant = exchange_code(
        &http, &server, &identity, CODE, VERIFIER, &redirect, &resource,
    )
    .await
    .err()
    .unwrap();
    assert_eq!(grant, OAuthError::Provider(ProviderErrorCode::InvalidGrant));
    let nonstandard = exchange_code(
        &http, &server, &identity, "other", VERIFIER, &redirect, &resource,
    )
    .await
    .err()
    .unwrap();
    assert_eq!(nonstandard, OAuthError::Provider(ProviderErrorCode::Other));
    assert_redacted(&[grant, nonstandard]);
}

#[test]
fn callback_and_address_errors_redact_untrusted_text() {
    let server = test_server();
    let callback = verify_callback(
        &query(
            server.issuer().as_str(),
            "state",
            &[("error", TOKEN), ("error_description", SECRET)],
        ),
        server.issuer(),
        "state",
    )
    .err()
    .unwrap();
    assert_eq!(callback, OAuthError::Provider(ProviderErrorCode::Other));
    let bad_address =
        ResourceUri::parse(&format!("http://user:secret@8.8.8.8/token?secret={TOKEN}"))
            .err()
            .unwrap();
    assert_redacted(&[callback, bad_address]);
}

fn assert_redacted(errors: &[OAuthError]) {
    for error in errors {
        for message in [format!("{error}"), format!("{error:?}")] {
            for secret in [TOKEN, CODE, VERIFIER, SECRET, "?secret="] {
                assert!(!message.contains(secret));
            }
        }
    }
}

fn registration_fixture(
    answer: impl Fn(&str) -> Response + Clone + Send + Sync + 'static,
) -> impl Fn(&str, &Call) -> Response + Clone + Send + Sync + 'static {
    move |origin, call| match call.uri.path() {
        "/register" => answer(origin),
        _ => Json(server_metadata(origin, "")).into_response(),
    }
}

#[tokio::test]
async fn registration_sends_public_client_metadata_and_keeps_the_client_id() {
    let fixture = Fixture::start(registration_fixture(|_| {
        (
            StatusCode::CREATED,
            Json(json!({"client_id": "dyn-1", "client_id_issued_at": 1,
                "redirect_uris": [redirect_uri().as_str()], "token_endpoint_auth_method": "none"})),
        )
            .into_response()
    }))
    .await;
    let server = fixture.server().await;
    let registered = register_client(&OAuthHttp::default(), &server, "Patina", &redirect_uri())
        .await
        .unwrap();
    assert_eq!(registered.client_id.as_str(), "dyn-1");
    assert!(registered.client_secret.is_none());
    assert!(registered.secret_expires_at.is_none());
    let calls = fixture.calls.lock().unwrap();
    let call = calls
        .iter()
        .find(|call| call.uri.path() == "/register")
        .unwrap();
    assert_eq!(call.method, Method::POST);
    assert!(call.headers.get(header::AUTHORIZATION).is_none());
    let sent: Value = serde_json::from_slice(&call.body).unwrap();
    assert_eq!(
        sent,
        json!({"client_name": "Patina", "redirect_uris": [redirect_uri().as_str()],
            "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"],
            "token_endpoint_auth_method": "none"})
    );
}

#[tokio::test]
async fn registration_accepts_a_basic_secret_and_reads_its_expiry() {
    for (expires, expected) in [
        (json!(2_000_000_000_u64), Some(2_000_000_000)),
        (json!(0), None),
    ] {
        let fixture = Fixture::start(registration_fixture(move |_| {
            Json(json!({"client_id": "dyn-2", "client_secret": SECRET,
                "client_secret_expires_at": expires,
                "token_endpoint_auth_method": "client_secret_basic"}))
            .into_response()
        }))
        .await;
        let registered = register_client(
            &OAuthHttp::default(),
            &fixture.server().await,
            "Patina",
            &redirect_uri(),
        )
        .await
        .unwrap();
        assert_eq!(
            registered.client_secret.as_deref().map(String::as_str),
            Some(SECRET)
        );
        assert_eq!(registered.secret_expires_at, expected);
    }
}

#[tokio::test]
async fn registration_refuses_clients_router_cannot_use() {
    let other_redirect =
        json!({"client_id": "dyn-3", "redirect_uris": ["https://evil.example/cb"]});
    let jwt = json!({"client_id": "dyn-3", "client_secret": SECRET,
        "token_endpoint_auth_method": "private_key_jwt"});
    let public_with_secret = json!({"client_id": "dyn-3", "client_secret": SECRET,
        "token_endpoint_auth_method": "none"});
    let empty_secret = json!({"client_id": "dyn-3", "client_secret": ""});
    let no_id = json!({"client_secret": SECRET});
    let long_id = json!({"client_id": "x".repeat(MAX_CLIENT_ID_BYTES + 1)});
    for body in [
        other_redirect,
        jwt,
        public_with_secret,
        empty_secret,
        no_id,
        long_id,
    ] {
        let fixture = Fixture::start(registration_fixture(move |_| {
            (StatusCode::CREATED, Json(body.clone())).into_response()
        }))
        .await;
        let error = register_client(
            &OAuthHttp::default(),
            &fixture.server().await,
            "Patina",
            &redirect_uri(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error, OAuthError::InvalidRegistration);
        assert!(!error.to_string().contains(SECRET));
    }
}

#[tokio::test]
async fn registration_reports_refusals_and_missing_endpoints() {
    let fixture = Fixture::start(registration_fixture(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_redirect_uri", "error_description": SECRET})),
        )
            .into_response()
    }))
    .await;
    let server = fixture.server().await;
    let error = register_client(&OAuthHttp::default(), &server, "Patina", &redirect_uri())
        .await
        .err()
        .unwrap();
    assert!(matches!(error, OAuthError::Provider(_)));
    assert!(!error.to_string().contains(SECRET));

    let error = register_client(
        &OAuthHttp::default(),
        &test_server(),
        "Patina",
        &redirect_uri(),
    )
    .await
    .err();
    assert_eq!(error, Some(OAuthError::NoClientIdentity));
}

#[test]
fn a_dynamic_client_binds_like_a_preregistered_one() {
    let server = test_server();
    let bound = stored_identity(
        "dynamic",
        "dyn-1",
        Some(Zeroizing::new(SECRET.to_owned())),
        TokenEndpointAuthMethod::ClientSecretBasic,
        &server,
    )
    .unwrap();
    assert_eq!(bound.client_id(), "dyn-1");
}

#[test]
fn issuer_without_rfc9207_uses_per_issuer_path_key_and_refuses_cimd() {
    let issuer = Issuer::parse("https://auth.example/v1").unwrap();
    let other_issuer = Issuer::parse("https://other.example/v1").unwrap();
    let no_iss_server = AuthorizationServer {
        issuer: issuer.clone(),
        authorization_response_iss_parameter_supported: false,
        ..test_server()
    };
    let cimd_url = Url::parse("https://router.example/oauth/mcp/client.json").unwrap();
    assert_eq!(
        choose_identity(None, Some(cimd_url), &no_iss_server).err(),
        Some(OAuthError::MissingIssuerSupport)
    );

    let key = issuer_callback_key(&issuer);
    assert_eq!(key.len(), 32);
    assert!(key.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert_ne!(key, issuer_callback_key(&other_issuer));

    let state = "state-value";
    let without_iss = form_urlencoded::Serializer::new(String::new())
        .append_pair("state", state)
        .append_pair("code", CODE)
        .finish();
    assert_eq!(
        *verify_callback_with(
            &without_iss,
            &issuer,
            state,
            CallbackVerification::IssuerPath(&key),
        )
        .unwrap(),
        CODE
    );
    assert_eq!(
        *verify_callback_with(
            &query(issuer.as_str(), state, &[("code", CODE)]),
            &issuer,
            state,
            CallbackVerification::IssuerPath(&key),
        )
        .unwrap(),
        CODE
    );
    assert_eq!(
        verify_callback_with(
            &without_iss,
            &issuer,
            state,
            CallbackVerification::IssuerPath(&issuer_callback_key(&other_issuer)),
        )
        .err(),
        Some(OAuthError::CallbackIssuerMismatch)
    );
    assert_eq!(
        verify_callback_with(
            &query(other_issuer.as_str(), state, &[("code", CODE)]),
            &issuer,
            state,
            CallbackVerification::IssuerPath(&key),
        )
        .err(),
        Some(OAuthError::CallbackIssuerMismatch)
    );
    assert_eq!(
        verify_callback(&without_iss, &issuer, state).err(),
        Some(OAuthError::CallbackIssuerMismatch)
    );
}

#[tokio::test]
async fn probe_challenge_discovers_non_default_prm_and_refuses_unsafe_metadata_urls() {
    let fixture = Fixture::start(|origin, call| match call.uri.path() {
        "/mcp" => (
            StatusCode::UNAUTHORIZED,
            [(
                header::WWW_AUTHENTICATE,
                format!(r#"Bearer resource_metadata="{origin}/custom/prm", scope="read write""#),
            )],
        )
            .into_response(),
        "/get-only" if call.method == Method::POST => {
            StatusCode::METHOD_NOT_ALLOWED.into_response()
        }
        "/get-only" => (
            StatusCode::UNAUTHORIZED,
            [(
                header::WWW_AUTHENTICATE,
                format!(r#"Bearer resource_metadata="{origin}/custom/get-only-prm""#),
            )],
        )
            .into_response(),
        "/custom/prm" => Json(json!({
            "resource": format!("{origin}/mcp"),
            "authorization_servers": [format!("{origin}/issuer")],
            "scopes_supported": ["read"],
        }))
        .into_response(),
        "/custom/get-only-prm" => Json(json!({
            "resource": format!("{origin}/get-only"),
            "authorization_servers": [format!("{origin}/issuer")],
        }))
        .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let http = OAuthHttp::default();
    let mcp = ResourceUri::parse(&format!("{}/mcp", fixture.origin)).unwrap();
    let challenge = probe_challenge(&http, &mcp).await.unwrap().unwrap();
    assert_eq!(challenge.scope.as_deref(), Some("read write"));
    let discovered = discover_resource(&http, &mcp, Some(&challenge))
        .await
        .unwrap();
    assert_eq!(discovered.resource.as_str(), mcp.as_str());
    assert_eq!(
        discovered.authorization_servers,
        [fixture.issuer("/issuer")]
    );

    let get_only = ResourceUri::parse(&format!("{}/get-only", fixture.origin)).unwrap();
    let fallback_challenge = probe_challenge(&http, &get_only).await.unwrap().unwrap();
    let discovered = discover_resource(&http, &get_only, Some(&fallback_challenge))
        .await
        .unwrap();
    assert_eq!(discovered.resource.as_str(), get_only.as_str());

    for bad_url in [
        "http://auth.example/prm",
        "https://10.0.0.1/prm",
        "https://127.0.0.1/prm",
        "https://[::1]/prm",
    ] {
        let unsafe_challenge = Challenge {
            resource_metadata: Some(bad_url.to_owned()),
            ..Challenge::default()
        };
        assert_eq!(
            discover_resource(&http, &mcp, Some(&unsafe_challenge))
                .await
                .err(),
            Some(OAuthError::AddressRefused),
            "{bad_url}"
        );
    }
}

#[test]
fn a_stored_resource_is_the_server_url_or_its_origin_and_nothing_between() {
    let cases = [
        ("https://a.example/mcp", "https://a.example/mcp", true),
        ("https://a.example/mcp", "https://a.example/mcp/", true),
        ("https://a.example/mcp/", "https://a.example/mcp", true),
        ("https://a.example", "https://a.example/mcp", true),
        ("https://a.example/", "https://a.example/v1/mcp", true),
        ("https://a.example/api", "https://a.example/api/mcp", false),
        ("https://a.example/api/", "https://a.example/api/mcp", false),
        ("https://a.example/m", "https://a.example/mcp", false),
        ("https://a.example/mcp/sub", "https://a.example/mcp", false),
        ("https://b.example/mcp", "https://a.example/mcp", false),
        ("http://a.example/mcp", "https://a.example/mcp", false),
        ("https://a.example:8443/mcp", "https://a.example/mcp", false),
    ];
    for (published, server, expected) in cases {
        let published_url = Url::parse(published).unwrap();
        let server_url = Url::parse(server).unwrap();
        assert_eq!(
            resource_covers_url(&published_url, &server_url),
            expected,
            "{published} -> {server}"
        );
    }
}

#[tokio::test]
async fn client_secret_post_sends_secret_in_form_body_and_is_chosen_from_metadata_or_dcr() {
    let fixture = Fixture::start(|origin, call| match call.uri.path() {
        SERVER_METADATA => {
            let mut metadata = server_metadata(origin, "");
            metadata["token_endpoint_auth_methods_supported"] = json!(["client_secret_post"]);
            Json(metadata).into_response()
        }
        "/.well-known/oauth-authorization-server/both" => {
            let mut metadata = server_metadata(origin, "/both");
            metadata["token_endpoint_auth_methods_supported"] =
                json!(["client_secret_post", "client_secret_basic"]);
            Json(metadata).into_response()
        }
        "/register" => (
            StatusCode::CREATED,
            Json(json!({
                "client_id": "dyn-post",
                "client_secret": SECRET,
                "token_endpoint_auth_method": "client_secret_post",
                "redirect_uris": [redirect_uri().as_str()],
            })),
        )
            .into_response(),
        "/token" => {
            assert!(!call.headers.contains_key(header::AUTHORIZATION));
            assert_eq!(call.form["client_id"], "dyn-post");
            assert_eq!(call.form["client_secret"], SECRET);
            Json(token_response(Some("post-refresh"))).into_response()
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;

    let http = OAuthHttp::default();
    let post_only = fixture.server().await;
    assert_eq!(
        post_only.preferred_secret_auth_method(),
        TokenEndpointAuthMethod::ClientSecretPost
    );
    let both = discover_authorization_server(&http, &fixture.issuer("/both"))
        .await
        .unwrap();
    assert_eq!(
        both.preferred_secret_auth_method(),
        TokenEndpointAuthMethod::ClientSecretBasic
    );

    let registered = register_client(&http, &post_only, "Patina", &redirect_uri())
        .await
        .unwrap();
    assert_eq!(
        registered.token_endpoint_auth_method,
        TokenEndpointAuthMethod::ClientSecretPost
    );
    let identity = stored_identity(
        "dynamic",
        registered.client_id.as_str(),
        registered.client_secret,
        registered.token_endpoint_auth_method,
        &post_only,
    )
    .unwrap();
    let resource = fixture.resource();
    let exchanged = exchange_code(
        &http,
        &post_only,
        &identity,
        CODE,
        VERIFIER,
        &redirect_uri(),
        &resource,
    )
    .await
    .unwrap();
    assert_eq!(*exchanged.access_token, TOKEN);
    let refreshed = refresh(
        &http,
        &post_only,
        &identity,
        exchanged.refresh_token.as_deref().unwrap(),
        &resource,
        None,
    )
    .await
    .unwrap();
    assert_eq!(*refreshed.access_token, TOKEN);
}

#[tokio::test]
async fn only_origin_root_metadata_may_publish_the_origin_as_the_resource() {
    let fixture = Fixture::start(|origin, call| match call.uri.path() {
        RESOURCE_METADATA | "/wide-prm" | "/.well-known/oauth-protected-resource/path-wide/mcp" => {
            Json(json!({
                "resource": origin,
                "authorization_servers": [format!("{origin}/issuer")],
            }))
            .into_response()
        }
        "/.well-known/oauth-protected-resource/tenant/a/mcp" => Json(json!({
            "resource": format!("{origin}/tenant"),
            "authorization_servers": [format!("{origin}/issuer")],
        }))
        .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;
    let http = OAuthHttp::default();
    let at = |path: &str| ResourceUri::parse(&format!("{}{path}", fixture.origin)).unwrap();

    let root = discover_resource(&http, &at("/mcp"), None).await.unwrap();
    assert_eq!(root.resource.as_str(), fixture.origin);

    let wide = Challenge {
        resource_metadata: Some(format!("{}/wide-prm", fixture.origin)),
        ..Challenge::default()
    };
    for (resource, challenge) in [
        (at("/mcp"), Some(&wide)),
        (at("/path-wide/mcp"), None),
        (at("/tenant/a/mcp"), None),
    ] {
        assert_eq!(
            discover_resource(&http, &resource, challenge).await.err(),
            Some(OAuthError::ResourceMismatch),
            "{}",
            resource.as_str()
        );
    }
}
