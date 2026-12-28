use super::*;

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
        let server = fixture.server().await;
        let registered = register_client(&OAuthHttp::default(), &server, "Patina", &redirect_uri())
            .await
            .unwrap();
        assert_eq!(
            registered.client_secret.as_deref().map(String::as_str),
            Some(SECRET)
        );
        assert_eq!(registered.secret_expires_at, expected);
        assert_eq!(
            registered.token_endpoint_auth_method,
            TokenEndpointAuthMethod::ClientSecretBasic
        );
        let bound = stored_identity(
            "dynamic",
            registered.client_id.as_str(),
            registered.client_secret,
            registered.token_endpoint_auth_method,
            &server,
        )
        .unwrap();
        assert_eq!(bound.client_id(), "dyn-2");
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
