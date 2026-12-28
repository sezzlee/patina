use super::*;

fn test_resource() -> ResourceUri {
    ResourceUri::parse("https://mcp.example/tenant/mcp?mode=read").unwrap()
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
