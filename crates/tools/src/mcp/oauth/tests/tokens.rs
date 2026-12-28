use super::*;

fn token_response(refresh_token: Option<&str>) -> Value {
    let mut token =
        json!({"access_token": TOKEN, "expires_in": 60, "scope": "read", "token_type": "bEaReR"});
    if let Some(refresh_token) = refresh_token {
        token["refresh_token"] = json!(refresh_token);
    }
    token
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
