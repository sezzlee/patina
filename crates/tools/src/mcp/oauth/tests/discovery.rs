use super::*;

fn resource_metadata(origin: &str) -> Value {
    json!({
        "resource": format!("{origin}/tenant/mcp?mode=read"),
        "authorization_servers": [format!("{origin}/issuer")],
        "scopes_supported": ["read", "list"],
    })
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
