use super::*;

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
