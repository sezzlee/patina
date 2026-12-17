use patina_store::gateway::oauth::{self, OAuthClient, OAuthTarget, OAuthWrite};
use patina_tools::mcp::oauth::{Issuer, TokenEndpointAuthMethod, issuer_callback_key};

use super::*;

const PUBLIC: &str = "https://router.example";
const RETURN: &str = "https://app.example/connected";

async fn oauth_server(fixture: &Fixture) -> TestResult<Uuid> {
    let server: Uuid = query_scalar(
        "INSERT INTO mcp_server (application_id, name, url) VALUES ($1, 'docs', 'https://mcp.example/mcp') RETURNING id",
    )
    .bind(fixture.app)
    .fetch_one(&fixture.pool)
    .await?;
    let saved = oauth::configure_server(
        &fixture.pool,
        ApplicationId(fixture.app),
        server,
        &OAuthTarget {
            // `.invalid` never resolves, so the browser leg fails at discovery without a network.
            issuer: "https://auth.invalid",
            resource: "https://mcp.example/mcp",
            scopes: &["read".to_owned()],
            issuer_in_callback: true,
        },
        &OAuthClient::MetadataDocument {
            client_id: &format!("{PUBLIC}/oauth/mcp/client.json"),
        },
    )
    .await?;
    assert!(matches!(saved, OAuthWrite::Saved));
    oauth::add_return_uri(&fixture.pool, ApplicationId(fixture.app), RETURN)
        .await?
        .ok_or("the application is missing")?;
    Ok(server)
}

async fn browser(
    fixture: &Fixture,
    path: &str,
    cookie: Option<&str>,
) -> TestResult<(StatusCode, HeaderMap)> {
    let mut request = Request::builder().method("GET").uri(path);
    if let Some(cookie) = cookie {
        request = request.header("cookie", cookie);
    }
    let response = fixture
        .router
        .clone()
        .oneshot(request.body(Body::empty())?)
        .await?;
    let headers = response.headers().clone();
    assert_eq!(headers["cache-control"], "no-store");
    assert_eq!(headers["referrer-policy"], "no-referrer");
    Ok((response.status(), headers))
}

fn require_public_url() -> TestResult {
    if env::var("ROUTER_PUBLIC_URL").as_deref() == Ok(PUBLIC) {
        Ok(())
    } else {
        Err("set ROUTER_PUBLIC_URL=https://router.example and MCP_OAUTH_KEY_* to run".into())
    }
}

/// Starts a connection and returns its id and the ticket from its authorize URL.
async fn start(fixture: &Fixture, server: Uuid) -> TestResult<(String, String)> {
    let started = call(
        &fixture.router,
        fixture.request("POST", &format!("/v1/mcp-servers/{server}/connections")),
        Some(json!({"returnUri": RETURN, "clientState": "s1"})),
    )
    .await?;
    assert_eq!(started.status, StatusCode::CREATED, "{}", started.json);
    assert_eq!(started.headers["cache-control"], "no-store");
    wire_time(&started.json, "expiresAt");
    let ticket = started.json["authorizeUrl"]
        .as_str()
        .unwrap_or_default()
        .strip_prefix(&format!("{PUBLIC}/oauth/mcp/authorize?ticket="))
        .ok_or("the authorize URL is not on Router's public origin")?
        .to_owned();
    Ok((started.id("connectionId").to_owned(), ticket))
}

#[tokio::test]
async fn an_mcp_connection_belongs_to_its_end_user() -> TestResult {
    require_public_url()?;
    let fixture = Fixture::new().await?;
    let server = oauth_server(&fixture).await?;
    let path = format!("/v1/mcp-servers/{server}/connections");

    call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(json!({"returnUri": "https://app.example/elsewhere"})),
    )
    .await?
    .assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: returnUri.",
    );
    call(
        &fixture.router,
        fixture.request(
            "POST",
            &format!("/v1/mcp-servers/{}/connections", Uuid::now_v7()),
        ),
        Some(json!({"returnUri": RETURN})),
    )
    .await?
    .assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The MCP server was not found.",
    );

    let (connection, _) = start(&fixture, server).await?;

    let listed = call(
        &fixture.router,
        fixture.request("GET", "/v1/mcp-connections"),
        None,
    )
    .await?;
    assert_eq!(listed.status, StatusCode::OK);
    assert_eq!(listed.json["connections"][0]["id"], connection.as_str());
    assert_eq!(listed.json["connections"][0]["status"], "pending");
    let as_stranger = |method: &str, path: &str| {
        Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {}", fixture.key))
            .header("patina-tenant", TENANT)
            .header("patina-actor", "actor.2")
    };
    let hidden = call(
        &fixture.router,
        as_stranger("GET", "/v1/mcp-connections"),
        None,
    )
    .await?;
    assert_eq!(hidden.json, json!({"connections": []}));
    let mine = format!("/v1/mcp-connections/{connection}");
    call(&fixture.router, as_stranger("DELETE", &mine), None)
        .await?
        .assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The MCP connection was not found.",
        );

    let deleted = call(&fixture.router, fixture.request("DELETE", &mine), None).await?;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    let listed = call(
        &fixture.router,
        fixture.request("GET", "/v1/mcp-connections"),
        None,
    )
    .await?;
    assert_eq!(listed.json, json!({"connections": []}));
    Ok(())
}

#[tokio::test]
async fn a_connect_ticket_opens_one_browser_leg_and_callbacks_need_their_browser() -> TestResult {
    require_public_url()?;
    let fixture = Fixture::new().await?;
    let server = oauth_server(&fixture).await?;
    let (_, ticket) = start(&fixture, server).await?;
    let (status, _) = browser(
        &fixture,
        &format!("/oauth/mcp/authorize?ticket={ticket}"),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    let (status, _) = browser(
        &fixture,
        &format!("/oauth/mcp/authorize?ticket={ticket}"),
        None,
    )
    .await?;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a ticket opens one browser leg only"
    );
    let (status, _) = browser(&fixture, "/oauth/mcp/callback?state=forged&code=c", None).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let cookie = "__Host-patina-mcp-oauth=forged";
    let (status, _) = browser(
        &fixture,
        "/oauth/mcp/callback?state=forged&code=c",
        Some(cookie),
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    Ok(())
}

#[tokio::test]
async fn an_authorized_connection_activates_only_for_the_end_user_who_started_it() -> TestResult {
    require_public_url()?;
    let fixture = Fixture::new().await?;
    let server = oauth_server(&fixture).await?;
    let (connection, ticket) = start(&fixture, server).await?;
    let state = format!("state-{}", Uuid::now_v7());
    oauth::redeem_ticket(&fixture.pool, &ticket, &state)
        .await?
        .ok_or("the ticket was refused")?;
    let (status, headers) = browser(
        &fixture,
        &format!("/oauth/mcp/callback?code=c&state={state}&iss=https%3A%2F%2Fauth.invalid"),
        Some(&format!("__Host-patina-mcp-oauth={state}")),
    )
    .await?;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let location = url::Url::parse(headers["location"].to_str()?)?;
    assert!(location.as_str().starts_with(RETURN));
    let pairs: std::collections::HashMap<_, _> = location.query_pairs().into_owned().collect();
    assert_eq!(pairs["connection"], connection);
    assert_eq!(pairs["status"], "authorized");
    assert_eq!(pairs["state"], "s1");
    let confirmation = json!({"confirmation": pairs["confirmation"]});
    let path = format!("/v1/mcp-connections/{connection}/confirm");

    let forwarded = Request::builder()
        .method("POST")
        .uri(&path)
        .header("authorization", format!("Bearer {}", fixture.key))
        .header("patina-tenant", TENANT)
        .header("patina-actor", "someone.else");
    call(&fixture.router, forwarded, Some(confirmation.clone()))
        .await?
        .assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The MCP connection confirmation was not found or has expired.",
        );
    let owner = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(confirmation.clone()),
    )
    .await?;
    assert_eq!(
        owner.status,
        StatusCode::BAD_GATEWAY,
        "the owner's confirmation reaches the token exchange: {}",
        owner.json
    );
    call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(confirmation),
    )
    .await?
    .assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The MCP connection confirmation was not found or has expired.",
    );
    Ok(())
}

#[tokio::test]
async fn server_prompts_are_read_only_with_the_end_users_active_connection() -> TestResult {
    require_public_url()?;
    let fixture = Fixture::new().await?;
    let server = oauth_server(&fixture).await?;
    let (connection, _) = start(&fixture, server).await?;
    let path = format!("/v1/mcp-servers/{server}/prompts");
    call(&fixture.router, fixture.request("GET", &path), None)
        .await?
        .assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The request is not valid: connectionId.",
        );
    call(
        &fixture.router,
        fixture.request("GET", &format!("{path}?connectionId={connection}")),
        None,
    )
    .await?
    .assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The active MCP connection was not found.",
    );
    Ok(())
}

#[tokio::test]
async fn router_publishes_its_client_metadata_document() -> TestResult {
    require_public_url()?;
    let fixture = Fixture::new().await?;
    let reply = call(
        &fixture.router,
        Request::builder()
            .method("GET")
            .uri("/oauth/mcp/client.json"),
        None,
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.json,
        json!({
            "client_id": format!("{PUBLIC}/oauth/mcp/client.json"),
            "client_name": "Patina",
            "redirect_uris": [format!("{PUBLIC}/oauth/mcp/callback")],
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": "none",
        })
    );
    Ok(())
}

#[tokio::test]
async fn tool_permissions_belong_to_the_end_users_active_connection() -> TestResult {
    require_public_url()?;
    let fixture = Fixture::new().await?;
    let server = oauth_server(&fixture).await?;
    let (connection, _) = start(&fixture, server).await?;
    let tools = format!("/v1/mcp-connections/{connection}/tools");
    call(&fixture.router, fixture.request("GET", &tools), None)
        .await?
        .assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The active MCP connection was not found.",
        );
    call(
        &fixture.router,
        fixture.request("PUT", &format!("{tools}/create_issue")),
        Some(json!({"permission": "always_allow"})),
    )
    .await?
    .assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The active MCP connection was not found.",
    );
    call(
        &fixture.router,
        fixture.request("PUT", &format!("{tools}/create_issue")),
        Some(json!({"permission": "sometimes"})),
    )
    .await?
    .assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: request.",
    );
    call(
        &fixture.router,
        fixture.request("PUT", &format!("{tools}/a%07b")),
        Some(json!({"permission": "never"})),
    )
    .await?
    .assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: toolName.",
    );
    Ok(())
}

#[tokio::test]
async fn an_issuer_without_rfc9207_uses_its_per_issuer_callback_path_and_rejects_wrong_paths_or_iss()
-> TestResult {
    require_public_url()?;
    let fixture = Fixture::new().await?;
    let issuer = "https://auth-no-iss.invalid";
    let server: Uuid = query_scalar(
        "INSERT INTO mcp_server (application_id, name, url) VALUES ($1, 'slack', 'https://mcp.example/mcp') RETURNING id",
    )
    .bind(fixture.app)
    .fetch_one(&fixture.pool)
    .await?;
    let saved = oauth::configure_server(
        &fixture.pool,
        ApplicationId(fixture.app),
        server,
        &OAuthTarget {
            issuer,
            resource: "https://mcp.example",
            scopes: &["read".to_owned()],
            issuer_in_callback: false,
        },
        &OAuthClient::Preregistered {
            client_id: "slack-client",
            client_secret: Some("slack-secret"),
            token_endpoint_auth_method: TokenEndpointAuthMethod::ClientSecretPost,
        },
    )
    .await?;
    assert!(matches!(saved, OAuthWrite::Saved));
    oauth::add_return_uri(&fixture.pool, ApplicationId(fixture.app), RETURN)
        .await?
        .ok_or("the application is missing")?;

    let key = issuer_callback_key(&Issuer::parse(issuer)?);
    let wrong_key = issuer_callback_key(&Issuer::parse("https://other.invalid")?);

    // Rejects legacy path, wrong issuer path, and mismatched `iss` parameter.
    for path_prefix in [
        "/oauth/mcp/callback?".to_owned(),
        format!("/oauth/mcp/callback/{wrong_key}?"),
        format!("/oauth/mcp/callback/{key}?iss=https%3A%2F%2Fevil.invalid&"),
    ] {
        let (_, ticket) = start(&fixture, server).await?;
        let state = format!("state-{}", Uuid::now_v7());
        oauth::redeem_ticket(&fixture.pool, &ticket, &state)
            .await?
            .ok_or("the ticket was refused")?;
        let (status, headers) = browser(
            &fixture,
            &format!("{path_prefix}code=c&state={state}"),
            Some(&format!("__Host-patina-mcp-oauth={state}")),
        )
        .await?;
        assert_eq!(status, StatusCode::SEE_OTHER);
        let location = url::Url::parse(headers["location"].to_str()?)?;
        let pairs: std::collections::HashMap<_, _> = location.query_pairs().into_owned().collect();
        assert_eq!(pairs["status"], "failed", "{path_prefix}");
        assert!(!pairs.contains_key("confirmation"), "{path_prefix}");
    }

    // Succeeds on the matching per-issuer path without an `iss` parameter.
    let (connection, ticket) = start(&fixture, server).await?;
    let state = format!("state-{}", Uuid::now_v7());
    oauth::redeem_ticket(&fixture.pool, &ticket, &state)
        .await?
        .ok_or("the ticket was refused")?;
    let (status, headers) = browser(
        &fixture,
        &format!("/oauth/mcp/callback/{key}?code=c&state={state}"),
        Some(&format!("__Host-patina-mcp-oauth={state}")),
    )
    .await?;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let location = url::Url::parse(headers["location"].to_str()?)?;
    let pairs: std::collections::HashMap<_, _> = location.query_pairs().into_owned().collect();
    assert_eq!(pairs["connection"], connection);
    assert_eq!(pairs["status"], "authorized");
    assert!(pairs.contains_key("confirmation"));
    Ok(())
}
