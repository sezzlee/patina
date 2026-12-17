use std::time::Duration;

use serde::Serialize;
use thiserror::Error;
use tokio::time::timeout;

use super::{
    DISCOVERY_BYTES, DiscoveredTool, Endpoint, GatewayError, Session, SessionAuth,
    headers::{HeaderValidationError, SecretHeader, redacted_secrets, validate_secret_headers},
    oauth::{self, Challenge, OAuthError, OAuthHttp, ResourceUri},
};

pub const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbeAuth {
    None,
    Oauth,
    HeadersRequired,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeOAuth {
    pub resource: String,
    pub issuer: String,
    pub cimd: bool,
    pub dcr: bool,
    pub rfc9207: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeTool {
    pub name: String,
    pub description: String,
    pub read_only: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeReport {
    pub reachable: bool,
    pub http_status: Option<u16>,
    pub protocol_version: Option<String>,
    pub auth: ProbeAuth,
    pub oauth: Option<ProbeOAuth>,
    pub tools: Vec<ProbeTool>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProbeError {
    #[error("The MCP server address is not allowed.")]
    Address,
    #[error(transparent)]
    InvalidHeaders(#[from] HeaderValidationError),
}

fn unreachable_report() -> ProbeReport {
    ProbeReport {
        reachable: false,
        http_status: None,
        protocol_version: None,
        auth: ProbeAuth::Unknown,
        oauth: None,
        tools: Vec::new(),
    }
}

/// Probes an external MCP server using the pinned public-HTTPS transport and OAuth discovery
/// helpers within a 10-second total budget.
///
/// # Errors
/// Returns [`ProbeError::InvalidHeaders`] if supplied headers fail validation, or
/// [`ProbeError::Address`] if the URL or its resolved addresses violate the external MCP
/// public-HTTPS policy.
pub async fn probe_server(url: &str, headers: &[SecretHeader]) -> Result<ProbeReport, ProbeError> {
    validate_secret_headers(headers, false)?;
    let resource = ResourceUri::parse(url).map_err(|_| ProbeError::Address)?;
    let auth = if headers.is_empty() {
        SessionAuth::None
    } else {
        SessionAuth::Headers(headers)
    };
    let result = timeout(
        PROBE_TIMEOUT,
        probe_within_budget(&resource, auth, !headers.is_empty()),
    )
    .await;
    match result {
        Ok(report) => {
            let mut report = report?;
            let secrets = redacted_secrets(headers);
            if report.oauth.as_ref().is_some_and(|info| {
                secrets.iter().any(|secret| {
                    info.resource.contains(secret.as_str()) || info.issuer.contains(secret.as_str())
                })
            }) {
                report.oauth = None;
            }
            Ok(report)
        }
        Err(_) => Ok(unreachable_report()),
    }
}

async fn probe_within_budget(
    resource: &ResourceUri,
    auth: SessionAuth<'_>,
    used_headers: bool,
) -> Result<ProbeReport, ProbeError> {
    let mut session = match Session::connect_with_auth(
        Endpoint::External,
        resource.as_str(),
        auth,
        DISCOVERY_BYTES,
    )
    .await
    {
        Ok(session) => session,
        Err(GatewayError::Address) => return Err(ProbeError::Address),
        Err(_) => return Ok(unreachable_report()),
    };

    match session.initialize().await {
        Ok(()) => {
            let (http_status, _) = session.last_http_reply();
            let protocol_version = session.protocol_version_str().map(str::to_owned);
            let tools = if session.features().tools {
                list_probe_tools(&mut session).await
            } else {
                Vec::new()
            };
            let _ = session.close().await;
            Ok(ProbeReport {
                reachable: true,
                http_status,
                protocol_version,
                auth: if used_headers {
                    ProbeAuth::HeadersRequired
                } else {
                    ProbeAuth::None
                },
                oauth: None,
                tools,
            })
        }
        Err(GatewayError::Identity) => {
            let (http_status, www_headers) = session.last_http_reply();
            let _ = session.close().await;
            let challenge = select_challenge(&www_headers);
            let oauth_http = OAuthHttp::new(PROBE_TIMEOUT);
            classify_auth_failure(&oauth_http, resource, http_status, challenge).await
        }
        Err(_) => {
            let (http_status, _) = session.last_http_reply();
            let _ = session.close().await;
            if http_status == Some(405) {
                let oauth_http = OAuthHttp::new(PROBE_TIMEOUT);
                let challenge = match oauth::probe_challenge(&oauth_http, resource).await {
                    Ok(challenge) => challenge,
                    Err(OAuthError::AddressRefused) => return Err(ProbeError::Address),
                    Err(_) => None,
                };
                if let Some(challenge) = challenge {
                    return classify_auth_failure(
                        &oauth_http,
                        resource,
                        Some(401),
                        Some(challenge),
                    )
                    .await;
                }
            }
            Ok(ProbeReport {
                reachable: http_status.is_some(),
                http_status,
                protocol_version: None,
                auth: ProbeAuth::Unknown,
                oauth: None,
                tools: Vec::new(),
            })
        }
    }
}

async fn list_probe_tools(session: &mut Session) -> Vec<ProbeTool> {
    let Ok(listed) = session.tool_list("_probe").await else {
        return Vec::new();
    };
    listed
        .tools
        .into_iter()
        .filter_map(|(name, value)| {
            let tool: DiscoveredTool = serde_json::from_value(value).ok()?;
            Some(ProbeTool {
                name,
                description: tool.description,
                read_only: tool.read_only,
            })
        })
        .collect()
}

fn select_challenge(headers: &[String]) -> Option<Challenge> {
    let mut fallback = None;
    for header in headers {
        let challenge = oauth::parse_bearer_challenge(header);
        if challenge.resource_metadata.is_some() {
            return Some(challenge);
        }
        if fallback.is_none()
            && (challenge.bearer || challenge.scope.is_some() || challenge.error.is_some())
        {
            fallback = Some(challenge);
        }
    }
    fallback
}

async fn classify_auth_failure(
    oauth_http: &OAuthHttp,
    resource: &ResourceUri,
    http_status: Option<u16>,
    challenge: Option<Challenge>,
) -> Result<ProbeReport, ProbeError> {
    let has_bearer = challenge.as_ref().is_some_and(|c| c.bearer);
    let check_prm = http_status == Some(401) || has_bearer;
    let (prm_found, oauth_details) = if check_prm {
        discover_oauth(oauth_http, resource, challenge.as_ref()).await?
    } else {
        (false, None)
    };
    let auth = if has_bearer || prm_found {
        ProbeAuth::Oauth
    } else if matches!(http_status, Some(401 | 403)) {
        ProbeAuth::HeadersRequired
    } else {
        ProbeAuth::Unknown
    };
    Ok(ProbeReport {
        reachable: http_status.is_some(),
        http_status,
        protocol_version: None,
        auth,
        oauth: oauth_details,
        tools: Vec::new(),
    })
}

async fn discover_oauth(
    http: &OAuthHttp,
    resource: &ResourceUri,
    challenge: Option<&Challenge>,
) -> Result<(bool, Option<ProbeOAuth>), ProbeError> {
    let protected = match oauth::discover_resource(http, resource, challenge).await {
        Ok(protected) => protected,
        Err(OAuthError::AddressRefused) => return Err(ProbeError::Address),
        Err(_) => return Ok((false, None)),
    };
    let Some(issuer) = protected.authorization_servers.first() else {
        return Ok((true, None));
    };
    let authorization = match oauth::discover_authorization_server(http, issuer).await {
        Ok(authorization) => authorization,
        Err(OAuthError::AddressRefused) => return Err(ProbeError::Address),
        Err(_) => return Ok((true, None)),
    };
    Ok((
        true,
        Some(ProbeOAuth {
            resource: protected.resource.as_str().to_owned(),
            issuer: authorization.issuer().as_str().to_owned(),
            cimd: authorization.client_id_metadata_document_supported(),
            dcr: authorization.registration_endpoint().is_some(),
            rfc9207: authorization.authorization_response_iss_parameter_supported(),
        }),
    ))
}

#[cfg(test)]
mod tests {
    use axum::{
        Json, Router,
        extract::State,
        http::{HeaderMap, StatusCode},
        response::IntoResponse,
        routing::{get, post},
    };
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use zeroize::Zeroizing;

    use super::*;

    async fn spawn(router: Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        format!("http://{addr}")
    }

    fn mcp_response(body: &Value) -> axum::response::Response {
        let method = body["method"].as_str().unwrap_or("");
        let id = body["id"].clone();
        match method {
            "server/discover" => (
                StatusCode::OK,
                Json(json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": "not found"}})),
            )
                .into_response(),
            "initialize" => (
                StatusCode::OK,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "mock", "version": "1.0"}
                    }
                })),
            )
                .into_response(),
            "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
            "tools/list" => (
                StatusCode::OK,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "tools": [
                            {
                                "name": "search_docs",
                                "description": "Search docs",
                                "inputSchema": {"type": "object"},
                                "annotations": {"readOnlyHint": true}
                            },
                            {
                                "name": "delete_doc",
                                "description": "Delete doc",
                                "inputSchema": {"type": "object"}
                            }
                        ]
                    }
                })),
            )
                .into_response(),
            _ => StatusCode::BAD_REQUEST.into_response(),
        }
    }

    #[tokio::test]
    async fn probe_classifies_none_and_returns_tools_with_read_only_hints() {
        let base = spawn(Router::new().route(
            "/mcp",
            post(|Json(body): Json<Value>| async move { mcp_response(&body) }),
        ))
        .await;
        let report = probe_server(&format!("{base}/mcp"), &[]).await.unwrap();
        assert!(report.reachable);
        assert_eq!(report.http_status, Some(200));
        assert_eq!(report.protocol_version.as_deref(), Some("2025-11-25"));
        assert_eq!(report.auth, ProbeAuth::None);
        assert_eq!(report.oauth, None);
        assert_eq!(
            report.tools,
            vec![
                ProbeTool {
                    name: "search_docs".into(),
                    description: "Search docs".into(),
                    read_only: true,
                },
                ProbeTool {
                    name: "delete_doc".into(),
                    description: "Delete doc".into(),
                    read_only: false,
                },
            ]
        );
    }

    #[tokio::test]
    async fn probe_classifies_oauth_via_401_challenge_and_discovers_metadata() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let router = Router::new()
            .route(
                "/mcp",
                post(|State(base): State<String>| async move {
                    (
                        StatusCode::UNAUTHORIZED,
                        [(
                            "www-authenticate",
                            format!(r#"Bearer resource_metadata="{base}/prm""#),
                        )],
                    )
                }),
            )
            .route(
                "/prm",
                get(|State(base): State<String>| async move {
                    Json(json!({
                        "resource": format!("{base}/mcp"),
                        "authorization_servers": [base],
                    }))
                }),
            )
            .route(
                "/.well-known/oauth-authorization-server",
                get(|State(base): State<String>| async move {
                    Json(json!({
                        "issuer": base,
                        "authorization_endpoint": format!("{base}/authorize"),
                        "token_endpoint": format!("{base}/token"),
                        "registration_endpoint": format!("{base}/register"),
                        "code_challenge_methods_supported": ["S256"],
                        "authorization_response_iss_parameter_supported": true,
                        "client_id_metadata_document_supported": true,
                    }))
                }),
            )
            .with_state(base.clone());
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });

        let report = probe_server(&format!("{base}/mcp"), &[]).await.unwrap();
        assert!(report.reachable);
        assert_eq!(report.http_status, Some(401));
        assert_eq!(report.protocol_version, None);
        assert_eq!(report.auth, ProbeAuth::Oauth);
        assert_eq!(
            report.oauth,
            Some(ProbeOAuth {
                resource: format!("{base}/mcp"),
                issuer: base,
                cimd: true,
                dcr: true,
                rfc9207: true,
            })
        );
        assert!(report.tools.is_empty());
    }

    #[tokio::test]
    async fn probe_classifies_headers_required_and_lists_tools_when_headers_are_supplied() {
        let base = spawn(Router::new().route(
            "/mcp",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                if headers.get("x-api-key").and_then(|v| v.to_str().ok()) != Some("valid-key") {
                    return StatusCode::FORBIDDEN.into_response();
                }
                mcp_response(&body).into_response()
            }),
        ))
        .await;

        let without = probe_server(&format!("{base}/mcp"), &[]).await.unwrap();
        assert!(without.reachable);
        assert_eq!(without.http_status, Some(403));
        assert_eq!(without.auth, ProbeAuth::HeadersRequired);
        assert!(without.tools.is_empty());

        let with_headers = probe_server(
            &format!("{base}/mcp"),
            &[SecretHeader {
                name: "X-API-Key".into(),
                value: Zeroizing::new("valid-key".into()),
            }],
        )
        .await
        .unwrap();
        assert!(with_headers.reachable);
        assert_eq!(with_headers.http_status, Some(200));
        assert_eq!(with_headers.protocol_version.as_deref(), Some("2025-11-25"));
        assert_eq!(with_headers.auth, ProbeAuth::HeadersRequired);
        assert_eq!(with_headers.tools.len(), 2);
    }

    #[tokio::test]
    async fn probe_reports_a_refused_challenge_address() {
        let base = spawn(Router::new().route(
            "/mcp",
            post(|| async {
                (
                    StatusCode::UNAUTHORIZED,
                    [(
                        "www-authenticate",
                        r#"Bearer resource_metadata="https://127.0.0.1/prm""#,
                    )],
                )
            }),
        ))
        .await;
        assert_eq!(
            probe_server(&format!("{base}/mcp"), &[]).await,
            Err(ProbeError::Address)
        );
    }

    #[tokio::test]
    async fn probe_refuses_non_public_and_non_https_addresses_immediately() {
        for url in [
            "http://mcp.example/mcp",
            "https://10.0.0.1/mcp",
            "https://169.254.169.254/mcp",
            "https://127.0.0.1/mcp",
            "https://user:pass@mcp.example/mcp",
        ] {
            assert_eq!(
                probe_server(url, &[]).await.unwrap_err(),
                ProbeError::Address,
                "expected ProbeError::Address for {url}"
            );
        }
    }
}
