use reqwest::{
    Method, StatusCode,
    header::{ACCEPT, CONTENT_TYPE, WWW_AUTHENTICATE},
};
use serde::Deserialize;
use serde_json::json;
use url::Url;

use super::{
    AuthorizationServer, Issuer, OAuthError, OAuthHttp, ResourceUri, transport::endpoint_url,
};

pub(super) const RESOURCE_METADATA: &str = "/.well-known/oauth-protected-resource";
pub(super) const SERVER_METADATA: &str = "/.well-known/oauth-authorization-server";
pub(super) const OPENID_METADATA: &str = "/.well-known/openid-configuration";

fn same_origin_and_query(left: &Url, right: &Url) -> bool {
    left.scheme() == right.scheme()
        && left.host() == right.host()
        && left.port_or_known_default() == right.port_or_known_default()
        && left.query() == right.query()
}

/// Whether `published` may be stored for `server`: the server URL itself (ignoring one
/// trailing slash) or, without a query, the server's origin. Which of the two discovery
/// accepted depends on where the metadata came from; see `discover_resource`.
#[must_use]
pub fn resource_covers_url(published: &Url, server: &Url) -> bool {
    if !same_origin_and_query(published, server) {
        return false;
    }
    let published_path = without_trailing_slash(published.path());
    published_path == without_trailing_slash(server.path())
        || (published_path.is_empty() && published.query().is_none())
}

#[derive(Default)]
pub struct Challenge {
    pub bearer: bool,
    pub resource_metadata: Option<String>,
    pub scope: Option<String>,
    pub error: Option<String>,
}

#[must_use]
pub fn parse_bearer_challenge(header: &str) -> Challenge {
    let mut quoted = false;
    let mut escaped = false;
    let parts = header.split(|ch| {
        if escaped {
            escaped = false;
        } else if quoted && ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            quoted = !quoted;
        } else if ch == ',' && !quoted {
            return true;
        }
        false
    });

    let mut bearer = false;
    let mut challenge = Challenge::default();
    for part in parts {
        let part = part.trim_matches([' ', '\t']);
        let name = part
            .split_once(|ch| !token_char(ch))
            .map_or(part, |(name, _)| name);
        if name.is_empty() {
            continue;
        }
        let rest = part[name.len()..].trim_start_matches([' ', '\t']);
        let parameter = if rest.starts_with('=') {
            part
        } else {
            if bearer {
                break;
            }
            bearer = name.eq_ignore_ascii_case("Bearer");
            if bearer {
                challenge.bearer = true;
            }
            rest
        };
        if !bearer {
            continue;
        }
        if let Some((name, value)) = parameter.split_once('=') {
            let target = match name
                .trim_end_matches([' ', '\t'])
                .to_ascii_lowercase()
                .as_str()
            {
                "resource_metadata" => &mut challenge.resource_metadata,
                "scope" => &mut challenge.scope,
                "error" => &mut challenge.error,
                _ => continue,
            };
            if target.is_none() {
                *target = auth_param_value(value.trim_start_matches([' ', '\t']));
            }
        }
    }
    challenge
}

fn token_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(ch)
}

fn auth_param_value(value: &str) -> Option<String> {
    let Some(quoted) = value.strip_prefix('"') else {
        return (!value.is_empty() && value.chars().all(token_char)).then(|| value.to_owned());
    };
    let mut result = String::new();
    let mut escaped = false;
    for (index, ch) in quoted.char_indices() {
        match ch {
            '"' if !escaped => return (index + 1 == quoted.len()).then_some(result),
            '\\' if !escaped => {
                escaped = true;
                continue;
            }
            _ => result.push(ch),
        }
        escaped = false;
    }
    None
}

#[derive(Deserialize)]
struct ResourceMetadata {
    resource: String,
    authorization_servers: Vec<String>,
    #[serde(default)]
    scopes_supported: Vec<String>,
}

pub struct ProtectedResource {
    pub resource: ResourceUri,
    pub authorization_servers: Vec<Issuer>,
    pub scopes_supported: Vec<String>,
}

impl ProtectedResource {
    #[must_use]
    pub fn initial_scope(&self, challenge: Option<&Challenge>) -> Option<String> {
        challenge
            .and_then(|challenge| challenge.scope.clone())
            .or_else(|| {
                (!self.scopes_supported.is_empty()).then(|| self.scopes_supported.join(" "))
            })
    }
}

/// Probes the MCP server unauthenticated to capture a `401 WWW-Authenticate` Bearer challenge
/// (RFC 9728 / MCP authorization discovery). Non-401 replies or transport failures return `Ok(None)`
/// so callers fall back to well-known discovery; unsafe addresses always return `AddressRefused`.
///
/// # Errors
/// Returns `AddressRefused` if the server address is disallowed or resolves to a disallowed IP.
pub async fn probe_challenge(
    http: &OAuthHttp,
    resource: &ResourceUri,
) -> Result<Option<Challenge>, OAuthError> {
    let client = http.client(&resource.url).await?;
    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": super::http::client_info(),
        },
    });
    let Ok(response) = client
        .request(Method::POST, resource.url.clone())
        .header(ACCEPT, "application/json, text/event-stream")
        .header(CONTENT_TYPE, "application/json")
        .json(&init)
        .send()
        .await
    else {
        return Ok(None);
    };
    let response = if response.status() == StatusCode::METHOD_NOT_ALLOWED {
        let Ok(get_response) = client
            .request(Method::GET, resource.url.clone())
            .header(ACCEPT, "text/event-stream, application/json")
            .send()
            .await
        else {
            return Ok(None);
        };
        get_response
    } else {
        response
    };
    if response.status() != StatusCode::UNAUTHORIZED {
        return Ok(None);
    }
    let mut fallback = None;
    for header in response.headers().get_all(WWW_AUTHENTICATE) {
        let Ok(value) = header.to_str() else {
            continue;
        };
        let challenge = parse_bearer_challenge(value);
        if challenge.resource_metadata.is_some() {
            return Ok(Some(challenge));
        }
        if fallback.is_none()
            && (challenge.bearer || challenge.scope.is_some() || challenge.error.is_some())
        {
            fallback = Some(challenge);
        }
    }
    Ok(fallback)
}

/// # Errors
/// Rejects missing, unsafe or inconsistent protected resource metadata.
pub async fn discover_resource(
    http: &OAuthHttp,
    resource: &ResourceUri,
    challenge: Option<&Challenge>,
) -> Result<ProtectedResource, OAuthError> {
    // RFC 9728 section 3.3: the published resource must name the identifier its metadata
    // was fetched for. Only the origin-root document may name the origin; a challenge's
    // metadata URL is chosen by the server, so it must name the server URL exactly.
    let (urls, origin_root) = if let Some(header_url) =
        challenge.and_then(|challenge| challenge.resource_metadata.as_deref())
    {
        (vec![endpoint_url(header_url)?], None)
    } else {
        let path = without_trailing_slash(resource.url.path());
        let mut urls = vec![metadata_url(
            &resource.url,
            &format!("{RESOURCE_METADATA}{path}"),
        )];
        let origin_root = (!path.is_empty()).then(|| {
            urls.push(metadata_url(&resource.url, RESOURCE_METADATA));
            urls.len() - 1
        });
        (urls, origin_root)
    };
    let (metadata, fetched): (ResourceMetadata, usize) = http.metadata(urls).await?;
    // The server's own spelling becomes the audience Router asks tokens for.
    let published =
        ResourceUri::parse(&metadata.resource).map_err(|_| OAuthError::ResourceMismatch)?;
    let names_server = same_origin_and_query(&published.url, &resource.url)
        && without_trailing_slash(published.url.path())
            == without_trailing_slash(resource.url.path());
    let names_origin = origin_root == Some(fetched)
        && same_origin_and_query(&published.url, &resource.url)
        && without_trailing_slash(published.url.path()).is_empty();
    if !names_server && !names_origin {
        return Err(OAuthError::ResourceMismatch);
    }
    let authorization_servers: Vec<Issuer> = metadata
        .authorization_servers
        .iter()
        .filter_map(|issuer| Issuer::parse(issuer).ok())
        .collect();
    if authorization_servers.is_empty() {
        return Err(OAuthError::Discovery);
    }
    Ok(ProtectedResource {
        resource: published,
        authorization_servers,
        scopes_supported: metadata.scopes_supported,
    })
}

#[derive(Deserialize)]
struct ServerMetadata {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    revocation_endpoint: Option<String>,
    registration_endpoint: Option<String>,
    #[serde(default)]
    code_challenge_methods_supported: Vec<String>,
    #[serde(default)]
    authorization_response_iss_parameter_supported: bool,
    #[serde(default)]
    client_id_metadata_document_supported: bool,
    #[serde(default)]
    token_endpoint_auth_methods_supported: Vec<String>,
    #[serde(default)]
    scopes_supported: Vec<String>,
}

/// # Errors
/// Rejects unsafe endpoints, issuer mismatches and servers without PKCE S256.
pub async fn discover_authorization_server(
    http: &OAuthHttp,
    issuer: &Issuer,
) -> Result<AuthorizationServer, OAuthError> {
    let url = endpoint_url(issuer.as_str())?;
    let path = without_trailing_slash(url.path());
    let mut urls = vec![
        metadata_url(&url, &format!("{SERVER_METADATA}{path}")),
        metadata_url(&url, &format!("{OPENID_METADATA}{path}")),
    ];
    if !path.is_empty() {
        urls.push(metadata_url(&url, &format!("{path}{OPENID_METADATA}")));
    }
    let (metadata, _): (ServerMetadata, usize) = http.metadata(urls).await?;
    if metadata.issuer != issuer.as_str() {
        return Err(OAuthError::IssuerMismatch);
    }
    if !metadata
        .code_challenge_methods_supported
        .iter()
        .any(|method| method == "S256")
    {
        return Err(OAuthError::MissingS256);
    }
    let authorization_endpoint = endpoint_url(&metadata.authorization_endpoint)?;
    let token_endpoint = endpoint_url(&metadata.token_endpoint)?;
    let revocation_endpoint = metadata
        .revocation_endpoint
        .as_deref()
        .map(endpoint_url)
        .transpose()?;
    for endpoint in [&authorization_endpoint, &token_endpoint]
        .into_iter()
        .chain(revocation_endpoint.iter())
    {
        http.addresses(endpoint).await?;
    }
    // Registration is only one way to get a client, so an unsafe endpoint drops that way
    // instead of the server; its addresses are checked when Router registers.
    let registration_endpoint = metadata
        .registration_endpoint
        .as_deref()
        .and_then(|value| endpoint_url(value).ok());
    Ok(AuthorizationServer {
        issuer: issuer.clone(),
        authorization_endpoint,
        token_endpoint,
        revocation_endpoint,
        registration_endpoint,
        authorization_response_iss_parameter_supported: metadata
            .authorization_response_iss_parameter_supported,
        client_id_metadata_document_supported: metadata.client_id_metadata_document_supported,
        token_endpoint_auth_methods_supported: metadata.token_endpoint_auth_methods_supported,
        scopes_supported: metadata.scopes_supported,
    })
}

fn without_trailing_slash(path: &str) -> &str {
    path.strip_suffix('/').unwrap_or(path)
}

fn metadata_url(base: &Url, path: &str) -> Url {
    let mut url = base.clone();
    url.set_path(path);
    url.set_query(None);
    url
}
