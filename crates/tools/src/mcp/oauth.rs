// file-length-exemption: MCP OAuth discovery and token operations share endpoint validation and bounded HTTP reads.
//! Stateless OAuth discovery and grants for external MCP servers.

use std::{net::SocketAddr, time::Duration};

use base64::{Engine as _, prelude::BASE64_URL_SAFE_NO_PAD};
use hmac::digest::CtOutput;
use reqwest::{
    Client, Method, RequestBuilder, Response, StatusCode,
    header::{ACCEPT, CONTENT_TYPE, WWW_AUTHENTICATE},
};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Deserializer, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;
use url::{Host, Url, form_urlencoded};
use zeroize::Zeroizing;

use super::http::{Endpoint, client_builder, validate_addresses};

const RESPONSE_BYTES: usize = 64 * 1024;
const MAX_CLIENT_ID_BYTES: usize = 2048;
const RESOURCE_METADATA: &str = "/.well-known/oauth-protected-resource";
const SERVER_METADATA: &str = "/.well-known/oauth-authorization-server";
const OPENID_METADATA: &str = "/.well-known/openid-configuration";

#[derive(Debug, Error, PartialEq, Eq)]
pub enum OAuthError {
    #[error("OAuth metadata is missing or invalid")]
    Discovery,
    #[error("OAuth metadata identifies a different protected resource")]
    ResourceMismatch,
    #[error("OAuth metadata identifies a different issuer")]
    IssuerMismatch,
    #[error("The authorization server does not advertise PKCE S256")]
    MissingS256,
    #[error("No OAuth client identity is available for this issuer")]
    NoClientIdentity,
    #[error("The OAuth client identity belongs to a different issuer")]
    ClientIssuerMismatch,
    #[error("The OAuth client identity is invalid")]
    InvalidClientIdentity,
    #[error("PKCE randomness is unavailable")]
    PkceRandomness,
    #[error("The OAuth redirect URI is invalid")]
    InvalidRedirectUri,
    #[error("The OAuth callback is malformed")]
    InvalidCallback,
    #[error("The OAuth callback issuer is missing or does not match")]
    CallbackIssuerMismatch,
    #[error("The OAuth callback state is missing or does not match")]
    CallbackStateMismatch,
    #[error("The authorization server returned {0:?}")]
    Provider(ProviderErrorCode),
    #[error("The authorization server returned HTTP {0}")]
    HttpStatus(StatusCode),
    #[error("The OAuth token response is invalid")]
    InvalidTokenResponse,
    #[error("The OAuth client registration is unusable")]
    InvalidRegistration,
    #[error("The authorization server does not advertise the callback issuer parameter")]
    MissingIssuerSupport,
    #[error("OAuth HTTP transport failed")]
    Transport,
    #[error("The OAuth address is not allowed")]
    AddressRefused,
    #[error("The OAuth response exceeded its size limit")]
    ResponseTooLarge,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderErrorCode {
    InvalidRequest,
    InvalidClient,
    InvalidGrant,
    UnauthorizedClient,
    UnsupportedGrantType,
    UnsupportedResponseType,
    InvalidScope,
    AccessDenied,
    ServerError,
    TemporarilyUnavailable,
    Other,
}

fn provider_error(value: &str) -> OAuthError {
    OAuthError::Provider(match value {
        "invalid_request" => ProviderErrorCode::InvalidRequest,
        "invalid_client" => ProviderErrorCode::InvalidClient,
        "invalid_grant" => ProviderErrorCode::InvalidGrant,
        "unauthorized_client" => ProviderErrorCode::UnauthorizedClient,
        "unsupported_grant_type" => ProviderErrorCode::UnsupportedGrantType,
        "unsupported_response_type" => ProviderErrorCode::UnsupportedResponseType,
        "invalid_scope" => ProviderErrorCode::InvalidScope,
        "access_denied" => ProviderErrorCode::AccessDenied,
        "server_error" => ProviderErrorCode::ServerError,
        "temporarily_unavailable" => ProviderErrorCode::TemporarilyUnavailable,
        _ => ProviderErrorCode::Other,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenEndpointAuthMethod {
    None,
    ClientSecretBasic,
    ClientSecretPost,
}

impl TokenEndpointAuthMethod {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ClientSecretBasic => "client_secret_basic",
            Self::ClientSecretPost => "client_secret_post",
        }
    }

    /// # Errors
    /// Rejects unknown token endpoint authentication methods.
    pub fn parse(value: &str) -> Result<Self, OAuthError> {
        match value {
            "none" => Ok(Self::None),
            "client_secret_basic" => Ok(Self::ClientSecretBasic),
            "client_secret_post" => Ok(Self::ClientSecretPost),
            _ => Err(OAuthError::InvalidClientIdentity),
        }
    }
}

/// Stable, non-secret path key for an issuer's dedicated callback route (RFC 9700 section 4.4.2).
#[must_use]
pub fn issuer_callback_key(issuer: &Issuer) -> String {
    let digest = Sha256::digest(issuer.as_str().as_bytes());
    hex::encode(&digest[..16])
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Issuer(String);

impl Issuer {
    /// # Errors
    /// Rejects invalid issuer URLs and issuers with a query or fragment.
    pub fn parse(issuer: &str) -> Result<Self, OAuthError> {
        let url = endpoint_url(issuer)?;
        if url.query().is_some() {
            return Err(OAuthError::AddressRefused);
        }
        // RFC 9207 compares the original issuer string, including a trailing slash.
        Ok(Self(issuer.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The protected resource's URI. The string is kept as written, because RFC 8707 audiences
/// are compared as strings and a parsed root URL would gain a trailing slash.
#[derive(Clone, PartialEq, Eq)]
pub struct ResourceUri {
    url: Url,
    value: String,
}

impl ResourceUri {
    /// # Errors
    /// Rejects invalid or prohibited MCP resource URLs.
    pub fn parse(resource: &str) -> Result<Self, OAuthError> {
        Ok(Self {
            url: endpoint_url(resource)?,
            value: resource.to_owned(),
        })
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.value
    }
}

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

#[derive(Clone, PartialEq, Eq)]
pub struct ClientId(String);

impl ClientId {
    /// # Errors
    /// Rejects an empty ID or one containing characters outside RFC 6749 VSCHAR.
    pub fn new(value: &str) -> Result<Self, OAuthError> {
        if value.is_empty() || !value.bytes().all(|byte| (b' '..=b'~').contains(&byte)) {
            return Err(OAuthError::InvalidClientIdentity);
        }
        Ok(Self(value.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

pub enum ClientIdentity {
    /// The caller loads this registration under the discovered issuer's exact ID.
    Registered {
        client_id: ClientId,
        secret: Option<Zeroizing<String>>,
        auth_method: TokenEndpointAuthMethod,
    },
    MetadataDocument {
        url: Url,
    },
}

pub struct BoundClientIdentity {
    issuer: Issuer,
    identity: ClientIdentity,
}

impl BoundClientIdentity {
    #[must_use]
    pub fn client_id(&self) -> &str {
        match &self.identity {
            ClientIdentity::Registered { client_id, .. } => client_id.as_str(),
            ClientIdentity::MetadataDocument { url } => url.as_str(),
        }
    }

    fn check_issuer(&self, server: &AuthorizationServer) -> Result<(), OAuthError> {
        if self.issuer != server.issuer {
            return Err(OAuthError::ClientIssuerMismatch);
        }
        Ok(())
    }

    fn post_form(&self, request: RequestBuilder, fields: &[(&str, &str)]) -> RequestBuilder {
        if let ClientIdentity::Registered {
            client_id,
            secret: Some(secret),
            auth_method,
        } = &self.identity
        {
            match auth_method {
                TokenEndpointAuthMethod::ClientSecretBasic => {
                    // RFC 6749 form-encodes each credential before Basic authentication.
                    let id: String =
                        form_urlencoded::byte_serialize(client_id.as_str().as_bytes()).collect();
                    let secret = Zeroizing::new(
                        form_urlencoded::byte_serialize(secret.as_bytes()).collect::<String>(),
                    );
                    return request.basic_auth(id, Some(secret.as_str())).form(fields);
                }
                TokenEndpointAuthMethod::ClientSecretPost => {
                    let mut fields = fields.to_vec();
                    fields.push(("client_id", client_id.as_str()));
                    fields.push(("client_secret", secret.as_str()));
                    return request.form(&fields);
                }
                TokenEndpointAuthMethod::None => {}
            }
        }
        let mut fields = fields.to_vec();
        fields.push(("client_id", self.client_id()));
        request.form(&fields)
    }
}

#[must_use]
pub fn client_metadata_document(
    client_id_url: &Url,
    client_name: &str,
    redirect_uri: &Url,
) -> Value {
    let mut document = client_metadata(client_name, redirect_uri);
    document["client_id"] = json!(client_id_url.as_str());
    document
}

fn client_metadata(client_name: &str, redirect_uri: &Url) -> Value {
    json!({
        "client_name": client_name,
        "redirect_uris": [redirect_uri.as_str()],
        "grant_types": ["authorization_code", "refresh_token"],
        "response_types": ["code"],
        "token_endpoint_auth_method": "none",
    })
}

/// A client Router registered itself at an authorization server.
pub struct Registration {
    pub client_id: ClientId,
    pub client_secret: Option<Zeroizing<String>>,
    pub token_endpoint_auth_method: TokenEndpointAuthMethod,
    /// Seconds since the Unix epoch at which the secret stops working; `None` when it never
    /// does or there is no secret.
    pub secret_expires_at: Option<u64>,
}

#[derive(Deserialize)]
struct RegistrationResponse {
    client_id: String,
    client_secret: Option<TokenSecret>,
    #[serde(default)]
    client_secret_expires_at: u64,
    token_endpoint_auth_method: Option<String>,
    redirect_uris: Option<Vec<String>>,
}

/// Registers Router as a public client with one redirect URI (RFC 7591).
///
/// # Errors
/// Rejects servers without a registration endpoint, unsafe addresses, refused registrations
/// and registrations Router cannot use: another redirect URI, an empty secret, or client
/// authentication other than `none`, `client_secret_basic`, or `client_secret_post`.
pub async fn register_client(
    http: &OAuthHttp,
    server: &AuthorizationServer,
    client_name: &str,
    redirect_uri: &Url,
) -> Result<Registration, OAuthError> {
    validate_redirect(redirect_uri)?;
    let endpoint = server
        .registration_endpoint
        .as_ref()
        .ok_or(OAuthError::NoClientIdentity)?;
    let response = http
        .post_json(endpoint, &client_metadata(client_name, redirect_uri))
        .await?;
    if !matches!(response.status(), StatusCode::CREATED | StatusCode::OK) {
        return Err(response_error(response).await);
    }
    let body = bounded_body(response).await?;
    let registered: RegistrationResponse =
        serde_json::from_slice(&body).map_err(|_| OAuthError::InvalidRegistration)?;
    if registered.client_id.len() > MAX_CLIENT_ID_BYTES
        || registered
            .redirect_uris
            .is_some_and(|uris| !uris.iter().any(|uri| uri == redirect_uri.as_str()))
    {
        return Err(OAuthError::InvalidRegistration);
    }
    let client_secret = registered.client_secret.map(|secret| secret.0);
    let token_endpoint_auth_method = match (
        &client_secret,
        registered.token_endpoint_auth_method.as_deref(),
    ) {
        (None, None | Some("none")) => TokenEndpointAuthMethod::None,
        (Some(secret), None) if !secret.is_empty() => server.preferred_secret_auth_method(),
        (Some(secret), Some("client_secret_basic")) if !secret.is_empty() => {
            TokenEndpointAuthMethod::ClientSecretBasic
        }
        (Some(secret), Some("client_secret_post")) if !secret.is_empty() => {
            TokenEndpointAuthMethod::ClientSecretPost
        }
        _ => return Err(OAuthError::InvalidRegistration),
    };
    let secret_expires_at = Some(registered.client_secret_expires_at)
        .filter(|expires| client_secret.is_some() && *expires != 0);
    Ok(Registration {
        client_id: ClientId::new(&registered.client_id)
            .map_err(|_| OAuthError::InvalidRegistration)?,
        client_secret,
        token_endpoint_auth_method,
        secret_expires_at,
    })
}

/// # Errors
/// Rejects unavailable or invalid client identities.
pub fn choose_identity(
    registered: Option<ClientIdentity>,
    cimd_url: Option<Url>,
    server: &AuthorizationServer,
) -> Result<BoundClientIdentity, OAuthError> {
    let identity = match registered {
        Some(ClientIdentity::Registered {
            client_id,
            secret,
            auth_method,
        }) => {
            if secret.is_some() != (auth_method != TokenEndpointAuthMethod::None) {
                return Err(OAuthError::InvalidClientIdentity);
            }
            ClientIdentity::Registered {
                client_id,
                secret,
                auth_method,
            }
        }
        Some(ClientIdentity::MetadataDocument { .. }) => {
            return Err(OAuthError::InvalidClientIdentity);
        }
        None if server.client_id_metadata_document_supported => {
            if !server.authorization_response_iss_parameter_supported {
                return Err(OAuthError::MissingIssuerSupport);
            }
            let url = cimd_url.ok_or(OAuthError::NoClientIdentity)?;
            if url.scheme() != "https" || url.path() == "/" || validate_endpoint(&url).is_err() {
                return Err(OAuthError::InvalidClientIdentity);
            }
            ClientIdentity::MetadataDocument { url }
        }
        None => return Err(OAuthError::NoClientIdentity),
    };
    Ok(BoundClientIdentity {
        issuer: server.issuer.clone(),
        identity,
    })
}

/// Binds a client stored as `kind` (`preregistered`, `dynamic` or `metadata_document`) to the
/// authorization server it was configured for.
///
/// # Errors
/// Returns an error for an unknown kind, an invalid client ID, or another issuer's client.
pub fn stored_identity(
    kind: &str,
    client_id: &str,
    secret: Option<Zeroizing<String>>,
    auth_method: TokenEndpointAuthMethod,
    server: &AuthorizationServer,
) -> Result<BoundClientIdentity, OAuthError> {
    match kind {
        "preregistered" | "dynamic" => choose_identity(
            Some(ClientIdentity::Registered {
                client_id: ClientId::new(client_id)?,
                secret,
                auth_method,
            }),
            None,
            server,
        ),
        "metadata_document" => {
            if secret.is_some() || auth_method != TokenEndpointAuthMethod::None {
                return Err(OAuthError::InvalidClientIdentity);
            }
            choose_identity(
                None,
                Some(Url::parse(client_id).map_err(|_| OAuthError::InvalidClientIdentity)?),
                server,
            )
        }
        _ => Err(OAuthError::InvalidClientIdentity),
    }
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

pub struct AuthorizationServer {
    issuer: Issuer,
    authorization_endpoint: Url,
    token_endpoint: Url,
    revocation_endpoint: Option<Url>,
    registration_endpoint: Option<Url>,
    authorization_response_iss_parameter_supported: bool,
    client_id_metadata_document_supported: bool,
    token_endpoint_auth_methods_supported: Vec<String>,
    scopes_supported: Vec<String>,
}

impl AuthorizationServer {
    #[must_use]
    pub fn issuer(&self) -> &Issuer {
        &self.issuer
    }

    #[must_use]
    pub fn authorization_endpoint(&self) -> &Url {
        &self.authorization_endpoint
    }

    #[must_use]
    pub fn token_endpoint(&self) -> &Url {
        &self.token_endpoint
    }

    #[must_use]
    pub fn authorization_response_iss_parameter_supported(&self) -> bool {
        self.authorization_response_iss_parameter_supported
    }

    #[must_use]
    pub fn client_id_metadata_document_supported(&self) -> bool {
        self.client_id_metadata_document_supported
    }

    #[must_use]
    pub fn token_endpoint_auth_methods_supported(&self) -> &[String] {
        &self.token_endpoint_auth_methods_supported
    }

    /// Chooses how a confidential client authenticates at the token endpoint.
    /// Prefers `client_secret_basic` per RFC 8414 when both or neither are advertised;
    /// uses `client_secret_post` when the server advertises it without `client_secret_basic`.
    #[must_use]
    pub fn preferred_secret_auth_method(&self) -> TokenEndpointAuthMethod {
        if self.token_endpoint_auth_methods_supported.is_empty()
            || self
                .token_endpoint_auth_methods_supported
                .iter()
                .any(|method| method == "client_secret_basic")
        {
            TokenEndpointAuthMethod::ClientSecretBasic
        } else if self
            .token_endpoint_auth_methods_supported
            .iter()
            .any(|method| method == "client_secret_post")
        {
            TokenEndpointAuthMethod::ClientSecretPost
        } else {
            TokenEndpointAuthMethod::ClientSecretBasic
        }
    }

    #[must_use]
    pub fn revocation_endpoint(&self) -> Option<&Url> {
        self.revocation_endpoint.as_ref()
    }

    #[must_use]
    pub fn registration_endpoint(&self) -> Option<&Url> {
        self.registration_endpoint.as_ref()
    }

    #[must_use]
    pub fn scopes_supported(&self) -> &[String] {
        &self.scopes_supported
    }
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

pub struct Pkce {
    verifier: Zeroizing<String>,
    challenge: String,
}

impl Pkce {
    /// # Errors
    /// Returns an error if the operating system cannot supply secure randomness.
    pub fn generate() -> Result<Self, OAuthError> {
        let mut random = Zeroizing::new([0; 32]);
        SystemRandom::new()
            .fill(&mut random[..])
            .map_err(|_| OAuthError::PkceRandomness)?;
        let verifier = Zeroizing::new(BASE64_URL_SAFE_NO_PAD.encode(&random[..]));
        let challenge = pkce_challenge(&verifier);
        Ok(Self {
            verifier,
            challenge,
        })
    }

    /// Rebuilds the pair from a verifier kept sealed between the connect and callback steps.
    #[must_use]
    pub fn from_verifier(verifier: Zeroizing<String>) -> Self {
        let challenge = pkce_challenge(&verifier);
        Self {
            verifier,
            challenge,
        }
    }

    #[must_use]
    pub fn verifier(&self) -> &str {
        &self.verifier
    }

    #[must_use]
    pub fn challenge(&self) -> &str {
        &self.challenge
    }
}

fn pkce_challenge(verifier: &str) -> String {
    BASE64_URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

/// # Errors
/// Rejects invalid redirects and identities selected for another issuer.
pub fn authorization_url(
    server: &AuthorizationServer,
    identity: &BoundClientIdentity,
    redirect_uri: &Url,
    state: &str,
    pkce: &Pkce,
    resource: &ResourceUri,
    scope: Option<&str>,
) -> Result<Url, OAuthError> {
    identity.check_issuer(server)?;
    validate_redirect(redirect_uri)?;
    if state.is_empty() {
        return Err(OAuthError::CallbackStateMismatch);
    }
    let mut url = server.authorization_endpoint.clone();
    if url.query_pairs().any(|(name, _)| {
        matches!(
            name.as_ref(),
            "response_type"
                | "client_id"
                | "redirect_uri"
                | "state"
                | "code_challenge"
                | "code_challenge_method"
                | "resource"
                | "scope"
        )
    }) {
        return Err(OAuthError::Discovery);
    }
    let mut query = url.query_pairs_mut();
    query.extend_pairs([
        ("response_type", "code"),
        ("client_id", identity.client_id()),
        ("redirect_uri", redirect_uri.as_str()),
        ("state", state),
        ("code_challenge", pkce.challenge()),
        ("code_challenge_method", "S256"),
        ("resource", resource.as_str()),
    ]);
    if let Some(scope) = scope {
        query.append_pair("scope", scope);
    }
    drop(query);
    Ok(url)
}

fn validate_redirect(url: &Url) -> Result<(), OAuthError> {
    if url.scheme() != "https"
        || url.host().is_none()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(OAuthError::InvalidRedirectUri);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallbackVerification<'a> {
    /// RFC 9207: callback must carry `iss` matching the expected issuer.
    IssuerParameter,
    /// RFC 9700 section 4.4.2: callback arrived on an issuer-specific path whose key must
    /// match [`issuer_callback_key`]; if `iss` is present anyway, it must still match.
    IssuerPath(&'a str),
}

/// # Errors
/// Rejects malformed callbacks, issuer or state mismatches and provider errors.
pub fn verify_callback(
    query: &str,
    expected_issuer: &Issuer,
    expected_state: &str,
) -> Result<Zeroizing<String>, OAuthError> {
    verify_callback_with(
        query,
        expected_issuer,
        expected_state,
        CallbackVerification::IssuerParameter,
    )
}

/// # Errors
/// Rejects malformed callbacks, issuer or path-key mismatches, state mismatches and provider errors.
pub fn verify_callback_with(
    query: &str,
    expected_issuer: &Issuer,
    expected_state: &str,
    verification: CallbackVerification<'_>,
) -> Result<Zeroizing<String>, OAuthError> {
    match verification {
        CallbackVerification::IssuerParameter => {
            let issuer = callback_parameter(query, "iss")?;
            if issuer.as_deref().map(String::as_str) != Some(expected_issuer.as_str()) {
                return Err(OAuthError::CallbackIssuerMismatch);
            }
        }
        CallbackVerification::IssuerPath(path_key) => {
            if path_key != issuer_callback_key(expected_issuer) {
                return Err(OAuthError::CallbackIssuerMismatch);
            }
            if let Some(issuer) = callback_parameter(query, "iss")?
                && issuer.as_str() != expected_issuer.as_str()
            {
                return Err(OAuthError::CallbackIssuerMismatch);
            }
        }
    }
    let state = callback_parameter(query, "state")?.ok_or(OAuthError::CallbackStateMismatch)?;
    if expected_state.is_empty()
        || CtOutput::<Sha256>::new(Sha256::digest(state.as_bytes()))
            != CtOutput::new(Sha256::digest(expected_state.as_bytes()))
    {
        return Err(OAuthError::CallbackStateMismatch);
    }
    if let Some(error) = callback_parameter(query, "error")? {
        return Err(provider_error(&error));
    }
    callback_parameter(query, "code")?
        .filter(|code| !code.is_empty())
        .ok_or(OAuthError::InvalidCallback)
}

fn callback_parameter(query: &str, name: &str) -> Result<Option<Zeroizing<String>>, OAuthError> {
    let mut value = None;
    for pair in query.split('&') {
        let key = pair.split_once('=').map_or(pair, |(key, _)| key);
        if form_urlencoded::parse(key.as_bytes())
            .next()
            .is_some_and(|(key, _)| key == name)
        {
            if value.is_some() {
                return Err(OAuthError::InvalidCallback);
            }
            value = form_urlencoded::parse(pair.as_bytes())
                .next()
                .map(|(_, value)| Zeroizing::new(value.into_owned()));
        }
    }
    Ok(value)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenType {
    Bearer,
}

pub struct TokenSet {
    pub access_token: Zeroizing<String>,
    pub refresh_token: Option<Zeroizing<String>>,
    pub expires_in: Option<Duration>,
    pub scope: Option<String>,
    pub token_type: TokenType,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: TokenSecret,
    refresh_token: Option<TokenSecret>,
    expires_in: Option<u64>,
    scope: Option<String>,
    token_type: String,
}

#[derive(Deserialize)]
#[serde(transparent)]
struct TokenSecret(#[serde(deserialize_with = "deserialize_secret")] Zeroizing<String>);

fn deserialize_secret<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Zeroizing<String>, D::Error> {
    String::deserialize(deserializer).map(Zeroizing::new)
}

/// # Errors
/// Rejects invalid redirects, identities for other issuers and failed token requests.
pub async fn exchange_code(
    http: &OAuthHttp,
    server: &AuthorizationServer,
    identity: &BoundClientIdentity,
    code: &str,
    verifier: &str,
    redirect_uri: &Url,
    resource: &ResourceUri,
) -> Result<TokenSet, OAuthError> {
    validate_redirect(redirect_uri)?;
    token_request(
        http,
        server,
        identity,
        &[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("code_verifier", verifier),
            ("redirect_uri", redirect_uri.as_str()),
            ("resource", resource.as_str()),
        ],
    )
    .await
}

/// # Errors
/// Rejects identities for other issuers and failed token requests.
pub async fn refresh(
    http: &OAuthHttp,
    server: &AuthorizationServer,
    identity: &BoundClientIdentity,
    refresh_token: &str,
    resource: &ResourceUri,
    scope: Option<&str>,
) -> Result<TokenSet, OAuthError> {
    let mut fields = vec![
        ("grant_type", "refresh_token"),
        ("refresh_token", refresh_token),
        ("resource", resource.as_str()),
    ];
    if let Some(scope) = scope {
        fields.push(("scope", scope));
    }
    token_request(http, server, identity, &fields).await
}

async fn token_request(
    http: &OAuthHttp,
    server: &AuthorizationServer,
    identity: &BoundClientIdentity,
    fields: &[(&str, &str)],
) -> Result<TokenSet, OAuthError> {
    identity.check_issuer(server)?;
    let response = http.post(&server.token_endpoint, identity, fields).await?;
    if response.status() != StatusCode::OK {
        return Err(response_error(response).await);
    }
    let body = bounded_body(response).await?;
    let token: TokenResponse =
        serde_json::from_slice(&body).map_err(|_| OAuthError::InvalidTokenResponse)?;
    if !token.token_type.eq_ignore_ascii_case("Bearer")
        || token.access_token.0.is_empty()
        || token
            .refresh_token
            .as_ref()
            .is_some_and(|token| token.0.is_empty())
    {
        return Err(OAuthError::InvalidTokenResponse);
    }
    Ok(TokenSet {
        access_token: token.access_token.0,
        refresh_token: token.refresh_token.map(|token| token.0),
        expires_in: token.expires_in.map(Duration::from_secs),
        scope: token.scope,
        token_type: TokenType::Bearer,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenHint {
    AccessToken,
    RefreshToken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RevokeOutcome {
    Revoked,
    StillAlive,
    NoEndpoint,
}

/// # Errors
/// Rejects identities for other issuers and failed revocation requests.
pub async fn revoke(
    http: &OAuthHttp,
    server: &AuthorizationServer,
    identity: &BoundClientIdentity,
    token: &str,
    hint: Option<TokenHint>,
) -> Result<RevokeOutcome, OAuthError> {
    identity.check_issuer(server)?;
    let Some(endpoint) = &server.revocation_endpoint else {
        return Ok(RevokeOutcome::NoEndpoint);
    };
    let mut fields = vec![("token", token)];
    if let Some(hint) = hint {
        fields.push((
            "token_type_hint",
            match hint {
                TokenHint::AccessToken => "access_token",
                TokenHint::RefreshToken => "refresh_token",
            },
        ));
    }
    let response = http.post(endpoint, identity, &fields).await?;
    match response.status() {
        StatusCode::OK => Ok(RevokeOutcome::Revoked),
        StatusCode::SERVICE_UNAVAILABLE => Ok(RevokeOutcome::StillAlive),
        _ => Err(response_error(response).await),
    }
}

#[derive(Deserialize)]
struct ErrorResponse {
    error: TokenSecret,
}

async fn response_error(response: Response) -> OAuthError {
    let status = response.status();
    let body = match bounded_body(response).await {
        Ok(body) => body,
        Err(error) => return error,
    };
    serde_json::from_slice::<ErrorResponse>(&body).map_or(OAuthError::HttpStatus(status), |error| {
        provider_error(&error.error.0)
    })
}

/// HTTP timeouts apply separately to DNS validation and each HTTP request.
pub struct OAuthHttp {
    timeout: Duration,
}

impl Default for OAuthHttp {
    fn default() -> Self {
        Self::new(Duration::from_secs(10))
    }
}

impl OAuthHttp {
    #[must_use]
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }

    async fn addresses(&self, url: &Url) -> Result<Vec<SocketAddr>, OAuthError> {
        let port = url
            .port_or_known_default()
            .ok_or(OAuthError::AddressRefused)?;
        let addresses = match url.host().ok_or(OAuthError::AddressRefused)? {
            Host::Ipv4(ip) => vec![(ip, port).into()],
            Host::Ipv6(ip) => vec![(ip, port).into()],
            Host::Domain(host) => {
                tokio::time::timeout(self.timeout, tokio::net::lookup_host((host, port)))
                    .await
                    .map_err(|_| OAuthError::Transport)?
                    .map_err(|_| OAuthError::AddressRefused)?
                    .collect()
            }
        };
        check_addresses(url, &addresses)?;
        Ok(addresses)
    }

    async fn client(&self, url: &Url) -> Result<Client, OAuthError> {
        let addresses = self.addresses(url).await?;
        let mut builder = client_builder().timeout(self.timeout);
        if let Some(Host::Domain(host)) = url.host() {
            builder = builder.resolve_to_addrs(host, &addresses);
        }
        builder.build().map_err(|_| OAuthError::Transport)
    }

    /// Returns the first document found and the index of the URL that served it.
    async fn metadata<T: DeserializeOwned>(
        &self,
        urls: Vec<Url>,
    ) -> Result<(T, usize), OAuthError> {
        let mut failure = OAuthError::Discovery;
        for (index, url) in urls.into_iter().enumerate() {
            let sent = self
                .client(&url)
                .await?
                .get(url)
                .header(ACCEPT, "application/json")
                .send()
                .await;
            let Ok(response) = sent else {
                failure = OAuthError::Transport;
                continue;
            };
            if response.status() == StatusCode::OK {
                return serde_json::from_slice(&bounded_body(response).await?)
                    .map(|document| (document, index))
                    .map_err(|_| OAuthError::Discovery);
            }
        }
        Err(failure)
    }

    async fn post(
        &self,
        url: &Url,
        identity: &BoundClientIdentity,
        fields: &[(&str, &str)],
    ) -> Result<Response, OAuthError> {
        let request = self
            .client(url)
            .await?
            .post(url.clone())
            .header(ACCEPT, "application/json");
        identity
            .post_form(request, fields)
            .send()
            .await
            .map_err(|_| OAuthError::Transport)
    }

    async fn post_json(&self, url: &Url, body: &Value) -> Result<Response, OAuthError> {
        self.client(url)
            .await?
            .post(url.clone())
            .header(ACCEPT, "application/json")
            .json(body)
            .send()
            .await
            .map_err(|_| OAuthError::Transport)
    }
}

fn endpoint_url(value: &str) -> Result<Url, OAuthError> {
    if value
        .bytes()
        .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control() || byte == b'\\')
    {
        return Err(OAuthError::AddressRefused);
    }
    let url = Url::parse(value).map_err(|_| OAuthError::AddressRefused)?;
    validate_endpoint(&url)?;
    Ok(url)
}

fn validate_endpoint(url: &Url) -> Result<(), OAuthError> {
    if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
        return Err(OAuthError::AddressRefused);
    }
    let port = url
        .port_or_known_default()
        .ok_or(OAuthError::AddressRefused)?;
    match url.host().ok_or(OAuthError::AddressRefused)? {
        Host::Ipv4(ip) => check_addresses(url, &[(ip, port).into()]),
        Host::Ipv6(ip) => check_addresses(url, &[(ip, port).into()]),
        Host::Domain(_) if url.scheme() == "https" => Ok(()),
        Host::Domain(_) => Err(OAuthError::AddressRefused),
    }
}

fn check_addresses(url: &Url, addresses: &[SocketAddr]) -> Result<(), OAuthError> {
    #[cfg(test)]
    if url.scheme() == "http" && url.host_str() == Some("127.0.0.1") {
        return Ok(());
    }
    validate_addresses(Endpoint::External, url.scheme(), addresses)
        .map_err(|_| OAuthError::AddressRefused)
}

async fn bounded_body(mut response: Response) -> Result<Zeroizing<Vec<u8>>, OAuthError> {
    if response
        .content_length()
        .is_some_and(|length| length > RESPONSE_BYTES as u64)
    {
        return Err(OAuthError::ResponseTooLarge);
    }
    let mut body = Zeroizing::new(Vec::with_capacity(RESPONSE_BYTES));
    while let Some(chunk) = response.chunk().await.map_err(|_| OAuthError::Transport)? {
        if chunk.len() > RESPONSE_BYTES - body.len() {
            return Err(OAuthError::ResponseTooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
mod tests;
