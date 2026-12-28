use reqwest::{RequestBuilder, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};
use url::{Url, form_urlencoded};
use zeroize::Zeroizing;

use super::{
    AuthorizationServer, Issuer, OAuthError, OAuthHttp, TokenEndpointAuthMethod, TokenSecret,
    authorization::validate_redirect,
    transport::{bounded_body, response_error, validate_endpoint},
};

pub(super) const MAX_CLIENT_ID_BYTES: usize = 2048;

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

    pub(super) fn check_issuer(&self, server: &AuthorizationServer) -> Result<(), OAuthError> {
        if self.issuer != server.issuer {
            return Err(OAuthError::ClientIssuerMismatch);
        }
        Ok(())
    }

    pub(super) fn post_form(
        &self,
        request: RequestBuilder,
        fields: &[(&str, &str)],
    ) -> RequestBuilder {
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
