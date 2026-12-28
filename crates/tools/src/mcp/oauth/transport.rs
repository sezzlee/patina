use std::{net::SocketAddr, time::Duration};

use reqwest::{Client, Response, StatusCode, header::ACCEPT};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use url::{Host, Url};
use zeroize::Zeroizing;

use super::{BoundClientIdentity, OAuthError, TokenSecret, provider_error};
use crate::mcp::http::{Endpoint, client_builder, validate_addresses};

pub(super) const RESPONSE_BYTES: usize = 64 * 1024;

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

    pub(super) async fn addresses(&self, url: &Url) -> Result<Vec<SocketAddr>, OAuthError> {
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

    pub(super) async fn client(&self, url: &Url) -> Result<Client, OAuthError> {
        let addresses = self.addresses(url).await?;
        let mut builder = client_builder().timeout(self.timeout);
        if let Some(Host::Domain(host)) = url.host() {
            builder = builder.resolve_to_addrs(host, &addresses);
        }
        builder.build().map_err(|_| OAuthError::Transport)
    }

    /// Returns the first document found and the index of the URL that served it.
    pub(super) async fn metadata<T: DeserializeOwned>(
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

    pub(super) async fn post(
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

    pub(super) async fn post_json(&self, url: &Url, body: &Value) -> Result<Response, OAuthError> {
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

pub(super) fn endpoint_url(value: &str) -> Result<Url, OAuthError> {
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

pub(super) fn validate_endpoint(url: &Url) -> Result<(), OAuthError> {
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

pub(super) fn check_addresses(url: &Url, addresses: &[SocketAddr]) -> Result<(), OAuthError> {
    #[cfg(test)]
    if url.scheme() == "http" && url.host_str() == Some("127.0.0.1") {
        return Ok(());
    }
    validate_addresses(Endpoint::External, url.scheme(), addresses)
        .map_err(|_| OAuthError::AddressRefused)
}

pub(super) async fn bounded_body(mut response: Response) -> Result<Zeroizing<Vec<u8>>, OAuthError> {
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

#[derive(Deserialize)]
struct ErrorResponse {
    error: TokenSecret,
}

pub(super) async fn response_error(response: Response) -> OAuthError {
    let status = response.status();
    let body = match bounded_body(response).await {
        Ok(body) => body,
        Err(error) => return error,
    };
    serde_json::from_slice::<ErrorResponse>(&body).map_or(OAuthError::HttpStatus(status), |error| {
        provider_error(&error.error.0)
    })
}
