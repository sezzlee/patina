use std::net::SocketAddr;

use patina_execution::network::{private_unicast, public_unicast};
use reqwest::Client;
use url::{Host, Url};

use super::{Endpoint, GatewayError, Session, SessionAuth};

impl Session {
    /// Connects to an MCP endpoint with the given authentication mode, pinning DNS resolution
    /// against SSRF rules.
    ///
    /// # Errors
    /// Returns an error if the URL or any resolved address is disallowed, or if the
    /// authentication configuration is invalid for the endpoint.
    pub async fn connect_with_auth(
        endpoint: Endpoint,
        url: &str,
        auth: SessionAuth<'_>,
        response_budget: usize,
    ) -> Result<Self, GatewayError> {
        let url = parse_http_url(url)?;
        let port = url.port_or_known_default().ok_or(GatewayError::Address)?;
        let addresses: Vec<SocketAddr> = match url.host().ok_or(GatewayError::Address)? {
            Host::Ipv4(ip) => vec![(ip, port).into()],
            Host::Ipv6(ip) => vec![(ip, port).into()],
            Host::Domain(host) => tokio::net::lookup_host((host, port))
                .await
                .map_err(|_| GatewayError::Transport)?
                .collect(),
        };
        #[cfg(test)]
        let loopback_test = endpoint == Endpoint::External
            && url.scheme() == "http"
            && url.host_str() == Some("127.0.0.1");
        #[cfg(not(test))]
        let loopback_test = false;
        if !loopback_test {
            validate_addresses(endpoint, url.scheme(), &addresses)?;
        }
        let mut builder = client_builder();
        if let Some(Host::Domain(host)) = url.host() {
            builder = builder.resolve_to_addrs(host, &addresses);
        }
        Self::with_auth(
            endpoint,
            builder.build().map_err(|_| GatewayError::Transport)?,
            url,
            auth,
            response_budget,
        )
    }
}

pub(in crate::mcp) fn client_builder() -> reqwest::ClientBuilder {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
}

fn parse_http_url(raw: &str) -> Result<Url, GatewayError> {
    let url = Url::parse(raw).map_err(|_| GatewayError::Address)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.host().is_none()
    {
        return Err(GatewayError::Address);
    }
    Ok(url)
}

/// Validates an operator-configured platform MCP endpoint URL (`http` or `https`,
/// without userinfo or fragment) and returns its canonical string form.
pub fn parse_platform_url(raw: &str) -> Result<String, GatewayError> {
    parse_http_url(raw).map(String::from)
}

/// Parses an `http` or `https` URL with no userinfo and a DNS domain host (never an IP
/// literal), returning the lowercase host with a single trailing dot removed.
#[must_use]
pub fn http_domain_host(raw: &str) -> Option<String> {
    let url = Url::parse(raw).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    let Host::Domain(host) = url.host()? else {
        return None;
    };
    let normalized = host.to_ascii_lowercase();
    let trimmed = normalized.strip_suffix('.').unwrap_or(&normalized);
    Some(trimmed.to_owned())
}

fn loopback(address: std::net::IpAddr) -> bool {
    match address {
        std::net::IpAddr::V4(ip) => ip.is_loopback(),
        std::net::IpAddr::V6(ip) => {
            ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|ip| ip.is_loopback())
        }
    }
}

pub(in crate::mcp) fn validate_addresses(
    endpoint: Endpoint,
    scheme: &str,
    addresses: &[SocketAddr],
) -> Result<(), GatewayError> {
    let all_private = addresses
        .iter()
        .all(|address| private_unicast(address.ip()));
    let all_private_or_loopback = addresses
        .iter()
        .all(|address| private_unicast(address.ip()) || loopback(address.ip()));
    let all_public = addresses.iter().all(|address| public_unicast(address.ip()));
    let public_https = scheme == "https" && all_public;
    let allowed = match endpoint {
        Endpoint::ApplicationGateway => all_private || public_https,
        Endpoint::External => public_https,
        Endpoint::Platform => {
            (matches!(scheme, "http" | "https") && all_private_or_loopback) || public_https
        }
    };
    if addresses.is_empty() || !allowed {
        return Err(GatewayError::Address);
    }
    Ok(())
}
