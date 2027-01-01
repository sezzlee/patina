use std::{
    error::Error,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

use patina_execution::network::{private_unicast, public_unicast};
use reqwest::{
    Client, ClientBuilder,
    dns::{Addrs, Name, Resolve, Resolving},
    redirect::Policy,
};
use tokio::net::lookup_host;

use super::CompatibleBaseUrl;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Scheme {
    Http,
    Https,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the server address is not allowed")]
pub(crate) struct AddressNotAllowed;

pub(crate) fn is_allowed(scheme: Scheme, ip: IpAddr) -> bool {
    let ip = canonical_ip(ip);
    if is_local(ip) {
        return true;
    }
    scheme == Scheme::Https && public_unicast(ip)
}

pub(crate) fn check_addresses(
    scheme: Scheme,
    addresses: &[SocketAddr],
) -> Result<(), AddressNotAllowed> {
    if addresses.is_empty() || !addresses.iter().all(|addr| is_allowed(scheme, addr.ip())) {
        return Err(AddressNotAllowed);
    }
    Ok(())
}

pub(crate) fn is_address_not_allowed(error: &(dyn Error + 'static)) -> bool {
    let mut current: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(err) = current {
        if err.is::<AddressNotAllowed>() {
            return true;
        }
        current = err.source();
    }
    false
}

pub(crate) fn client_builder(base: &CompatibleBaseUrl) -> ClientBuilder {
    Client::builder()
        .dns_resolver(AddressResolver {
            scheme: base.scheme(),
        })
        // A proxy would resolve the hostname itself and bypass the address rule.
        .no_proxy()
        .redirect(Policy::none())
}

fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        IpAddr::V4(_) => ip,
    }
}

// Google Cloud serves instance metadata on this unique local address.
const GOOGLE_METADATA_V6: Ipv6Addr = Ipv6Addr::new(0xfd20, 0x00ce, 0, 0, 0, 0, 0, 0x0254);

fn is_local(ip: IpAddr) -> bool {
    (private_unicast(ip) && ip != GOOGLE_METADATA_V6)
        || ip.is_loopback()
        || matches!(ip, IpAddr::V4(v4) if is_tailscale(v4))
}

fn is_tailscale(ip: Ipv4Addr) -> bool {
    let [a, b, _, _] = ip.octets();
    // 100.100.100.200 is a cloud metadata address inside CGNAT space.
    a == 100 && (64..=127).contains(&b) && ip != Ipv4Addr::new(100, 100, 100, 200)
}

#[derive(Clone, Copy, Debug)]
struct AddressResolver {
    scheme: Scheme,
}

impl Resolve for AddressResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let scheme = self.scheme;
        Box::pin(async move {
            let addresses: Vec<SocketAddr> = lookup_host((name.as_str(), 0)).await?.collect();
            check_addresses(scheme, &addresses)?;
            let addrs: Addrs = Box::new(addresses.into_iter());
            Ok(addrs)
        })
    }
}
