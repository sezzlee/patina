use std::{collections::HashSet, time::Duration};

use patina_execution::network::public_unicast;
use tokio::{net::lookup_host, task::JoinSet, time::timeout};

const DNS_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) fn valid_hosts(hosts: &[String]) -> bool {
    hosts.len() <= 50
        && hosts.iter().collect::<HashSet<_>>().len() == hosts.len()
        && hosts.iter().all(|host| {
            !patina_contracts::is_model_provider_host(host)
                && host.len() <= 253
                && host.rsplit_once('.').is_some_and(|(prefix, tld)| {
                    (2..=63).contains(&tld.len())
                        && tld.bytes().all(|b| b.is_ascii_lowercase())
                        && prefix.split('.').all(|label| {
                            (1..=63).contains(&label.len())
                                && !label.starts_with('-')
                                && !label.ends_with('-')
                                && label.bytes().all(|b| {
                                    b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'
                                })
                        })
                })
        })
}

pub(crate) async fn resolve_public(hosts: &[String]) -> bool {
    timeout(DNS_TIMEOUT, async {
        let mut resolutions = JoinSet::new();
        for host in hosts {
            // The trailing dot prevents the host resolver from trying search domains.
            let dns_name = format!("{host}.");
            resolutions.spawn(async move {
                let Ok(addresses) = lookup_host((dns_name.as_str(), 443)).await else {
                    return false;
                };
                let mut addresses = addresses.peekable();
                addresses.peek().is_some() && addresses.all(|socket| public_unicast(socket.ip()))
            });
        }
        while let Some(result) = resolutions.join_next().await {
            if !matches!(result, Ok(true)) {
                return false;
            }
        }
        true
    })
    .await
    .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn launcher_network_refuses_model_provider_hosts() {
        for host in ["api.openai.com", "edge.api.openai.com", "chatgpt.com"] {
            assert!(!valid_hosts(&[host.to_owned()]), "{host}");
        }
        assert!(valid_hosts(&["example.com".to_owned()]));
    }

    #[test]
    fn launcher_network_rejects_nonpublic_addresses_and_unscoped_hosts() {
        for address in [
            "127.0.0.1",
            "10.0.0.1",
            "169.254.169.254",
            "100.64.0.1",
            "192.0.2.1",
            "224.1.2.3",
            "::1",
            "::ffff:10.0.0.1",
            "fc00::1",
            "2001:db8::1",
            "2002:808:808::",
            "3fff:ffe::1",
        ] {
            assert!(!public_unicast(address.parse().unwrap()), "{address}");
        }
        for address in ["8.8.8.8", "2606:4700:4700::1111", "::ffff:8.8.8.8"] {
            assert!(public_unicast(address.parse().unwrap()), "{address}");
        }
        for host in [
            "*.example.com",
            "https://example.com",
            "example.com:443",
            "127.0.0.1",
            "example.com.",
        ] {
            assert!(!valid_hosts(&[host.to_owned()]), "{host}");
        }
        assert!(valid_hosts(&["example.com".to_owned()]));
        assert!(!valid_hosts(&[
            "example.com".to_owned(),
            "example.com".to_owned()
        ]));
    }
}
