use std::net::{IpAddr, SocketAddr};

use reqwest::dns::{Name, Resolve as _};

use super::{AddressResolver, Scheme, check_addresses, is_address_not_allowed, is_allowed};

#[test]
fn address_rule_classifies_local_public_and_refused_ranges() {
    let cases = [
        // Local ranges: http and https allowed.
        (Scheme::Http, "10.1.2.3", true),
        (Scheme::Https, "10.1.2.3", true),
        (Scheme::Http, "192.168.1.10", true),
        (Scheme::Https, "192.168.1.10", true),
        (Scheme::Http, "127.0.0.1", true),
        (Scheme::Https, "127.0.0.1", true),
        (Scheme::Http, "::1", true),
        (Scheme::Https, "::1", true),
        (Scheme::Http, "fd01::1", true),
        (Scheme::Https, "fd01::1", true),
        (Scheme::Http, "100.64.0.1", true),
        (Scheme::Https, "100.64.0.1", true),
        (Scheme::Http, "100.127.255.254", true),
        (Scheme::Https, "100.127.255.254", true),
        // Refused ranges: link-local, metadata, unspecified, multicast, documentation.
        (Scheme::Http, "100.100.100.200", false),
        (Scheme::Https, "100.100.100.200", false),
        (Scheme::Http, "169.254.169.254", false),
        (Scheme::Https, "169.254.169.254", false),
        (Scheme::Http, "fd00:ec2::254", false),
        (Scheme::Https, "fd00:ec2::254", false),
        (Scheme::Http, "fd20:ce::254", false),
        (Scheme::Https, "fd20:ce::254", false),
        (Scheme::Http, "fe80::1", false),
        (Scheme::Https, "fe80::1", false),
        (Scheme::Http, "0.0.0.0", false),
        (Scheme::Https, "0.0.0.0", false),
        (Scheme::Http, "224.0.0.1", false),
        (Scheme::Https, "224.0.0.1", false),
        (Scheme::Http, "192.0.2.10", false),
        (Scheme::Https, "192.0.2.10", false),
        // Public unicast: https only.
        (Scheme::Http, "8.8.8.8", false),
        (Scheme::Https, "8.8.8.8", true),
        (Scheme::Http, "2606:4700:4700::1111", false),
        (Scheme::Https, "2606:4700:4700::1111", true),
        // IPv4-mapped IPv6 addresses follow their IPv4 rules.
        (Scheme::Http, "::ffff:169.254.169.254", false),
        (Scheme::Https, "::ffff:169.254.169.254", false),
        (Scheme::Http, "::ffff:100.100.100.200", false),
        (Scheme::Https, "::ffff:100.100.100.200", false),
        (Scheme::Http, "::ffff:192.168.1.10", true),
        (Scheme::Https, "::ffff:192.168.1.10", true),
        (Scheme::Http, "::ffff:8.8.8.8", false),
        (Scheme::Https, "::ffff:8.8.8.8", true),
    ];

    for (scheme, raw, expected) in cases {
        let ip: IpAddr = raw.parse().unwrap();
        assert_eq!(
            is_allowed(scheme, ip),
            expected,
            "unexpected result for ({scheme:?}, {raw})"
        );
    }

    let private: SocketAddr = "10.1.2.3:8080".parse().unwrap();
    let public: SocketAddr = "8.8.8.8:443".parse().unwrap();
    let metadata: SocketAddr = "169.254.169.254:80".parse().unwrap();

    assert!(check_addresses(Scheme::Http, &[private, public]).is_err());
    assert!(check_addresses(Scheme::Https, &[private, public]).is_ok());
    assert!(check_addresses(Scheme::Http, &[private, metadata]).is_err());
    assert!(check_addresses(Scheme::Https, &[private, metadata]).is_err());
    assert!(check_addresses(Scheme::Http, &[]).is_err());
    assert!(check_addresses(Scheme::Https, &[]).is_err());
}

#[tokio::test]
async fn resolver_refuses_metadata_and_allows_localhost_for_http() {
    let resolver = AddressResolver {
        scheme: Scheme::Http,
    };

    let metadata: Name = "169.254.169.254".parse().unwrap();
    let err = resolver.resolve(metadata).await.err().unwrap();
    assert!(is_address_not_allowed(err.as_ref()), "{err}");
    assert!(!err.to_string().contains("169.254.169.254"), "{err}");

    let localhost: Name = "localhost".parse().unwrap();
    let addresses: Vec<SocketAddr> = resolver.resolve(localhost).await.unwrap().collect();
    assert!(!addresses.is_empty());
    assert!(addresses.iter().all(|addr| addr.ip().is_loopback()));
}
