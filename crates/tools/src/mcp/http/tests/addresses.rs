use super::*;

#[test]
fn gateway_address_classification_and_model_names() {
    let private = "10.42.0.10:80".parse().unwrap();
    let public = "8.8.8.8:80".parse().unwrap();
    assert!(validate_addresses(Endpoint::ApplicationGateway, "http", &[private]).is_ok());
    assert!(validate_addresses(Endpoint::ApplicationGateway, "http", &[public]).is_err());
    assert!(validate_addresses(Endpoint::ApplicationGateway, "https", &[public]).is_ok());
    assert!(validate_addresses(Endpoint::ApplicationGateway, "https", &[private, public]).is_err());
    for ip in [
        "127.0.0.1:80",
        "169.254.169.254:80",
        "[fd00:ec2::254]:80",
        "[::1]:80",
    ] {
        assert!(
            validate_addresses(
                Endpoint::ApplicationGateway,
                "https",
                &[ip.parse().unwrap()]
            )
            .is_err()
        );
    }
    let long = "Z".repeat(72);
    let names = crate::mcp::model_names("orchard", ["List-Records", "A-B", "A_B", &long]).unwrap();
    assert_eq!(names["List-Records"], "mcp_orchard_list_records");
    assert_ne!(names["A-B"], names["A_B"]);
    assert_eq!(names[&long].len(), 64);
    assert!(names.values().all(|name| crate::valid_name(name)));
}

#[test]
fn external_server_accepts_only_public_https() {
    let private = "10.42.0.10:443".parse().unwrap();
    let public = "8.8.8.8:443".parse().unwrap();
    for (scheme, address) in [("http", private), ("https", private), ("http", public)] {
        assert!(validate_addresses(Endpoint::External, scheme, &[address]).is_err());
    }
    assert!(validate_addresses(Endpoint::External, "https", &[public]).is_ok());
}
