use super::*;

fn key(byte: u8) -> GrantKey {
    GrantKey(Zeroizing::new([byte; 32]))
}

#[test]
fn a_rotated_ring_opens_what_the_previous_key_sealed_until_that_key_leaves() {
    let before = KeyRing {
        current: ("k1".into(), key(1)),
        previous: None,
    };
    let token = before.seal("token", "grant").unwrap();
    let secret = before.seal("secret", "client").unwrap();
    let rotated = KeyRing {
        current: ("k2".into(), key(2)),
        previous: Some(("k1".into(), key(1))),
    };
    assert_eq!(
        rotated.open("k1", &token, "grant").unwrap().as_str(),
        "token"
    );
    assert!(rotated.open("k2", &token, "grant").is_err());
    assert!(rotated.open("k1", &token, "another grant").is_err());
    assert_eq!(
        keys_open_any(&rotated, &secret, "client").unwrap().as_str(),
        "secret"
    );
    let after = KeyRing {
        current: ("k3".into(), key(3)),
        previous: Some(("k2".into(), key(2))),
    };
    assert!(after.open("k1", &token, "grant").is_err());
    assert!(keys_open_any(&after, &secret, "client").is_err());
}
