# Provider key seal v1 compatibility

`provider-key-v1.base64` contains a provider key sealed under `patina/provider-key/v1`. The Rust tests verify that Patina opens it with the name `fixture` and key ID `fixture-v1`, recovers the plaintext `sk-fixture-not-a-real-key` and rejects a different name or key ID.

The fixed key pair in `crates/providers/src/provider_key.rs` is for tests only. Never use it to protect real credentials.

```text
Private: fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT
Public:  fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=
```

## Verify the fixture

From the repository root, run the Rust provider key tests:

```sh
export CARGO_BUILD_JOBS=2 NEXTEST_TEST_THREADS=2 CARGO_TARGET_DIR=$PWD/target
cargo test -p patina-providers --lib provider_key::tests::
```

## Generate a fresh seal

To print a new base64 seal for the same name, plaintext and key pair, run:

```sh
PATINA_PRINT_TEST_SEAL=1 cargo test -p patina-providers \
  --lib provider_key::tests::rust_seals_only_for_the_bound_name -- --nocapture \
  | awk '/^AQpmaXh0dXJlLXYx/ { print }'
```

Each seal uses a fresh ephemeral key and nonce, so the bytes differ. Keep the independently generated fixture to check interoperability with the Rust implementation.
