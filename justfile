check:
    cargo fmt --all --check
    cargo clippy --workspace --all-targets --locked -- -D warnings

test *args:
    cargo nextest run --workspace --locked {{args}}
