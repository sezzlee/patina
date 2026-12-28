check:
    python3 scripts/check-file-length.py
    python3 -m unittest discover -s scripts -p 'test_*.py'
    cargo fmt --all --check
    cargo clippy --workspace --all-targets --locked -- -D warnings
    cargo clippy -p patina-worker --all-targets --locked --features eval-fixture -- -D warnings

test *args:
    cargo nextest run --workspace --locked {{args}}

eval-scripted:
    bash "{{justfile_directory()}}/deploy/eval/local.sh"
