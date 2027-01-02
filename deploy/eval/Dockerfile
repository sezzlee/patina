# syntax=docker/dockerfile:1
FROM rust:1.98.1-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates/ crates/
COPY apps/api/ apps/api/
COPY apps/worker/ apps/worker/
COPY apps/launcher/ apps/launcher/
COPY apps/runner/ apps/runner/
COPY vendor/ vendor/
# The touch keeps an older checkout from reusing newer artifacts, as in deploy/api/Dockerfile.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    find crates apps vendor -type f -exec touch {} + \
    && cargo build --locked -j 2 -p patina-api -p patina-worker --features patina-worker/eval-fixture \
      --bin patina-api --bin patina-worker \
    && install -D -m 0755 -t /out target/debug/patina-api target/debug/patina-worker

FROM debian:trixie-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
USER 10001:10001
