# syntax=docker/dockerfile:1
# Keep the Rust tag in step with rust-toolchain.toml.
FROM rust:1.98.1-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates/ crates/
COPY apps/api/ apps/api/
COPY apps/worker/ apps/worker/
COPY apps/launcher/ apps/launcher/
COPY apps/runner/ apps/runner/
COPY vendor/ vendor/
# Cargo compares modification times, and COPY keeps the ones from the checkout. Without the touch, an
# older checkout reuses artifacts that a newer commit left in the shared target cache.
RUN --mount=type=cache,id=patina-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=patina-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=patina-release,target=/src/target,sharing=locked \
    find crates apps vendor -type f -exec touch {} + \
    && cargo build --locked --release \
      -p patina-api -p patina-worker -p patina-store \
      --bin patina-api --bin patina-worker --bin patina-migrate --bin execution-readiness \
    && install -D -m 0755 -t /out \
      target/release/patina-api target/release/patina-worker target/release/patina-migrate \
      target/release/execution-readiness

FROM debian:trixie-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 patina \
    && useradd --uid 10001 --gid patina --no-create-home --shell /usr/sbin/nologin patina
ENTRYPOINT ["/usr/bin/tini", "--"]

FROM runtime AS api
COPY --from=build /out/patina-api /usr/local/bin/
COPY --from=build /out/patina-migrate /usr/local/bin/
COPY --from=build /out/execution-readiness /usr/local/bin/
ENV HOST=0.0.0.0 PORT=3000
USER patina
EXPOSE 3000
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["/bin/bash", "-ec", "exec 3<>/dev/tcp/127.0.0.1/${PORT:-3000}; printf 'GET /health/live HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n' >&3; read -r protocol status _ <&3; [[ \"$protocol\" == HTTP/* && \"$status\" == 200 ]]"]
CMD ["patina-api"]

FROM runtime AS worker
# The launcher group's ID matches deploy/executor-rust/install.sh.
RUN groupadd --gid 61200 patina-launcher \
    && usermod --append --groups patina-launcher patina
COPY --from=build /out/patina-worker /usr/local/bin/
USER patina
CMD ["patina-worker"]
