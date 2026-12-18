#!/usr/bin/env bash
# Runs the API (3000), worker and admin panel (3100) against a local database.
# Usage: deploy/dev/run.sh [all|api|worker|admin]
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
env_file=${PATINA_DEV_ENV:-$HOME/.config/patina/dev.env}
db=${PATINA_DEV_DATABASE:-patina_dev}
target=${1:-all}
command -v cargo >/dev/null || PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$PATH"

if [[ ! -f "$env_file" ]]; then
    mkdir -p "$(dirname "$env_file")"
    chmod 700 "$(dirname "$env_file")"
    tmp=$(mktemp -d)
    cp "$root/deploy/quickstart/setup.sh" "$tmp/"
    # macOS LibreSSL cannot generate X25519 keys.
    if [[ -x /opt/homebrew/opt/openssl/bin/openssl ]]; then
        PATH="/opt/homebrew/opt/openssl/bin:$PATH" "$tmp/setup.sh" >/dev/null
    else
        "$tmp/setup.sh" >/dev/null
    fi
    mv "$tmp/.env" "$env_file"
    chmod 600 "$env_file"
    rm -rf "$tmp"
    echo "Generated development keys in $env_file"
fi
# Sourced without export: each process gets only the settings it needs. The
# quickstart's OBJECT_STORE_* would make the API require MinIO, and
# ADMIN_PASSWORD would put the panel behind a login.
# shellcheck source=/dev/null
source "$env_file"

psql -X -h localhost -d "$db" -c 'SELECT 1' >/dev/null 2>&1 || createdb -h localhost "$db"

base=(env -i "PATH=$PATH" "HOME=$HOME" "TERM=${TERM:-dumb}"
    "DATABASE_URL=postgres://localhost:5432/$db"
    "GATEWAY_GRANT_KEY_HEX=$GATEWAY_GRANT_KEY_HEX"
    "MCP_OAUTH_KEY_ID=patina-1" "MCP_OAUTH_KEY_HEX=$MCP_OAUTH_KEY_HEX")

run_api() {
    "${base[@]}" NODE_ENV=development PORT=3000 \
        ${PATINA_PLUGIN_MARKETPLACE+"PATINA_PLUGIN_MARKETPLACE=$PATINA_PLUGIN_MARKETPLACE"} \
        ${ADMIN_MCP_API_KEY:+"ADMIN_MCP_API_KEY=$ADMIN_MCP_API_KEY"} \
        "ADMIN_API_KEY=$ADMIN_API_KEY" "ROUTER_PUBLIC_JWKS=$ROUTER_PUBLIC_JWKS" \
        "PROVIDER_KEYS_PUBLIC_KEY=$PROVIDER_KEYS_PUBLIC_KEY" \
        "$root/target/debug/patina-api"
}
run_worker() {
    "${base[@]}" "WORKER_SUBSCRIPTION_KEY=$WORKER_SUBSCRIPTION_KEY" \
        "WORKER_PROVIDER_KEYS_PRIVATE_KEY=$WORKER_PROVIDER_KEYS_PRIVATE_KEY" \
        ROUTER_SIGNING_ISSUER=http://127.0.0.1:3000 "ROUTER_SIGNING_KEY=$ROUTER_SIGNING_KEY" \
        ROUTER_SIGNING_KID=patina-1 \
        "ANTIGRAVITY_CLIENT_ID=${ANTIGRAVITY_CLIENT_ID:-}" \
        "ANTIGRAVITY_CLIENT_SECRET=${ANTIGRAVITY_CLIENT_SECRET:-}" \
        "$root/target/debug/patina-worker"
}
run_admin() {
    env -i "PATH=$PATH" "HOME=$HOME" "TERM=${TERM:-dumb}" NODE_ENV=development \
        PATINA_URL=http://127.0.0.1:3000 "ADMIN_API_KEY=$ADMIN_API_KEY" \
        pnpm --dir "$root" --filter @patina/admin dev
}
build() {
    CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2} cargo build --manifest-path "$root/Cargo.toml" --locked "$@"
}
prefix() {
    while IFS= read -r line; do printf '%-8s %s\n' "[$1]" "$line"; done
}

case "$target" in
    api) build -p patina-api && run_api ;;
    worker) build -p patina-worker && run_worker ;;
    admin) run_admin ;;
    all)
        build -p patina-api -p patina-worker
        trap 'trap - EXIT INT TERM; kill 0 2>/dev/null' EXIT INT TERM
        run_api > >(prefix api) 2>&1 &
        until curl -fs --max-time 1 -o /dev/null http://127.0.0.1:3000/health/live; do
            kill -0 $! 2>/dev/null || { echo "API failed to start" >&2; exit 1; }
            sleep 0.3
        done
        run_worker > >(prefix worker) 2>&1 &
        run_admin > >(prefix admin) 2>&1 &
        echo "Admin: http://localhost:3100  (Ctrl+C stops everything)"
        wait
        ;;
    *)
        echo "Usage: $0 [all|api|worker|admin]" >&2
        exit 2
        ;;
esac
