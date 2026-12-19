#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
tmp=$(mktemp -d)
pids=()
cleanup() {
    if (( ${#pids[@]} )); then
        for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
        for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
    fi
    [[ -n "${PATINA_EVAL_KEEP_LOGS:-}" ]] || rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM HUP
export CARGO_BUILD_JOBS=2

# Use fresh quickstart keys without reading or overwriting an operator's .env.
cp "$root/deploy/quickstart/setup.sh" "$tmp/"
if [[ -x /opt/homebrew/opt/openssl/bin/openssl ]]; then
    PATH="/opt/homebrew/opt/openssl/bin:$PATH"
fi
"$tmp/setup.sh" >/dev/null
# shellcheck source=/dev/null
source "$tmp/.env"
db=${PATINA_EVAL_DATABASE:-patina_eval}
psql -X -h localhost -p 5432 -d "$db" -c 'SELECT 1' >/dev/null 2>&1 || createdb -h localhost -p 5432 "$db"
api=http://127.0.0.1:18080
fixture=http://127.0.0.1:18081
runtime=(env -i "PATH=$PATH" "HOME=$HOME" "CARGO_BUILD_JOBS=2"
    "CARGO_HOME=${CARGO_HOME:-$HOME/.cargo}" "CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$root/target}"
    "OBJECT_STORE_ENDPOINT=$fixture" "OBJECT_STORE_BUCKET=eval-files"
    "OBJECT_STORE_ACCESS_KEY=eval" "OBJECT_STORE_SECRET_KEY=synthetic"
    "DATABASE_URL=postgres://localhost:5432/$db" "GATEWAY_GRANT_KEY_HEX=$GATEWAY_GRANT_KEY_HEX"
    "MCP_OAUTH_KEY_ID=patina-1" "MCP_OAUTH_KEY_HEX=$MCP_OAUTH_KEY_HEX")
wait_for() {
    local pid=$1
    shift
    local deadline=$((SECONDS + 900))
    until "$@"; do
        if ! kill -0 "$pid" 2>/dev/null || (( SECONDS >= deadline )); then
            echo "Evaluation service failed to start" >&2
            tail -n 10 "$tmp/"*.log >&2 || true
            exit 1
        fi
        sleep 0.2
    done
}
# Prebuilt pairs also let operators test the exact binaries named in a manifest.
if [[ -n "${PATINA_EVAL_BIN_DIR:-}" ]]; then
    api_cmd=("$PATINA_EVAL_BIN_DIR/patina-api")
    worker_cmd=("$PATINA_EVAL_BIN_DIR/patina-worker")
else
    build=(cargo run --manifest-path "$root/Cargo.toml" --locked -p)
    api_cmd=("${build[@]}" patina-api)
    worker_cmd=("${build[@]}" patina-worker --features eval-fixture)
fi
HOST=127.0.0.1 PORT=18081 node "$root/deploy/test-gateway/provider.mjs" >"$tmp/fixture.log" &
pids+=("$!")
wait_for "$!" grep -q 'Scripted provider listening' "$tmp/fixture.log"
"${runtime[@]}" "PORT=18080" "ADMIN_API_KEY=$ADMIN_API_KEY" "ROUTER_PUBLIC_JWKS=$ROUTER_PUBLIC_JWKS" \
    "PROVIDER_KEYS_PUBLIC_KEY=$PROVIDER_KEYS_PUBLIC_KEY" "PROVIDER_OPENAI_BASE_URL=$fixture/v1" \
    "${api_cmd[@]}" >"$tmp/api.log" &
pids+=("$!")
wait_for "$!" grep -q 'API listening' "$tmp/api.log"
wait_for "$!" curl -fs --max-time 2 -o /dev/null "$api/health/live"
"${runtime[@]}" "ROUTER_SIGNING_ISSUER=$api" "ROUTER_SIGNING_KEY=$ROUTER_SIGNING_KEY" "ROUTER_SIGNING_KID=patina-1" \
    "WORKER_PROVIDER_KEYS_PRIVATE_KEY=$WORKER_PROVIDER_KEYS_PRIVATE_KEY" "WORKER_EVAL_FIXTURE_HOST=$fixture" \
    "${worker_cmd[@]}" >"$tmp/worker.log" 2>&1 &
pids+=("$!")
wait_for "$!" grep -q 'API-key provider calls go to a fixture host' "$tmp/worker.log"
cd "$root/apps/evals"
export PATINA_EVAL_DATABASE="$db" PATINA_EVAL_WORKER_LOG="$tmp/worker.log" ADMIN_API_KEY
# Keep Inspect's user-local state inside this deployment.
if (( $# )); then
    uv run --locked env HOME="$tmp" python -m patina_eval "$@"
else
    uv run --locked env HOME="$tmp" pytest -q
fi
