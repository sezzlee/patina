#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")"

if [ -e .env ] || [ -L .env ]; then
  echo 'Refusing to overwrite deploy/quickstart/.env.' >&2
  exit 1
fi

tmp=$(mktemp -d .env.XXXXXXXX)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM

openssl genpkey -algorithm X25519 -outform DER -out "$tmp/provider.der"
openssl pkey -inform DER -in "$tmp/provider.der" -pubout -outform DER -out "$tmp/provider.pub"
provider_private=$(openssl base64 -A -in "$tmp/provider.der")
provider_public=$(openssl base64 -A -in "$tmp/provider.pub")

openssl genpkey -algorithm ED25519 -outform DER -out "$tmp/signing.der"
openssl pkey -inform DER -in "$tmp/signing.der" -pubout -outform DER -out "$tmp/signing.pub"
tail -c 32 "$tmp/signing.der" > "$tmp/seed"
tail -c 32 "$tmp/signing.pub" > "$tmp/public"
seed=$(od -An -v -tx1 "$tmp/seed" | tr -d ' \n')
public=$(openssl base64 -A -in "$tmp/public" | tr '+/' '-_' | tr -d '=')
[ "${#seed}" -eq 64 ] && [ "${#public}" -eq 43 ] || exit 1

password=$(openssl rand -hex 16)
{
  for name in POSTGRES_PASSWORD ADMIN_API_KEY ADMIN_SESSION_SECRET OBJECT_STORE_SECRET_KEY GATEWAY_GRANT_KEY_HEX MCP_OAUTH_KEY_HEX; do
    value=$(openssl rand -hex 32)
    printf '%s=%s\n' "$name" "$value"
  done
  access=$(openssl rand -hex 10)
  subscription=$(openssl rand -hex 32)
  printf 'ADMIN_PASSWORD=%s\n' "$password"
  printf 'OBJECT_STORE_ACCESS_KEY=%s\n' "$access"
  printf 'PROVIDER_KEYS_PUBLIC_KEY=patina-1:%s\n' "$provider_public"
  printf 'WORKER_PROVIDER_KEYS_PRIVATE_KEY=patina-1:%s\n' "$provider_private"
  printf 'WORKER_SUBSCRIPTION_KEY=patina-1:%s\n' "$subscription"
  printf 'ROUTER_SIGNING_KEY=%s\n' "$seed"
  cat <<EOF
ROUTER_PUBLIC_JWKS='{"keys":[{"kty":"OKP","crv":"Ed25519","kid":"patina-1","x":"$public"}]}'
EOF
} > "$tmp/env"
ln "$tmp/env" .env
printf 'Admin: http://localhost:3100\nAdmin password: %s\n' "$password"
