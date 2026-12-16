# Patina on one machine

Use Linux or macOS with Docker, Compose v2 (with `--wait`), and OpenSSL 3 or newer on `PATH`. The first build compiles Rust and the panel. From the repository root:

```sh
cd deploy/quickstart
./setup.sh
docker compose up -d --build --wait
```

Save the printed password. Setup creates a private `.env` and refuses to overwrite it. Back it up securely with the PostgreSQL and RustFS volumes: replacing the encryption keys makes existing credentials unreadable. Only the API and panel listen on the host, both on loopback. See the [configuration reference](CONFIGURATION.md) for defaults and optional features.

## Send a first run

1. Open [the panel](http://localhost:3100) and sign in with the printed password.
2. Under **Model providers → Add connection → API key**, choose a provider such as OpenAI, name the connection, paste the provider key and select **Verify and save**. Verification contacts the provider; runs can incur charges.
3. Under **Applications → Create application**, create `demo`. Copy the first application key when shown. Use this key below, not the provider key or admin password.
4. Under **Run profiles → New run profile**, enter ID `hello` and a display name, select your connection and an available model, leave **Allow tools** and **Require a sandbox** off, then select **Publish profile**.
5. Open **Applications → demo → Profile access** and enable `hello`. New profiles are not granted automatically.

Set `APP_KEY` in your shell to the application key. Create a session, then submit a run with the same tenant and actor (requires `curl` and `jq`):

```sh
api() {
  curl -fsS -H "Authorization: Bearer $APP_KEY" \
    -H 'Patina-Tenant: demo' -H 'Patina-Actor: me' \
    -H 'Content-Type: application/json' "$@"
}
session=$(api http://localhost:3000/v1/sessions -d '{"agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":"hello","revision":1}}}}' | jq -er .id) &&
  api "http://localhost:3000/v1/sessions/$session/runs?wait=60" \
    -H "Idempotency-Key: hello-$session" \
    -d '{"input":{"kind":"text","text":"Say hello in one sentence."}}'
```

Check **Run history** for the result if the run is still queued or running after 60 seconds.

## Scope and access

PostgreSQL holds history; RustFS holds session files. There is no launcher or sandboxed shell/file tooling. Production boxes require the [Linux launcher](../executor-rust/README.md). [Firecrawl web reading](../firecrawl/) is not included. MCP OAuth callbacks need a public HTTPS `ROUTER_PUBLIC_URL`, not this local HTTP address.

The panel signs a 12-hour, HTTP-only, same-site strict cookie. Use HTTPS for remote access. A TLS proxy must overwrite `X-Forwarded-Proto` and prevent direct access: the panel trusts `https` there to set `Secure`. Five failed logins in 60 seconds block that client address for 60 seconds. The counter resets on restart and clients sharing a proxy address may share the limit. To use Cloudflare Access instead, replace both password variables on `admin` with `CF_ACCESS_TEAM_DOMAIN` and `CF_ACCESS_AUD`.
