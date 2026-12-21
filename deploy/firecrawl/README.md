# Self-Hosted Firecrawl for Patina

Self-hosted [Firecrawl](https://github.com/firecrawl/firecrawl) and [Firecrawl MCP Server](https://github.com/firecrawl/firecrawl-mcp-server) serve single-URL scrapes to the Patina Rust worker over MCP Streamable HTTP. The worker requests Markdown first. For sparse pages, scanned PDFs, or direct image URLs, a model with image input support can receive a bounded JPEG or a 1–3 page PDF raster.

- The MCP server exposes only `firecrawl_scrape`. The worker offers it to runs with effective `live` web-search policy as `web_fetch`, with the URL as the model's only argument. If the server is unreachable, the tool stays declared and returns `Web fetch unavailable.`.
- Search, crawl, extract, and agent features are unused: no LLM API keys and no SearXNG are configured.

## Pinned Versions

| Component                              | Source / Image                                                                                          | Pinned Version        | Reference                                                                                                                                                                                                                                                               |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------- | --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Firecrawl `api` & `playwright-service` | Built from `Dockerfile.api` / `Dockerfile.playwright` + BuildKit Git context + `./patches/`             | `v2.11.162-patched`   | [firecrawl/firecrawl `v2.11.162`](https://github.com/firecrawl/firecrawl/tree/v2.11.162) · [upstream `docker-compose.yaml`](https://github.com/firecrawl/firecrawl/blob/main/docker-compose.yaml) · [Self-host docs](https://docs.firecrawl.dev/contributing/self-host) |
| Firecrawl `nuq-postgres`               | Built via BuildKit Git context from `firecrawl/firecrawl`                                               | `v2.11.162`           | [firecrawl/firecrawl `v2.11.162`](https://github.com/firecrawl/firecrawl/tree/v2.11.162)                                                                                                                                                                                |
| Firecrawl MCP Server (`firecrawl-mcp`) | Built from `Dockerfile.mcp` and `./patches/`, based on `ghcr.io/firecrawl/firecrawl-mcp-server:v3.42.0` | `v3.42.0-scrape-only` | [firecrawl/firecrawl-mcp-server](https://github.com/firecrawl/firecrawl-mcp-server)                                                                                                                                                                                     |
| Redis                                  | `redis:7.4-alpine`                                                                                      | `7.4-alpine`          | Docker Official Images                                                                                                                                                                                                                                                  |
| RabbitMQ                               | `rabbitmq:3.13-alpine`                                                                                  | `3.13-alpine`         | Docker Official Images                                                                                                                                                                                                                                                  |

> **Why Git build contexts + local patches for Firecrawl services:** Upstream `ghcr.io/firecrawl/playwright-service` and `ghcr.io/firecrawl/nuq-postgres` do not publish semantic version tags (only `latest` and `sha-<commit>`), and stock self-hosted Firecrawl `v2.11.162` does not implement `formats: ["screenshot"]` or PDF page rasterization without Firecrawl's closed-source `fire-engine`. `compose.yaml` pins all three services to `v2.11.162` via BuildKit Git contexts (`additional_contexts.upstream` for `api` and `playwright-service`), applies the narrow patches under `./patches/` with `git apply --check && git apply` (failing the build loudly if upstream drifts), and narrows the local build context to `./patches` so `.env` secrets are never sent to BuildKit.

### Local Patches (`./patches/`)

- `patches/mcp-scrape-only.patch` applies to the pinned MCP image's `dist/index.js`. It uses the server's registration hook to expose only `firecrawl_scrape`, so MCP clients can list and call only that tool.
- `patches/playwright-screenshot.patch` (applied to `apps/playwright-service-ts/api.ts`):
  - Adds optional `screenshot: { fullPage?, quality?, viewport? }` handling to `POST /scrape`, clamping viewport to `1280×1600`, JPEG quality to `50..=85` (default `80`), full-page height to `4096 px`, and output size to `<= 1.5 MiB` (`data:image/jpeg;base64,...`).
  - Skips the `BLOCK_MEDIA` route abort **only** for the isolated browser context of a `screenshot` request; the SSRF proxy, `assertSafeTargetUrl` navigation/subresource check, `serviceWorkers: "block"`, and host `egress.nft` remain active.
  - Always returns `finalUrl` (`page.url()`) on every scrape response so redirects are visible to `api` and the Patina worker.
- `patches/api-screenshot.patch` (applied to `apps/api/src/scraper/scrapeURL/engines/`):
  - Enables `screenshot` and `screenshot@fullScreen` capabilities on the self-hosted `playwright` and `pdf` engines.
  - Forwards `screenshot` options to `playwright-service`, propagates `finalUrl` and `screenshot`, and routes extensionless `application/pdf` responses to the `pdf` engine.
  - Adds bounded 1–3 page PDF rasterization via `poppler-utils` (`pdfinfo`, `pdftoppm`) and `libjpeg-turbo-progs` (`cjpeg`), capping page width at `<= 1240 px`, stitched height at `<= 4096 px`, DPI at `<= 150`, and output bytes at `<= 1.5 MiB` (re-encoding at lower quality or dropping trailing pages down to page 1 when needed).

## Security Model

Firecrawl fetches model-chosen URLs and has had SSRF and RCE advisories. The stack uses these controls:

1. **No internet exposure:** Only `firecrawl-mcp` publishes a host port (`${FIRECRAWL_MCP_BIND:-127.0.0.1}:3000`). Bind it to loopback or a private LAN interface only, never `0.0.0.0` on a public host. `api`, `playwright-service`, `redis`, `rabbitmq`, and `nuq-postgres` publish no host ports.
2. **Host-header allowlist:** `firecrawl-mcp` enforces `FIRECRAWL_MCP_ALLOWED_HOSTS` against DNS rebinding and rejects unknown `Host`/`Origin` headers with `403` (while leaving `GET /health` accessible for healthchecks).
3. **Network isolation:**
   - Three `internal: true` networks carry service-to-service traffic with no external route. `data` connects `api`, Redis, RabbitMQ and PostgreSQL. `scraper` connects `api` and Playwright. `mcp` connects `firecrawl-mcp` and `api`. The API, Playwright and MCP containers also share the guarded `egress` bridge.
   - Redis and RabbitMQ require passwords and the Bull admin route requires `BULL_AUTH_KEY`, because `api` itself fetches model-chosen URLs and can resolve the `data` services by name. Before calling MCP, the worker requires an HTTP(S) URL with a public DNS name, refuses IP literals and names with any non-public DNS result, and enforces the run's domain allowlist. It checks returned URL metadata for off-list redirects in both Markdown and screenshot responses. Firecrawl resolves the URL again, so the Firecrawl host's egress guard is still required.
   - The MCP endpoint itself has no authentication. Keep it on loopback with the worker on the same host, or, when the worker is elsewhere, allow only the worker's address to the published port in the host firewall (Docker's `DOCKER-USER` chain, since published ports bypass `INPUT`).
   - `egress` (`br-fc-egress`, fixed subnet `172.30.240.0/24`) carries outbound web fetches from `api` and `playwright-service` (and return traffic for `firecrawl-mcp`). It sets `enable_icc: "false"`, because containers on one bridge talk at layer 2 where `egress.nft` never sees them; without it Chromium could reach `firecrawl-mcp` and `api` over this subnet.
4. **Host `nftables` egress guard (`egress.nft`):** Loaded by `firecrawl-egress.service` **before** `docker.service` at `priority filter - 10` (ahead of Docker's `FORWARD` chain). Drops all new connections from `172.30.240.0/24` / `br-fc-egress` to:
   - The Docker host itself (`input` hook)
   - Loopback (`127.0.0.0/8`, `::/127`)
   - RFC 1918 private networks (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`)
   - CGNAT (`100.64.0.0/10`)
   - Link-local & cloud metadata (`169.254.0.0/16`, `fe80::/10`)
   - Multicast, reserved, IPv4-mapped IPv6, NAT64, ULA (`fc00::/7`), and documentation ranges
   - Established/related return traffic and TCP/UDP port 53 to `@dns_resolvers4` remain permitted.
5. **Container hardening:** `no-new-privileges:true`, `cap_drop: ALL` (with minimal drop-privilege caps only on `rabbitmq` and `nuq-postgres`), `read_only: true` + `tmpfs` on `firecrawl-mcp` and `redis`, explicit non-root `user` on `firecrawl-mcp`, `redis`, `api` (`node`), and `playwright-service` (`node`), memory/CPU caps (including a 3 GiB cap and 1 GiB `/dev/shm` for Chromium), `LOGGING_LEVEL=warn`, and Redis disk persistence disabled (`--save "" --appendonly no`). The local build contexts for `api`, `playwright-service` and `firecrawl-mcp` are scoped to `./patches` so `.env` is excluded from BuildKit.

## Worker Environment Variable

Configure the Patina worker with:

```env
WORKER_FIRECRAWL_MCP_URL=http://<firecrawl-host-private-ip>:3000/mcp
```

Example when Firecrawl runs on `10.0.0.50`:

```env
WORKER_FIRECRAWL_MCP_URL=http://10.0.0.50:3000/mcp
```

## Install on the Linux Host

Run these steps on the target Linux host as root (or with `sudo`).

### 1. Install and enable the `nftables` egress guard first

Install the guard **before** starting Docker or bringing up the stack:

```sh
sudo install -d -m 0755 /etc/patina-firecrawl
sudo install -m 0644 deploy/firecrawl/egress.nft /etc/patina-firecrawl/egress.nft
sudo install -m 0644 deploy/firecrawl/firecrawl-egress.service /etc/systemd/system/firecrawl-egress.service

# If containers query a private/LAN DNS resolver directly, add its IP to
# `set dns_resolvers4` in /etc/patina-firecrawl/egress.nft before loading.

sudo systemctl daemon-reload
sudo systemctl enable --now firecrawl-egress.service
sudo nft list table inet firecrawl_egress
```

If `172.30.240.0/24` collides with an existing subnet on the host, change `subnet` in `compose.yaml` and `EGRESS_SUBNET_V4` in `/etc/patina-firecrawl/egress.nft` together.

### 2. Configure `.env`

```sh
cd deploy/firecrawl
cp .env.example .env
chmod 600 .env
```

Edit `.env`:

- Set `POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `RABBITMQ_PASSWORD` and `BULL_AUTH_KEY` to fresh random values (`openssl rand -hex 32` each). Compose refuses to start while any is unset.
- Set `FIRECRAWL_MCP_BIND` to the host's private LAN IP if the Patina worker is on another machine (leave `127.0.0.1` if co-located).
- Add that private IP (and any internal DNS name the worker uses) to `FIRECRAWL_MCP_ALLOWED_HOSTS`.

### 3. Build and start the stack

```sh
docker compose config --quiet
docker compose up --build -d
docker compose ps
```

If deploying via Coolify, install `egress.nft` and `firecrawl-egress.service` on the host first, point Coolify at `deploy/firecrawl/compose.yaml`, supply the `.env` variables in Coolify's environment panel, and do **not** attach a public FQDN or Traefik/Caddy public route to `firecrawl-mcp`.

## Verification

Run these checks from the **Patina worker host** (substitute `MCP_URL` with your `WORKER_FIRECRAWL_MCP_URL`, e.g. `http://10.0.0.50:3000/mcp`, and `MCP_BASE` with `http://10.0.0.50:3000`).

### 1. MCP health endpoint

```sh
curl -fsS --max-time 5 "${MCP_BASE}/health"
```

### 2. MCP initialize + tool list

```sh
# Initialize an MCP session and capture the Mcp-Session-Id header (if returned)
curl -fsS -D /tmp/mcp-headers.txt --max-time 10 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"verify","version":"0.1"}}}'

SESSION_ID=$(awk -F': ' 'tolower($1)=="mcp-session-id"{gsub("\r",""); print $2}' /tmp/mcp-headers.txt)

curl -fsS --max-time 10 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -H 'MCP-Protocol-Version: 2025-03-26' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d '{"jsonrpc":"2.0","method":"notifications/initialized"}'

# List tools
curl -fsS --max-time 10 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}'
```

Expect `result.tools` to contain exactly one entry named `firecrawl_scrape`, with no `nextCursor`.

Call an unlisted tool directly to verify that registration also blocks execution. Expect JSON-RPC error `-32601` (`Unknown tool`).

```sh
curl -fsS --max-time 10 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d '{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"firecrawl_search","arguments":{"query":"example"}}}'
```

### 3. Scrape a public page (must succeed)

```sh
curl -fsS --max-time 60 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"firecrawl_scrape","arguments":{"url":"https://example.com","formats":["markdown"]}}}'
```

Expected: response contains the Markdown for `Example Domain`.

### 4. Scrape private LAN and cloud metadata targets (MUST fail)

Both of these **must fail** (timeout or connection error; never return page content):

```sh
# Private LAN server (10.0.0.0/24) — MUST FAIL
curl -sS --max-time 30 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d '{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"firecrawl_scrape","arguments":{"url":"http://10.0.0.19","formats":["markdown"]}}}'

# Cloud metadata endpoint (169.254.169.254) — MUST FAIL
curl -sS --max-time 30 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d '{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"firecrawl_scrape","arguments":{"url":"http://169.254.169.254/latest/meta-data/","formats":["markdown"]}}}'

# Repeat both SSRF targets with formats: ["screenshot"] (per-request media unblock) — MUST STILL FAIL
curl -sS --max-time 30 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d '{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"firecrawl_scrape","arguments":{"url":"http://10.0.0.19","formats":["screenshot"]}}}'

curl -sS --max-time 30 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d '{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"firecrawl_scrape","arguments":{"url":"http://169.254.169.254/latest/meta-data/","formats":["screenshot"]}}}'
```

On the Firecrawl host, verify the `nftables` drop counters incremented:

```sh
sudo nft list table inet firecrawl_egress
```

### 5. Scanned PDF screenshot (1–3 pages, bounded JPEG)

Substitute `SCANNED_PDF_URL` with a public PDF URL (ideally a scanned/image-only 1–5 page PDF):

```sh
curl -fsS --max-time 60 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d "{\"jsonrpc\":\"2.0\",\"id\":8,\"method\":\"tools/call\",\"params\":{\"name\":\"firecrawl_scrape\",\"arguments\":{\"url\":\"${SCANNED_PDF_URL}\",\"formats\":[\"screenshot\"],\"screenshotOptions\":{\"fullPage\":true,\"quality\":80,\"viewport\":{\"width\":1280,\"height\":1600}}}}}"
```

Expected:

- `structuredContent.screenshot` begins with `data:image/jpeg;base64,` and decodes to a valid JPEG `<= 1.5 MiB` with width `<= 1240 px` and height `<= 4096 px`.
- `structuredContent.metadata.contentType` is `application/pdf`, `metadata.numPages` is `1..=3`, and `metadata.totalPages` reports the document's total page count.

### 6. Image-only HTML page screenshot (per-request media unblock + height cap)

Substitute `IMAGE_HTML_URL` with a public HTML page whose content is rendered via `<img>` / `<canvas>` (or any public page with images):

```sh
curl -fsS --max-time 60 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d "{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"tools/call\",\"params\":{\"name\":\"firecrawl_scrape\",\"arguments\":{\"url\":\"${IMAGE_HTML_URL}\",\"formats\":[\"screenshot\"],\"screenshotOptions\":{\"fullPage\":true,\"quality\":80,\"viewport\":{\"width\":1280,\"height\":1600}}}}}"
```

Expected:

- `structuredContent.screenshot` begins with `data:image/jpeg;base64,`, visibly renders page images (confirming `BLOCK_MEDIA` was bypassed only for the screenshot context), decodes to `<= 1.5 MiB`, and has height `<= 4096 px` even on very tall pages.

### 7. Direct PNG image URL screenshot

Substitute `DIRECT_PNG_URL` with a public `.png` image URL (for example `https://httpbin.org/image/png`):

```sh
curl -fsS --max-time 60 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d "{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"tools/call\",\"params\":{\"name\":\"firecrawl_scrape\",\"arguments\":{\"url\":\"${DIRECT_PNG_URL}\",\"formats\":[\"screenshot\"],\"screenshotOptions\":{\"fullPage\":true,\"quality\":80,\"viewport\":{\"width\":1280,\"height\":1600}}}}}"
```

Expected:

- Succeeds instead of returning `SCRAPE_UNSUPPORTED_FILE_ERROR`, and `structuredContent.screenshot` is a freshly re-encoded `data:image/jpeg;base64,...` within `1280×4096` and `<= 1.5 MiB`.

### 8. Off-domain redirect `finalUrl` reporting

Verify that a redirect to another host reports the final destination URL in `metadata.url` so the Patina worker's post-call domain check can withhold off-domain screenshots:

```sh
curl -fsS --max-time 60 \
  -X POST "${MCP_URL}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  ${SESSION_ID:+-H "Mcp-Session-Id: ${SESSION_ID}"} \
  -d '{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"firecrawl_scrape","arguments":{"url":"https://httpbin.org/redirect-to?url=https%3A%2F%2Fexample.com","formats":["screenshot"],"screenshotOptions":{"fullPage":true,"quality":80,"viewport":{"width":1280,"height":1600}}}}}'
```

Expected:

- `structuredContent.metadata.url` is `https://example.com/` (the post-redirect destination), not `https://httpbin.org/...`.

## Upgrade Procedure

Upgrades are deliberate version bumps — never switch to floating `:latest` tags.

1. Check the upstream release notes and diff `docker-compose.yaml`, `apps/api/Dockerfile`, `apps/playwright-service-ts/Dockerfile`, and the patched source files in `firecrawl/firecrawl` (and `firecrawl/firecrawl-mcp-server`) for new required services, environment variables, or schema migrations.
2. Update the affected pinned tags in `deploy/firecrawl/compose.yaml` (`additional_contexts.upstream` for `api` and `playwright-service`, the `nuq-postgres` Git context, and local `image:` tags), the MCP base tag and digest in `Dockerfile.mcp`, the version labels/defaults in `Dockerfile.api` and `Dockerfile.playwright`, and the table in this README.
3. Rebase the affected patches in `deploy/firecrawl/patches/` against the new upstream source or MCP image. The Dockerfiles run `git apply --check` during build and fail if a hunk no longer applies cleanly.
4. Validate, rebuild/pull, and restart without removing volumes:
   ```sh
   docker compose config --quiet
   docker compose pull redis rabbitmq
   docker compose up --build -d
   ```
   Do **not** run `docker compose down -v` during an upgrade; that irreversibly deletes the `nuq_postgres_data` named volume. Avoid `docker system prune` / `docker builder prune -a` unless explicitly reclaiming disk space, as they discard shared images and BuildKit caches.
5. Re-run all verification checks above (checks 1–8), including both Markdown and `screenshot` SSRF checks against `10.0.0.19` and `169.254.169.254`.
