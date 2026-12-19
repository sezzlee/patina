# Patina configuration reference

`setup.sh` generates the 13 values listed in `.env.example`. Compose supplies the service addresses, key IDs and other fixed settings. The tables describe the binaries, not additional setup steps: **required** means needed to start, and a feature name means needed only for that feature. `patina-migrate apply` reads only `DATABASE_URL`.

`hex(N)` means fresh output from `openssl rand -hex N` for each distinct secret. Share a value only between the services indicated on its row. A key ID is 1–64 ASCII letters, digits, dots, underscores or hyphens; setup uses `patina-1`. Numeric settings are decimal. Defaults apply when omitted.

## Database, API and panel

| Service              | Variable                          | Required                 | Format and source                                                                                                                        |
| -------------------- | --------------------------------- | ------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| PostgreSQL           | `POSTGRES_PASSWORD`               | Quickstart               | `hex(32)`; Compose creates user and database `patina`.                                                                                   |
| API, worker, migrate | `DATABASE_URL`                    | Yes                      | `postgres://` or `postgresql://` connection URL. Compose inserts the generated password into `postgres://patina:…@postgres:5432/patina`. |
| API, worker          | `DATABASE_LISTEN`                 | No                       | `on` (default) or `off` for PostgreSQL notifications.                                                                                    |
| API, worker          | `DATABASE_LISTEN_URL`             | No                       | Nonempty direct PostgreSQL URL; defaults to `DATABASE_URL` if listening.                                                                 |
| API                  | `NODE_ENV`                        | No                       | `development` (default), `test` or `production` (Compose).                                                                               |
| API                  | `HOST`                            | No                       | Trimmed bind host, 1–255 UTF-16 units. Default `127.0.0.1`; image sets `0.0.0.0`.                                                        |
| API                  | `PORT`                            | No                       | 1–65535, default `3000`.                                                                                                                 |
| API                  | `PATINA_EXECUTION_POLICY_VERSION` | No                       | Leave unset. Only `root-ledger-v2` is accepted.                                                                                          |
| API                  | `PATINA_PLUGIN_MARKETPLACE`       | No                       | Public GitHub owner/repo or owner/repo@ref. Defaults to anthropics/claude-plugins-official. Empty disables the plugin catalog.           |
| API, panel           | `ADMIN_API_KEY`                   | Admin API; panel startup | Same 32–512 visible non-space ASCII characters, `hex(32)`. Not an application key.                                                       |
| Panel                | `PATINA_URL`                      | Yes                      | HTTP(S) API base; `http://api:3000` on the Compose network.                                                                              |
| Panel                | `NODE_ENV`                        | No                       | Image sets `production`. Only explicit `development` allows neither access mode.                                                         |
| Panel                | `ADMIN_PASSWORD`                  | Password mode            | At least 16 printable ASCII characters; `hex(16)`.                                                                                       |
| Panel                | `ADMIN_SESSION_SECRET`            | Password mode            | At least 32 bytes; `hex(32)` used as text. Rotate to invalidate sessions.                                                                |
| Panel                | `CF_ACCESS_TEAM_DOMAIN`           | Cloudflare mode          | HTTPS team origin from Cloudflare Access. Do not combine access modes.                                                                   |
| Panel                | `CF_ACCESS_AUD`                   | Cloudflare mode          | Application AUD tag from Cloudflare, 64 lowercase hex characters.                                                                        |

With `DATABASE_LISTEN=on`, workers wake on dispatch, cancellation and workflow changes. A five-second workflow sweep covers missed notifications and scheduled work such as retries. With `DATABASE_LISTEN=off`, workflows use the original one-second sweep. Dispatch keeps its jittered one-second fallback and API event streams keep a 500 ms fallback. Box capacity is published on lease changes and heartbeats even when listening is disabled.

Sources: [API environment](../../apps/api/src/environment.rs), [panel environment](../../apps/admin/src/server/environment.server.ts), [notifications](../../crates/store/src/notifications.rs), [migrator](../../crates/store/src/bin/patina-migrate.rs).

## Credentials and gateway

| Service     | Variable                           | Required                     | Format and source                                                                                                                          |
| ----------- | ---------------------------------- | ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| API         | `PROVIDER_OPENAI_BASE_URL`         | No                           | HTTP(S) OpenAI verification endpoint; default `https://api.openai.com/v1`.                                                                 |
| API         | `PROVIDER_KEYS_PUBLIC_KEY`         | Saving provider keys         | `id:base64` of X25519 SPKI DER public key.                                                                                                 |
| Worker      | `WORKER_PROVIDER_KEYS_PRIVATE_KEY` | Using saved provider keys    | Same `id:base64` format with matching X25519 PKCS#8 DER private key.                                                                       |
| Worker      | `WORKER_SUBSCRIPTION_KEY`          | Subscriptions                | `id:` followed by `hex(32)`.                                                                                                               |
| Worker      | `ANTIGRAVITY_CLIENT_ID`            | Antigravity sign-in          | OAuth client ID from the provider.                                                                                                         |
| Worker      | `ANTIGRAVITY_CLIENT_SECRET`        | Antigravity sign-in          | Corresponding OAuth client secret from the provider.                                                                                       |
| Worker      | `ANTIGRAVITY_PROJECT_ID`           | No                           | Provider project ID as a fallback.                                                                                                         |
| API, worker | `GATEWAY_GRANT_KEY_HEX`            | Gateway grants               | `hex(32)`.                                                                                                                                 |
| API, worker | `MCP_OAUTH_KEY_HEX`                | MCP OAuth                    | `hex(32)` for the current key.                                                                                                             |
| API, worker | `MCP_OAUTH_KEY_ID`                 | Current OAuth key            | 1–64 non-space printable ASCII characters; `patina-1`.                                                                                     |
| API, worker | `MCP_OAUTH_PREVIOUS_KEY_HEX`       | Rotation only                | Retain the previous 64 hex characters while migrating secrets.                                                                             |
| API, worker | `MCP_OAUTH_PREVIOUS_KEY_ID`        | Previous OAuth key           | Retain the previous key's ID in the same format.                                                                                           |
| API         | `ROUTER_PUBLIC_URL`                | MCP OAuth callbacks          | Public HTTPS origin without credentials, query or fragment. Omitted for loopback HTTP.                                                     |
| Worker      | `ROUTER_SIGNING_KEY`               | Signed gateway writes        | Ed25519 private seed, 32 bytes as 64 hex characters.                                                                                       |
| Worker      | `ROUTER_SIGNING_KID`               | Signed gateway writes        | Key ID matching the public JWK.                                                                                                            |
| Worker      | `ROUTER_SIGNING_ISSUER`            | Signed gateway writes        | Bare HTTP(S) origin; `http://localhost:3000` locally.                                                                                      |
| API         | `ROUTER_PUBLIC_JWKS`               | Publishing verification keys | JSON `keys` array of up to two distinct IDs. Each key has `kty: OKP`, `crv: Ed25519`, `kid` and `x` (32 public bytes, unpadded base64url). |

The worker assumes ChatGPT subscriptions support domain filters by default. Set `CODEX_SUPPORTS_WEB_SEARCH_DOMAIN_FILTERS=false` if your backend rejects them. The worker then skips native search for requests with a domain list. Unrestricted search remains available, and `web_fetch` still enforces the list in live mode.

[Setup](setup.sh) uses `openssl genpkey -algorithm X25519 -outform DER` and `openssl pkey -pubout -outform DER` to create the provider pair, then standard single-line base64. It generates a separate Ed25519 pair and takes the final 32 bytes of each OpenSSL DER encoding for the seed and public `x`. These keys protect credentials and sign calls; obtain the actual model provider key separately in the panel.

Sources: [provider keys](../../crates/providers/src/provider_key.rs), [subscriptions](../../apps/worker/src/subscription_auth.rs), [gateway](../../crates/store/src/gateway.rs), [OAuth](../../crates/store/src/gateway/oauth.rs), [callback URLs](../../apps/api/src/mcp_connections.rs), [signing](../../crates/tools/src/mcp/signing.rs), [JWKS](../../apps/api/src/jwks.rs).

## Session files

PostgreSQL stores session history. The [object store](../../crates/object-store/src/lib.rs) supports path-style S3, not a local directory. Omitting all four connection settings disables files; partial configuration fails.

RustFS stores files in the `rustfs-data` volume mounted at `/data`. The [non-root container](https://docs.rustfs.com/en/installation/container/docker#bind-mount-a-host-directory) needs no ownership changes for a named volume. Its console is disabled and its S3 port is private to Compose. RustFS and its clients share the generated credentials.

The [API probes the bucket at startup](../../apps/api/src/main.rs). Once RustFS is ready, the `bucket` job uses the AWS CLI to check `sessions` and create it if missing. The API and worker wait for that job and the database migrations to succeed.

| Service     | Variable                  | Required | Format and source                                                               |
| ----------- | ------------------------- | -------- | ------------------------------------------------------------------------------- |
| API, worker | `OBJECT_STORE_ENDPOINT`   | Files    | HTTP(S) S3 endpoint; `http://rustfs:9000`.                                      |
| API, worker | `OBJECT_STORE_BUCKET`     | Files    | 3–63 lowercase letters, digits, dots or hyphens, alphanumeric ends; `sessions`. |
| API, worker | `OBJECT_STORE_ACCESS_KEY` | Files    | 3–128 UTF-16 units; `hex(10)` for local RustFS.                                 |
| API, worker | `OBJECT_STORE_SECRET_KEY` | Files    | 8–256 UTF-16 units; `hex(32)` for local RustFS.                                 |
| API, worker | `OBJECT_STORE_REGION`     | No       | Trimmed region, 1–64 UTF-16 units; default `us-east-1`.                         |

## Worker limits

| Service | Variable                  | Required      | Format and source                                                                          |
| ------- | ------------------------- | ------------- | ------------------------------------------------------------------------------------------ |
| Worker  | `WORKER_CONCURRENCY`      | No            | 1–2147483647, default `4`.                                                                 |
| Worker  | `WORKER_LEASE_MS`         | No            | 500–600000, default `30000`.                                                               |
| Worker  | `WORKER_QUEUE_TIMEOUT_MS` | No            | 1000–86400000, default `600000`.                                                           |
| Worker  | `WORKER_HEARTBEAT_MS`     | No            | 1000–300000, default `15000`.                                                              |
| Worker  | `WORKER_DRAIN_MS`         | No            | 0–3600000, default `30000`.                                                                |
| Worker  | `WORKER_ABORT_GRACE_MS`   | No            | 100–600000, default `150000`.                                                              |
| Worker  | `WORKER_ADMISSION_MODE`   | No            | `fixed` (default) or `resource` on Linux. The next four settings apply only to `resource`. |
| Worker  | `WORKER_RUN_MEMORY_MIB`   | Resource mode | Positive unsigned 32-bit integer; measure peak memory per run.                             |
| Worker  | `WORKER_MIN_SLOTS`        | No            | 1 to `WORKER_CONCURRENCY`, default `1`; must fit the memory budget.                        |
| Worker  | `WORKER_MEMORY_TARGET`    | No            | Fraction greater than 0 and at most 1, default `0.75`.                                     |
| Worker  | `WORKER_CPU_TARGET`       | No            | Fraction greater than 0 and at most 1, default `0.80`.                                     |

Resource admission samples usage every second and ramps up at two-second intervals.

The container's stop timeout must exceed drain plus abort grace plus one lease. Compose allows four minutes for the default 210 seconds. See [worker startup](../../apps/worker/src/main.rs) and [resource admission](../../apps/worker/src/admission/mod.rs).

## Optional integrations omitted from Compose

| Service | Variable                               | Required    | Format and source                                                                                                  |
| ------- | -------------------------------------- | ----------- | ------------------------------------------------------------------------------------------------------------------ |
| Worker  | `WORKER_FIRECRAWL_MCP_URL`             | Web reading | Operator's HTTP(S) MCP endpoint without userinfo or fragment.                                                      |
| Worker  | `WORKER_FIRECRAWL_MCP_TOKEN`           | No          | Non-space printable ASCII bearer token from the MCP operator.                                                      |
| Worker  | `WORKER_FIRECRAWL_MCP_MAX_CONCURRENCY` | No          | Positive integer (`usize`), default `4`.                                                                           |
| Worker  | `WORKER_FIRECRAWL_MCP_TIMEOUT_SECONDS` | No          | Positive unsigned 64-bit integer, default `60`.                                                                    |
| Worker  | `WORKER_LAUNCHER_SOCKET`               | Boxes       | Absolute path to the Linux launcher's Unix socket.                                                                 |
| Worker  | `WORKER_LAUNCHER_TOKEN_FILE`           | Boxes       | Absolute path to a regular file with the launcher's shared 32–256 non-space printable ASCII token, e.g. `hex(32)`. |
| Worker  | `WORKER_LAUNCHER_TEMPLATE_DIGEST`      | Boxes       | Launcher template digest, `sha256:` and 64 lowercase hex characters.                                               |
| Worker  | `WORKER_LAUNCHER_CPU_MILLIS`           | Boxes       | Positive multiple of 1000 from the host CPU allocation.                                                            |
| Worker  | `WORKER_LAUNCHER_MEMORY_MIB`           | Boxes       | Integer at least 512 from the host memory allocation.                                                              |

Leave all five launcher settings unset together. [Launcher configuration](../../apps/worker/src/launcher/capacity.rs#L115) returns `Ok(None)` and [startup](../../apps/worker/src/main.rs#L184) passes that option to the worker. It [reports no box capacity](../../apps/worker/src/worker.rs#L374) but [still dispatches and processes ordinary runs](../../apps/worker/src/worker.rs#L242). The [queue](../../crates/store/src/execution/fair_dispatch.rs#L60) admits runs that [do not require a box](../../crates/store/src/box_capacity.rs#L11): `rustBoxRequired` is not true or the run explicitly disables native tools. Leave **Kutu zorunlu** off for this installation.

See [Firecrawl settings](../../apps/worker/src/gateway/platform.rs), [Firecrawl deployment](../firecrawl/README.md) and [Linux launcher deployment](../executor-rust/README.md).

## Upgrade to the shared execution ledger

Use the release's `execution-readiness` binary with a read-only `DATABASE_URL` on schema 0150. From a source checkout, run `cargo run --locked -p patina-api --bin execution-readiness`. It prints JSON and exits with status 1 if the fleet or any application is blocked. After upgrade, operators can also use `GET /admin/v1/execution-readiness`.

1. Keep compatible workers online. Every live registration, including draining workers, needs execution and maintenance support for both ledger policies and format 2. Retire incompatible registrations and remove any legacy `PATINA_EXECUTION_POLICY_VERSION` setting.
2. Resolve every blocker on the old deployment. Configure `rootDefaults` with the application settings API. Set credit for funded tenants and all three service fields for tenants without an allocation. Check the model allowlists, model tiers, credentials and allowed workflow targets on caller profiles. Run the check again after changes.
3. Pause new submissions and configuration changes. Start the new API with its normal store migrator. Migration 0151 repeats the checks and switches all applications in one transaction. On a blocker it leaves schema 0150 and the application policies intact. Fix the reported cause and retry. Replace all older API instances before reopening admissions so plain runs also use format 2.
4. Existing work drains on its original policy and format. Keep compatible workers until it finishes. Future changes to application root limits affect only newly admitted roots. There is no application opt-out.

New applications start with 1,000 tenant credits, 1,000,000 service units at input/output rates of 1 and 2, one hour of execution, seven days each of elapsed time and human wait, depth 3, parallelism 16, and 1,000 model attempts and turns each. Application settings also control children (1,000), descendants (1,000), workflow calls (16), invocations (1,000), invocation attempts (1,000), tasks (64) and messages (256). The migration preserves existing funding and limits.
