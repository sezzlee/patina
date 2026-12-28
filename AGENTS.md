# Repository instructions

## What this is

Patina is an AI execution service that accepts runs from applications, queues them fairly, runs an agent for each (in a sandbox when it has a shell), and exposes status, events and results over one protocol. Applications share the infrastructure while their data, provider credentials, tool permissions and budgets stay separate. This standalone repository contains the Rust service, its admin panel, and its TypeScript SDKs.

The TanStack Start admin panel lives in `apps/admin` and reaches the service only through the admin HTTP API. See `apps/admin/AGENTS.md` for its conventions. This repository generates the published TypeScript packages `@sezzlee/patina-contracts` and `@sezzlee/patina-client` from `openapi.json` and the panel's admin bindings from `openapi.admin.json`. Until the Sezzlee migration there are no external consumers, so a feature may break `/v1` when needed. Call out the break in the PR description and include the regenerated `openapi.json`, packages and admin bindings in that PR. The committed `openapi.json` is the contract the code must match.

The ordered work list and the design docs (`docs/README.md`, `docs/HARNESS.md` and the other `docs/` files named below) are internal: they are written in Turkish and kept in a separate private repository, not here. The public site in `apps/docs` is English first.

Development happens in this repository, so every pushed branch, commit message and pull request description is public at once. Keep internal addresses, host paths, credentials and the internal docs out of them.

## Decisions

- Patina enforces boundaries, shows resource signals to the model and makes process structure optional (`docs/HARNESS.md`). Model-visible text contains no boosters (IMPORTANT, MUST, CRITICAL), prescribed methods or verification rituals. Warnings state facts. A limit the model cannot see is a defect.
- All admissions use `root-ledger-v2` and ledger format 2. Persist the policy on runs and workflows for historical reads and rolling deployments. Migration 0181 requires older work to drain before cutover. Workers advertise execution and maintenance support for this policy and format. Keep provider credit exhaustion separate from application and execution USD limits.
- The agent loop is ours. Provider differences are handled in `providers`; no third-party agent (Codex, Goose, OpenCode) runs the loop.
- The queue lives in PostgreSQL (`FOR UPDATE SKIP LOCKED`). No Redis, BullMQ or pg-boss: the queue only carries a run id, so the outbox, lease and fence stay in PostgreSQL either way, and a second stateful service would add nothing.
- Model calls go through Goose's published provider crates, `oi-kit-provider-types` and `oi-kit-providers`, so that provider changes arrive by upgrading them. They are alpha and break between releases, so both are pinned exactly (`=`) in the workspace `Cargo.toml` and upgraded together on purpose, never by `cargo update`. `oi-kit-providers` is used as published; `oi-kit-provider-types` is a patched copy in `vendor/` (through `[patch.crates-io]`) because its formatters drop fields that history replay needs. We patch it ourselves and never wait on upstream: every change is additive, listed in `vendor/PATCHES.md`, and reapplied to the new copy on each upgrade. Local inference stays off. The published `oi-kit-provider-types` calls `Utc::now` without enabling chrono's `clock` feature, so `providers` depends on chrono with it; drop that once upstream fixes it.
- The ChatGPT subscription is not in those crates, so `providers/src/chatgpt` adapts Goose's `chatgpt_codex.rs`. It holds no state: sign-in is OpenAI's device-code flow (an operator opens a link and enters a code; nothing listens on the server), and tokens are a value the caller stores and refreshes. A provider refuses an expired access token instead of refreshing it, so the caller, which serialises refreshes per account because the refresh token may rotate, decides when to refresh and saves the result. It depends on OpenAI's Codex client id and the ChatGPT backend's request shape, neither of which is a public contract.
- The Antigravity and Claude subscriptions are not in those crates either: `providers/src/antigravity` adapts pi-antigravity and `providers/src/claude` adapts opencode-anthropic-auth (both MIT; each keeps the upstream `LICENSE` and a `NOTICE`). Both sign in with an authorization code and PKCE: the operator opens the link, signs in, and pastes the callback address (Antigravity) or the shown code (Claude) into the panel, so nothing listens on the server. Tokens are stored and refreshed by the caller exactly as for ChatGPT. Both depend on a client id and request shape taken from those projects, which are not public contracts.
- Code taken from Goose (Apache-2.0) keeps its license header, and each file notes the upstream path and commit it came from. Goose's `LICENSE` is kept beside the copied code and its notices in a `NOTICE` file.
- Linux is the only production target; macOS only has to build for development.
- This repository owns the PostgreSQL schema. Migration `0001` is the baseline schema; make every schema change with Rust migrations. Migration `0016` drops `pgboss`.

- A migration must leave the running API and worker working until they are replaced: add before removing (expand, deploy, then contract in a later migration), and never rename or drop a column the previous release reads. Migrations run in one transaction, so an index on a large table (`run`, `run_event`, `gateway_operation`) is built `CONCURRENTLY` in a migration of its own (`-- no-transaction`) and swapped in briefly, and `ADD CONSTRAINT ... NOT VALID` is validated separately. Migrations `0025` and `0027` predate this rule and are already applied, so they stay as they are.

- The agent loop runs in the worker, never in a box. The worker calls the model and sends sandbox tool operations to the box's runner, which only executes them and returns the results. A box has no route to any model provider, so nothing in it can spend the operator's key or ask a provider to fetch, search or connect on its behalf. Do not give a box a model route, even a filtered one.
- Capacity is three independent limits, none tied to one server's size. A worker admits runs by its own resources (`WORKER_ADMISSION_MODE=resource`: cgroup v2 memory and CPU against targets, ramped, `WORKER_CONCURRENCY` as the hard maximum; `fixed` is the default) and publishes the slots it can take on its registration, so fair dispatch counts each worker's own room and one loaded worker never shrinks another's. Provider limits are shared in PostgreSQL: each API key and subscription has a limit scope (optionally also a shared one) with a concurrency ceiling and a cooldown; a run holds a permit per scope under its fence, which ends with the run or its lease. A full or cooling credential's runs are left out before fair ranking, so they wait in the queue without taking another's turn. A 429 (`Retry-After` in either form) or an exhausted subscription window writes a cooldown every worker sees; a running run waits within its deadline. The launcher enforces per-host slot, CPU and memory caps. Workers exclude unavailable box capacity before fair ranking and prepare a box before claiming a run that needs one. RPM/TPM token buckets are deferred until measured need.
- Boxes start cold by default. `LAUNCHER_SBX_WARM_SLOTS` defaults to zero and enables a warm pool when set to a positive value within the host's slot cap. Named hosts and package sources stay off until network enforcement is qualified with a worker on the Linux host. The launcher checks that approved hosts resolve to public addresses before allowing them, and the host nftables guard rejects connections from the Rust sbx user to host-local and blocked address ranges when sbx connects. Preparation failures before claim leave the run queued until the third counted failure, when it becomes `failed`. After claim, box loss produces a failure that can be superseded by cancellation. A possibly started mutation with an unknown outcome puts the run in `needs_attention` so it cannot be replayed automatically.
- The worker talks to the runner over one authenticated duplex channel per lease (`execution`): length-prefixed, versioned frames, one operation at a time, stdout and stderr kept apart and capped with explicit truncation, and a cancel that is never queued behind output. A connection that drops after an operation was sent reports an unknown outcome.
- A session's conversation lives in PostgreSQL (`session_history`, migration `0004`) for as long as the session, independent of run and event retention. A run commits its answer or, on cancellation, failure or expiry, its completed steps with paired tool results and an agent-only ending note. A wait stages the turn until termination or resume. The terminal transaction checks the fence and matches retries by digest. A lost fence or no completed steps adds nothing. Messages are stored whole, provider-opaque blocks (encrypted reasoning, thinking and thought signatures) included, and replayed unchanged to the same provider and model; a turn from another provider or model is replayed without them. Where oi-kit drops a field replay needs, it is patched here, not requested upstream.
- Credential brokers such as cred-ninja (OAuth delegation with vaulted refresh tokens and per-operation grants) can be used when an agent acts on an end user's third-party accounts. They are not the answer for model keys, which never leave the worker.
- Web search is the provider's own (Anthropic `web_search_20250305`, OpenAI `web_search`, Gemini `googleSearch`), on by default: a run without `tools.webSearch` gets `live`, `{"mode":"off"}` turns it off, and the application's `maxWebSearch` caps both (migration `0030` moved applications to `live`). Search blocks and citations are stored with the turn and replayed only to the same provider and model. A domain list is never silently dropped: where a provider cannot filter by domain (Gemini, Antigravity, and the ChatGPT subscription if `CODEX_SUPPORTS_WEB_SEARCH_DOMAIN_FILTERS` is turned off), native search is skipped for that run. Searches on API keys are priced into `cost_usd`; on subscriptions they are free. The ChatGPT subscription's acceptance of `filters.allowed_domains` has not been tried live.
- Reading a page the model found goes through the operator's Firecrawl stack (`deploy/firecrawl`) via `WORKER_FIRECRAWL_MCP_URL`. Runs with effective `live` web-search policy see one tool, `web_fetch` (outside the `mcp_` namespace, so no application server can collide with it), and the model chooses only the URL. The stack's MCP server exposes only `firecrawl_scrape`. The worker refuses IP literals, internal names, names that resolve to non-public addresses and off-list domains before the call, and withholds responses whose URL metadata reports an off-list redirect. It asks for Markdown first and, on supported models, can retry sparse pages, scanned PDFs and direct image URLs as bounded images. Firecrawl's fetches use a bridge guarded by `deploy/firecrawl/egress.nft` against private and host destinations. If Firecrawl is unavailable, the fixed `web_fetch` definition stays in the catalog and calls return an unavailable result.

## Layout

A virtual Cargo workspace with crates named `patina-<dir>`. The Node workspace holds the panel and published packages.

`apps/` holds what runs and `crates/` holds the libraries, with `apps/api` and `apps/worker` as the service entry points.

| Path                  | Kind     | Holds                                                                                    |
| --------------------- | -------- | ---------------------------------------------------------------------------------------- |
| `crates/contracts`    | lib      | Rust wire types used to export OpenAPI                                                   |
| `crates/providers`    | lib      | Provider authentication and model calls (on oi-kit)                                      |
| `crates/runtime`      | lib      | Run state machine and fair queue, pure and without I/O                                   |
| `crates/store`        | lib      | PostgreSQL access and migrations                                                         |
| `crates/object-store` | lib      | Object storage for session files                                                         |
| `crates/tools`        | lib      | Agent tools                                                                              |
| `crates/execution`    | lib      | Worker↔runner protocol, codec and worker-side client                                     |
| `apps/api`            | bin      | HTTP API (`/v1` for applications, `/admin/v1` for the panel)                             |
| `apps/worker`         | bin      | Queue consumer and agent loop                                                            |
| `apps/launcher`       | bin      | Makes and removes sandboxes                                                              |
| `apps/runner`         | bin      | Runs inside a box and executes worker operations                                         |
| `apps/admin`          | app      | TanStack Start admin panel                                                               |
| `apps/docs`           | app      | Public documentation site (TanStack Start + Fumadocs), pages in `apps/docs/content/docs` |
| `apps/film`           | app      | Product film (Remotion)                                                                  |
| `packages/`           | packages | Generated TypeScript contracts and client                                                |

Dependency direction: `contracts` ← `runtime`, `providers`, `tools` ← `store` ← binaries; `execution` depends on no other crate here, and `store` uses it to derive session box names the launcher also derives. Libraries never depend on binaries.

## Structure

Each file is named for one responsibility that fits in a sentence. Code that changes together stays together. Files are never split into numbered parts.

New modules use `foo.rs` with children in `foo/` instead of `foo/mod.rs`. Unit tests go in `foo/tests.rs` or `foo/tests/`. Helpers stay next to their only consumer. Helpers used by more than one crate's tests live in `patina_store::test_support`. Tests use the same entry point as production. Remove a test only when you can name another test that catches the same regression.

Keep moves separate from behaviour or signature changes. Breaking up a long function takes its own PR.

`just check` and the `web` workflow reject tracked Rust and TypeScript files (`.rs`, `.ts`, `.tsx`) over 1000 lines unless the first line reads `// file-length-exemption: <reason>`. They skip `vendor/` and the generated paths listed in `scripts/check-file-length.py`. The check also rejects the exemption at 1000 lines or fewer. The limit signals when to review the file's structure. It sets no target size.

## Commands

```sh
just check                  # Rust and TypeScript file lengths, checker tests, cargo fmt --check and clippy -D warnings
just test                   # cargo nextest run --workspace
just test -p patina-runtime          # one crate
just test -E 'test(fair_queue)'         # by test name
pnpm dev                    # API :3000, worker and panel :3100 on the patina_dev database
```

`pnpm dev` (`deploy/dev/run.sh`) generates development keys once into `~/.config/patina/dev.env`. Antigravity sign-in also needs `ANTIGRAVITY_CLIENT_ID` and `ANTIGRAVITY_CLIENT_SECRET` added to that file.

Run PostgreSQL tests in `patina-store`, `patina-api` and `patina-worker` with nextest and a role with `CREATEDB`. Set `TEST_DATABASE_URL` to a separate base database for each worktree or concurrent nextest run (`createdb -h localhost patina_<branch>`). When a branch's work is merged or abandoned, its base database and the databases the helper derived from it (`<base>_pt_...`) are dropped. The helper rejects plain `cargo test` because it runs multiple tests in one process.

Use `patina_store::test_database::url().await?` for every pool and listener. The helper caches a migrated template per base database and migration digest. Each test gets a fresh copy in its nextest slot. All fixtures in the test share that copy. Migration tests can use `empty_url()` to start with an empty database. Only tests that share resources outside their databases are serialized in `.config/nextest.toml`.

Export the test-only keys from the `env` block of `.github/workflows/ci.yml` (`GATEWAY_GRANT_KEY_HEX`, `MCP_OAUTH_KEY_*`, `ROUTER_PUBLIC_URL`, `ROUTER_SIGNING_*`). Without the signing key, gateway write tests reject the call before approval.

Investigate failures that only appear under concurrency before rerunning them.

Tests never call a real provider. To try a credential by hand, `cargo run -p patina-providers --example smoke` sends one prompt (its header shows how); `chatgpt-login` signs in with the device code and writes the tokens to a file that `*-tokens.json` keeps out of git.

The toolchain is pinned in `rust-toolchain.toml`. In `.github/workflows/ci.yml`, the `check` job runs `just check` and three `test` shards split the workspace tests. The box tests run once, as root, on shard 1.

On `main`, `check` and test shard 2 save Rust caches twice a week and when Rust dependencies, the toolchain or `ci.yml` change. Pull requests only restore caches, and OpenAPI shares the workspace test cache.

## Conventions

- Lints are set once in the workspace `Cargo.toml` (clippy `all` denied, `pedantic` warned, `unsafe_code` forbidden). Silence a lint with `#[expect(...)]` and a reason, never `#[allow(...)]`.
- No `unwrap()` or `expect()` outside tests. Libraries return typed errors (`thiserror`); binaries may use `anyhow` at the top.
- A store function that can fail for a domain reason returns an enum of outcomes, and the API maps it to a contract error code.
- Every query that reads or changes an application's data filters by application id; another application's resource is `not_found`.
- Logs never contain credentials, connection strings, prompts or tool payloads.
- Run Prettier before every commit: `pnpm format` (CI's `web` job runs `pnpm format:check`) plus `pnpm exec prettier --write` on changed Markdown outside its paths, such as `AGENTS.md`. Delegated implementers often skip it, so whoever lands their work runs it and then reruns the gates.

## Tests

Read `.agents/skills/test-audit/SKILL.md` before adding, changing or removing a test. When another agent will do that work, its brief requires reading the file first.

For each new or changed test, the PR names the regression it catches. A regression test is run without the fix and seen to fail for the intended reason. If that was not observed, the PR says so.

Report test runs with the command and its result line, and list what was not run. "Tests pass" without them does not count as verification.

## Evaluation

Evaluations live in `apps/evals`. Python and Inspect AI drive Patina through `/v1`. A change to model-visible text, tools, limits or the loop becomes a default only after a recorded A/B comparison.

Any boundary violation rejects a change. Judge quality and cost separately and report trade-offs for the owner to decide. Report tokens by credential type, including subscriptions, and USD only for metered keys.

Run the deterministic suite with `just eval-scripted`.

Pull requests run deterministic evaluations only. Run paid evaluations when a harness default changes, when a model, provider or oi-kit version changes and before a release that touches the loop. The owner approves each run's estimated cost in advance.

## Done means end to end

A change that adds, changes or removes behaviour an application or operator can see is done only when the same PR includes every applicable item:

- [ ] Add or update evaluation tasks for changes to agent behaviour.
- [ ] Update the Rust contract types.
- [ ] Regenerate `openapi.json` with `cargo run --locked --quiet -p patina-api --features openapi --bin export-openapi` and `openapi.admin.json` with the same command plus `-- --admin`. Pipe each through `pnpm exec prettier --stdin-filepath <snapshot>` as in `.github/workflows/openapi.yml`.
- [ ] Regenerate the TypeScript packages and admin bindings with `pnpm generate:openapi` and verify with `pnpm check:openapi` as in `.github/workflows/web.yml`.
- [ ] Add SDK methods for new `/v1` operations.
- [ ] Expose operator-visible settings in the admin panel.
- [ ] Update the internal design doc and work-list row (in the private docs repository, not in this PR).
- [ ] Document `/v1` endpoints, events and error codes in `apps/docs/content/docs` once the relevant site section exists.
- [ ] For removals, grep the repository for the endpoint, type and event names and leave no references behind.

## Skills

Third-party skills are not ours to redistribute, so they are not committed: `skills-lock.json` pins them, `npx skills install` puts them under `.agents/skills`, and git ignores them. Install or update them with that command and commit the updated lock file; never edit an installed copy by hand. Load each skill that matches the work before writing code, and name the skills you used in the handover. Where a skill conflicts with this file, this file wins.

We maintain `test-audit`, `prompt-cache-guard`, `eval-authoring` and `eval-comparison`; none has an upstream package, so none is in `skills-lock.json`. `test-audit` is committed here in `.agents/skills/test-audit`; the other three are kept with the internal docs and linked into `.agents/skills` by maintainers. Edit them in place. The Claude Code link for `test-audit` is committed too; link the others with `ln -s ../../.agents/skills/<name> .claude/skills/<name>`.

| Skill                                                                                          | Load when                                                    |
| ---------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| `rust-best-practices`, `coding-guidelines`, `rust-router`                                      | Any Rust code                                                |
| `prompt-cache-guard`                                                                           | Code that builds model requests                              |
| `test-audit`                                                                                   | Writing, changing, reviewing or pruning tests                |
| `eval-authoring`                                                                               | Tasks, datasets, graders and runners in `apps/evals`         |
| `eval-comparison`                                                                              | A/A or A/B runs, paid-run estimates, harness default changes |
| `m01-ownership` … `m15-anti-pattern`                                                           | The topic each names: ownership, errors, concurrency, …      |
| `domain-web`, `domain-cloud-native`                                                            | The API, the worker, deployment                              |
| `unsafe-checker`                                                                               | Any `unsafe` (forbidden by default; needs a decision first)  |
| `postgresql-best-practices`, `postgresql-code-review`, `postgresql-optimization`               | Schema, migrations, queue queries                            |
| `docker-sandboxes-lifecycle`, `-network-credentials`, `-kits`, `docker-destructive-guardrails` | Boxes: launcher, broker, runner                              |
| `docker-build-strategies`, `docker-docs`                                                       | Images and checking current Docker behaviour                 |
| `remotion-best-practices` and the other `remotion-*` skills                                    | The product film in `apps/film`                              |

The PostgreSQL skills show `BIGSERIAL`, `uuid-ossp` and Azure-specific guidance; ids here are UUIDv7 and none of the Azure parts apply.
