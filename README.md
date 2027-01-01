# Patina

**Run AI agents for all your apps on your own servers.**

Patina is an open-source agent runtime written in Rust. Your applications start runs over one HTTP API; Patina runs the agent loop with your provider keys, gives it tools in a sandbox, asks a person before sensitive actions, and streams events back. Every application keeps its own keys, tools, budget and data on shared servers.

[![Watch Patina in 50 seconds](apps/docs/public/film/patina-en.jpg)](apps/docs/public/film/patina-en.mp4)

Patina is built by [Sezzlee](https://sezzlee.app), which runs its own agents on it.

[Documentation](https://patina.sezzlee.app/docs) · [Install](https://patina.sezzlee.app/docs/self-hosting/install) · [API reference](https://patina.sezzlee.app/docs/reference/api)

## What a run can do

- **Use a sandbox.** Bash, Read, Write, Edit, Grep and Glob run inside a Docker sandbox. The agent loop stays in the worker, so the sandbox has no route to any model provider and nothing in it can spend your keys.
- **Ask before it acts.** Mark a tool as sensitive and the run pauses until a person approves or denies the call.
- **Use your tools.** Connect MCP servers per application, expose your own API through the application's tool gateway, and give runs provider web search and page reading.
- **Remember.** A session keeps its conversation, files and skills between runs.
- **Survive a crash.** A run's progress is kept in PostgreSQL. If a worker dies, another one resumes from the last committed step; a tool call with an unknown outcome is held for you, never replayed.
- **Run workflows and sub-agents.** Define a workflow once and run it from your app or hand it to an agent as a tool. Steps fan out, branch and call other workflows or sub-agents, within the parent's permissions and budget.

Models come from OpenAI, Anthropic, Gemini or [your own OpenAI-compatible server](https://patina.sezzlee.app/docs/self-hosting/openai-compatible) with your own API keys.

## Quickstart

You need Docker with Compose v2 and OpenSSL 3.

```sh
git clone https://github.com/sezzlee/patina
cd patina/deploy/quickstart
./setup.sh
docker compose up -d --build --wait
```

`setup.sh` generates every key and prints the admin password once. The panel opens on `http://localhost:3100` and the API on `http://localhost:3000`. The [install guide](https://patina.sezzlee.app/docs/self-hosting/install) walks through the first provider, application and run; [`deploy/quickstart`](deploy/quickstart) holds the same steps and every setting.

This setup has no sandboxed shell or file tools. Those need the launcher on a Linux host with [Docker Sandboxes](https://docs.docker.com/ai/sandboxes/).

## How it fits together

```text
 your apps ── /v1 ──▶ API ──▶ PostgreSQL ◀── worker ──▶ model providers
                       │      queue, runs,     │  agent loop,
 operators ── panel ───┘      sessions,        │  provider keys
                              events           ▼
                                          launcher ──▶ sandbox (runner)
                                                       shell and files,
                                                       no model route
```

- **API** (`apps/api`) accepts runs from applications on `/v1` and serves the admin panel on `/admin/v1`.
- **Worker** (`apps/worker`) claims runs fairly across applications, runs the agent loop, calls models and dispatches tools.
- **Launcher** (`apps/launcher`) creates sandboxes on a Linux host; the **runner** (`apps/runner`) runs inside each one and executes what the worker sends.
- **Admin panel** (`apps/admin`) is a TanStack Start app for operators.
- **PostgreSQL** holds the queue, runs, sessions and events. There is no Redis or separate queue service.

## Repository layout

| Path               | Holds                                                      |
| ------------------ | ---------------------------------------------------------- |
| `apps/api`         | HTTP API                                                   |
| `apps/worker`      | Queue consumer and agent loop                              |
| `apps/launcher`    | Sandbox lifecycle on the host                              |
| `apps/runner`      | Executes tool operations inside a sandbox                  |
| `apps/admin`       | Admin panel                                                |
| `apps/docs`        | Documentation site                                         |
| `crates/providers` | Model providers and authentication                         |
| `crates/tools`     | Built-in tools, MCP and skills                             |
| `crates/runtime`   | Run state machine and fair queue, without I/O              |
| `crates/store`     | PostgreSQL access and migrations                           |
| `crates/execution` | Worker-to-runner protocol                                  |
| `crates/contracts` | Wire types used to export OpenAPI                          |
| `packages/`        | TypeScript contracts and client generated from the OpenAPI |
| `deploy/`          | Quickstart, images and host units                          |

## Development

Rust is pinned in `rust-toolchain.toml`; Node and pnpm in `.nvmrc` and `package.json`. Database tests run against a real PostgreSQL 18; set `TEST_DATABASE_URL` and the test keys listed in `.github/workflows/ci.yml`.

```sh
just check          # cargo fmt --check and clippy
just test           # cargo nextest on the workspace
pnpm install
pnpm build          # admin panel, docs site and TypeScript packages
pnpm lint
pnpm typecheck
```

Read [AGENTS.md](AGENTS.md) before contributing; it records the invariants each subsystem must keep.

## Subscription sign-in

`crates/providers` can sign in with a ChatGPT, Claude or Antigravity subscription instead of an API key. These adapters are unofficial: they are not affiliated with or endorsed by OpenAI, Anthropic or Google, and they rely on client ids and request shapes that are not public contracts and may stop working at any time.

Each provider's terms decide whether a subscription may be used this way. Some forbid using consumer subscriptions outside their own apps and have suspended accounts that did. Read those terms before connecting a subscription. You use these adapters at your own risk and are responsible for complying with them. For production, use API keys.

## License

Patina is licensed under Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE). The provider adapters retain their own licenses.
