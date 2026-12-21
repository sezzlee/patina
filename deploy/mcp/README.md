# Manage Patina from an MCP client

Run the published `@sezzlee/openapi-mcp` bridge on the operator's computer with Node.js 22 or newer and npm. It reads `operator.json` and the matching `openapi.admin.json` from this checkout. Use the same release as the API. The client starts it over stdio. No MCP port or hosted sign-in service is needed.

## Choose the API

### Local development

Generate a separate key in a trusted shell and start the development stack from the repository root. The launcher passes the optional key only to the API.

```sh
export ADMIN_MCP_API_KEY="$(openssl rand -hex 32)"
pnpm dev &
```

To start the client with the same variable, launch it from the same shell, or inject the same key into both processes with a secret manager. Keep the panel's `ADMIN_API_KEY` out of the client environment. The checked-in configuration targets loopback port 3000.

### Production

Set a different `ADMIN_MCP_API_KEY` on the API service and redeploy it. Keep the admin API private. Use a host that can reach the private API and substitute its destination and SSH account below. Stop the local development API first.

```sh
ssh -NT -o ExitOnForwardFailure=yes -L 127.0.0.1:3000:PRIVATE_API:3000 USER@SSH_HOST
```

Keep the tunnel open. Start the client with the production MCP key only after forwarding succeeds. If port 3000 is busy, change the first port and `baseUrl` in a local copy of `operator.json` beside the original. Use separate client entries and keys for each environment. Close the client and tunnel when finished.

Both admin keys use 32–512 visible ASCII characters and must differ. To revoke access, remove or replace `ADMIN_MCP_API_KEY` and redeploy the API. Removing the local client entry alone leaves the credential valid.

## Configure one client

Replace the absolute path in the examples. Keep confirmation on for **every** `invoke_tool` call. Check the environment, operation name, target ID and arguments before approving. Reads and writes share this tool. Patina enforces the credential boundary on direct HTTP requests too. Confirmation happens in the client and anyone holding the key can call the allowed operations directly.

### Claude Code

Add this entry to the project's [`.mcp.json`](https://code.claude.com/docs/en/mcp). Set the variable in the environment that launches the client.

```json
{
  "mcpServers": {
    "patina": {
      "type": "stdio",
      "command": "npx",
      "args": ["-y", "@sezzlee/openapi-mcp@1.0.0"],
      "env": {
        "SEZZLEE_OPENAPI_CONFIG": "/absolute/path/to/patina/deploy/mcp/operator.json",
        "ADMIN_MCP_API_KEY": "${ADMIN_MCP_API_KEY}"
      }
    }
  }
}
```

For [Cursor](https://cursor.com/docs/context/mcp), use `.cursor/mcp.json`, omit `type` and use `${env:ADMIN_MCP_API_KEY}` for the variable reference.

### Codex

Add this server to [`~/.codex/config.toml`](https://developers.openai.com/codex/mcp/).

```toml
[mcp_servers.patina]
command = "npx"
args = ["-y", "@sezzlee/openapi-mcp@1.0.0"]
env_vars = ["ADMIN_MCP_API_KEY"]
default_tools_approval_mode = "prompt"

[mcp_servers.patina.env]
SEZZLEE_OPENAPI_CONFIG = "/absolute/path/to/patina/deploy/mcp/operator.json"
```

## Try it

Ask “Show the live board and explain why runs are waiting.” The bridge uses `search_tools` to find `get_live_board`, `load_tool` to inspect its schema and `invoke_tool` to read the snapshot. The published 1.0.0 CLI exposes these three tools. It has no `read_result`. If a response is too large, reduce the page size, filter by application or shorten the date range. Use a fresh snapshot to see changes. Streaming operations are excluded.

- Read across all applications. Inspect runs and failure codes, execution spans, capacity, costs, budgets, prices, fees, applications, catalog metadata, gateway policy, profiles and revisions, models, subscription status, skills and MCP servers.
- Publish full profile revisions, grant or revoke profile access, update application settings, limits and budgets, enable shared skills, select default skill versions, request subscription refreshes or provider key checks, and cancel or resume runs. Resuming a limit wait can increase the USD or model call limit, or retry a provider before reset. Use a fresh `Idempotency-Key` for each intended resume and reuse it for retries. Revoking profile access uses a dedicated POST action. Use `expectedRevision` and `expectedSettingsVersion` to guard against intervening edits. Read back the state after a conflict or interrupted write.
- Keep credentials and sign-in in the panel. Creating an application also issues a key. The bridge cannot create applications, manage keys, obtain login details, change gateways or MCP servers, write prices or fees, upload skills, fetch run content or use DELETE. The run list hides free-text errors and attention details. Gateway URLs, profile identity and custom adapter settings are withheld. Use the panel to revise profiles that rely on hidden settings, since publishing replaces the whole revision.

## Developer example

Register a separate server with `developer.json` and pass only `PATINA_APPLICATION_KEY` for an application. Set the fixed `Patina-Tenant` and `Patina-Actor` values consistently in all five scoped operations before use. These are local defaults enforced by the bridge. The application key retains its normal HTTP permissions.

Use an existing session for that tenant and actor. List profiles, submit a run with a fresh `Idempotency-Key`, look it up by that key after a lost response, read the run and its usage, or cancel it. The example omits tool gateway grants and per-run MCP credentials from submission. Submission can spend money. Run results are visible to this client. Keep credentials out of inputs and use a test application for experiments.

## Check the catalogs

From the repository root, run the same check as web CI. It uses dummy credentials and makes no API calls.

```sh
npm install --prefix deploy/mcp --no-save --package-lock=false --ignore-scripts @sezzlee/openapi-mcp@1.0.0
node deploy/mcp/check.mjs
```
