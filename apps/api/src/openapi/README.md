# Consumer OpenAPI export

Run from the repository root to regenerate `openapi.json`. The in-repo TypeScript contracts and client under `packages/` use this checked-in schema.

```sh
cargo run --quiet --locked -p patina-api --features openapi --bin export-openapi | pnpm exec prettier --stdin-filepath openapi.json > openapi.json.tmp && mv openapi.json.tmp openapi.json
cargo nextest run --locked -p patina-api --features openapi --lib -E 'test(openapi_)'
```

The exporter needs only the Rust types and operation definitions. It uses no
database or credentials. The output goes through Prettier like the rest of the repository. The tests compare the
checked-in document with the export as JSON and check
method/path parity against the Axum route registrations. Axum's implicit HEAD
support for GET is outside the operation inventory.

## Admin export

Generate `openapi.admin.json` separately for the panel in `apps/admin`. The admin document describes operator authority across applications and includes its own bearer scheme. It groups operations by admin domain.

```sh
cargo run --quiet --locked -p patina-api --features openapi --bin export-openapi -- --admin | pnpm exec prettier --stdin-filepath openapi.admin.json > openapi.admin.json.tmp && mv openapi.admin.json.tmp openapi.admin.json
```

The same `test(openapi_)` filter checks the admin snapshot, route inventory,
authority, and request and response shapes.

Each SSE response describes the transport as `text/event-stream`. Its
`x-sse-data-schema` points to the JSON data component. The UI protocol ends
with the literal `[DONE]`. SDK framing and reconnection remain in the client
facade. Rust also enforces rules that the schema leaves to the server, including
UTF-16 text limits, file-path normalization, decoded image limits, policy
combinations, and limits on serialized JSON.

## Legacy routes outside the inventory

These routes existed in the retired TypeScript service. The production Rust `/v1` router and its generated SDK omit them. Keep this inventory until each route has been ported or explicitly retired.

| Legacy route family                                | Operations                                                                                                                                          |
| -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `/v1/profiles/qualified`                           | GET                                                                                                                                                 |
| `/v1/sessions/selection`                           | POST                                                                                                                                                |
| `/v1/runs/{runId}/approvals/{approvalId}`          | POST                                                                                                                                                |
| `/v1/runs/{runId}/gateway-grant`                   | GET, POST                                                                                                                                           |
| `/v1/works`                                        | POST, POST `/reconcile`, GET and DELETE `/{id}`, POST `/{id}/directives`, POST `/{id}/raise-cap`, POST `/{id}/cancel`, GET `/{id}/deletion-receipt` |
| `/v1/workspaces/{tenantId}/works/deletion-receipt` | GET                                                                                                                                                 |

## Hey API fixture checks

Pin `@hey-api/openapi-ts` 0.99.0 and enable the TypeScript, Zod 4, and fetch
plugins. Generate twice and typecheck the output. Check that the Zod resolver
emits strict objects for closed requests and accepts extra keys on open
responses and events. Exercise `AllocationPolicy` bounds, required nullable
`SessionFile.runId`, optional non-null `SubmitRunRequest.limits`, the named
`RunEvent` discriminator branches, and binary upload and download transport.
Keep the SSE and UI-framing fixtures in the client facade.
