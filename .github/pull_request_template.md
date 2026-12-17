## Summary

<!-- What changes and why. Link the issue: Closes #123 -->

## Breaking changes

<!-- Changes to /v1 requests, responses, events or error codes, and to configuration. Write "None" if there are none. -->

## Checklist

<!-- Tick what applies; delete lines that do not. See "Done means end to end" in AGENTS.md. -->

- [ ] Tests cover the change (`just test -p <crate>` or the narrowest filter)
- [ ] Rust contract types updated
- [ ] `openapi.json` / `openapi.admin.json` regenerated, then `pnpm generate:openapi` and `pnpm check:openapi`
- [ ] SDK methods added for new `/v1` operations
- [ ] Operator-visible settings exposed in the admin panel
- [ ] `apps/docs` pages updated for `/v1` endpoints, events and error codes
- [ ] Evaluation tasks added or updated for agent behavior changes
- [ ] For removals, no references left behind
- [ ] `just check` and `pnpm format` run

## How it was verified

<!-- Commands run and what they showed. -->
