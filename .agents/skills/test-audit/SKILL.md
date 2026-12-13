---
name: test-audit
description: "Writing, changing, reviewing or pruning tests in Patina: reject duplicate or implementation-coupled proof, keep wire, storage and security contracts, remove test-only production seams."
---

# Test Audit

- Write tests that would catch a real regression in this service; never chase
  test counts, in either direction.
- Pruning a whole crate or subsystem: read [CAMPAIGN.md](CAMPAIGN.md) first.
- Auditing existing tests: read [references/audit.md](references/audit.md).

## Authoring gate

Before adding or changing a test, answer:

1. Which observable behavior, invariant or independent contract does it
   protect? Name it in the test name.
2. Which credible regression makes it fail?
3. Can an existing test already catch that defect? If a helper test still
   passes with its caller broken, test through the caller. Extend the existing
   table or fixture rather than adding a near copy.
4. Does it need an export, `#[cfg(test)]` item, `test-support` feature item,
   flag or constructor parameter that no production caller uses? Move the proof
   to the real boundary instead.

- A regression test must fail before the fix for the intended reason and pass
  after it. Say so in the handover when that baseline was not observed.
- A behavior-preserving refactor should not break the test.
- When briefing another agent, give each requested test its contract and its
  regression. A list of test names is not a test plan.

## Where proof belongs

- Store behavior: through the `crates/store` function against real PostgreSQL
  (`TEST_DATABASE_URL`). Never mock the store or assert SQL text.
- Provider formats and adapters: feed recorded provider bytes (request and
  SSE) through the real format code or the crate's test server. Never call a
  real provider.
- Agent loop: through the worker `Fixture` and a scripted provider, asserting
  what the run persists or emits, not which internal functions ran.
- HTTP API: through `apps/api/tests` against the router, asserting status,
  error code and body.
- Wire types: serde round trips of the JSON shape consumers see, the OpenAPI
  export, and the fixtures sealed by the retired TypeScript service.

## Junk patterns

Reject in new tests:

- Self-comparisons, expected values the subject generated, and hand-copied
  inventories such as a price or model table asserted against itself.
- Asserting call shape or internal steps instead of outcomes, except the bytes
  sent to an external provider, which are a protocol contract.
- Scripted providers or fixtures that supply the very value the test then
  asserts, so the code under test never produces it.
- Fixtures that fabricate what the owner should produce: a claim, lease,
  fence, permit, history commit or event the store never wrote.
- Timing guesses: wall-clock sleeps, or several round trips inside a short
  lease or cooldown. Control time through the fixture's parameters or renew
  the lease explicitly.
- Negative tests that pass on an unrelated guard or an unreachable rejection,
  and names that promise behavior the inputs and assertions never exercise.

Full list: [audit checklist](references/audit.md#junk-patterns).

## Retention bar

Keep tests that guard an independent contract, even when they are slow or
static:

- The `/v1` contract committed in `openapi.json`, the admin API, OpenAPI exports
  and the generated TypeScript packages.
- Migrations and the schema baseline.
- Application scope: another application's resource is `not_found`.
- Queue, lease, fence, outbox, provider permits and fair dispatch ordering.
- Box isolation, network address checks, credential sealing and log redaction.
- `session_history` replay, including provider-opaque blocks, and every patch
  in `vendor/PATCHES.md`.
- Subscription request shapes, which are the only guard for non-public
  contracts.

A failing test may be a product bug: reproduce it and fix the owner; never
delete a test because it fails. A flaky test is a defect too: find the race or
timing assumption before changing assertions.

## Proof and validation

- This machine is memory-constrained: never run the whole workspace suite
  without the user's yes. Run the narrowest proof:
  `just test -p <crate> -E 'test(<name>)'`, or for the vendored crate
  `cargo test --manifest-path vendor/oi-kit-provider-types/Cargo.toml -- <filter>`.
- Run `just check` after test edits; it catches helpers and imports a deletion
  orphaned.
- A database test failing on a migration checksum or version mismatch is a
  stale test database, not a test to change.
- Repeat a fixed flaky test several times before calling it fixed.
- Report what each test protects, what was removed and what proof remains,
  production versus test lines changed, and what was not run.
- Commit, push or merge only with the user's authority.
