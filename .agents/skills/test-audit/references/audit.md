# Audit workflow

- Use after the [authoring gate](../SKILL.md#authoring-gate).
- Whole-crate or subsystem pruning: also follow [CAMPAIGN.md](../CAMPAIGN.md).

## Junk patterns

Reject new matches unless the [retention bar](#retention-bar) names an
independent contract. Audit existing matches:

- Assertion-free probes, self-comparisons, identity copies, expected values the
  subject generated.
- Copied inventories: enum lists, catalogs, price tables, route lists or
  exports asserted against a hand-written copy.
- Private predicate or call-shape tests that duplicate a boundary test, and
  repeated per-provider replays of one shared helper. A predicate table is fine
  when one boundary test proves the caller uses the predicate.
- Test-only seams: `#[cfg(test)]` constructors and methods, `test-support`
  feature items, flags or `const` switches threaded through production code so
  a test can flip them, production paths only tests call.
- Scripted providers, fake MCP servers or fake runners that implement the
  behavior being asserted, or pretend two different APIs match.
- Fixtures that fabricate store-owned state (claims, leases, fences, permits,
  events, history) instead of producing it through the store, and persistence
  asserted against a path the store never writes.
- Capability or advertised-catalog flags asserted instead of the delivered
  behavior.
- Timing-dependent tests: sleeps, races against short leases, cooldowns or
  `Retry-After` without a controlled clock or explicit renewal.
- Negative controls that pass on an unrelated guard or an unreachable
  rejection.
- Names promising behavior that the inputs and assertions never exercise.

## Retention bar

- Keep independent public API, wire, OpenAPI, generated TypeScript, migration,
  storage, security, isolation, default, provider request-byte, replay and
  vendored-patch contracts. Keep observable ordering and credible regressions.
- A source or snapshot check is valid when it is the cheapest independent
  guard of a user-facing key, byte or path and survives identifier-only
  refactoring.
- Slow or static is not a reason to delete. A baseline failure may be a product
  bug: reproduce it and repair the owner; never delete the test for it.

## Candidate evidence

- Before editing, read the full test, its production owner, entry point,
  callers, callees, sibling tests, overlapping proof and git history. For
  claims about a dependency (oi-kit, rmcp, sqlx), read its source. Read
  `AGENTS.md` and any crate-level instructions.
- Record for each candidate:
  - Exact name and location, and the defect it can detect.
  - Non-test callers of the production or support code it covers.
  - The stronger proof that remains, or why none is needed.
  - Why it exists (history) and what deleting it unlocks.
  - Risk and the focused command that validates the change.
- Missing evidence means no deletion. Discovery is read-only; report before
  editing.

Prefer a few high-confidence candidates. Parallel discovery may split
independent owners.

- Delete obsolete seams and dead paths with their tests; move retained
  regressions to the owner; consolidate repeated contracts into one table.
- Never add replacement implementation tests or turn uncertainty into cleanup.

## Validation and handoff

- Run the owner's and siblings' tests by name with
  `just test -p <crate> -E 'test(<name>)'`; never the whole workspace without
  the user's yes. Never edit a worktree while a test run uses it.
- Removed snapshot or source checks: exercise the owning path instead, such as
  the OpenAPI export or a request through the router.
- Run `cargo fmt --all`, `just check` and `git diff --check`; `just check` fails
  on helpers, imports and `test-support` items a deletion orphaned. For the
  TypeScript packages also run `pnpm typecheck`.
- Inspect `git diff --numstat` and get an independent review of the diff.
- Report causes, removed categories and seams, retained false positives, proof
  and its cost, production versus test lines, and follow-ups.
- Commit, push or merge only with the user's authority. Refresh from `main` and
  rediscover before another audit batch.
