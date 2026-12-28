# Test-pruning campaign

Campaign mode prunes one crate's or subsystem's whole test surface in one
branch: for example `apps/worker`'s gateway, or `crates/store`'s execution
module. The authoring gate, retention bar, candidate evidence and validation in
[SKILL.md](SKILL.md) apply to every lane. This file adds the order of work.
Each step ends on its completion criterion; do not start the next step early.

## 1. Baseline

Record the subsystem's test and support line counts and every test's pass or
fail state at a pinned `main` commit, against a freshly migrated test
database. Running a whole crate's suite for the baseline needs the user's yes;
ask once, naming the crates. Keep baseline failures in their own list: they
are often real bugs, not stale tests.

Done when every in-scope test has a recorded baseline result.

## 2. Lanes and inventory

Split the surface into lanes along production owner boundaries, not file
names. For the worker these could be the agent loop, history and replay, the
gateway and MCP sessions, box tools, subscriptions and admission; for the store,
claim and dispatch, lease and fence, policy, costs, sessions and the gateway
catalog. Include the subsystem's cases in shared fixtures and in `apps/api`
tests.

Done when every test the subsystem owns belongs to exactly one lane.

## 3. Read-only ledger per lane

Give each lane to its own read-only agent. The agent reads every assigned test
in full, including table rows, plus the production owners, their entry points,
callers and history. Each test goes into a written ledger with one mark; a
table test is one entry unless its rows need different marks.

- `R`: retain, naming the contract and the bug it catches;
- `F`: retain the contract but repair the assertion, such as a negative that
  passes when only one of several fields is wrong;
- `C`: consolidate, naming the owner that absorbs the assertion first: a sibling
  table row or a stronger boundary test;
- `D`: delete, naming the proof that remains, or why no contract exists.

Judge a test by its assertions, not its name.

Done when every test in the lane has a mark and an evidence line.

## 4. Layer plan per lane

Treat the ledger as input, not as the edit list. A second read-only pass looks
for the redundant layer: several tests replaying one shared helper through
scripted collaborators around a stronger test at the real boundary. Name the
keeper test for each contract. Prefer the real boundary (store against
PostgreSQL, router, recorded provider bytes) over a scripted collaborator.
Correct any ledger errors this pass finds.

Done when each lane plan names its retired tests, its keeper per contract, the
assertions to carry into keepers, and the test-only production seams unlocked.

## 5. Cutover

Edit lane by lane. Serialize changes to shared fixtures (`apps/worker/src/tests.rs`,
`crates/store/tests/core_store/common.rs`, `crates/store/src/test_support`) through one owner.
With each lane, remove the test-only production seams it unlocks. Put durable
test-ownership rules in `AGENTS.md` or this skill, drawn from mistakes the
campaign actually found.

Done when every lane plan is applied, each lane's keepers pass and
`just check` is clean.

## 6. Preservation review

Before claiming completion, have an independent reviewer compare the deleted
assertions with the keepers. For every contract claimed as preserved, break it
in production code and show a keeper failing (a caught mutation).

Done when every reported gap is restored or rejected with source evidence, and
every restored contract has a caught mutation.

## 7. Product defects

A baseline failure that survives into a keeper is a bug report. Fix it at its
owner in a separate commit, and prove it with a control run that reverts the
fix and shows the old failure. Record unrelated discrepancies as follow-ups
instead of fixing them in the campaign.

Done when each repaired defect has a failing control and a passing candidate
on the same test.

## 8. Reconcile and hand off

Merge `main` rather than rebasing a long campaign. When `main` changed a test
the campaign deleted, keep the deletion and port the new contract into the
keeper; confirm every new regression `main` added still has a home. Rerun only
the tests the merge touched, by name.

Hand off with the [SKILL.md](SKILL.md) report, plus:

- baseline and final test and support line counts, with production counted
  separately;
- lanes, retired layers and keepers;
- preservation gaps found and their mutations;
- product defects with control and candidate proof.
