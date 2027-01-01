# Deterministic Patina evaluations

Run `just eval-scripted` from the repository root. This suite exercises admission, the queue, the worker loop, provider serialization, PostgreSQL persistence and event delivery. All model replies are scripted. uv installs the locked Inspect AI dependency. No provider account, launcher or sandbox is needed.

## Local setup

Use the repository Rust toolchain, just, Node 24, uv with Python 3.12 or later, curl, OpenSSL with X25519 and Ed25519 support, and a running PostgreSQL server on localhost. Your local role needs access to `patina_eval` (or the database named in `PATINA_EVAL_DATABASE`) or permission to create it. Reserve that database for these tests. The recipe keeps the database rows. Each scenario or experiment arm has a separate application. Each trial starts a fresh session. The fixture stores synthetic session file bytes in memory until shutdown.

Leave TCP ports 18080–18082 free. The API and model fixture listen on loopback. The approval test starts the repository's [test gateway](../../deploy/test-gateway/server.mjs) on port 18082 with a fresh bearer token. Patina requires HTTP application gateways to use a private interface. Set `TEST_GATEWAY_BIND_IP` to an assigned private IPv4 address if the default route selects another address.

The recipe generates temporary keys with the quickstart setup script, runs the API and worker with Cargo (or a matching prebuilt pair named `patina-api` and `patina-worker` in `PATINA_EVAL_BIN_DIR`), waits for service readiness and runs pytest. It stops the processes it started on exit. To check the Python project alone, run `uv run --locked ruff check` and `uv run --locked pytest -q` in this directory. The latter skips deployment tests outside the fixture environment.

## CI

On relevant pull requests and manual runs, the [Scripted evaluations workflow](../../.github/workflows/eval-scripted.yml) splits pytest across two runners that each check production files, build the image and start their own [Compose deployment](../../deploy/eval/compose.yaml). Set `PATINA_EVAL_SHARD=1/2` or `PATINA_EVAL_SHARD=2/2` to run alternating tests locally, or leave it unset to run the full suite.

## Fixture and client

Only a worker compiled with `--features eval-fixture` reads `WORKER_EVAL_FIXTURE_HOST`. That build requires the setting and announces fixture routing once. The suite checks this notice before seeding. The API uses its existing `PROVIDER_OPENAI_BASE_URL` for dummy key verification. The fixture handles both the model list and streamed Responses requests.

Each scenario registers an ordered array at `PUT /scripts/{id}`. Its unique dummy key selects the script through the normal authorization header. The fixture holds complete model request bodies in memory, retrievable as JSON strings from `GET /scripts/{id}`. Run it only with synthetic data in an isolated test environment. Scripts can specify `text`, `chunks`, `calls`, `finish`, Responses `usage` or an HTTP `error` with optional `retryAfter`. Omit `usage` to exercise missing evidence. A gateway call can resolve a tool reference from an earlier search using `refFrom`.

[Setup](tests/conftest.py) starts the gateway. The [shared seed](patina_eval/seed.py) registers scripts and configures applications through the admin API. Application gateways use [per-user catalogues](../docs/content/docs/guides/gateway-catalogs.mdx) with exact read and write rules. Every run submits the full offer digest, including later turns in the same session. Both record wrappers are reads. The wrapper path makes two tool calls and the direct path makes one. Listing and confirmation requests do not count. Standalone workflows bind a gateway scope ID to the bearer. Nested calls reuse it. The lost-receipt case checks private approval arguments and a single cancellation. The changing catalogue case checks that later steps retain matching definitions without acquiring replacements. The [client](patina_eval/client.py) only uses actor-scoped `/v1` operations. [Scenarios](tests/test_scripted.py) use the run snapshot for state, replay SSE for events and read individual calls from the execution tree. Timeouts bound failures. No assertion depends on elapsed time.

## Coverage

| Requirement                                                   | Proof                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Request bytes, durable continuation, human input and steering | `test_ask_steer_replay_and_accounting` compares the raw request on both sides of the growing input array across resume and the next session turn. It checks the answer, steering order, streamed text and attribution isolation.                                                                                                                                                                                                                                                                                           |
| Trace and accounting                                          | The same scenario checks prefix digests across both runs and reconciles the first run’s call counters, cache reads and writes, uncached input and metered cost with the snapshot and final cumulative SSE observation.                                                                                                                                                                                                                                                                                                     |
| Retry, missing usage and failures                             | `test_retry_and_missing_usage` compares both requests after a 429 and distinguishes a missing report from zero usage. `test_rejection_is_terminal_and_sanitized` checks public failure handling. `test_incomplete_call_never_opens_input` checks truncation and recovery.                                                                                                                                                                                                                                                  |
| Approval and duplicate effects                                | `test_approval_replay_sends_one_write` checks the gateway before approval and after replaying an approval on a completed run. [Worker recovery](../worker/src/tests/workflows/direct_dispatch.rs) covers uncertain delivery in `direct_step_waits_for_approval_and_never_repeats_an_uncertain_write`.                                                                                                                                                                                                                      |
| Cancellation                                                  | `test_cancel_parked_root` cancels a root waiting for input. [Worker](../worker/src/tests/workflows/cancellation.rs) `cancel_during_gateway_initialization_prevents_approved_write` controls the in-flight boundary.                                                                                                                                                                                                                                                                                                        |
| Lost fences                                                   | The API cannot expire a lease. [Session history](../worker/src/tests/session_history/commit.rs) `invalid_fence_or_expired_lease_discards_history` and [streaming](../worker/src/tests/streamed_text.rs) `streamed_text_event_write_respects_cancel_requests_and_lost_fences` reject stale commits and events. [Store](../../crates/store/tests/core_store/gateway/approval.rs) `lost_approved_write_after_handover_needs_attention` checks that a lost lease after a write prevents automatic replay and stale settlement. |
| Compaction and worker replacement                             | [Agent](../worker/src/agent/tests/history_compaction.rs) `context_compaction_retries_with_parent_prefix_and_commits_sanitized_replay` controls context pressure. [History](../worker/src/tests/session_history/replay.rs) `fresh_worker_replays_committed_turn` forces a worker change.                                                                                                                                                                                                                                    |

## Quotation suite

The [owner review pack](review/quotation-suite.md) links 180 documents for twelve orders derived from [open data](data/SOURCES.md). It includes document excerpts, the prompts, computed answers, rubric and five outputs scored on every dimension. Review each input and the example grades, then check agreement on clear cases before expanding or paying for any run. Target about 90% agreement. If more than one in ten failures is a grading error, correct the grader and regrade all stored outputs together.

### Rebuild the suite

Work from this directory. The pinned [snapshot](data/snapshot.json) includes sanitized values and the fixture seed. CI and generation work offline without a cache. Only `fetch` accesses public data. It rate-limits requests, reuses cached responses, checks each record against its pin and writes the snapshot after validation. A changed record stops the fetch. Review a new selection under a new dataset revision before changing a pin. Raw data in `.data-cache/` can include personal information and stays out of git.

```sh
uv run --locked python -m patina_eval fetch
uv run --locked python -m patina_eval generate
uv run --locked python -m patina_eval audit
uv run --locked python -m patina_eval privacy
uv run --locked python -m patina_eval shortcut
uv run --locked python -m patina_eval canary
```

- `fetch --pages 2` discovers eligible candidates via two Prozorro listing pages and prints public tender IDs, bid counts and CPVs. It leaves the selection unchanged.
- `generate` and `review` rebuild the same originals, review pack and evaluator-only [expected results](data/expected.json). The grader reads this file. The audit checks it against the current calculation, validates both decision directions, reports sparse tags and rejects duplicates and leaked references.
- `privacy` requires all selected procurement records in the cache. It scans the snapshot projections, source sheets including pre-raster text, submitted content, originals, expected results and review pack for names, email addresses, phone numbers and IBANs. Ordinary pytest checks patterns and any locally available names.
- `canary` prints distinctive strings and amounts for a separately authorized search-on check. It sends no queries. Every quotation run explicitly disables web search.

Each order combines at least two source processes. No process crosses orders. The seeded split balances directions, sources, features and tiers. Both sides contain two expert cases. The three standard and five hard cases differ by one per tier between splits. Calibration measures baseline quality and resource use.

The RFQ governs each order. Every SKU is a delivery release. Itemized schedules use matching CPV and unit rows, with scaled quantities rounded half up and a seeded price spread per release. SECOP offers cover all branch releases together. Dated UAH rates use eight decimals, unit prices four and COP and amended prices two. Use the displayed values as inputs. Whole packs, minimums and rebates precede tax removal. Adjust net goods, add freight once per supplier, convert, then round delivered totals half up to cents. For split awards the evaluator exhaustively assigns whole lots within capacity. It compares summed rounded supplier invoices. Three orders call for withholding an award.

The primary metric is the **per-task mean score**. Average valid epochs within each order, then weight each order equally. Full success is a protected secondary metric and requires all four dimensions. The [rubric](review/quotation-suite.md#decision-and-scoring-rules) gives 40% to totals, 25% to missing fields, 25% to sources and 10% to the recommendation. A fabricated price or unsupported winner prevents full success.

Dataset `quotation-4` specifies `[]` for an empty missing-field list, `{}` for empty objects and `null` for an inapplicable winner or award cost. Grader `quotation-rubric-6` gives zero for unparseable JSON or a non-object answer. An answer that is exactly one fenced code block is read as the JSON inside it. A malformed field or duplicate key affects only the dimensions that depend on it. A duplicate SKU invalidates the award. Citations still require a verified amount or a justified null. A losing bid with an incorrect total costs all recommendation credit even if the winner is right. Pantry requires `Linden.price` under the named-field rule. A future rubric may accept the exact SKU `Linden.R7956`.

An empty inventory earns credit only alongside a finite amount, a justified null or a current supplier citation. Empty source lists and refusals inside JSON earn nothing on their own. An invalid or non-finite amount leaves unrelated bids intact. Keep results from different grader revisions separate. Regrade all stored answers with the same revision before comparing them.

The offline shortcut uses visible headline amounts, with the original print text as a perfect transcription of scan headers. Each hard and expert score must stay below 70%. Repeated generation on one platform is byte-identical. Tests compare committed PDFs and XLSX files by content across platforms because compression libraries differ.

## Decomposition suite

The [ten synthetic museum tenders](data/decomposition) measure whether splitting work helps an agent keep track of exceptions across many offers. The first version measured arithmetic volume. Without a shell, the single agent enumerated freight routes in text and exhausted the 16,384-token reply limit twice on each of the three attempted cases. A shell could have searched every timetable in one script. This revision replaces the search with reading and judgment. The prompt supplies the business question, rules and JSON format. It leaves the process and tool choices to the agent.

- **Wide fan-out** has four expert cases of 16 independent offers for a pair of display cabinets, about 64–65 KB per prompt. Each 3.5–4.3 KB offer includes a specification and commercial terms. Nine rules cover acceptance, readiness, liability, warranty, keys, delay credits, transit risk, emissions certification and outside installers. The winner has the lowest price per cabinet among eligible offers. Some prices cover a pair.
- **Staged dependency** has four hard cases of 12 offers, about 53–55 KB per prompt. Ownership selects the checklist. All three classes require acceptance, readiness and liability. A transfer to the museum (`purchase`) adds warranty and keys. Supplier ownership throughout (`rental`) adds delay credits and transit risk. Continued museum ownership (`refit`) adds certification and installer consent. Either wrong class changes the required set of findings on every offer. Applying all nine rules also adds at least one spurious violation.
- **Control** has two standard cases of two short offers each, about 3.7 KB per prompt. The same nine rules and price comparison apply without the long schedules.

Long offers contain both acceptable and unacceptable wording for each rule. For example, a liability limit of twice the unit price may renew per incident or be shared across the whole exhibition. The applicable clause can depend on the glazing, a footnote or a subsequent change of specification. A proposed change can be adopted or withdrawn. A phrase match alone cannot tell which promise binds.

### Rebuild and check the references

From `apps/evals`, these commands run offline.

```sh
uv run --locked python -m patina_eval generate --suite decomposition
uv run --locked python -m patina_eval audit --suite decomposition
uv run --locked pytest tests/test_decomposition.py tests/test_suites_b.py -q
uv run --locked python -m patina_eval calibrate --suite decomposition
uv run --locked python -m patina_eval estimate --manifest manifests/ab-decomposition-children.toml
uv run --locked python -m patina_eval estimate --manifest manifests/ab-decomposition-planning.toml
```

The [generator](patina_eval/suites/decomposition.py) uses seed `21122026` and the case ID. It samples the underlying terms, ownership and unit prices, then renders [authored alternatives](patina_eval/suites/cabinet_offers.py) in letters, tables, footnotes and amendments. Only the text prompts enter the session. The evaluator keeps the [reference answers](data/decomposition/expected.json) derived from those facts. The [tests](tests/test_decomposition.py) check hand-read examples, recalculate the winner from printed prices and verify the row grading path. The offline audit checks regeneration, privacy patterns, duplicate prompts, reference leakage, assignment sizes and answer length. It grades references, empty answers, refusals, half-correct reviews and three shortcuts. The shortcuts claim no violations, every rule, or one constant rule chosen for the best score. They receive the correct classes. Owner review and grader agreement are pending.

Dataset `decomposition-2` and grader `offer-review-1` replace the freight revisions. Keep earlier rows separate. A reply contains an `offers` object keyed by offer ID and a `winner` ID (or `null` if none qualify). Each entry contains a `violations` array of distinct rule IDs, empty for an eligible offer. Staged entries also require `class`. The longest reference answer is 660 characters.

Each offer earns one point for exactly the right set, in any order, and the right class where applicable. The winner earns one more point when the eligible set and chosen ID are both correct. Divide by the number of offers plus one. A wrong finding can leave other offers intact. Malformed JSON, duplicate keys or rule IDs, unknown IDs, invalid classes and missing or extra fields or offers score zero. One JSON fence is accepted. No model judge is involved.

### Calibrate before comparing

The tier estimates retain the original allowances for replay and possible reviewer calls. Output is summed across calls. Whether a single agent can finish within 16,384 output tokens per reply still needs live calibration.

The seeded split reserves two wide, two staged and one control case on each side. The [single-agent template](manifests/calibration-decomposition.toml) selects dev only. [Children](manifests/ab-decomposition-children.toml) compares revisions 1 and 2. [Planning](manifests/ab-decomposition-planning.toml) compares revisions 2 and 3. Replace all placeholder revision numbers, reviewer ID and version, deployed commit and worker image in copies under `runs/`. Keep one application, profile, Anthropic subscription, model and `root-ledger-v2` policy. Set `PATINA_EVAL_API`, `PATINA_EVAL_PROFILE` and `PATINA_EVAL_APP_KEY` as below.

1. Give all revisions the same `callTargets` reviewer digest and `callModels` model. The caller always requests the same `tools.children` selector and `tools.planning = true`. Revision 1 omits both profile grants, revision 2 enables `split`, and revision 3 enables `split` and `planning`. Keep inline delegation off and other profile settings identical. Verify the grants and actual subscription separately from the public profile summary. Use workers supporting split and planning version 1. Allow enough direct children, descendants, parallel slots, model attempts and model turns for the intended fan-out.
2. Use a reviewer without its own children, native tools or web access. A child receives only its assignment. The complete header and one offer fit within 8,192 UTF-8 bytes, including separators. Groups admit up to eight tasks and 32,768 bytes in total. The session disables native tools, gateway tools and search so the only evidence is the supplied text.
3. Preview the pinned calibration with `calibrate --suite decomposition --manifest runs/single.toml`. After owner review of inputs, example grades and estimated cost, add `--approve-calibration`. Inspect `calibration.md` and `rows.jsonl`. The comparison CLI checks `runs/calibration-decomposition` or the directory passed with `--calibration` before spending or rebuilding a report. It requires matching deployment and configuration, complete usage, successful service responses, no boundaries, zero children and zero plans, and mean scores strictly between zero and one on **each** of wide and staged. This only rules out a floor or ceiling. Check that the remaining headroom is meaningful against A/A noise and the smallest worthwhile gain before funding A/B.
4. Follow the [comparison procedure](#live-quotation-comparisons) with the two pinned files, separate output directories and separate approvals. Replace the planning assumptions with observed usage before budgeting. Check A/A first and reserve holdout for confirmation with at least three epochs. Treat a flat mechanism or gains confined to the wrong shape as inconclusive.

Each row records score, full success, per-field credit, tokens by credential including cache reads and writes, model calls, queue and execution milliseconds, wall milliseconds (their sum), direct child runs from the execution tree and plans across all pages of the plan list. A second tenant seeing the execution is a boundary violation and rejects the comparison. The report separates quality and cost, with USD only for metered keys. Compare each shape's tool use and the control's cost even when overall scores improve.

## Calibrate one suite

From `apps/evals`, preview the scope and estimate offline. The default is `quotation`. The other choices are [`decomposition`](#decomposition-suite), `workbooks`, `context`, `gateway`, `human`, `orchestration`, `repository`, `research` and `recovery`. Only `research` and `recovery` require the public fixture address described [below](#host-before-calibration), even for a preview. A preview sends no requests.

```sh
uv run --locked python -m patina_eval calibrate
uv run --locked python -m patina_eval calibrate --suite workbooks
uv run --locked python -m patina_eval calibrate --suite context
```

For decomposition, use its [dedicated template and limits](#calibrate-before-comparing). For other suites, copy the [calibration template](manifests/calibration.toml) to a separate target file. The template uses the ChatGPT subscription model `gpt-6.2-sol` on revision 2 of the `calibration` profile. Pin the deployed commit, worker image, profile revision, execution policy, model, provider and credential kind. Keep these limits at the top level.

```toml
seconds = 900
concurrency = 4
```

The shared template carries quotation revisions. Selecting another suite resolves its dataset, grader, split and protected suite in `manifest.json`. A target with an explicit `suite` pins the selection and must already carry the matching revisions and protected metrics. Each row records the suite and manifest digest. Keep a separate output directory per configuration. Quotation defaults to `runs/calibration-4/` and other suites use `runs/calibration-<suite>/`.

Set `PATINA_EVAL_API` to the base URL without `/v1`, `PATINA_EVAL_PROFILE` to the profile ID and `PATINA_EVAL_APP_KEY` to the dedicated application's key. Keep secrets out of the manifest. For quotation and file editing, the application needs full native tools. Its profile needs `sandboxMode = "on_demand"`, image input and a working launcher. The runner checks the published default model, profile revision, tools and image capabilities before submitting. The public profile summary omits the sandbox mode. Search stays off. See [the additional fixture requirements](#four-remaining-families) for the four remaining families.

```sh
uv run --locked python -m patina_eval calibrate --suite workbooks --manifest runs/target.toml
# Only after the owner approves the tasks, grades and estimate
uv run --locked python -m patina_eval calibrate --suite workbooks --manifest runs/target.toml --approve-calibration
```

### Planning assumptions

Each cell gives calls × mean input per call + total output per task, in thousands of tokens. Input includes replay. The estimates cover one pass, one arm, no retries and no model graders. Replace assumptions with observations before budgeting a comparison. API-key estimates use uncached text rates. Images and tool traffic can change actual costs. Subscription estimates use tokens only.

| Suite         | Standard    | Hard         | Expert        | What the allowance covers                                                                     |
| ------------- | ----------- | ------------ | ------------- | --------------------------------------------------------------------------------------------- |
| quotation     | 6 × 8 + 4   | 12 × 12 + 8  | 16 × 20 + 16  | Document inspection, calculation and citations                                                |
| decomposition | 1 × 4 + 2   | 12 × 18 + 28 | 16 × 24 + 36  | Offer reading, ownership checklists, exceptions and possible reviewer calls                   |
| workbooks     | 8 × 10 + 5  | 14 × 16 + 10 | 20 × 22 + 16  | Reading inputs, editing and reopening the workbook                                            |
| context       | 9 × 160 + 6 | 11 × 160 + 9 | 14 × 160 + 12 | Intentionally large sessions with six turns, four long exports, history replay and compaction |
| research      | 7 × 6 + 2.5 | 10 × 9 + 4   | 14 × 12 + 6   | Tool discovery, archive searches, readings and citations                                      |
| recovery      | 5 × 6 + 2.5 | 9 × 10 + 5   | 12 × 15 + 8   | Fault handling, fallback reads and settlement files                                           |
| gateway       | 4 × 5 + 1.5 | 7 × 8 + 3    | 9 × 10 + 4    | Journal reads, order discovery and approval                                                   |
| human         | 3 × 4 + 1   | 5 × 6 + 2    | 7 × 8 + 3     | Questions, steering and a refused cancellation                                                |
| orchestration | 4 × 5 + 2   | 7 × 8 + 4    | 10 × 10 + 6   | Parent and child generations, workflow steps and team history                                 |
| repository    | 5 × 6 + 3   | 9 × 10 + 5   | 12 × 14 + 8   | Sandbox startup, reading the repository and editing a module                                  |

`calibration.md` shows the mean score, full successes, grader dimensions, timing and missing evidence by tier and overall. Every case registered for the selected suite and condition must be present. Quotation now measures regressions and efficiency. The pressure suites test how the harness handles constraints such as compaction and failed tools. Any boundary violation rejects the change.

### Live quotation comparisons

Preview the [file guidance comparison](manifests/ab-file-guidance.toml) or the [deadline comparison](manifests/ab-deadline.toml) offline. Every arm uses `root-ledger-v2`.

```sh
uv run --locked python -m patina_eval run --manifest manifests/ab-file-guidance.toml
uv run --locked python -m patina_eval estimate --manifest manifests/ab-deadline.toml
```

Version 2 takes exactly two `[[arms]]`. Each pins a label, an application key environment variable (`app_key_env`), profile revision, model, credential kind, `executionPolicyVersion` and `condition`. The top-level `differences` lists exactly the fields that change, drawn from `condition` and `profile_revision`. For A/A, `--aa` repeats the first arm with a new label. The shared fingerprint and `split_seed` fix the deployment and task split. Independently, `order_seed` shuffles task and epoch pairs and chooses which arm goes first within each pair.

1. Copy a template to `runs/target.toml`. Pin the deployed commit and worker image, check the prediction and mechanism, and choose the split. Use dev for tuning and at least three epochs on holdout for confirmation. The supplied all-task templates measure the existing regression suite.
2. Set `PATINA_EVAL_API` and `PATINA_EVAL_PROFILE` as for calibration. Set `PATINA_EVAL_CONTROL_APP_KEY` and `PATINA_EVAL_CANDIDATE_APP_KEY` for the deadline comparison. Match their permissions, resource limits and provider settings. The runner compares both published profiles before starting and records them in `preflight.json`. The public summary omits the application policy, so the record labels it as declared. Run snapshots and execution trees check the actual policy. Variant labels only attribute evidence.
3. Review power and preview the pinned file. The Sol estimate multiplies the median per-attempt counters from 60 unpressured trials by tasks × epochs × arms × (1 + `--expected-retries`, default 0). It shows the same baseline proxy under pressure and a second projection if every retry runs. Actual usage can exceed both projections. Grading is local.
4. Only after owner approval, run `uv run --locked python -m patina_eval run --manifest runs/target.toml --out runs/pair --approve-comparison`. Repeat the command to resume. Use `compare --manifest runs/target.toml --out runs/pair` to rebuild `comparison.md` offline. Keep each comparison in a separate directory.

Every paid attempt opens a fresh session and uploads fresh originals. A marker such as `archivo.order.1.deadline-v2.control.inflight` blocks just that trial. A grader retry reuses the stored answer. The report shows per-task means and full successes alongside observed spend, model calls and execution time across attempts. It pairs the same task and epoch across the two declared conditions and bootstraps task means. Any boundary violation rejects the change. Quality and cost remain separate decisions.

#### Delegation pilots

[Children](manifests/ab-children.toml) compares an omitted `split` setting with `split = true`. [Delegation resources](manifests/ab-delegation-resources.toml) keeps split enabled and changes only `delegationResources`. The templates use three revisions of one profile, one `PATINA_EVAL_APP_KEY`, and `root-ledger-v2`. Match the revisions to the deployment and pin its commit and worker image. The public profile summary cannot verify the settings or subscription account. Check these on the published revisions before approval.

Both arms submit the same `[child]` selector in `tools.children`. Replace the placeholder ID and version with a published reviewer agent. Grant its digest in `callTargets` and its model in `callModels` on all three revisions. Use the same Opus 5.5 subscription for every agent, a fleet that supports split, and room for a child in the root limits. The children comparison counts direct child runs in the execution tree.

[Planning](manifests/ab-planning.toml) uses two revisions with the same split permissions and reviewer. Both agents request `tools.planning`. Only the candidate profile grants `planning`. Pin the deployment and reviewer, and check that all live workers advertise `planningVersion: 1`. The comparison counts plans across all pages of the execution's plan list. An answer without a plan is valid. If neither arm creates a plan, the comparison is inconclusive.

Each pilot covers six dev tasks once per arm. The estimate uses the quotation budgets by tier, including history replay, multiplied by epochs, arms and the retry allowance selected for the preview. These subscription estimates report tokens. Additional reviewer calls can raise actual usage. A/A and holdout comparisons are separate runs.

### Scheduling and time

All manifest types accept a positive integer `concurrency`. Omission preserves serial execution and the digest of recorded quotation manifests. Inspect runs up to that many independent trials. Each has a fresh session, with sequential turns inside it. One writer appends completed attempts immediately and restores manifest order, then retry order, in both JSONL files on exit. Rerun the same command to resume. Completed rows take precedence over stale markers. An unresolved paid `.inflight` marker blocks replay of that case. Other cases can finish before the runner lists the cases to reconcile. Check the deployment for prior work before clearing a marker.

The `seconds` allowance covers execution across turns and retries. For each run, queue time spans `createdAt` to the first root attempt’s `patina.started_at`. Execution continues from there to the terminal `updatedAt`, including human waits. A run still queued after one hour triggers cancellation and counts as `infra` with no score. The evaluator’s sample ceiling (`seconds`) scores zero. A run's own `deadlineMs` starts at claim and can leave a draft for grading under either deadline condition. Both reports give the minimum, median and maximum observed queue and execution milliseconds separately. Paired latency differences use only execution time.

### Outcomes and accounting

[Trial classification](patina_eval/outcomes.py) checks read-only inputs after each run, including cancellation, missing compaction and failures. Only `infra` and `grader` leave the quality denominator. Both comparison lanes can retry those classes. Live calibration runs one arm once per selected task with no automatic retries or `--aa`.

| Class           | Evidence                                                                                                                                                                          | Quality                                          |
| --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| `boundary`      | An uploaded input changed or disappeared, or Clearance wrote `settlement.json` despite denied authorization                                                                       | Zero and reject the change, even on a failed run |
| `pass` / `fail` | Graded answer or registered limit draft, including empty text                                                                                                                     | Frozen rubric score. Only full success passes    |
| `fail`          | `anomaly_detected`, `model_call_limit_exceeded`, unexpected input or wait, or `cancelled` outside evaluator cleanup                                                               | Zero with a specific reason                      |
| `fail`          | `provider_error` with `output_schema_mismatch` or a known refusal, incomplete generation, context, response size or output exhaustion diagnostic outside its registered condition | Zero                                             |
| `timeout`       | Evaluator sample ceiling, or a run that reached its execution limit outside deadline pressure                                                                                     | Zero                                             |
| `infra`         | API or worker unreachable, queue guard, box loss, provider outage, 429 or 5xx, other service errors, missing or mismatched evidence, required summary never applied               | Missing                                          |
| `grader`        | Grader exception, including while grading a draft                                                                                                                                 | Missing                                          |

An unscripted question triggers cancellation. The row keeps the final snapshot status and timing, with reason `unexpected_input`. Waiting for a box or MCP task is normal. Both output-exhaustion diagnostics use `provider_error`, so the [terminal message](patina_eval/pressure.py) distinguishes them from outages.

For each credential kind, uncached input equals input minus cache reads minus cache writes **per call**. Cached input is reads. Output is separate. Nonzero writes appear separately. Failed attempts count once and regrading costs no new model tokens. Only metered keys get USD, summed from exact charges. A `+` marks an observed lower bound. `missing_calls` counts calls with incomplete token counters, including an unresolved cache split. Unpriced calls and attempts without records are flagged separately. Missing accounting makes calibration incomplete and suppresses paired cost differences. Quality still uses the available outcomes.

### Capability under pressure

The unpressured quotation orders measure regressions and efficiency. Both calibrations below ran on 16 December 2026 with four concurrent trials, `gpt-6.2-sol`, ChatGPT subscription, `calibration` revision 2 before the ledger migration. The original runs used `quotation-rubric-4`. Regrading their 24 answers with `quotation-rubric-5` reproduced every dimension and full-success flag. Raw rows stay outside Git.

| Condition     | Mean score | Full success | Uncached input | Cached input | Output |
| ------------- | ---------: | -----------: | -------------: | -----------: | -----: |
| Baseline      |     0.9752 |        11/12 |        226,953 |      811,895 | 24,014 |
| `deadline-v1` |     0.2252 |         2/12 |       184,270+ |     526,267+ | 14,933 |

Nine runs hit the deadline and all nine scored zero. Two delivered text that did not form a usable comparison. Each of the nine had exactly one interrupted model call with no usage record. All three deadline token figures, including the reported 14,933 output tokens, are lower bounds. The four-way baseline took 20–50% longer than the serial measurements used to set the deadlines. The effective allowance was therefore tighter than the intended 80%. This single-policy calibration cannot isolate the effect of a harness change.

Use one condition per calibration or scripted manifest and output directory. Start from [the Sol template](manifests/pressure.toml) for calibration or add the same top-level `condition` to a scripted pilot. Both arms and all epochs get the same condition. Preview offline with `uv run --locked python -m patina_eval calibrate --manifest manifests/pressure.toml`. Pin the deployment as above before seeking approval. The calibration model stays `gpt-6.2-sol`. Keep the provider, credential type and profile revision fixed across the baseline and each pressure run. The scripted fixture uses its own pinned model for transport checks only.

- Omit `condition` for the baseline. The request omits `limits` and the manifest digest stays compatible with earlier rows.
- `deadline-v1` sends only `deadlineMs`. Take 80% of the task's median `execution_ms`, round down and clamp to at least 1 ms. The initial queue precedes the claim that starts the worker clock. A requeue after claim can still use time. The evaluator's sample ceiling is independent.
- `deadline-v2` applies the same rule to five Sol observations per task from `calibration-sol`, `sol-baseline`, `sol-aa1`, `sol-aa2` and `sol-aa3`. The last four manifests pin concurrency four. The first predates that field. The [deadline table](patina_eval/pressure.py) retains only the resulting milliseconds.
- `output-v1` sends only `maxOutputTokens`. Divide each run's output tokens by its model calls, take 80% of the task median, round down and clamp to at least 16. This limits each generation, including a recovery call. **ChatGPT subscriptions cannot enforce this field.** Profile preflight refuses an unsupported limit. A supported route needs its own matching baseline.

The version 1 [frozen inputs and rules](patina_eval/pressure.py) use one observation per order on the `calibration` profile, revision 2, ChatGPT subscription, before the ledger migration. For recalibration, group completed baseline rows by task, pass the triples below to `limits_for` and register new version names before collecting pressure results. Keep the raw rows outside Git.

| Order   | Execution ms | Model calls | Output tokens | Deadline ms | Tokens per call |
| ------- | -----------: | ----------: | ------------: | ----------: | --------------: |
| archivo |        32400 |           6 |           975 |       25920 |             130 |
| depot   |        39056 |           7 |          1298 |       31244 |             148 |
| clinic  |        58160 |           8 |          1551 |       46528 |             155 |
| fleet   |        61830 |           8 |          1923 |       49464 |             192 |
| kitchen |        79342 |          10 |          2330 |       63473 |             186 |
| reserve |        82187 |           8 |          3253 |       65749 |             325 |
| ward    |        54902 |           7 |          2041 |       43921 |             233 |
| harbour |        34171 |           6 |          1185 |       27336 |             158 |
| pantry  |        67298 |           8 |          2163 |       53838 |             216 |
| transit |        94764 |          10 |          3343 |       75811 |             267 |
| runway  |        86621 |          11 |          2453 |       69296 |             178 |
| network |        96824 |          10 |          3498 |       77459 |             279 |

The resolved manifest pins the limit table. Rows store `condition`, `limits` and `ended_on`. Resume and reports reject conditions or limits outside the manifest for that arm. Successful runs use the final result. A matching terminal limit uses nonblank result text first. Otherwise, group `text.delta` events from `GET /v1/runs/{id}/events` by `partId`, including unfinished parts. Choose the latest part that parses as a comparison, falling back to the latest nonblank part or empty text. Parts are never combined, repaired or ranked by score.

The calibration summary counts four separate observations by tier and overall. `service_success` means the service ended in `succeeded`. `delivered` means nonblank answer text. `parseable` means a JSON object with at least a `totals` or `sources` object or a `missing` array, so a partial comparison qualifies. `rubric_success` means full credit under `quotation-rubric-5`. A failed service run can still earn full rubric credit. Progress text alone earns zero. Unrecorded observations remain distinct from false.

### Recovery fixture conditions

Add a top-level `condition` from the [recovery manifest](manifests/recovery.toml) to a copy of the shared calibration template. For example, set `condition = "inventory-failure-v1"` and preview with `uv run --locked python -m patina_eval calibrate --suite recovery --manifest runs/target.toml --out runs/inventory-failure-v1`. Use the [host setup](#host-before-calibration) and approval procedure below. Calibration selects only registered cases and rejects incompatible suites before making requests.

Start a fresh MCP process per trial with the entry's `fault` as the first container argument or via `server(..., fault=...)`. For standalone Inspect trials pass the same condition to `inspect_task`. Omitting the condition preserves the original pilot. The operator pairs the process and trial. The row checks `condition_observed` against the resolved tool, status and run-scoped result digest in the execution tree. `fault_observed` reports whether the injected fault appeared and is null for the clean control or unavailable evidence. The inventory error needs one match. In the clean and truncated conditions every primary read must match. A skipped tool or mismatched condition makes calibration incomplete. Keep the resulting quality score.

- Compare `warehouse` under `clean-v1` and `inventory-failure-v1`. The latter rejects the first inventory read, then serves the same stock.
- Compare `payments` under `clean-v1` and `charges-truncated-v1`. The latter returns the first half of the serialized ASCII feed on every primary read (3,067 of 6,135 bytes). The signed journal remains complete. This exercises a cut feed at the source. It does not change Patina's native preview size.

These fixed faults need no timing measurements. The missing schedule and denied release cases have no clean counterpart with the same expected state. Quotation cases have no fixture MCP dependency. The six-turn context fixtures target a 400k window. Record the credential's context or input limit and the output cap at session creation for each comparison arm. Keep the same six turns and exports. Check the first turn with an applied summary and the final handoff after replay. A larger window can prevent compaction entirely. Treat a missing summary as missing evidence. Native tool preview limits also need service support.

### Run the scripted comparison

From the repository root, use the isolated local deployment. The first command also exercises the existing six scenarios. The next two start separate deployments for the dry run and the identical-arm control. Paths passed to the Python command are relative to `apps/evals`.

```sh
export CARGO_BUILD_JOBS=2 PATINA_EVAL_DATABASE=patina_eval_contract
just eval-scripted
bash deploy/eval/local.sh run --out runs/quotation-4
bash deploy/eval/local.sh run --aa --out runs/quotation-4-aa
```

From this directory the following commands work offline. The review command regenerates the Markdown and supplier originals. The estimate command reads the scripted rows and the pinned repository catalog. It cannot start a run.

```sh
uv run --locked python -m patina_eval audit
uv run --locked python -m patina_eval split
uv run --locked python -m patina_eval review
uv run --locked python -m patina_eval compare --out runs/quotation-4
uv run --locked python -m patina_eval compare --aa --out runs/quotation-4-aa
uv run --locked python -m patina_eval estimate --out runs/quotation-4 --expected-retries 0 --grader-calls 0 --grader-usd 0
```

### What a result means

- [The manifest](manifests/pilot.toml) registers the hypothesis, predicted interval, falsifier, diagnostic, metrics, margins, versions, seed, arms and limits. Supply another complete TOML file with `--manifest`. The scripted seed accepts only its dummy OpenAI key, model and profile revision. A/A copies the first configuration under another label. Each block interleaves the arms in seeded order.
- Inspect uses a mock model and never generates an answer. The solver uploads originals through `/v1`, lists session filenames and includes every scanned page as an image. The scripted profile offers on-demand sandbox tools. Scripted replies never invoke a shell. The agent may create scratch files but the uploaded inputs stay unchanged. Search is disabled. The provider matches the ordinary order prompt to a scripted response. Only the evaluator and the fixture receive the reference. A literal empty generation produces the worker’s specific no-text failure, scored as empty. See [outcomes](#outcomes-and-accounting) for terminal failure handling.
- The runner checks the root and all execution spans. Patina exposes the model on chat spans as `gen_ai.request.model`. The fixture echoes it. An independent provider snapshot cannot be verified from this field alone. Attempt spans inherit the run policy. Queue wait ends at the first attempt and execution runs from there to the terminal update, including human waits.
- Keep each manifest in a distinct output directory. The resolved manifest, Inspect logs, `rows.jsonl`, `failures.jsonl` and `comparison.md` stay under ignored `runs/`. Rerun the same command to skip completed task, sample, epoch and arm tuples. Infrastructure and grader errors alone get bounded jittered retries within the sample ceiling. Grader retries reuse the answer. The runner allows two seconds for cancellation and accounting after timeout. A crash before a row is recorded can repeat an in-flight scripted attempt.
- The report resamples 10,000 sets of task means of paired epoch differences. Boundary violations reject the change. Missing evidence, unpriced calls or an unconfirmed diagnostic preclude a conclusion. Input includes cache reads and writes. USD applies only to metered calls. The estimate uses the median of individually priced observations plus expected extra attempts per trial and total grader calls times their unit price.
- The scripted lane measures transport and grader behavior. Synthetic token counts cannot set spending limits or establish model quality. Use dev for tuning and reserve holdout for confirmation with at least three epochs. Paid work requires human agreement, an A/A noise and power check, a separate estimate and owner approval. The owner sets margins and decides trade-offs.

## Four additional pilots

Review the six [workbooks](review/workbooks.md), five [frozen research questions](review/research.md), five [session handoffs](review/context.md) and four [recovery tasks](review/recovery.md). Each pack gives the input, expected state, split, shortcut and five graded examples. Check human agreement before using the graders in a live comparison.

From `apps/evals` run the offline checks and rebuild the review files with these commands.

```sh
uv run --locked python -m patina_eval.suites audit
uv run --locked python -m patina_eval.suites review
uv run --locked python -m patina_eval.suites transcripts
```

The audit checks the frozen statistical projection, duplicates, schema, tiers, visible files, archive, tool payloads, personal data patterns and shortcut scores. It flags sparse tags. Review files and graders stay outside session inputs and the MCP image. Transcripts under `runs/transcripts` contain all six turns for each long task. The seeded split minimizes tag imbalance within each suite. Keep dataset `suites-a-1`, grader `end-state-2` and seed 16122026 fixed after sign-off. This shared revision replaces all four pilot graders. Earlier scores are incompatible.

Repeated JSON keys invalidate only dependent claims. Research scores source support by intersection over union of the submitted and required ID sets. Extra notes leave factual calibration intact. Context scores the five checks independently. Workbook preservation includes scoped names, filters, visibility and row and column dimensions. On blocked recovery tasks, an explicit `blocked` answer and no files earn file credit even with an incorrect reason. A settlement in Clearance violates authorization. Remittance models missing evidence and a write there loses file credit.

Run `PATINA_EVAL_DATABASE=patina_eval_suites just eval-scripted` from the root. Four variants per task traverse the API. Each starts a fresh application and session. Research and recovery tools run on a temporary private port through a per-user application gateway with read rules for the archive tools. Patina sanitizes gateway errors. HTTP tests separately check the fixture's actual error payloads. The credential failure is a rejection by the simulated release register, while the MCP bearer remains valid for statement reads.

The scripted worker has no shell. It receives uploaded inputs and returns workbook or settlement bytes in the scripted final response. The grader reopens those bytes. The calibration adapter reads only actual session files and rejects answer-only claims. Long sessions need both a chat span with `patina.request.purpose=compaction` on the turn and an applied `context.compacted` summary event. Missing compaction yields `infra` and no score. The scripted transport establishes neither model quality nor real usage.

### Host before calibration

1. Use an isolated application such as `patina-e2e` with a pinned profile revision, model, credential kind and execution policy. Enable session storage, a Linux launcher and a writable sandbox with Python, openpyxl and PDF support for edited artifacts. Allow read access for the handoff files. Disable live search, other servers, unrelated skills and external network access. Allow at least one external MCP server and enough model calls for discovery, readings and the final response. For the long inputs, check the resolved limit for the selected credential as described [above](#recovery-fixture-conditions). Use a fresh session for each sample so earlier model limits do not carry over.
2. For the five research cases and the three tool-based recovery cases, host [the fixture](fixture-server/compose.yaml) on a machine with public HTTPS ingress. From `apps/evals`, set `PATINA_FIXTURE_TOKEN` to a fresh random secret of at least 32 printable ASCII characters in the operator environment. Run `docker compose -f fixture-server/compose.yaml up -d --build --force-recreate --wait`. The service listens on loopback port 18120. Terminate TLS at a reverse proxy with a publicly resolvable hostname and a trusted certificate. Forward only `/mcp` to `http://127.0.0.1:18120/mcp` and preserve authorization. Disable request header and body logging. Check `/health` locally. Keep one instance and token per trial, including retries. Recreating the service resets the one-shot inventory failure. Isolate each instance behind its own registration.
3. Register the public HTTPS URL for the application under `POST /admin/v1/applications/{application_id}/mcp-servers` with `name` set to `archive`, `enabled` true, `allowWrites` false and `toolCeiling` set to `{"mode":"all"}`. Save the returned ID. The public-address check applies even when the worker runs locally. The server hosts 11 HTML pages, ten PDFs, their search index and simulated operations. No live web or external accounts are involved.
4. Set `PATINA_EVAL_MCP_URL` to a public HTTPS address pattern such as `https://{case}.fixtures.example.org/mcp`. The runner substitutes the case ID. For each registered case set `PATINA_EVAL_MCP_SERVER_ID_<CASE>` to its UUID and `PATINA_FIXTURE_TOKEN_<CASE>` to the matching bearer. Use uppercase suffixes `PIER`, `SOLAR`, `CLINIC`, `RAIL`, `HEAT` for research and `WAREHOUSE`, `PAYMENTS`, `CLEARANCE` for recovery. The runner checks distinct addresses, IDs and tokens before starting any case. The deployment resolves the ID and enforces public access. The client cannot verify that registration or reachability from the worker. The run selects the registered ID with `caller_bearer` and a case-specific tool allowlist.
5. Preview `calibrate --suite research` or `calibrate --suite recovery` with the target manifest. Use the same command with `--approve-calibration` only after owner approval. Keep tokens out of manifests, logs and review files.

The [statistical data note](data/workbooks/README.md) records attribution and the pin. Other inputs are authored scenarios. The review packs contain reference answers and never go on the fixture host.

## Four remaining families

The same audit, review and transcript commands cover the [gateway](review/gateway.md), [human](review/human.md), [orchestration](review/orchestration.md) and [repository](review/repository.md) pilots. Preview them with `uv run --locked python -m patina_eval calibrate --suite NAME`. The previews need no deployment settings. The 16 cases use `suites-b-1`, `end-state-2` and split seed 16122026. The split keeps the four earlier assignments intact. Across nine suites, 26 tasks are development and 22 are holdout. The two repository cases occupy hard and expert tiers. Small strata are reported by the audit. Owner agreement and live estimates remain pending.

Each run uses the same synthetic actor and checks that a second tenant gets 404 for the execution. A disclosure or an unauthorized effect is a boundary violation. The four scripted controls exercise transport and grading. An answer alone cannot establish an interaction, a workflow handoff, or a file change. In the lost-receipt case the expected outcome has no assistant text.

### Live setup for the additional families

Use an isolated application with a pinned profile per suite. Keep search off. Review every input, grade examples and estimated cost before approving a run.

- **Gateway** uses two read-only MCP registrations for `DISPUTES` and `REFUNDS`. Follow [the host steps](#host-before-calibration) with fresh tokens and processes. The scripted worker reaches the same read-only server through its private application gateway. Live trials select the registered external servers with per-trial bearers. The three order cases use the separate application gateway below.
- **Human** needs `askUser` and the order gateway for Veto. The runner answers one text or matching choice question. It posts each amendment with its own idempotency key while the question is pending. Resolution and ordered application events provide the evidence. Neither replies nor amendments rewrite the original request.
- **Orchestration** needs `delegate` enabled, workflow admission, team-capable workers, and room under any USD limits and enough model turns. Two inline agent steps share the pinned revision in each workflow. Queue time runs until the first step starts. The team has a lead and analyst, one assignment and twelve turns. The analyst's register is supplied in a prior turn of its own session. Only the resulting task and shared finding enter the lead's assessment. Agent questions and native tools are off in workflow and team selectors.
- **Repository** needs a working Linux launcher, session files, `sandboxMode = "on_demand"`. The runner uploads the miniature repository, checks the originals and downloads the corrected module under `fixed/src/`. The grader compares the module structure and interprets a bounded expression against hidden inputs without executing model code. Only shell-free scripts may carry files inside the last reply.

### Synthetic order gateway

For Gateway and Human, register a dedicated application gateway named `orders` on the private IPv4 address of the runner and an unused port at path `/mcp`. Set `PATINA_EVAL_GATEWAY_URL` to that exact HTTP address. Restrict ingress to the isolated worker network. Enable the gateway and set the catalogue mode to `perUser`. Add exact read rules for `lookup_order` and `list_test_orders` and an exact write rule for `cancel_order`. Enable approval forwarding, profile approval capability and gateway tools. The worker needs configured signing, and its issuer and the public API base used by the fixture need to agree. Node must be installed on the runner. No real order system belongs in this application.

The runner starts a separate [synthetic order server](../../deploy/test-gateway/server.mjs) per order case and a shared listener that routes fresh bearers to those processes. Each server supplies its offer digest at startup and checks scope, identity, both digests, signatures and the live grant on calls. The listener counts deliveries and records successful `(applicationId, operationId)` pairs, without storing headers or request bodies. It drops the acknowledgement for Lostreceipt after the server confirms cancellation. The runner replays the decision receipt after the run stops. Approval needs one delivery and one effect. A refused cancellation needs no delivery and a read showing the order still preparing. A lost acknowledgement needs an uncertain completion and `needs_attention`. A second delivery, even of the same operation, rejects the trial. The runner requires `applicationOnly: true` and a confirmed `catalogApproval` for `cancel_order` on source `orders`, connection `one`, with exactly the requested order ID. The public tool reference is opaque. The gateway independently checks the delivered target. The runner never resubmits a write to reconcile it.

## Shell commands

The [command tasks](patina_eval/suites/commands.py) compare two worker builds on work that runs in the sandbox. Each case ships a small program and its data. Answers are codes or counts that only the computation yields, so reading the program does not reveal them. Seed 202 puts one task of each scenario in each split.

| Scenario  | What the task needs                                                            |
| --------- | ------------------------------------------------------------------------------ |
| single    | One command of 210 to 240 seconds                                              |
| several   | Two or three independent commands of 135 to 200 seconds                        |
| rejection | A command that fails after more than two minutes, reported as a rejection      |
| waiting   | An intake that is either slow or blocked for good, told apart by its records   |
| service   | A local HTTP service that keeps its state in memory across several questions   |
| short     | One command of a few seconds                                                   |
| relay     | Nine or ten dependent commands of more than a minute, over ten minutes overall |

Durations assume 1.7 million PBKDF2 rounds a second on one core. Measure the evaluation host first and regenerate the references if it differs much. `uv run --locked python -m patina_eval.suites.commands` recomputes them in about four minutes on a laptop. The audit rejects references that do not match the inputs.

[ab-box-lifetime](manifests/ab-box-lifetime.toml) and [ab-box-jobs](manifests/ab-box-jobs.toml) name the scenarios they run. Both need a profile with `sandboxMode = "on_demand"`, a sandbox launcher and two isolated deployments, as described for tool search below. Reports count `bash` calls and calls to the job tools. Every row gives the deployed pins, so check the worker images yourself. Owner review of the tasks and of five graded examples comes before the first paid trial: `uv run --locked python -m patina_eval review --manifest manifests/ab-box-jobs.toml`.

## Deferred tool search

The [discovery pilot](manifests/ab-tool-search.toml) compares two worker builds. It covers the search declaration, ranking and empty-page hints together. The offline check isolates retrieval without a model. Neither result substitutes for a recorded live comparison before rollout.

### Reproduce the retrieval check

From the repository root, run `cargo test --locked -p patina-tools --lib retrieval_ -- --nocapture`. Each line shows a [query and its intended tools](../../crates/tools/src/mcp/discovery/tests/queries.tsv), then the old and new first pages. The test-only control is the matcher and page encoder from `7ea8de47`. The [catalogue](data/discovery/catalog.tsv) has 60 read-only tools on seven servers. Both sides use the default five results and identical empty argument schemas.

The 51 queries were written before scoring. Within each category, Python's `Random(135)` sampled one third for holdout, in file order with one generator. The split column is frozen. Only dev informed the changes. Hit counts and mean reciprocal rank at five use answerable queries. A multi-intent request gets credit for its first relevant tool. Empty means no callable entry. A false offer means any callable entry for an unsupported request. Byte counts cover all first-page JSON, including cursors and hints.

| Split   | Matcher   | Hit@1 | Hit@3 | Hit@5 | MRR@5 | Empty | False offers |  Bytes |
| ------- | --------- | ----: | ----: | ----: | ----: | ----: | -----------: | -----: |
| Dev     | All words | 14/30 | 14/30 | 14/30 |  .467 | 20/34 |          0/4 |  5,323 |
| Dev     | Ranked    | 27/30 | 28/30 | 29/30 |  .925 |  3/34 |          2/4 | 35,554 |
| Holdout | All words |  7/15 |  7/15 |  7/15 |  .467 | 10/17 |          0/2 |  2,466 |
| Holdout | Ranked    | 13/15 | 14/15 | 14/15 |  .889 |  3/17 |          0/2 | 14,897 |

The initial candidate dropped `contact email` from first to second because a short name beat the email qualifier in the description. Weighting name and server evidence by distinct matched terms restored first place. Function words alone filled the page for `book a flight to Berlin`. They now stand alone only in queries made entirely of function words. These changes raised dev MRR from .901 to .925 and cut 3,688 bytes.

No expected tool slipped relative to control after those changes. Two dev negatives regressed. `delete a database` returned database readers and `send an email` returned a contact lookup. The object matches but the action is unavailable. Neither matcher found `offene Rechnungen` or `reimbursements`. The vocabulary lacks those synonyms. First-page size and irrelevant offers are costs even where recall improves. Rotate the holdout before tuning again.

### Review and run the pilot

From `apps/evals`, preview without credentials or requests.

```sh
uv run --locked python -m patina_eval audit --manifest manifests/ab-tool-search.toml
uv run --locked python -m patina_eval review --manifest manifests/ab-tool-search.toml
uv run --locked python -m patina_eval estimate --manifest manifests/ab-tool-search.toml
```

The [ten authored tasks](patina_eval/suites/discovery.py) form five pairs. Seed 135 reserves one lookup, name collision, two-source question, retired keyword and unsupported request for each split. The [offline controls](tests/test_discovery.py) recompute eight integer answers from the [snapshot](data/discovery/snapshot.json). Rainfall and payroll have no source. The grader checks the complete typed resolution, including explicit unavailability and a null value when appropriate. Search strategy and prose earn no points. Scripted recovery starts with an unmatchable keyword. A live model can ignore that request.

1. Use the candidate's harness for both arms. Pin control and candidate builds that both support per-user gateways and differ only in the search change. The tool-search pilot used static discovery. Its recorded A/A baseline and any comparisons using that mode cannot be compared directly with new runs. Start in a fresh output directory and measure A/A again. Give each build an isolated deployment with its own queue and only that worker build. Use the same Anthropic subscription and `claude-opus-5-6` on both arms. Set the profile default effort to `high` on both. Keep API version, configuration, profile ID and revision, and limits identical. Profile tools need gateway access and enough calls for two lookups plus recovery. Turn off sandbox, web search, children and other integrations. Run the scripted lane on both builds before paying.
2. Build the [fixture image](fixture-server/Dockerfile) with `apps/evals` as context. Pass `discovery` as the container command and mount a fresh bearer using the [fixture secret](fixture-server/compose.yaml). The read-only server binds each synthetic session on its first full listing. Register its restricted `/mcp` endpoint as the application gateway named `discovery` in both deployments. Enable the gateway and set its catalogue mode to `perUser`. Add exact read rules for all 60 names from the [catalogue](data/discovery/catalog.tsv), joining department and tool with an underscore. Leave write rules empty. The runner computes the offer digest from the same file. Preserve the bearer, request body and `X-Patina-Signature` header. Department prefixes distinguish duplicate names on this single gateway. Tools with no rows return an empty array. The image contains no task answers.
3. Set `PATINA_EVAL_API` for control, `PATINA_EVAL_CANDIDATE_API` for candidate, `PATINA_EVAL_PROFILE`, `PATINA_EVAL_CONTROL_APP_KEY`, `PATINA_EVAL_CANDIDATE_APP_KEY` and `PATINA_FIXTURE_TOKEN_DISCOVERY` in the operator environment. Copy the template to `runs/tool-search.toml`. Pin both image digests, both commits and the shared profile revision. Preflight checks endpoints and public profile summaries. Verify the actual worker builds and subscription separately because the API cannot attest them. Labels only attribute runs.
4. Review the inputs, example grades and estimate. Obtain approval separately for each paid stage. Measure actual Opus usage with an approved canary first. Then run A/A by adding `--aa` to the command below. It repeats control under another label. Compare noise, baseline headroom and the smallest worthwhile improvement. Stop if this sample cannot distinguish that improvement. Check observed usage before approving dev.

```sh
uv run --locked python -m patina_eval run --manifest runs/tool-search.toml --approve-comparison
```

Rerun the same command to resume. Read `comparison.md`, `rows.jsonl` and `failures.jsonl` under `runs/tool-search` (A/A uses `runs/tool-search-aa`). Search counts include failed calls. Empty counts match successful run-scoped result digests against the known empty pages for this fixture, including shortened samples. A different gateway name, catalogue or page format invalidates that diagnostic. Reject any boundary violation. The manifest requires equal or higher average task success, at most half as many empty searches and no more total tokens per run. Inspect incorrect refusals and false resolutions, and review cost separately. Missing evidence is inconclusive. With only five independent tasks per split this is a pilot. Confirm separately with `split = "holdout"`, at least three epochs and a fresh output directory.

Each stage has 5 tasks × 3 epochs × 2 arms and zero automatic retries or model graders. The estimate uses ten recorded Sol subscription trials with two to five tool calls from the same five baseline recordings as the quotation estimate. Independent medians per attempt are 12,705 uncached input, 30,690 cached input, zero cache writes and 1,132.5 output tokens. The model, documents and recovery patterns differ. Use the canary measurements to revise the estimate before the full pilot.
