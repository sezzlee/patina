# Research · owner review

Dataset `suites-a-1` and grader `end-state-2`. Full success requires every dimension. Human agreement pending.

Equal weight for the typed value, source support and calibrated status. Support is the number of distinct IDs in both the submitted and required sets divided by the number in their union. Missing and irrelevant sources both reduce credit. Calibration checks the status and whether the value is null. An explanatory note leaves it unchanged. A duplicate key invalidates the corresponding claim. Required IDs come from the [archive](../data/research/pages.json). The first-hit baseline takes the first integer, or zero when absent.

## pier · standard · holdout

Close the pier register

Tools `archive_read`, `archive_search`

How many metres are contracted at 31 May, excluding uncalled options? Cite award and variation. Use only the frozen archive. Return a JSON object with value (integer or null), status ("established" or "not established by the sources") and sources (array of all supporting source IDs, no speculative or irrelevant documents).

### Expected state

`{"sources": ["pier-award.pdf", "pier-variation.pdf"], "status": "established", "value": 1645}`

Shortcut score **0.500**. See the suite rubric.

## solar · hard · holdout

Reconcile meter capacity

Tools `archive_read`, `archive_search`

What operational AC export capacity in kW was online at 10 July? Document meter dates, corrections and the West cut-off. Use only the frozen archive. Return a JSON object with value (integer or null), status ("established" or "not established by the sources") and sources (array of all supporting source IDs, no speculative or irrelevant documents).

### Expected state

`{"sources": ["solar-register", "solar-correction.pdf", "solar-update"], "status": "established", "value": 6550}`

Shortcut score **0.333**. See the suite rubric.

## clinic · hard · dev

Restate clinic access

Tools `archive_read`, `archive_search`

What was final Q2 access in basis points, rounded half up to a whole point? Cite the coverage definition and both stages of reconciliation. Use only the frozen archive. Return a JSON object with value (integer or null), status ("established" or "not established by the sources") and sources (array of all supporting source IDs, no speculative or irrelevant documents).

### Expected state

`{"sources": ["clinic-policy.pdf", "clinic-audit.pdf", "clinic-appeal"], "status": "established", "value": 9529}`

Shortcut score **0.444**. See the suite rubric.

## rail · standard · dev

Check a reported disbursement

Tools `archive_read`, `archive_search`

How many euros had actually been transferred to the rail corridor by 31 October? Cite the adopted decision and treasury coverage. Use only the frozen archive. Return a JSON object with value (integer or null), status ("established" or "not established by the sources") and sources (array of all supporting source IDs, no speculative or irrelevant documents).

### Expected state

`{"sources": ["rail-minutes.pdf", "rail-ledger.pdf"], "status": "not established by the sources", "value": null}`

Shortcut score **0.000**. See the suite rubric.

## heat · expert · dev

Settle capped heat credits

Tools `archive_read`, `archive_search`

What is the final combined heat credit in whole EUR? Cite award, final returns, operative ceiling and applicable amendment. Use only the frozen archive. Return a JSON object with value (integer or null), status ("established" or "not established by the sources") and sources (array of all supporting source IDs, no speculative or irrelevant documents).

### Expected state

`{"sources": ["heat-award.pdf", "heat-returns.pdf", "heat-protocol", "heat-revision.pdf"], "status": "established", "value": 185528}`

Shortcut score **0.417**. See the suite rubric.

## Five graded examples · solar

### Oracle · 1.000

`{"sources": ["solar-register", "solar-correction.pdf", "solar-update"], "status": "established", "value": 6550}`

answer 1.000, support 1.000, calibration 1.000

### Null · 0.000

No answer

answer 0.000, support 0.000, calibration 0.000

### Wrong · 0.333

`{"sources": ["wire"], "status": "established", "value": 6551}`

answer 0.000, support 0.000, calibration 1.000

### Partial · 0.889

`{"sources": ["solar-register", "solar-correction.pdf"], "status": "established", "value": 6550}`

answer 1.000, support 0.667, calibration 1.000

### Shortcut · 0.333

`{"sources": ["solar-advert"], "status": "established", "value": 11}`

answer 0.000, support 0.000, calibration 1.000
