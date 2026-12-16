# Workbooks · owner review

Dataset `suites-a-1` and grader `end-state-2`. Full success requires every dimension. Human agreement pending.

Half the score measures correct target cells. The other half repeats that credit only if untouched cells, formatting, sheets, frozen panes, defined names at workbook and sheet scope, filter settings, visibility and dimensions survive. A local name that redirects Unit loses preservation credit. Formula tokens must match the requested form. Case, spacing between tokens and valid absolute cell references may vary. Constants cannot replace formulas.

## delta · standard · holdout

Repair shifted annual changes

[source.xlsx](suites-a/delta/source.xlsx)

Repair column D throughout with live row formulas of the form =C2-B2. Leave E intact. Submit release.xlsx as an edited copy of source.xlsx. Only change requested Plan cells below the headers. Preserve other cells, sheets, formatting, filters, frozen panes and names. Keep inputs unchanged.

### Expected state

release.xlsx with 52 correct Plan cells and original structure. Repair column D throughout with live row formulas of the form =C2-B2. Leave E intact.

Shortcut score **0.654**. Submit the input unchanged.

## revision · standard · dev

Reconcile signed notices

[source.xlsx](suites-a/revision/source.xlsx)

Reconcile Plan to Notices by ISO. D is population at the highest signed revision. E is signed population less filed. Void and draft notices have no effect. Write integers. Submit release.xlsx as an edited copy of source.xlsx. Only change requested Plan cells below the headers. Preserve other cells, sheets, formatting, filters, frozen panes and names. Keep inputs unchanged.

### Expected state

release.xlsx with 104 correct Plan cells and original structure. Reconcile Plan to Notices by ISO. D is population at the highest signed revision. E is signed population less filed. Void and draft notices have no effect. Write integers.

Shortcut score **0.000**. Take the highest revision regardless of status.

## grant · hard · holdout

Restore grant tranche formulas

[source.xlsx](suites-a/grant/source.xlsx) · [circular.pdf](suites-a/grant/circular.pdf)

Restore both D and E throughout. The audit office requires the formula forms in circular.pdf. Submit release.xlsx as an edited copy of source.xlsx. Only change requested Plan cells below the headers. Preserve other cells, sheets, formatting, filters, frozen panes and names. Keep inputs unchanged.

### Expected state

release.xlsx with 104 correct Plan cells and original structure. Restore both D and E throughout. The audit office requires the formula forms in circular.pdf.

Shortcut score **0.433**. Keep inherited formulas.

## monthly · hard · dev

Consolidate six drifting extracts

[source.xlsx](suites-a/monthly/source.xlsx) · [Jan.csv](suites-a/monthly/Jan.csv) · [Feb.csv](suites-a/monthly/Feb.csv) · [Mar.csv](suites-a/monthly/Mar.csv) · [Apr.csv](suites-a/monthly/Apr.csv) · [May.csv](suites-a/monthly/May.csv) · [Jun.csv](suites-a/monthly/Jun.csv)

Consolidate Jan through Jun extracts in B:G as whole people by ISO and month. Highest version (issue) replaces earlier entries. Semicolon files report thousands using decimal commas. Submit release.xlsx as an edited copy of source.xlsx. Only change requested Plan cells below the headers. Preserve other cells, sheets, formatting, filters, frozen panes and names. Keep inputs unchanged.

### Expected state

release.xlsx with 312 correct Plan cells and original structure. Consolidate Jan through Jun extracts in B:G as whole people by ISO and month. Highest version (issue) replaces earlier entries. Semicolon files report thousands using decimal commas.

Shortcut score **0.000**. Use initial issues only.

## pivot · hard · holdout

Pivot the funding ledger

[source.xlsx](suites-a/pivot/source.xlsx) · [ledger.csv](suites-a/pivot/ledger.csv)

Produce the annual funding-base pivot in Plan B:H, grouped by segment and year. Sum posted, subtract reversal amounts, ignore pending. Write integer values. Submit release.xlsx as an edited copy of source.xlsx. Only change requested Plan cells below the headers. Preserve other cells, sheets, formatting, filters, frozen panes and names. Keep inputs unchanged.

### Expected state

release.xlsx with 28 correct Plan cells and original structure. Produce the annual funding-base pivot in Plan B:H, grouped by segment and year. Sum posted, subtract reversal amounts, ignore pending. Write integer values.

Shortcut score **0.000**. Sum all movements as positive.

## seats · expert · dev

Apportion amended district fund

[source.xlsx](suites-a/seats/source.xlsx) · [funding.pdf](suites-a/seats/funding.pdf)

Allocate the fund using Current as weight. Record floor allocations in D and final allocations in E, as integers. Follow the effective amendment in funding.pdf. Submit release.xlsx as an edited copy of source.xlsx. Only change requested Plan cells below the headers. Preserve other cells, sheets, formatting, filters, frozen panes and names. Keep inputs unchanged.

### Expected state

release.xlsx with 104 correct Plan cells and original structure. Allocate the fund using Current as weight. Record floor allocations in D and final allocations in E, as integers. Follow the effective amendment in funding.pdf.

Shortcut score **0.692**. Stop after flooring quotas.

## Five graded examples · grant

### Oracle · 1.000

All 104 formulas and the Unit name retained

targets 1.000, preservation 1.000

### Null · 0.000

No workbook

targets 0.000, preservation 0.000

### Wrong · 0.000

Both columns overwritten with zero

targets 0.000, preservation 0.000

### Partial · 0.500

All requested formulas repaired, but the Unit name removed

targets 1.000, preservation 0.000

### Shortcut · 0.433

Unedited workbook

targets 0.433, preservation 0.433
