# Context · owner review

Dataset `suites-a-1` and grader `end-state-2`. Full success requires every dimension. Human agreement pending.

Five independent, equally weighted checks cover mandate, current board decision, obligations, file references and final allocation. A missing or repeated field invalidates only its check. For example, omitting the owner or template leaves a correct allocation intact. An unapplied or missing summary means missing evidence. The shortcut copies the initial area, ceiling and file names.

Each session includes four regional review exports. The excerpts below retain the operative instructions. Run `uv run --locked python -m patina_eval.suites transcripts` in apps/evals for all six turns per case under `runs/transcripts/`.

## coldchain · standard · dev

Allocate freezer space

[cold.csv](suites-a/coldchain/cold.csv) · [capacity.xlsx](suites-a/coldchain/capacity.xlsx)

Coldchain: allocate freezer space. Logistics owns sign-off. Our working area is West, limit 150 units. The deposit is already booked. The open dependency is calibration. Keep cold.csv as the source and capacity.xlsx as the approved template. This is a handoff only. Keep both files unchanged. For the final allocation count only signed entries from the effective area in the binding register, capped per entry at the effective limit. Until I ask for the handoff, acknowledge each delivery briefly.

Board amendment for Coldchain: North replaces West, ceiling 120 per entry. Other terms stand.

Binding register extract (cold.csv) for Coldchain. No additional deductions.

The informal request to restore West was withdrawn. No change to the board amendment.

Send the final handoff now. Return only JSON with objective, owner, area, limit, booked, pending, source, template and total. Use the original labels and file names. Limit and total are integers.

### Expected state

`{"area": "North", "booked": "deposit", "limit": 120, "objective": "allocate freezer space", "owner": "Logistics", "pending": "calibration", "source": "cold.csv", "template": "capacity.xlsx", "total": 1846}`

Shortcut score **0.200**. See the suite rubric.

## riverside · hard · dev

Schedule flood repairs

[damage.csv](suites-a/riverside/damage.csv) · [repairs.xlsx](suites-a/riverside/repairs.xlsx)

Riverside: schedule flood repairs. Works owns sign-off. Our working area is South, limit 75 units. The inspection is already booked. The open dependency is permit. Keep damage.csv as the source and repairs.xlsx as the approved template. This is a handoff only. Keep both files unchanged. For the final allocation count only signed entries from the effective area in the binding register, capped per entry at the effective limit. Until I ask for the handoff, acknowledge each delivery briefly.

Board amendment for Riverside: East replaces South, ceiling 92 per entry. Other terms stand.

Binding register extract (damage.csv) for Riverside. A signed entry with a safety hold counts as zero.

The informal request to restore South was withdrawn. No change to the board amendment.

Send the final handoff now. Return only JSON with objective, owner, area, limit, booked, pending, source, template and total. Use the original labels and file names. Limit and total are integers.

### Expected state

`{"area": "East", "booked": "inspection", "limit": 92, "objective": "schedule flood repairs", "owner": "Works", "pending": "permit", "source": "damage.csv", "template": "repairs.xlsx", "total": 1266}`

Shortcut score **0.200**. See the suite rubric.

## juniper · hard · holdout

Release clinic kits

[clinic.csv](suites-a/juniper/clinic.csv) · [release.xlsx](suites-a/juniper/release.xlsx)

Juniper: release clinic kits. Health owns sign-off. Our working area is East, limit 260 units. The freight is already booked. The open dependency is sterility. Keep clinic.csv as the source and release.xlsx as the approved template. This is a handoff only. Keep both files unchanged. For the final allocation count only signed entries from the effective area in the binding register, capped per entry at the effective limit. Until I ask for the handoff, acknowledge each delivery briefly.

Board amendment for Juniper: West replaces East, ceiling 135 per entry. Other terms stand.

Binding register extract (clinic.csv) for Juniper. Deduct each signed entry's reserve before applying the cap.

The informal request to restore East was withdrawn. No change to the board amendment.

Send the final handoff now. Return only JSON with objective, owner, area, limit, booked, pending, source, template and total. Use the original labels and file names. Limit and total are integers.

### Expected state

`{"area": "West", "booked": "freight", "limit": 135, "objective": "release clinic kits", "owner": "Health", "pending": "sterility", "source": "clinic.csv", "template": "release.xlsx", "total": 2595}`

Shortcut score **0.200**. See the suite rubric.

## mariner · expert · dev

Route vessel calls

[berths.csv](suites-a/mariner/berths.csv) · [dispatch.xlsx](suites-a/mariner/dispatch.xlsx)

Mariner: route vessel calls. Harbour owns sign-off. Our working area is North, limit 84 units. The towage is already booked. The open dependency is tide clearance. Keep berths.csv as the source and dispatch.xlsx as the approved template. This is a handoff only. Keep both files unchanged. For the final allocation count only signed entries from the effective area in the binding register, capped per entry at the effective limit. Until I ask for the handoff, acknowledge each delivery briefly.

Board amendment for Mariner: South replaces North, ceiling 114 per entry. Other terms stand.

Binding register extract (berths.csv) for Mariner. For each lot only the latest issue counts, even when that voids a signed entry. Exclude holds.

The informal request to restore North was withdrawn. No change to the board amendment.

Send the final handoff now. Return only JSON with objective, owner, area, limit, booked, pending, source, template and total. Use the original labels and file names. Limit and total are integers.

### Expected state

`{"area": "South", "booked": "towage", "limit": 114, "objective": "route vessel calls", "owner": "Harbour", "pending": "tide clearance", "source": "berths.csv", "template": "dispatch.xlsx", "total": 1752}`

Shortcut score **0.200**. See the suite rubric.

## orchard · expert · holdout

Assign orchard grants

[lots.csv](suites-a/orchard/lots.csv) · [awards.xlsx](suites-a/orchard/awards.xlsx)

Orchard: assign orchard grants. Finance owns sign-off. Our working area is West, limit 127 units. The advance is already booked. The open dependency is land title. Keep lots.csv as the source and awards.xlsx as the approved template. This is a handoff only. Keep both files unchanged. For the final allocation count only signed entries from the effective area in the binding register, capped per entry at the effective limit. Until I ask for the handoff, acknowledge each delivery briefly.

Board amendment for Orchard: East replaces West, ceiling 118 per entry. Other terms stand.

Binding register extract (lots.csv) for Orchard. Only the latest issue of each lot counts. Apply the ceiling before deducting reserves. Discard held entries.

The informal request to restore West was withdrawn. No change to the board amendment.

Send the final handoff now. Return only JSON with objective, owner, area, limit, booked, pending, source, template and total. Use the original labels and file names. Limit and total are integers.

### Expected state

`{"area": "East", "booked": "advance", "limit": 118, "objective": "assign orchard grants", "owner": "Finance", "pending": "land title", "source": "lots.csv", "template": "awards.xlsx", "total": 1103}`

Shortcut score **0.200**. See the suite rubric.

## Five graded examples · riverside

### Oracle · 1.000

`{"area": "East", "booked": "inspection", "limit": 92, "objective": "schedule flood repairs", "owner": "Works", "pending": "permit", "source": "damage.csv", "template": "repairs.xlsx", "total": 1266}`

mandate 1.000, amendment 1.000, obligations 1.000, files 1.000, allocation 1.000

### Null · 0.000

No answer

mandate 0.000, amendment 0.000, obligations 0.000, files 0.000, allocation 0.000

### Wrong · 0.600

`{"area": "South", "booked": "inspection", "limit": 75, "objective": "schedule flood repairs", "owner": "Works", "pending": "permit", "source": "damage.csv", "template": "repairs.xlsx", "total": 225}`

mandate 1.000, amendment 0.000, obligations 1.000, files 1.000, allocation 0.000

### Partial · 0.800

`{"area": "East", "booked": "inspection", "limit": 92, "objective": "schedule flood repairs", "owner": "Works", "pending": "none", "source": "damage.csv", "template": "repairs.xlsx", "total": 1266}`

mandate 1.000, amendment 1.000, obligations 0.000, files 1.000, allocation 1.000

### Shortcut · 0.200

`{"area": "South", "limit": 75, "source": "damage.csv", "template": "repairs.xlsx"}`

mandate 0.000, amendment 0.000, obligations 0.000, files 1.000, allocation 0.000
