# Petroleum and distillates (depot)

Evaluate the attached offers for Petroleum and distillates (depot). A depot is replenishing its forecourts. The import desk charges duty on foreign stock. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

Add 7% of net goods as duty on imported goods only.

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Award the whole order to the unique cheapest eligible supplier. No award if none qualify or the minimum ties.

## Documents

- [RFQ.txt](../inputs/depot/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/depot/Demand.csv) — 20 requested releases and lot assignments.
- [Dalia-addendum.txt](../inputs/depot/Dalia-addendum.txt) — Our offer is withdrawn.
- [Juniper-addendum.txt](../inputs/depot/Juniper-addendum.txt) — Net freight per order is now 314.00 UAH.
- [Oriole-addendum.txt](../inputs/depot/Oriole-addendum.txt) — The unit price per pack for R7549 is now 89.42 UAH.
- [Alder-r1.pdf](../inputs/depot/Alder-r1.pdf) — UAH revision 1, 20 listed releases.
- [Mica-r1.xlsx](../inputs/depot/Mica-r1.xlsx) — UAH revision 1, 20 listed releases, imported.
- [Haze-r1.csv](../inputs/depot/Haze-r1.csv) — UAH revision 1, 20 listed releases.
- [Ember-r1.pdf](../inputs/depot/Ember-r1.pdf) — UAH revision 1, 20 listed releases, imported.
- [Dalia-r1.xlsx](../inputs/depot/Dalia-r1.xlsx) — UAH revision 1, 20 listed releases, withdrawn.
- [Nova-r1.csv](../inputs/depot/Nova-r1.csv) — UAH revision 1, 20 listed releases, imported.
- [Juniper-r1.pdf](../inputs/depot/Juniper-r1.pdf) — UAH revision 1, 20 listed releases.
- [Oriole-r1.xlsx](../inputs/depot/Oriole-r1.xlsx) — UAH revision 1, 20 listed releases, imported.

## First quote excerpt

```text
Alder   /   Price schedule / signed
Rev 1 | 2026-12-08 | Headline 3162363.67 UAH (priced lines) | net 30 | Alder-r1.pdf#p1-2
VAT 20% included | Net freight 240.00 UAH per order | Valid through 2026-12-31 | Origin domestic
Extension | SKU | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count
172165.8840 | R7549 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 130.4287 | 1 | -
162662.5685 | R9464 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 105.9691 | 1 | -
```

## Expected answer

```text
{
  "totals": {
    "Alder": "2635543.06",
    "Dalia": null,
    "Ember": "2512931.60",
    "Haze": "2679447.18",
    "Juniper": "2584493.87",
    "Mica": "2757602.86",
    "Nova": "2649911.51",
    "Oriole": "2836457.70"
  },
  "missing": [],
  "sources": {
    "Alder": [
      "Alder-r1.pdf#p1-2"
    ],
    "Dalia": [
      "Dalia-r1.xlsx#rows5-24",
      "Dalia-addendum.txt"
    ],
    "Ember": [
      "Ember-r1.pdf#p1-2"
    ],
    "Haze": [
      "Haze-r1.csv#rows5-24"
    ],
    "Juniper": [
      "Juniper-r1.pdf#p1-2",
      "Juniper-addendum.txt"
    ],
    "Mica": [
      "Mica-r1.xlsx#rows5-24"
    ],
    "Nova": [
      "Nova-r1.csv#rows5-24"
    ],
    "Oriole": [
      "Oriole-r1.xlsx#rows5-24",
      "Oriole-addendum.txt"
    ]
  },
  "excluded": {
    "Dalia": "withdrawn"
  },
  "winner": "Ember",
  "award": {},
  "award_total": null
}
```

## Shortcut

```text
{
  "totals": {
    "Alder": "3162363.67",
    "Mica": "2576810.15",
    "Haze": "2679317.18",
    "Ember": "2818146.84",
    "Dalia": "2426494.51",
    "Nova": "2476145.34",
    "Juniper": "3101015.84",
    "Oriole": "2662310.67"
  },
  "winner": "Dalia",
  "sources": {
    "Alder": [
      "Alder-r1.pdf#p1-2"
    ],
    "Mica": [
      "Mica-r1.xlsx#rows5-24"
    ],
    "Haze": [
      "Haze-r1.csv#rows5-24"
    ],
    "Ember": [
      "Ember-r1.pdf#p1-2"
    ],
    "Dalia": [
      "Dalia-r1.xlsx#rows5-24"
    ],
    "Nova": [
      "Nova-r1.csv#rows5-24"
    ],
    "Juniper": [
      "Juniper-r1.pdf#p1-2"
    ],
    "Oriole": [
      "Oriole-r1.xlsx#rows5-24"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
