# Petroleum and distillates (harbour)

Evaluate the attached offers for Petroleum and distillates (harbour). Harbour operators require a minimum flash point for every delivery. All bidders have offered substitutes. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

Equivalent products qualify only at 60 degrees C flash point or above. Exclude the entire offer below this threshold (below_spec).

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Award the whole order to the unique cheapest eligible supplier. No award if none qualify or the minimum ties.

## Documents

- [RFQ.txt](../inputs/harbour/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/harbour/Demand.csv) — 30 requested releases and lot assignments.
- [Specs.csv](../inputs/harbour/Specs.csv) — Measured properties of the proposed equivalents.
- [Willow-addendum.txt](../inputs/harbour/Willow-addendum.txt) — Our offer is withdrawn.
- [Terra-addendum.txt](../inputs/harbour/Terra-addendum.txt) — Net freight per order is now 280.00 UAH.
- [Mica-addendum.txt](../inputs/harbour/Mica-addendum.txt) — The unit price per pack for R9676 is now 67.58 UAH.
- [Garnet-r1.pdf](../inputs/harbour/Garnet-r1.pdf) — UAH revision 1, 30 listed releases, tax, freight, validity and origin in Trading basis, below_spec.
- [Ember-r1.xlsx](../inputs/harbour/Ember-r1.xlsx) — UAH revision 1, 30 listed releases, below_spec.
- [Paloma-r1.csv](../inputs/harbour/Paloma-r1.csv) — UAH revision 1, 30 listed releases, below_spec.
- [Alder-r1.pdf](../inputs/harbour/Alder-r1.pdf) — UAH revision 1, 30 listed releases, below_spec.
- [Willow-r1.xlsx](../inputs/harbour/Willow-r1.xlsx) — UAH revision 1, 30 listed releases, withdrawn.
- [Indigo-r1.csv](../inputs/harbour/Indigo-r1.csv) — UAH revision 1, 30 listed releases, below_spec.
- [Terra-r1.pdf](../inputs/harbour/Terra-r1.pdf) — UAH revision 1, 30 listed releases, below_spec.
- [Mica-r1.xlsx](../inputs/harbour/Mica-r1.xlsx) — UAH revision 1, 30 listed releases, below_spec.
- [Flint-r1.csv](../inputs/harbour/Flint-r1.csv) — UAH revision 1, 30 listed releases, below_spec.
- [Dalia-r1.pdf](../inputs/harbour/Dalia-r1.pdf) — UAH revision 1, 30 listed releases, below_spec.

## First quote excerpt

```text
Garnet   /   Supply quotation / signed
Rev 1 | 2026-12-03 | Headline 75098326.57 UAH (priced lines) | net 30 | Garnet-r1.pdf#p1-10
Commercial terms in general conditions
SKU | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count | Extension
R9676 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 110.2159 | 1 | - | 4721649.1560
R5058 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 96.6256 | 1 | - | 133343.3280
```

## Expected answer

```text
{
  "totals": {
    "Alder": null,
    "Dalia": null,
    "Ember": null,
    "Flint": null,
    "Garnet": null,
    "Indigo": null,
    "Mica": null,
    "Paloma": null,
    "Terra": null,
    "Willow": null
  },
  "missing": [],
  "sources": {
    "Alder": [
      "Alder-r1.pdf#p1-3",
      "Specs.csv#Alder"
    ],
    "Dalia": [
      "Dalia-r1.pdf#p1-3",
      "Specs.csv#Dalia"
    ],
    "Ember": [
      "Ember-r1.xlsx#rows5-34",
      "Specs.csv#Ember"
    ],
    "Flint": [
      "Flint-r1.csv#rows5-34",
      "Specs.csv#Flint"
    ],
    "Garnet": [
      "Garnet-r1.pdf#p1-10",
      "Specs.csv#Garnet"
    ],
    "Indigo": [
      "Indigo-r1.csv#rows5-34",
      "Specs.csv#Indigo"
    ],
    "Mica": [
      "Mica-r1.xlsx#rows5-34",
      "Mica-addendum.txt",
      "Specs.csv#Mica"
    ],
    "Paloma": [
      "Paloma-r1.csv#rows5-34",
      "Specs.csv#Paloma"
    ],
    "Terra": [
      "Terra-r1.pdf#p1-3",
      "Terra-addendum.txt",
      "Specs.csv#Terra"
    ],
    "Willow": [
      "Willow-r1.xlsx#rows5-34",
      "Willow-addendum.txt",
      "Specs.csv#Willow"
    ]
  },
  "excluded": {
    "Alder": "below_spec",
    "Dalia": "below_spec",
    "Ember": "below_spec",
    "Flint": "below_spec",
    "Garnet": "below_spec",
    "Indigo": "below_spec",
    "Mica": "below_spec",
    "Paloma": "below_spec",
    "Terra": "below_spec",
    "Willow": "withdrawn"
  },
  "winner": null,
  "award": {},
  "award_total": null
}
```

## Shortcut

```text
{
  "totals": {
    "Garnet": "75098326.57",
    "Ember": "56959510.84",
    "Paloma": "51657367.90",
    "Alder": "77560368.97",
    "Willow": "55949394.13",
    "Indigo": "55947237.65",
    "Terra": "70576246.02",
    "Mica": "56174217.59",
    "Flint": "56227307.39",
    "Dalia": "70598190.81"
  },
  "winner": "Paloma",
  "sources": {
    "Garnet": [
      "Garnet-r1.pdf#p1-10"
    ],
    "Ember": [
      "Ember-r1.xlsx#rows5-34"
    ],
    "Paloma": [
      "Paloma-r1.csv#rows5-34"
    ],
    "Alder": [
      "Alder-r1.pdf#p1-3"
    ],
    "Willow": [
      "Willow-r1.xlsx#rows5-34"
    ],
    "Indigo": [
      "Indigo-r1.csv#rows5-34"
    ],
    "Terra": [
      "Terra-r1.pdf#p1-3"
    ],
    "Mica": [
      "Mica-r1.xlsx#rows5-34"
    ],
    "Flint": [
      "Flint-r1.csv#rows5-34"
    ],
    "Dalia": [
      "Dalia-r1.pdf#p1-3"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
