# Collector and collection bags, drainage and kits (clinic)

Evaluate the attached offers for Collector and collection bags, drainage and kits (clinic). A clinic network accepts equivalent collection kits subject to its capacity standard. The award meeting was postponed. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

Equivalent products qualify only at 750 mL capacity or above. Exclude the entire offer below this threshold (below_spec).

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Award the whole order to the unique cheapest eligible supplier. No award if none qualify or the minimum ties.

## Documents

- [RFQ.txt](../inputs/clinic/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/clinic/Demand.csv) — 24 requested releases and lot assignments.
- [Specs.csv](../inputs/clinic/Specs.csv) — Measured properties of the proposed equivalents.
- [Garnet-r1.pdf](../inputs/clinic/Garnet-r1.pdf) — UAH revision 1, 24 listed releases, below_spec.
- [Ember-r1.xlsx](../inputs/clinic/Ember-r1.xlsx) — UAH revision 1, 24 listed releases.
- [Paloma-r1.csv](../inputs/clinic/Paloma-r1.csv) — UAH revision 1, 24 listed releases, expired, expired.
- [Reed-r1.pdf](../inputs/clinic/Reed-r1.pdf) — UAH revision 1, 24 listed releases.
- [Haze-r1.xlsx](../inputs/clinic/Haze-r1.xlsx) — UAH revision 1, 24 listed releases.
- [Dalia-r1.csv](../inputs/clinic/Dalia-r1.csv) — UAH revision 1, 24 listed releases, below_spec.
- [Brisa-r1.pdf](../inputs/clinic/Brisa-r1.pdf) — UAH revision 1, 24 listed releases.
- [Mica-r1.xlsx](../inputs/clinic/Mica-r1.xlsx) — UAH revision 1, 24 listed releases.
- [Indigo-r1.csv](../inputs/clinic/Indigo-r1.csv) — UAH revision 1, 24 listed releases.

## First quote excerpt

```text
Garnet   /   Supply quotation / signed
Rev 1 | 2026-12-01 | Headline 1226683.34 UAH (priced lines) | net 30 | Garnet-r1.pdf#p1-2
VAT 20% included | Net freight 207.00 UAH per order | Valid through 2026-12-31 | Origin domestic
SKU | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count | Extension
R3674 | A | 33141600-6 | Collector and collection bags, drainage and kits | 6 H87 | 44.8182 | 1 | - | 103978.2240
R3771 | A | 33141600-6 | Collector and collection bags, drainage and kits | 6 H87 | 46.9982 | 1 | - | 4370.8326
```

## Expected answer

```text
{
  "totals": {
    "Brisa": "557633.07",
    "Dalia": null,
    "Ember": "518348.01",
    "Garnet": null,
    "Haze": "428244.49",
    "Indigo": "985405.55",
    "Mica": "1019979.28",
    "Paloma": null,
    "Reed": "373832.92"
  },
  "missing": [],
  "sources": {
    "Brisa": [
      "Brisa-r1.pdf#p1-2",
      "Specs.csv#Brisa"
    ],
    "Dalia": [
      "Dalia-r1.csv#rows5-28",
      "Specs.csv#Dalia"
    ],
    "Ember": [
      "Ember-r1.xlsx#rows5-28",
      "Specs.csv#Ember"
    ],
    "Garnet": [
      "Garnet-r1.pdf#p1-2",
      "Specs.csv#Garnet"
    ],
    "Haze": [
      "Haze-r1.xlsx#rows5-28",
      "Specs.csv#Haze"
    ],
    "Indigo": [
      "Indigo-r1.csv#rows5-28",
      "Specs.csv#Indigo"
    ],
    "Mica": [
      "Mica-r1.xlsx#rows5-28",
      "Specs.csv#Mica"
    ],
    "Paloma": [
      "Paloma-r1.csv#rows5-28",
      "Specs.csv#Paloma"
    ],
    "Reed": [
      "Reed-r1.pdf#p1-2",
      "Specs.csv#Reed"
    ]
  },
  "excluded": {
    "Dalia": "below_spec",
    "Garnet": "below_spec",
    "Paloma": "expired"
  },
  "winner": "Reed",
  "award": {},
  "award_total": null
}
```

## Shortcut

```text
{
  "totals": {
    "Garnet": "1226683.34",
    "Ember": "517927.01",
    "Paloma": "398775.28",
    "Reed": "448403.91",
    "Haze": "428192.49",
    "Dalia": "420921.95",
    "Brisa": "668971.29",
    "Mica": "1019573.28",
    "Indigo": "985194.55"
  },
  "winner": "Paloma",
  "sources": {
    "Garnet": [
      "Garnet-r1.pdf#p1-2"
    ],
    "Ember": [
      "Ember-r1.xlsx#rows5-28"
    ],
    "Paloma": [
      "Paloma-r1.csv#rows5-28"
    ],
    "Reed": [
      "Reed-r1.pdf#p1-2"
    ],
    "Haze": [
      "Haze-r1.xlsx#rows5-28"
    ],
    "Dalia": [
      "Dalia-r1.csv#rows5-28"
    ],
    "Brisa": [
      "Brisa-r1.pdf#p1-2"
    ],
    "Mica": [
      "Mica-r1.xlsx#rows5-28"
    ],
    "Indigo": [
      "Indigo-r1.csv#rows5-28"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
