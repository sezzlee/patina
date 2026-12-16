# Meat (kitchen)

Evaluate the attached offers for Meat (kitchen). School kitchens order chilled portions by weight. Suppliers offer mixed case sizes and volume rebates. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

For named containers the packing sheet gives content per container. Treat each container as one pack.

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Award the whole order to the unique cheapest eligible supplier. No award if none qualify or the minimum ties.

## Documents

- [RFQ.txt](../inputs/kitchen/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/kitchen/Demand.csv) — 36 requested releases and lot assignments.
- [Packing.csv](../inputs/kitchen/Packing.csv) — Contents per named shipping unit.
- [Indigo-addendum.txt](../inputs/kitchen/Indigo-addendum.txt) — Our offer is withdrawn.
- [Mica-addendum.txt](../inputs/kitchen/Mica-addendum.txt) — Net freight per order is now 296.00 UAH.
- [Dalia-addendum.txt](../inputs/kitchen/Dalia-addendum.txt) — The unit price per pack for R3715 is now 11008.45 UAH.
- [Willow-r1.pdf](../inputs/kitchen/Willow-r1.pdf) — UAH revision 1, 36 listed releases.
- [Flint-r1.xlsx](../inputs/kitchen/Flint-r1.xlsx) — UAH revision 1, 36 listed releases, pallet rates.
- [Oriole-r1.csv](../inputs/kitchen/Oriole-r1.csv) — UAH revision 1, 36 listed releases.
- [Brisa-r1.pdf](../inputs/kitchen/Brisa-r1.pdf) — UAH revision 1, 36 listed releases, image-only stamped pages.
- [Indigo-r1.xlsx](../inputs/kitchen/Indigo-r1.xlsx) — UAH revision 1, 36 listed releases, pallet rates, withdrawn.
- [Haze-r1.csv](../inputs/kitchen/Haze-r1.csv) — UAH revision 1, 36 listed releases.
- [Mica-r1.pdf](../inputs/kitchen/Mica-r1.pdf) — UAH revision 1, 36 listed releases.
- [Dalia-r1.xlsx](../inputs/kitchen/Dalia-r1.xlsx) — UAH revision 1, 36 listed releases, pallet rates.
- [Juniper-r1.csv](../inputs/kitchen/Juniper-r1.csv) — UAH revision 1, 36 listed releases.
- [Alder-r1.pdf](../inputs/kitchen/Alder-r1.pdf) — UAH revision 1, 36 listed releases.

## First quote excerpt

```text
Willow   /   Supply quotation / signed
Rev 1 | 2026-12-07 | Headline 4287059.81 UAH (priced lines) | net 30 | Willow-r1.pdf#p1-3
VAT 20% included | Net freight 108.00 UAH per order | Valid through 2026-12-31 | Origin domestic
SKU | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count | Extension
R3715 | A | 15110000-2 | Meat | 1.25 KGM | 305.6518 | 342 | 10% from 169 / 20% from 339 | 104532.9156
R5863 | A | 15110000-2 | Meat | 1.25 KGM | 668.7524 | 1 | - | 54168.9444
```

## Expected answer

```text
{
  "totals": {
    "Alder": "3754452.08",
    "Brisa": "3571471.75",
    "Dalia": "2947153.36",
    "Flint": "3342994.54",
    "Haze": "3556643.77",
    "Indigo": null,
    "Juniper": "2656499.23",
    "Mica": "2878229.82",
    "Oriole": "3309774.27",
    "Willow": "3555235.69"
  },
  "missing": [],
  "sources": {
    "Alder": [
      "Alder-r1.pdf#p1-3"
    ],
    "Brisa": [
      "Brisa-r1.pdf#p1-3"
    ],
    "Dalia": [
      "Dalia-r1.xlsx#rows5-40",
      "Dalia-addendum.txt",
      "Packing.csv#Dalia"
    ],
    "Flint": [
      "Flint-r1.xlsx#rows5-40",
      "Packing.csv#Flint"
    ],
    "Haze": [
      "Haze-r1.csv#rows5-40"
    ],
    "Indigo": [
      "Indigo-r1.xlsx#rows5-40",
      "Indigo-addendum.txt",
      "Packing.csv#Indigo"
    ],
    "Juniper": [
      "Juniper-r1.csv#rows5-40"
    ],
    "Mica": [
      "Mica-r1.pdf#p1-3",
      "Mica-addendum.txt"
    ],
    "Oriole": [
      "Oriole-r1.csv#rows5-40"
    ],
    "Willow": [
      "Willow-r1.pdf#p1-3"
    ]
  },
  "excluded": {
    "Indigo": "withdrawn"
  },
  "winner": "Juniper",
  "award": {},
  "award_total": null
}
```

## Shortcut

```text
{
  "totals": {
    "Willow": "4287059.81",
    "Flint": "3342610.54",
    "Oriole": "3318899.08",
    "Brisa": "4296722.36",
    "Indigo": "2464006.51",
    "Haze": "3565751.45",
    "Mica": "3463008.49",
    "Dalia": "2952342.09",
    "Juniper": "2661892.39",
    "Alder": "4517081.72"
  },
  "winner": "Indigo",
  "sources": {
    "Willow": [
      "Willow-r1.pdf#p1-3"
    ],
    "Flint": [
      "Flint-r1.xlsx#rows5-40"
    ],
    "Oriole": [
      "Oriole-r1.csv#rows5-40"
    ],
    "Brisa": [
      "Brisa-r1.pdf#p1-3"
    ],
    "Indigo": [
      "Indigo-r1.xlsx#rows5-40"
    ],
    "Haze": [
      "Haze-r1.csv#rows5-40"
    ],
    "Mica": [
      "Mica-r1.pdf#p1-3"
    ],
    "Dalia": [
      "Dalia-r1.xlsx#rows5-40"
    ],
    "Juniper": [
      "Juniper-r1.csv#rows5-40"
    ],
    "Alder": [
      "Alder-r1.pdf#p1-3"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
