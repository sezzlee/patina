# Cereals and potatoes (pantry)

Evaluate the attached offers for Cereals and potatoes (pantry). Food stores are reconciling a grain framework against a distributor list. Report every price gap and any failed quality tests. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

For named containers the packing sheet gives content per container. Treat each container as one pack.

Equivalent products qualify only at 97 % grain purity or above. Exclude the entire offer below this threshold (below_spec).

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Award the whole order to the unique cheapest eligible supplier. No award if none qualify or the minimum ties.

## Documents

- [RFQ.txt](../inputs/pantry/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/pantry/Demand.csv) — 48 requested releases and lot assignments.
- [Specs.csv](../inputs/pantry/Specs.csv) — Measured properties of the proposed equivalents.
- [Packing.csv](../inputs/pantry/Packing.csv) — Contents per named shipping unit.
- [Cedar-addendum.txt](../inputs/pantry/Cedar-addendum.txt) — Our offer is withdrawn.
- [Haze-addendum.txt](../inputs/pantry/Haze-addendum.txt) — Net freight per order is now 680.00 UAH.
- [Yarrow-addendum.txt](../inputs/pantry/Yarrow-addendum.txt) — The unit price per pack for R6070 is now 2658.58 UAH.
- [Flint-r1.pdf](../inputs/pantry/Flint-r1.pdf) — UAH revision 1, 48 listed releases, below_spec.
- [Brisa-r1.xlsx](../inputs/pantry/Brisa-r1.xlsx) — UAH revision 1, 1,200 catalogue rows covering 48 releases, pallet rates.
- [Linden-r1.csv](../inputs/pantry/Linden-r1.csv) — UAH revision 1, 48 listed releases, one price pending.
- [Reed-r1.pdf](../inputs/pantry/Reed-r1.pdf) — UAH revision 1, 48 listed releases, unconfirmed freight.
- [Cedar-r1.xlsx](../inputs/pantry/Cedar-r1.xlsx) — UAH revision 1, 48 listed releases, pallet rates, withdrawn.
- [Mica-r1.csv](../inputs/pantry/Mica-r1.csv) — UAH revision 1, 48 listed releases, below_spec.
- [Haze-r1.pdf](../inputs/pantry/Haze-r1.pdf) — UAH revision 1, 48 listed releases.
- [Yarrow-r1.xlsx](../inputs/pantry/Yarrow-r1.xlsx) — UAH revision 1, 48 listed releases, pallet rates.

## First quote excerpt

```text
Flint   /   Supply quotation / signed
Rev 1 | 2026-12-08 | Headline 55455262.52 UAH (priced lines) | net 30 | Flint-r1.pdf#p1-4
VAT 20% included | Net freight 316.00 UAH per order | Valid through 2026-12-31 | Origin domestic
SKU | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count | Extension
R6070 | A | 03210000-6 | Cereals and potatoes | 1.25 KGM | 42.0885 | 26690 | 10% from 13343 / 20% from 26686 | 1123342.0650
R8819 | A | 03210000-6 | Cereals and potatoes | 1.25 KGM | 129.1842 | 1 | - | 590630.1624
```

## Expected answer

```text
{
  "totals": {
    "Brisa": "39452807.04",
    "Cedar": null,
    "Flint": null,
    "Haze": "47066134.65",
    "Linden": null,
    "Mica": null,
    "Reed": null,
    "Yarrow": "46432420.30"
  },
  "missing": [
    "Linden.price",
    "Reed.freight"
  ],
  "sources": {
    "Brisa": [
      "Brisa-r1.xlsx#rows5-1204",
      "Packing.csv#Brisa",
      "Specs.csv#Brisa"
    ],
    "Cedar": [
      "Cedar-r1.xlsx#rows5-52",
      "Cedar-addendum.txt",
      "Packing.csv#Cedar",
      "Specs.csv#Cedar"
    ],
    "Flint": [
      "Flint-r1.pdf#p1-4",
      "Specs.csv#Flint"
    ],
    "Haze": [
      "Haze-r1.pdf#p1-4",
      "Haze-addendum.txt",
      "Specs.csv#Haze"
    ],
    "Linden": [
      "Linden-r1.csv#rows5-52",
      "Specs.csv#Linden"
    ],
    "Mica": [
      "Mica-r1.csv#rows5-52",
      "Specs.csv#Mica"
    ],
    "Reed": [
      "Reed-r1.pdf#p1-4",
      "Specs.csv#Reed"
    ],
    "Yarrow": [
      "Yarrow-r1.xlsx#rows5-52",
      "Yarrow-addendum.txt",
      "Packing.csv#Yarrow",
      "Specs.csv#Yarrow"
    ]
  },
  "excluded": {
    "Cedar": "withdrawn",
    "Flint": "below_spec",
    "Mica": "below_spec"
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
    "Flint": "55455262.52",
    "Brisa": "37085568.12",
    "Linden": "28029325.12",
    "Reed": "36343436.58",
    "Cedar": "30204696.48",
    "Mica": "31708268.17",
    "Haze": "56591471.09",
    "Yarrow": "46519828.26"
  },
  "winner": "Linden",
  "sources": {
    "Flint": [
      "Flint-r1.pdf#p1-4"
    ],
    "Brisa": [
      "Brisa-r1.xlsx#rows5-1204"
    ],
    "Linden": [
      "Linden-r1.csv#rows5-52"
    ],
    "Reed": [
      "Reed-r1.pdf#p1-4"
    ],
    "Cedar": [
      "Cedar-r1.xlsx#rows5-52"
    ],
    "Mica": [
      "Mica-r1.csv#rows5-52"
    ],
    "Haze": [
      "Haze-r1.pdf#p1-4"
    ],
    "Yarrow": [
      "Yarrow-r1.xlsx#rows5-52"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
