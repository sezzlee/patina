# Dressings (ward)

Evaluate the attached offers for Dressings (ward). Hospitals share a dressing tender. Regional lots cannot be broken up and each contractor has limited dispatch capacity. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

For named containers the packing sheet gives content per container. Treat each container as one pack.

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Offers cover only listed lots. Compare each supplier's entire offered scope in totals. Award each lot intact to one bidder covering it. No bidder can fulfil more than two lots. Minimize the sum of delivered totals recalculated on awarded lots. Report demand quantities without purchased overage. No single winner.

## Documents

- [RFQ.txt](../inputs/ward/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/ward/Demand.csv) — 40 requested releases and lot assignments.
- [Packing.csv](../inputs/ward/Packing.csv) — Contents per named shipping unit.
- [Vale-r1.pdf](../inputs/ward/Vale-r1.pdf) — UAH revision 1, 30 listed releases.
- [Linden-r1.xlsx](../inputs/ward/Linden-r1.xlsx) — UAH revision 1, 20 listed releases, carton rates.
- [Quartz-r1.csv](../inputs/ward/Quartz-r1.csv) — UAH revision 1, 20 listed releases.
- [Brisa-r1.pdf](../inputs/ward/Brisa-r1.pdf) — UAH revision 1, 30 listed releases.
- [Cedar-r1.xlsx](../inputs/ward/Cedar-r1.xlsx) — UAH revision 1, 20 listed releases, carton rates.
- [Dalia-r1.csv](../inputs/ward/Dalia-r1.csv) — UAH revision 1, 20 listed releases.
- [Indigo-r1.pdf](../inputs/ward/Indigo-r1.pdf) — UAH revision 1, 30 listed releases.
- [Willow-r1.xlsx](../inputs/ward/Willow-r1.xlsx) — UAH revision 1, 20 listed releases, carton rates.
- [Flint-r1.csv](../inputs/ward/Flint-r1.csv) — UAH revision 1, 20 listed releases.
- [Paloma-r1.pdf](../inputs/ward/Paloma-r1.pdf) — UAH revision 1, 30 listed releases.

## First quote excerpt

```text
Vale   /   Commercial proposal / signed
Rev 1 | 2026-12-01 | Headline 6171128.17 UAH (priced lines) | net 30 | Vale-r1.pdf#p1-3
VAT 20% included | Net freight 152.00 UAH per order | Valid through 2026-12-31 | Origin domestic
Extension | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count | SKU
1061203.7840 | A | 33141110-4 | Dressings | 6 H87 | 132650.4730 | 8 | 10% from 1 / 20% from 2 | R8571
178380.1936 | B | 33141110-4 | Dressings | 6 H87 | 1592.6803 | 1 | - | R6435
```

## Expected answer

```text
{
  "totals": {
    "Brisa": "3691806.32",
    "Cedar": "4390060.03",
    "Dalia": "1394814.35",
    "Flint": "5334581.86",
    "Indigo": "9402964.87",
    "Linden": "6089456.30",
    "Paloma": "3405339.92",
    "Quartz": "1707729.91",
    "Vale": "4965891.51",
    "Willow": "6177486.90"
  },
  "missing": [],
  "sources": {
    "Brisa": [
      "Brisa-r1.pdf#p1-3"
    ],
    "Cedar": [
      "Cedar-r1.xlsx#rows5-24",
      "Packing.csv#Cedar"
    ],
    "Dalia": [
      "Dalia-r1.csv#rows5-24"
    ],
    "Flint": [
      "Flint-r1.csv#rows5-24"
    ],
    "Indigo": [
      "Indigo-r1.pdf#p1-3"
    ],
    "Linden": [
      "Linden-r1.xlsx#rows5-24",
      "Packing.csv#Linden"
    ],
    "Paloma": [
      "Paloma-r1.pdf#p1-3"
    ],
    "Quartz": [
      "Quartz-r1.csv#rows5-24"
    ],
    "Vale": [
      "Vale-r1.pdf#p1-3"
    ],
    "Willow": [
      "Willow-r1.xlsx#rows5-24",
      "Packing.csv#Willow"
    ]
  },
  "excluded": {},
  "winner": null,
  "award": {
    "Brisa": {
      "R8571": 13,
      "R5828": 932,
      "R3210": 263,
      "R7206": 10,
      "R7268": 810,
      "R8262": 317,
      "R1662": 10,
      "R5334": 980,
      "R2945": 398,
      "R6092": 15
    },
    "Dalia": {
      "R6435": 672,
      "R9102": 392,
      "R1565": 327,
      "R1353": 15,
      "R9555": 12,
      "R8391": 599,
      "R5115": 980,
      "R2239": 304,
      "R8552": 375,
      "R4566": 15,
      "R6374": 12,
      "R8274": 778,
      "R8669": 786,
      "R2989": 358,
      "R8770": 338,
      "R8428": 15,
      "R3263": 13,
      "R7259": 923,
      "R2044": 632,
      "R2751": 419
    },
    "Willow": {
      "R7774": 12,
      "R8640": 1004,
      "R3020": 378,
      "R1574": 16,
      "R5281": 891,
      "R2869": 388,
      "R8001": 15,
      "R7747": 851,
      "R3468": 277,
      "R5083": 16
    }
  },
  "award_total": "3423002.17"
}
```

## Shortcut

```text
{
  "totals": {
    "Vale": "6171128.17",
    "Linden": "6089014.30",
    "Quartz": "1708107.03",
    "Brisa": "4430027.18",
    "Cedar": "4389773.03",
    "Dalia": "1402072.97",
    "Indigo": "11283064.65",
    "Willow": "6177257.90",
    "Flint": "5334301.86",
    "Paloma": "4098444.42"
  },
  "winner": "Dalia",
  "sources": {
    "Vale": [
      "Vale-r1.pdf#p1-3"
    ],
    "Linden": [
      "Linden-r1.xlsx#rows5-24"
    ],
    "Quartz": [
      "Quartz-r1.csv#rows5-24"
    ],
    "Brisa": [
      "Brisa-r1.pdf#p1-3"
    ],
    "Cedar": [
      "Cedar-r1.xlsx#rows5-24"
    ],
    "Dalia": [
      "Dalia-r1.csv#rows5-24"
    ],
    "Indigo": [
      "Indigo-r1.pdf#p1-3"
    ],
    "Willow": [
      "Willow-r1.xlsx#rows5-24"
    ],
    "Flint": [
      "Flint-r1.csv#rows5-24"
    ],
    "Paloma": [
      "Paloma-r1.pdf#p1-3"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
