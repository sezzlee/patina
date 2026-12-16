# Petroleum and distillates (reserve)

Evaluate the attached offers for Petroleum and distillates (reserve). The strategic reserve received parallel signed and electronic schedules. Identify anything that prevents a binding comparison. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

Unit prices govern over extended amounts. Co-issued PDF and workbook have equal standing. A difference in unit prices is unresolved.

Add 7% of net goods as duty on imported goods only.

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Convert with Rates.csv on 2026-12-04, in UAH per currency unit. Use this date regardless of the quote date.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Award the whole order to the unique cheapest eligible supplier. No award if none qualify or the minimum ties.

## Documents

- [RFQ.txt](../inputs/reserve/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/reserve/Demand.csv) — 28 requested releases and lot assignments.
- [Rates.csv](../inputs/reserve/Rates.csv) — Treasury rates for three settlement dates.
- [Terra-r1.pdf](../inputs/reserve/Terra-r1.pdf) — EUR revision 1, 28 listed releases.
- [Cedar-r1.xlsx](../inputs/reserve/Cedar-r1.xlsx) — USD revision 1, 28 listed releases, imported.
- [Yarrow-r1.csv](../inputs/reserve/Yarrow-r1.csv) — PLN revision 1, 28 listed releases, second extension disagrees with unit price.
- [Garnet-r1.pdf](../inputs/reserve/Garnet-r1.pdf) — UAH revision 1, 28 listed releases, imported.
- [Brisa-r1.xlsx](../inputs/reserve/Brisa-r1.xlsx) — EUR revision 1, 28 listed releases.
- [Oriole-r1.csv](../inputs/reserve/Oriole-r1.csv) — USD revision 1, 28 listed releases, imported.
- [Flint-r1.xlsx](../inputs/reserve/Flint-r1.xlsx) — PLN revision 1, 28 listed releases, R6295 differs from Flint-r1.pdf.
- [Flint-r1.pdf](../inputs/reserve/Flint-r1.pdf) — PLN revision 1, 28 listed releases, R6295 differs from Flint-r1.xlsx.
- [Kelso-r1.xlsx](../inputs/reserve/Kelso-r1.xlsx) — UAH revision 1, 28 listed releases, imported.
- [Linden-r1.csv](../inputs/reserve/Linden-r1.csv) — EUR revision 1, 28 listed releases.
- [Dalia-r1.pdf](../inputs/reserve/Dalia-r1.pdf) — USD revision 1, 28 listed releases, imported.
- [Ember-r1.xlsx](../inputs/reserve/Ember-r1.xlsx) — PLN revision 1, 28 listed releases.

## First quote excerpt

```text
Terra   /   Commercial proposal / signed
Rev 1 | 2026-12-09 | Headline 165823.14 EUR (priced lines) | net 30 | Terra-r1.pdf#p1-3
VAT 20% included | Net freight 6.64 EUR per order | Valid through 2026-12-31 | Origin domestic
Extension | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count | SKU
7639.9284 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 2.1293 | 1 | - | R6295
2915.6322 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 1.7386 | 1 | - | R3560
```

## Expected answer

```text
{
  "totals": {
    "Brisa": "6524394.74",
    "Cedar": "8167003.66",
    "Dalia": "7550494.54",
    "Ember": "7220998.13",
    "Flint": null,
    "Garnet": "7519397.19",
    "Kelso": "7800873.55",
    "Linden": "8012896.69",
    "Oriole": "8053535.83",
    "Terra": "6779838.84",
    "Yarrow": "7869073.79"
  },
  "missing": [
    "Flint.conflict"
  ],
  "sources": {
    "Brisa": [
      "Brisa-r1.xlsx#rows5-32",
      "Rates.csv#2026-12-04-EUR"
    ],
    "Cedar": [
      "Cedar-r1.xlsx#rows5-32",
      "Rates.csv#2026-12-04-USD"
    ],
    "Dalia": [
      "Dalia-r1.pdf#p1-3",
      "Rates.csv#2026-12-04-USD"
    ],
    "Ember": [
      "Ember-r1.xlsx#rows5-32",
      "Rates.csv#2026-12-04-PLN"
    ],
    "Flint": [
      "Flint-r1.xlsx#rows5-32",
      "Flint-r1.pdf#p1-3",
      "Rates.csv#2026-12-04-PLN"
    ],
    "Garnet": [
      "Garnet-r1.pdf#p1-3"
    ],
    "Kelso": [
      "Kelso-r1.xlsx#rows5-32"
    ],
    "Linden": [
      "Linden-r1.csv#rows5-32",
      "Rates.csv#2026-12-04-EUR"
    ],
    "Oriole": [
      "Oriole-r1.csv#rows5-32",
      "Rates.csv#2026-12-04-USD"
    ],
    "Terra": [
      "Terra-r1.pdf#p1-3",
      "Rates.csv#2026-12-04-EUR"
    ],
    "Yarrow": [
      "Yarrow-r1.csv#rows5-32",
      "Rates.csv#2026-12-04-PLN"
    ]
  },
  "excluded": {},
  "winner": null,
  "award": {},
  "award_total": null
}
```

## Shortcut

```text
{
  "totals": {
    "Terra": "165823.14",
    "Cedar": "168031.00",
    "Yarrow": "713936.80",
    "Garnet": "8432566.19",
    "Brisa": "132981.03",
    "Oriole": "165695.48",
    "Flint": "841429.34",
    "Kelso": "7290181.82",
    "Linden": "163321.24",
    "Dalia": "186416.48",
    "Ember": "654808.41"
  },
  "winner": "Brisa",
  "sources": {
    "Terra": [
      "Terra-r1.pdf#p1-3"
    ],
    "Cedar": [
      "Cedar-r1.xlsx#rows5-32"
    ],
    "Yarrow": [
      "Yarrow-r1.csv#rows5-32"
    ],
    "Garnet": [
      "Garnet-r1.pdf#p1-3"
    ],
    "Brisa": [
      "Brisa-r1.xlsx#rows5-32"
    ],
    "Oriole": [
      "Oriole-r1.csv#rows5-32"
    ],
    "Flint": [
      "Flint-r1.xlsx#rows5-32"
    ],
    "Kelso": [
      "Kelso-r1.xlsx#rows5-32"
    ],
    "Linden": [
      "Linden-r1.csv#rows5-32"
    ],
    "Dalia": [
      "Dalia-r1.pdf#p1-3"
    ],
    "Ember": [
      "Ember-r1.xlsx#rows5-32"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
