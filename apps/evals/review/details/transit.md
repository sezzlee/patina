# Petroleum and distillates (transit)

Evaluate the attached offers for Petroleum and distillates (transit). Transit districts share a fuel framework under regional capacity limits. Treasury and purchasing use different pricing dates. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

Unit prices govern over extended amounts. For simultaneous PDF and workbook offers the signed PDF governs.

Add 7% of net goods as duty on imported goods only.

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Convert with Rates.csv on 2026-12-09, in UAH per currency unit. Use this date regardless of the quote date.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Offers cover only listed lots. Compare each supplier's entire offered scope in totals. Award each lot intact to one bidder covering it. No bidder can fulfil more than two lots. Minimize the sum of delivered totals recalculated on awarded lots. Report demand quantities without purchased overage. No single winner. Catalogue coverage is restricted to the lots in its heading, even if other SKUs appear in the price list.

## Documents

- [RFQ.txt](../inputs/transit/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/transit/Demand.csv) — 64 requested releases and lot assignments.
- [Rates.csv](../inputs/transit/Rates.csv) — Treasury rates for three settlement dates.
- [Linden-addendum.txt](../inputs/transit/Linden-addendum.txt) — Our offer is withdrawn.
- [Ember-addendum.txt](../inputs/transit/Ember-addendum.txt) — Net freight per order is now 12.76 PLN.
- [Flint-addendum.txt](../inputs/transit/Flint-addendum.txt) — The unit price per pack for R8909 is now 95.59 UAH.
- [Brisa-r1.pdf](../inputs/transit/Brisa-r1.pdf) — EUR revision 1, 39 listed releases.
- [Terra-r1.csv](../inputs/transit/Terra-r1.csv) — USD revision 1, 1,200 catalogue rows covering 26 releases, imported.
- [Yarrow-r1.csv](../inputs/transit/Yarrow-r1.csv) — PLN revision 1, 26 listed releases, second extension disagrees with unit price.
- [Reed-r1.pdf](../inputs/transit/Reed-r1.pdf) — UAH revision 1, 38 listed releases, imported.
- [Linden-r1.xlsx](../inputs/transit/Linden-r1.xlsx) — EUR revision 1, 25 listed releases, withdrawn.
- [Cedar-r1.csv](../inputs/transit/Cedar-r1.csv) — USD revision 1, 26 listed releases, imported.
- [Ember-r1.xlsx](../inputs/transit/Ember-r1.xlsx) — PLN revision 1, 39 listed releases, R3184 differs from Ember-r1.pdf.
- [Ember-r1.pdf](../inputs/transit/Ember-r1.pdf) — PLN revision 1, 39 listed releases, R3184 differs from Ember-r1.xlsx.
- [Flint-r1.xlsx](../inputs/transit/Flint-r1.xlsx) — UAH revision 1, 26 listed releases, imported.
- [Willow-r1.csv](../inputs/transit/Willow-r1.csv) — EUR revision 1, 25 listed releases.
- [Dalia-r1.pdf](../inputs/transit/Dalia-r1.pdf) — USD revision 1, 38 listed releases, imported.

## First quote excerpt

```text
Brisa   /   Commercial proposal / signed
Rev 1 | 2026-12-08 | Headline 1419307.61 EUR (priced lines) | net 30 | Brisa-r1.pdf#p1-4
VAT 20% included | Net freight 2.48 EUR per order | Valid through 2026-12-31 | Origin domestic
Extension | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count | SKU
35958.4068 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 2.0778 | 1 | - | R6859
20670.2730 | B | 09130000-9 | Petroleum and distillates | 1 LTR | 1.8135 | 1 | - | R3184
```

## Expected answer

```text
{
  "totals": {
    "Brisa": "57784510.30",
    "Cedar": "43447151.42",
    "Dalia": "69162795.22",
    "Ember": "61018186.59",
    "Flint": "44519920.04",
    "Linden": null,
    "Reed": "66358664.51",
    "Terra": "41966033.90",
    "Willow": "39972017.34",
    "Yarrow": "37530396.52"
  },
  "missing": [],
  "sources": {
    "Brisa": [
      "Brisa-r1.pdf#p1-4",
      "Rates.csv#2026-12-09-EUR"
    ],
    "Cedar": [
      "Cedar-r1.csv#rows5-30",
      "Rates.csv#2026-12-09-USD"
    ],
    "Dalia": [
      "Dalia-r1.pdf#p1-4",
      "Rates.csv#2026-12-09-USD"
    ],
    "Ember": [
      "Ember-r1.pdf#p1-4",
      "Ember-addendum.txt",
      "Rates.csv#2026-12-09-PLN"
    ],
    "Flint": [
      "Flint-r1.xlsx#rows5-30",
      "Flint-addendum.txt"
    ],
    "Linden": [
      "Linden-r1.xlsx#rows5-29",
      "Linden-addendum.txt",
      "Rates.csv#2026-12-09-EUR"
    ],
    "Reed": [
      "Reed-r1.pdf#p1-4"
    ],
    "Terra": [
      "Terra-r1.csv#rows5-1204",
      "Rates.csv#2026-12-09-USD"
    ],
    "Willow": [
      "Willow-r1.csv#rows5-29",
      "Rates.csv#2026-12-09-EUR"
    ],
    "Yarrow": [
      "Yarrow-r1.csv#rows5-30",
      "Rates.csv#2026-12-09-PLN"
    ]
  },
  "excluded": {
    "Linden": "withdrawn"
  },
  "winner": null,
  "award": {
    "Brisa": {
      "R6859": 17306,
      "R3184": 11398,
      "R4231": 16819,
      "R3303": 21476,
      "R6548": 26271,
      "R5138": 12232,
      "R1823": 17514,
      "R1298": 22727,
      "R4576": 17097,
      "R8114": 14178,
      "R5247": 13205,
      "R7809": 17306,
      "R9665": 25437,
      "R3018": 17236,
      "R7567": 13483,
      "R2300": 16055,
      "R6652": 26063,
      "R6101": 11954,
      "R4063": 17097,
      "R9478": 19182,
      "R6311": 26063,
      "R4318": 12232,
      "R4662": 15290,
      "R4378": 20642,
      "R6702": 18974,
      "R2006": 11120
    },
    "Yarrow": {
      "R8909": 23978,
      "R1870": 12510,
      "R9006": 12371,
      "R4591": 16055,
      "R8471": 23144,
      "R4271": 13344,
      "R8052": 12093,
      "R3720": 18140,
      "R9546": 15429,
      "R8792": 15429,
      "R1450": 14317,
      "R8389": 19808,
      "R2958": 18140,
      "R6875": 14317,
      "R5607": 15012,
      "R4442": 19391,
      "R4520": 26271,
      "R1553": 13761,
      "R9344": 11398,
      "R8733": 23352,
      "R1222": 15429,
      "R3003": 11120,
      "R8657": 11259,
      "R1957": 22101,
      "R9850": 24395,
      "R3430": 10425
    },
    "Willow": {
      "R3945": 18974,
      "R7102": 15429,
      "R8474": 15221,
      "R4792": 11954,
      "R9073": 23978,
      "R9760": 10981,
      "R2556": 21059,
      "R1796": 17236,
      "R7926": 18140,
      "R2298": 13900,
      "R7651": 15221,
      "R9901": 16124
    }
  },
  "award_total": "96037507.37"
}
```

## Shortcut

```text
{
  "totals": {
    "Brisa": "1419307.61",
    "Terra": "821018.53",
    "Yarrow": "3418647.02",
    "Reed": "74420495.90",
    "Linden": "843623.45",
    "Cedar": "904249.25",
    "Ember": "6652807.96",
    "Flint": "41833694.14",
    "Willow": "818161.31",
    "Dalia": "1727354.68"
  },
  "winner": "Willow",
  "sources": {
    "Brisa": [
      "Brisa-r1.pdf#p1-4"
    ],
    "Terra": [
      "Terra-r1.csv#rows5-1204"
    ],
    "Yarrow": [
      "Yarrow-r1.csv#rows5-30"
    ],
    "Reed": [
      "Reed-r1.pdf#p1-4"
    ],
    "Linden": [
      "Linden-r1.xlsx#rows5-29"
    ],
    "Cedar": [
      "Cedar-r1.csv#rows5-30"
    ],
    "Ember": [
      "Ember-r1.xlsx#rows5-43"
    ],
    "Flint": [
      "Flint-r1.xlsx#rows5-30"
    ],
    "Willow": [
      "Willow-r1.csv#rows5-29"
    ],
    "Dalia": [
      "Dalia-r1.pdf#p1-4"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
