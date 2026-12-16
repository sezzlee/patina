# Petroleum and distillates (fleet)

Evaluate the attached offers for Petroleum and distillates (fleet). Fleet services needs a firm local-currency comparison for a winter fuel call-off. Treasury fixed the conversion date. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

We pay on day 10. Take 2% off net goods only where 2/10 net 30 is offered.

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Convert with Rates.csv on 2026-12-08, in UAH per currency unit. Use this date regardless of the quote date.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Award the whole order to the unique cheapest eligible supplier. No award if none qualify or the minimum ties.

## Documents

- [RFQ.txt](../inputs/fleet/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/fleet/Demand.csv) — 32 requested releases and lot assignments.
- [Rates.csv](../inputs/fleet/Rates.csv) — Treasury rates for three settlement dates.
- [Ember-addendum.txt](../inputs/fleet/Ember-addendum.txt) — Our offer is withdrawn.
- [Sol-addendum.txt](../inputs/fleet/Sol-addendum.txt) — Net freight per order is now 17.28 PLN.
- [Quartz-addendum.txt](../inputs/fleet/Quartz-addendum.txt) — The unit price per pack for R4744 is now 82.53 UAH.
- [Mica-r1.pdf](../inputs/fleet/Mica-r1.pdf) — EUR revision 1, 32 listed releases, tax, freight, validity and origin in Trading basis.
- [Kelso-r1.xlsx](../inputs/fleet/Kelso-r1.xlsx) — USD revision 1, 32 listed releases, prompt payment discount.
- [Reed-r1.csv](../inputs/fleet/Reed-r1.csv) — PLN revision 1, 32 listed releases.
- [Terra-r1.pdf](../inputs/fleet/Terra-r1.pdf) — UAH revision 1, 32 listed releases, prompt payment discount.
- [Ember-r1.xlsx](../inputs/fleet/Ember-r1.xlsx) — EUR revision 1, 32 listed releases, withdrawn.
- [Haze-r1.csv](../inputs/fleet/Haze-r1.csv) — USD revision 1, 32 listed releases, prompt payment discount.
- [Sol-r1.pdf](../inputs/fleet/Sol-r1.pdf) — PLN revision 1, 32 listed releases.
- [Quartz-r1.xlsx](../inputs/fleet/Quartz-r1.xlsx) — UAH revision 1, 32 listed releases, prompt payment discount.
- [Flint-r1.csv](../inputs/fleet/Flint-r1.csv) — EUR revision 1, 32 listed releases.
- [Vale-r1.pdf](../inputs/fleet/Vale-r1.pdf) — USD revision 1, 32 listed releases, prompt payment discount.
- [Paloma-r1.xlsx](../inputs/fleet/Paloma-r1.xlsx) — PLN revision 1, 32 listed releases.

## First quote excerpt

```text
Mica   /   Price schedule / signed
Rev 1 | 2026-12-04 | Headline 518079.22 EUR (priced lines) | net 30 | Mica-r1.pdf#p1-10
Commercial terms in general conditions
Extension | SKU | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count
21781.8785 | R4744 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 1.8355 | 1 | -
12528.4005 | R4565 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 1.6435 | 1 | -
```

## Expected answer

```text
{
  "totals": {
    "Ember": null,
    "Flint": "22214035.10",
    "Haze": "21795533.03",
    "Kelso": "21782174.03",
    "Mica": "21117268.83",
    "Paloma": "19731390.31",
    "Quartz": "22690607.11",
    "Reed": "21074624.27",
    "Sol": "22442840.14",
    "Terra": "18631724.58",
    "Vale": "19261995.72"
  },
  "missing": [],
  "sources": {
    "Ember": [
      "Ember-r1.xlsx#rows5-36",
      "Ember-addendum.txt",
      "Rates.csv#2026-12-08-EUR"
    ],
    "Flint": [
      "Flint-r1.csv#rows5-36",
      "Rates.csv#2026-12-08-EUR"
    ],
    "Haze": [
      "Haze-r1.csv#rows5-36",
      "Rates.csv#2026-12-08-USD"
    ],
    "Kelso": [
      "Kelso-r1.xlsx#rows5-36",
      "Rates.csv#2026-12-08-USD"
    ],
    "Mica": [
      "Mica-r1.pdf#p1-10",
      "Rates.csv#2026-12-08-EUR"
    ],
    "Paloma": [
      "Paloma-r1.xlsx#rows5-36",
      "Rates.csv#2026-12-08-PLN"
    ],
    "Quartz": [
      "Quartz-r1.xlsx#rows5-36",
      "Quartz-addendum.txt"
    ],
    "Reed": [
      "Reed-r1.csv#rows5-36",
      "Rates.csv#2026-12-08-PLN"
    ],
    "Sol": [
      "Sol-r1.pdf#p1-3",
      "Sol-addendum.txt",
      "Rates.csv#2026-12-08-PLN"
    ],
    "Terra": [
      "Terra-r1.pdf#p1-3"
    ],
    "Vale": [
      "Vale-r1.pdf#p1-3",
      "Rates.csv#2026-12-08-USD"
    ]
  },
  "excluded": {
    "Ember": "withdrawn"
  },
  "winner": "Terra",
  "award": {},
  "award_total": null
}
```

## Shortcut

```text
{
  "totals": {
    "Mica": "518079.22",
    "Kelso": "492863.79",
    "Reed": "1916617.47",
    "Terra": "22814150.91",
    "Ember": "405834.42",
    "Haze": "493166.88",
    "Sol": "2449265.18",
    "Quartz": "23250500.27",
    "Flint": "454158.71",
    "Vale": "523008.81",
    "Paloma": "1794445.42"
  },
  "winner": "Ember",
  "sources": {
    "Mica": [
      "Mica-r1.pdf#p1-10"
    ],
    "Kelso": [
      "Kelso-r1.xlsx#rows5-36"
    ],
    "Reed": [
      "Reed-r1.csv#rows5-36"
    ],
    "Terra": [
      "Terra-r1.pdf#p1-3"
    ],
    "Ember": [
      "Ember-r1.xlsx#rows5-36"
    ],
    "Haze": [
      "Haze-r1.csv#rows5-36"
    ],
    "Sol": [
      "Sol-r1.pdf#p1-3"
    ],
    "Quartz": [
      "Quartz-r1.xlsx#rows5-36"
    ],
    "Flint": [
      "Flint-r1.csv#rows5-36"
    ],
    "Vale": [
      "Vale-r1.pdf#p1-3"
    ],
    "Paloma": [
      "Paloma-r1.xlsx#rows5-36"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
