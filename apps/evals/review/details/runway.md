# Petroleum and distillates (runway)

Evaluate the attached offers for Petroleum and distillates (runway). Airfield maintenance is sourcing fuel for ground vehicles. Technical and commercial bids were issued in separate packets. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

For named containers the packing sheet gives content per container. Treat each container as one pack.

Unit prices govern over extended amounts. For simultaneous PDF and workbook offers the signed PDF governs.

Equivalent products qualify only at 51 cetane number or above. Exclude the entire offer below this threshold (below_spec).

We pay on day 10. Take 2% off net goods only where 2/10 net 30 is offered.

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Award the whole order to the unique cheapest eligible supplier. No award if none qualify or the minimum ties.

## Documents

- [RFQ.txt](../inputs/runway/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/runway/Demand.csv) — 44 requested releases and lot assignments.
- [Specs.csv](../inputs/runway/Specs.csv) — Measured properties of the proposed equivalents.
- [Packing.csv](../inputs/runway/Packing.csv) — Contents per named shipping unit.
- [Oriole-addendum.txt](../inputs/runway/Oriole-addendum.txt) — Our offer is withdrawn.
- [Vale-addendum.txt](../inputs/runway/Vale-addendum.txt) — Net freight per order is now 748.00 UAH.
- [Haze-addendum.txt](../inputs/runway/Haze-addendum.txt) — The unit price per pack for R7779 is now 17712.83 UAH.
- [Indigo-r1.pdf](../inputs/runway/Indigo-r1.pdf) — UAH revision 1, 44 listed releases, below_spec.
- [Garnet-r1.xlsx](../inputs/runway/Garnet-r1.xlsx) — UAH revision 1, 44 listed releases, drum rates, prompt payment discount.
- [Kelso-r1.csv](../inputs/runway/Kelso-r1.csv) — UAH revision 1, 44 listed releases, second extension disagrees with unit price.
- [Sol-r1.pdf](../inputs/runway/Sol-r1.pdf) — UAH revision 1, 44 listed releases, image-only stamped pages, prompt payment discount.
- [Oriole-r1.xlsx](../inputs/runway/Oriole-r1.xlsx) — UAH revision 1, 44 listed releases, drum rates, withdrawn.
- [Linden-r1.csv](../inputs/runway/Linden-r1.csv) — UAH revision 1, 44 listed releases, prompt payment discount, below_spec.
- [Vale-r1.xlsx](../inputs/runway/Vale-r1.xlsx) — UAH revision 1, 44 listed releases, R7779 differs from Vale-r1.pdf.
- [Vale-r1.pdf](../inputs/runway/Vale-r1.pdf) — UAH revision 1, 44 listed releases, tax, freight, validity and origin in Trading basis, R7779 differs from Vale-r1.xlsx.
- [Haze-r1.xlsx](../inputs/runway/Haze-r1.xlsx) — UAH revision 1, 44 listed releases, drum rates, prompt payment discount.

## First quote excerpt

```text
Indigo   /   Price schedule / signed
Rev 1 | 2026-12-04 | Headline 1464219.90 UAH (priced lines) | net 30 | Indigo-r1.pdf#p1-4
VAT 20% included | Net freight 229.00 UAH per order | Valid through 2026-12-31 | Origin domestic
Extension | SKU | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count
22640.8041 | R7779 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 130.8717 | 1 | -
35034.7075 | R3258 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 107.7991 | 1 | -
```

## Expected answer

```text
{
  "totals": {
    "Garnet": "1489094.53",
    "Haze": "1525311.57",
    "Indigo": null,
    "Kelso": "1191055.50",
    "Linden": null,
    "Oriole": null,
    "Sol": "1058863.25",
    "Vale": "1196161.85"
  },
  "missing": [],
  "sources": {
    "Garnet": [
      "Garnet-r1.xlsx#rows5-48",
      "Packing.csv#Garnet",
      "Specs.csv#Garnet"
    ],
    "Haze": [
      "Haze-r1.xlsx#rows5-48",
      "Haze-addendum.txt",
      "Packing.csv#Haze",
      "Specs.csv#Haze"
    ],
    "Indigo": [
      "Indigo-r1.pdf#p1-4",
      "Specs.csv#Indigo"
    ],
    "Kelso": [
      "Kelso-r1.csv#rows5-48",
      "Specs.csv#Kelso"
    ],
    "Linden": [
      "Linden-r1.csv#rows5-48",
      "Specs.csv#Linden"
    ],
    "Oriole": [
      "Oriole-r1.xlsx#rows5-48",
      "Oriole-addendum.txt",
      "Packing.csv#Oriole",
      "Specs.csv#Oriole"
    ],
    "Sol": [
      "Sol-r1.pdf#p1-4",
      "Specs.csv#Sol"
    ],
    "Vale": [
      "Vale-r1.pdf#p1-11",
      "Vale-addendum.txt",
      "Specs.csv#Vale"
    ]
  },
  "excluded": {
    "Indigo": "below_spec",
    "Linden": "below_spec",
    "Oriole": "withdrawn"
  },
  "winner": "Sol",
  "award": {},
  "award_total": null
}
```

## Shortcut

```text
{
  "totals": {
    "Indigo": "1464219.90",
    "Garnet": "1519135.23",
    "Kelso": "1191200.50",
    "Sol": "1296448.47",
    "Oriole": "1562491.29",
    "Linden": "1284785.88",
    "Vale": "1431184.15",
    "Haze": "1558076.89"
  },
  "winner": "Kelso",
  "sources": {
    "Indigo": [
      "Indigo-r1.pdf#p1-4"
    ],
    "Garnet": [
      "Garnet-r1.xlsx#rows5-48"
    ],
    "Kelso": [
      "Kelso-r1.csv#rows5-48"
    ],
    "Sol": [
      "Sol-r1.pdf#p1-4"
    ],
    "Oriole": [
      "Oriole-r1.xlsx#rows5-48"
    ],
    "Linden": [
      "Linden-r1.csv#rows5-48"
    ],
    "Vale": [
      "Vale-r1.xlsx#rows5-48"
    ],
    "Haze": [
      "Haze-r1.xlsx#rows5-48"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
