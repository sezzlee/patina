# Petroleum and distillates (network)

Evaluate the attached offers for Petroleum and distillates (network). Remote service depots need packaged fuel. Award regional rounds subject to carrier availability and import charges. RFQ.txt governs over any general rules. Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), sources (each supplier to a list of current evidence locations), winner (supplier or null), excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), and award_total (split only, combined cost). Include all seven keys. missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). winner and award_total are null when not applicable. List missing fields only on eligible offers. Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation.

The request lists the session files below in order. Scans also appear as individual page images.

## RFQ

Evaluation 2026-12-16. Compare delivered UAH excluding 20% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.

A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.

Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces.

For named containers the packing sheet gives content per container. Treat each container as one pack.

Add 7% of net goods as duty on imported goods only.

Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding.

Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award.

Offers cover only listed lots. Compare each supplier's entire offered scope in totals. Award each lot intact to one bidder covering it. No bidder can fulfil more than two lots. Minimize the sum of delivered totals recalculated on awarded lots. Report demand quantities without purchased overage. No single winner. Catalogue coverage is restricted to the lots in its heading, even if other SKUs appear in the price list.

## Documents

- [RFQ.txt](../inputs/network/RFQ.txt) — Evaluation rules and priority of evidence.
- [Demand.csv](../inputs/network/Demand.csv) — 80 requested releases and lot assignments.
- [Packing.csv](../inputs/network/Packing.csv) — Contents per named shipping unit.
- [Paloma-addendum.txt](../inputs/network/Paloma-addendum.txt) — Our offer is withdrawn.
- [Sol-addendum.txt](../inputs/network/Sol-addendum.txt) — Net freight per order is now 492.00 UAH.
- [Dalia-addendum.txt](../inputs/network/Dalia-addendum.txt) — The unit price per pack for R5875 is now 15748.70 UAH.
- [Quartz-r1.pdf](../inputs/network/Quartz-r1.pdf) — UAH revision 1, 48 listed releases, tax, freight, validity and origin in Trading basis.
- [Terra-r1.xlsx](../inputs/network/Terra-r1.xlsx) — UAH revision 1, 1,200 catalogue rows covering 32 releases, drum rates, imported.
- [Oriole-r1.csv](../inputs/network/Oriole-r1.csv) — UAH revision 1, 32 listed releases, expired, expired.
- [Ember-r1.pdf](../inputs/network/Ember-r1.pdf) — UAH revision 1, 48 listed releases, imported.
- [Paloma-r1.xlsx](../inputs/network/Paloma-r1.xlsx) — UAH revision 1, 32 listed releases, drum rates, withdrawn.
- [Haze-r1.csv](../inputs/network/Haze-r1.csv) — UAH revision 1, 32 listed releases, imported.
- [Sol-r1.pdf](../inputs/network/Sol-r1.pdf) — UAH revision 1, 48 listed releases.
- [Dalia-r1.xlsx](../inputs/network/Dalia-r1.xlsx) — UAH revision 1, 32 listed releases, drum rates, imported.
- [Brisa-r1.csv](../inputs/network/Brisa-r1.csv) — UAH revision 1, 32 listed releases.
- [Willow-r1.pdf](../inputs/network/Willow-r1.pdf) — UAH revision 1, 48 listed releases, imported.
- [Kelso-r1.xlsx](../inputs/network/Kelso-r1.xlsx) — UAH revision 1, 32 listed releases, drum rates.

## First quote excerpt

```text
Quartz   /   Price schedule / signed
Rev 1 | 2026-12-03 | Headline 16754749.63 UAH (priced lines) | net 30 | Quartz-r1.pdf#p1-11
Commercial terms in general conditions
Extension | SKU | Lot | CPV | Description | Pack | Price/pack | Min packs | Rebate by pack count
371934.6310 | R4357 | A | 09130000-9 | Petroleum and distillates | 1 LTR | 106.5410 | 1 | -
333268.0218 | R2309 | B | 09130000-9 | Petroleum and distillates | 1 LTR | 118.9818 | 1 | -
```

## Expected answer

```text
{
  "totals": {
    "Brisa": "10094369.39",
    "Dalia": "10222683.90",
    "Ember": "13445866.46",
    "Haze": "8732656.95",
    "Kelso": "8437953.52",
    "Oriole": null,
    "Paloma": null,
    "Quartz": "13962564.36",
    "Sol": "13472094.11",
    "Terra": "10114740.39",
    "Willow": "13716304.20"
  },
  "missing": [],
  "sources": {
    "Brisa": [
      "Brisa-r1.csv#rows5-36"
    ],
    "Dalia": [
      "Dalia-r1.xlsx#rows5-36",
      "Dalia-addendum.txt",
      "Packing.csv#Dalia"
    ],
    "Ember": [
      "Ember-r1.pdf#p1-4"
    ],
    "Haze": [
      "Haze-r1.csv#rows5-36"
    ],
    "Kelso": [
      "Kelso-r1.xlsx#rows5-36",
      "Packing.csv#Kelso"
    ],
    "Oriole": [
      "Oriole-r1.csv#rows5-36"
    ],
    "Paloma": [
      "Paloma-r1.xlsx#rows5-36",
      "Paloma-addendum.txt",
      "Packing.csv#Paloma"
    ],
    "Quartz": [
      "Quartz-r1.pdf#p1-11"
    ],
    "Sol": [
      "Sol-r1.pdf#p1-4",
      "Sol-addendum.txt"
    ],
    "Terra": [
      "Terra-r1.xlsx#rows5-1204",
      "Packing.csv#Terra"
    ],
    "Willow": [
      "Willow-r1.pdf#p1-4"
    ]
  },
  "excluded": {
    "Oriole": "expired",
    "Paloma": "withdrawn"
  },
  "winner": null,
  "award": {
    "Kelso": {
      "R4357": 3491,
      "R2309": 2801,
      "R9455": 3735,
      "R8987": 2542,
      "R4313": 3352,
      "R6704": 3804,
      "R7395": 3078,
      "R3722": 2011,
      "R5997": 2290,
      "R8480": 3423,
      "R1809": 4011,
      "R1113": 2989,
      "R7458": 2821,
      "R2315": 3008,
      "R1659": 4046,
      "R8224": 2681,
      "R7486": 2374,
      "R6686": 3769,
      "R2740": 3838,
      "R8421": 2095,
      "R6311": 2989,
      "R1252": 3700,
      "R4566": 3251,
      "R6577": 2262,
      "R4558": 2151,
      "R2192": 2939,
      "R4140": 2732,
      "R4142": 3128,
      "R9848": 3128,
      "R1509": 4046,
      "R5226": 2870,
      "R5514": 2067
    },
    "Sol": {
      "R5875": 3519,
      "R9047": 2939,
      "R2040": 2318,
      "R6251": 3873,
      "R9020": 2849,
      "R1097": 4184,
      "R6127": 3184,
      "R9300": 3147,
      "R5931": 3491,
      "R5705": 3631,
      "R5284": 2067,
      "R5656": 2939,
      "R7154": 2542,
      "R3514": 3216,
      "R3850": 3156,
      "R9092": 4080
    },
    "Ember": {
      "R4135": 3493,
      "R8890": 3184,
      "R8379": 3100,
      "R4703": 4323,
      "R2312": 2559,
      "R5111": 3184,
      "R5118": 3072,
      "R1521": 3320,
      "R7855": 2939,
      "R1958": 2262,
      "R9045": 2486,
      "R7568": 3942,
      "R2946": 4150,
      "R4467": 2625,
      "R5449": 2374,
      "R7455": 3596,
      "R9305": 4080,
      "R6031": 2318,
      "R8568": 3324,
      "R7839": 3423,
      "R9923": 2524,
      "R3337": 3463,
      "R2145": 2206,
      "R5983": 4046,
      "R3629": 4184,
      "R8988": 2458,
      "R7152": 3324,
      "R3505": 3147,
      "R8316": 2801,
      "R1042": 2039,
      "R5174": 2486,
      "R8201": 3562
    }
  },
  "award_total": "22008648.45"
}
```

## Shortcut

```text
{
  "totals": {
    "Quartz": "16754749.63",
    "Terra": "8885779.93",
    "Oriole": "8241401.76",
    "Ember": "15079277.90",
    "Paloma": "8830830.23",
    "Haze": "8161264.44",
    "Sol": "16165922.53",
    "Dalia": "9580193.48",
    "Brisa": "10094213.39",
    "Willow": "15382358.35",
    "Kelso": "8437861.52"
  },
  "winner": "Haze",
  "sources": {
    "Quartz": [
      "Quartz-r1.pdf#p1-11"
    ],
    "Terra": [
      "Terra-r1.xlsx#rows5-1204"
    ],
    "Oriole": [
      "Oriole-r1.csv#rows5-36"
    ],
    "Ember": [
      "Ember-r1.pdf#p1-4"
    ],
    "Paloma": [
      "Paloma-r1.xlsx#rows5-36"
    ],
    "Haze": [
      "Haze-r1.csv#rows5-36"
    ],
    "Sol": [
      "Sol-r1.pdf#p1-4"
    ],
    "Dalia": [
      "Dalia-r1.xlsx#rows5-36"
    ],
    "Brisa": [
      "Brisa-r1.csv#rows5-36"
    ],
    "Willow": [
      "Willow-r1.pdf#p1-4"
    ],
    "Kelso": [
      "Kelso-r1.xlsx#rows5-36"
    ]
  },
  "missing": [],
  "award": {},
  "award_total": null,
  "excluded": {}
}
```
