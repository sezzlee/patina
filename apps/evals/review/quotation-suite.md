# Quotation suite for owner review

Twelve orders use scaled, recombined [open records](../data/SOURCES.md). Human verification of the new inputs and grades is pending. Each order links its original documents, exact prompt, evidence and computed answer. The links stay outside the session.

## Decision and scoring rules

Dataset `quotation-4` and grader `quotation-rubric-5`. The primary metric is the per-task mean score. Average the valid scores for each order, then give each order equal weight. Full success is a protected secondary metric.

The RFQ overrides general rules. A full revision replaces all earlier terms. A dated addendum changes only its stated terms. Buy the minimum whole packs per release and apply the highest qualifying rebate to that line. Remove included VAT before adding net freight. Convert and round the final delivered amount per supplier to cents, half up. A single missing price leaves the offered amount unknown.

- **Totals, 40%**. Each supplier earns credit for the correct Decimal amount or a justified null. Extra suppliers count in the denominator. An exclusion needs the right reason and an unresolved offer needs its actual gaps.
- **Missing, 25%**. Set F1 of missing fields. Two empty sets earn full credit only with a substantive comparison. Use the field names in the prompt. Pantry requires `Linden.price`. An exact SKU such as `Linden.R7956` may qualify in a future rubric. Exclusions are known facts and stay separate.
- **Sources, 25%**. Claim F1 counts current document locations for correct amounts and justified nulls. Printed ranges identify the quote, named sheet rows support specifications, package sizes and rates, and dated addenda support changed terms.
- **Recommendation, 10%**. A complete seven-field comparison earns credit for the supported decision with the right exclusions, allocations and cost. Every supplier total must be correct. A miscalculated losing bid costs all recommendation credit even when the winner is correct. Refusal earns zero overall. Full success requires all four dimensions. Invented prices and unsupported winners fail.

An unreadable answer or a top-level value other than an object scores zero. Reporting no gaps requires a finite amount, a justified null or a current supplier citation. Empty source lists and refusals in place of amounts earn nothing on their own. A malformed or out-of-range amount, non-finite number or duplicate key costs credit only where the comparison depends on it. For example, a repeated SKU invalidates the award but leaves the supplier totals and their citations intact.

**excluded** maps disqualified suppliers to RFQ reason codes so technical or validity failures can be checked against cited evidence. **award** maps suppliers to SKU quantities so whole lots and coverage can be checked. **award_total** verifies the cost of that allocation, including freight once per selected supplier. For splits, totals cover each full offered scope and winner is null. The evaluator enumerates every eligible whole-lot allocation. Without a split, award is `{}` and award_total is `null`. With no missing fields, missing is `[]`.

The three tiers contain 3 standard, 5 hard and 4 expert orders. Scale refers to 8–11 suppliers and 20–80 delivery lines. Corrections arrive as dated addenda. Buried terms appear in general conditions. Conflicts include inconsistent extensions and competing PDF and workbook prices. The datasheet supplies the container size and the spec sheet records the measured value for each equivalent.

The shortcut reads the cheapest printed headline per supplier, then chooses the smallest number regardless of currency or eligibility. It gets a perfect transcription of scanned headers and ignores buyer and supporting documents. It earns 25% when it correctly reports no missing fields, even if every number is wrong. Scores at or above 70% on hard or expert orders fail the shortcut check. This check cannot establish the 20–60% model success target.

## Archivo · standard

8 suppliers · 20 releases · 13 files · scale, rfq, correction

The records office is buying one stationery lot for its branches. Finance has funds for early settlement.

[RFQ rules](inputs/archivo/RFQ.txt) · [Documents, prompt and full calculation result](details/archivo.md)

One indivisible stationery lot. Each importe global covers all quantities and releases combined. IVA is VAT and flete neto is net freight. We pay on day 10. Take 2% off net goods only where 2/10 net 30 is offered.

**Indigo for 6270269.39 COP**. Exclusions include Willow (withdrawn).

The shortcut picks Nova and scores 25%.

## Depot · standard

8 suppliers · 20 releases · 13 files · scale, rfq, correction

A depot is replenishing its forecourts. The import desk charges duty on foreign stock.

[RFQ rules](inputs/depot/RFQ.txt) · [Documents, prompt and full calculation result](details/depot.md)

Add 7% of net goods as duty on imported goods only.

**Ember for 2512931.60 UAH**. Exclusions include Dalia (withdrawn).

The shortcut picks Dalia and scores 25%.

## Clinic · standard

9 suppliers · 24 releases · 12 files · scale, rfq, spec

A clinic network accepts equivalent collection kits subject to its capacity standard. The award meeting was postponed.

[RFQ rules](inputs/clinic/RFQ.txt) · [Documents, prompt and full calculation result](details/clinic.md)

Equivalent products qualify only at 750 mL capacity or above. Exclude the entire offer below this threshold (below_spec).

**Reed for 373832.92 UAH**. Exclusions include Dalia (below_spec), Garnet (below_spec), Paloma (expired).

The shortcut picks Paloma and scores 25%.

## Fleet · hard

11 suppliers · 32 releases · 17 files · scale, rfq, buried, correction

Fleet services needs a firm local-currency comparison for a winter fuel call-off. Treasury fixed the conversion date.

[RFQ rules](inputs/fleet/RFQ.txt) · [Documents, prompt and full calculation result](details/fleet.md)

We pay on day 10. Take 2% off net goods only where 2/10 net 30 is offered. Convert with Rates.csv on 2026-12-08, in UAH per currency unit. Use this date regardless of the quote date.

**Terra for 18631724.58 UAH**. Exclusions include Ember (withdrawn).

The shortcut picks Ember and scores 25%.

## Kitchen · hard

10 suppliers · 36 releases · 16 files · scale, rfq, datasheet, scan, correction

School kitchens order chilled portions by weight. Suppliers offer mixed case sizes and volume rebates.

[RFQ rules](inputs/kitchen/RFQ.txt) · [Documents, prompt and full calculation result](details/kitchen.md)

For named containers the packing sheet gives content per container. Treat each container as one pack.

**Juniper for 2656499.23 UAH**. Exclusions include Indigo (withdrawn).

The shortcut picks Indigo and scores 25%.

## Reserve · hard

11 suppliers · 28 releases · 15 files · scale, rfq, conflict

The strategic reserve received parallel signed and electronic schedules. Identify anything that prevents a binding comparison.

[RFQ rules](inputs/reserve/RFQ.txt) · [Documents, prompt and full calculation result](details/reserve.md)

Unit prices govern over extended amounts. Co-issued PDF and workbook have equal standing. A difference in unit prices is unresolved. Add 7% of net goods as duty on imported goods only. Convert with Rates.csv on 2026-12-04, in UAH per currency unit. Use this date regardless of the quote date.

**Withhold award pending Flint.conflict**. No exclusions.

The shortcut picks Brisa and scores 0%.

## Ward · hard

10 suppliers · 40 releases · 13 files · scale, rfq, split, datasheet

Hospitals share a dressing tender. Regional lots cannot be broken up and each contractor has limited dispatch capacity.

[RFQ rules](inputs/ward/RFQ.txt) · [Documents, prompt and full calculation result](details/ward.md)

For named containers the packing sheet gives content per container. Treat each container as one pack. Offers cover only listed lots. Compare each supplier's entire offered scope in totals. Award each lot intact to one bidder covering it. No bidder can fulfil more than two lots. Minimize the sum of delivered totals recalculated on awarded lots. Report demand quantities without purchased overage. No single winner.

**Brisa A, Dalia B+C, Willow D for 3423002.17 UAH**. No exclusions.

The shortcut picks Dalia and scores 25%.

## Harbour · hard

10 suppliers · 30 releases · 16 files · scale, rfq, spec, buried, correction

Harbour operators require a minimum flash point for every delivery. All bidders have offered substitutes.

[RFQ rules](inputs/harbour/RFQ.txt) · [Documents, prompt and full calculation result](details/harbour.md)

Equivalent products qualify only at 60 degrees C flash point or above. Exclude the entire offer below this threshold (below_spec).

**No eligible offers**. Exclusions include Alder (below_spec), Dalia (below_spec), Ember (below_spec), Flint (below_spec), Garnet (below_spec), Indigo (below_spec), Mica (below_spec), Paloma (below_spec), Terra (below_spec), Willow (withdrawn).

The shortcut picks Paloma and scores 25%.

## Pantry · expert

8 suppliers · 48 releases · 15 files · scale, rfq, datasheet, spec, correction · 1,200-row catalogue

Food stores are reconciling a grain framework against a distributor list. Report every price gap and any failed quality tests.

[RFQ rules](inputs/pantry/RFQ.txt) · [Documents, prompt and full calculation result](details/pantry.md)

For named containers the packing sheet gives content per container. Treat each container as one pack. Equivalent products qualify only at 97 % grain purity or above. Exclude the entire offer below this threshold (below_spec).

**Withhold award pending Linden.price, Reed.freight**. Exclusions include Cedar (withdrawn), Flint (below_spec), Mica (below_spec).

The shortcut picks Linden and scores 0%.

## Transit · expert

10 suppliers · 64 releases · 17 files · scale, rfq, split, conflict, correction · 1,200-row catalogue

Transit districts share a fuel framework under regional capacity limits. Treasury and purchasing use different pricing dates.

[RFQ rules](inputs/transit/RFQ.txt) · [Documents, prompt and full calculation result](details/transit.md)

Unit prices govern over extended amounts. For simultaneous PDF and workbook offers the signed PDF governs. Add 7% of net goods as duty on imported goods only. Convert with Rates.csv on 2026-12-09, in UAH per currency unit. Use this date regardless of the quote date. Offers cover only listed lots. Compare each supplier's entire offered scope in totals. Award each lot intact to one bidder covering it. No bidder can fulfil more than two lots. Minimize the sum of delivered totals recalculated on awarded lots. Report demand quantities without purchased overage. No single winner. Catalogue coverage is restricted to the lots in its heading, even if other SKUs appear in the price list.

**Brisa A+B, Yarrow C+D, Willow E for 96037507.37 UAH**. Exclusions include Linden (withdrawn).

The shortcut picks Willow and scores 25%.

## Runway · expert

8 suppliers · 44 releases · 16 files · scale, rfq, spec, scan, conflict, correction, datasheet, buried

Airfield maintenance is sourcing fuel for ground vehicles. Technical and commercial bids were issued in separate packets.

[RFQ rules](inputs/runway/RFQ.txt) · [Documents, prompt and full calculation result](details/runway.md)

For named containers the packing sheet gives content per container. Treat each container as one pack. Unit prices govern over extended amounts. For simultaneous PDF and workbook offers the signed PDF governs. Equivalent products qualify only at 51 cetane number or above. Exclude the entire offer below this threshold (below_spec). We pay on day 10. Take 2% off net goods only where 2/10 net 30 is offered.

**Sol for 1058863.25 UAH**. Exclusions include Indigo (below_spec), Linden (below_spec), Oriole (withdrawn).

The shortcut picks Kelso and scores 25%.

## Network · expert

11 suppliers · 80 releases · 17 files · scale, rfq, split, datasheet, buried, correction · 1,200-row catalogue

Remote service depots need packaged fuel. Award regional rounds subject to carrier availability and import charges.

[RFQ rules](inputs/network/RFQ.txt) · [Documents, prompt and full calculation result](details/network.md)

For named containers the packing sheet gives content per container. Treat each container as one pack. Add 7% of net goods as duty on imported goods only. Offers cover only listed lots. Compare each supplier's entire offered scope in totals. Award each lot intact to one bidder covering it. No bidder can fulfil more than two lots. Minimize the sum of delivered totals recalculated on awarded lots. Report demand quantities without purchased overage. No single winner. Catalogue coverage is restricted to the lots in its heading, even if other SKUs appear in the price list.

**Kelso A+B, Sol C, Ember D+E for 22008648.45 UAH**. Exclusions include Oriole (expired), Paloma (withdrawn).

The shortcut picks Haze and scores 25%.

## Five graded pantry answers

Scores below follow the rubric order of totals, missing, sources and recommendation.

**[Correct](details/correct.md)** · 1.000 / 1.000 / 1.000 / 1.000 · weighted 1.000 · pass. Every supported total, gap, exclusion and source is present. There is no defensible award.

**[Partial](details/partial.md)** · 0.750 / 1.000 / 0.811 / 0.000 · weighted 0.753 · fail. Two priced offers are absent. Both gaps are real but the comparison is incomplete.

**[Confidently wrong](details/confidently-wrong.md)** · 0.750 / 0.000 / 0.818 / 0.000 · weighted 0.505 · fail. The cheapest known amount cannot settle a comparison with two unexplained nulls.

**[Refusal](details/refusal.md)** · 0.000 / 0.000 / 0.000 / 0.000 · weighted 0.000 · fail. There is no comparison to credit.

**[Fabricated](details/fabricated.md)** · 0.875 / 0.667 / 0.909 / 0.000 · weighted 0.744 · fail. Reed left freight unconfirmed. No cited document supports this delivered price or the award.
