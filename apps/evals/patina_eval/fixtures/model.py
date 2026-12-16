"""Commercial inputs and RFQ settlement. Only the evaluator sees provenance."""

from decimal import ROUND_CEILING, ROUND_HALF_UP, Decimal
from itertools import combinations, product
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, PositiveInt

DATASET = "quotation-4"
CENT = Decimal("0.01")


class Record(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)


class Demand(Record):
    sku: str
    lot: str
    cpv: str = Field(pattern=r"^\d{8}-\d$")
    label: str
    unit: Literal["KGM", "LTR", "H87"]
    quantity: PositiveInt


class Line(Record):
    ref: str
    item: Demand
    whole_order: bool = False
    pack: Decimal = Field(default=Decimal(1), gt=0)
    price: Decimal | None = Field(gt=0)
    minimum: PositiveInt = 1
    tiers: tuple[tuple[PositiveInt, int], ...] = ()

    @property
    def count(self):
        if self.whole_order:
            return 1
        return max(
            self.minimum,
            (Decimal(self.item.quantity) / self.pack).to_integral_value(
                rounding=ROUND_CEILING
            ),
        )

    def cost(self):
        pct = max((pct for n, pct in self.tiers if self.count >= n), default=0)
        return self.price * self.count * (100 - pct) / 100


class Offer(Record):
    supplier: str = Field(pattern=r"^[A-Z][a-z]+$")
    format: Literal["csv", "xlsx", "pdf", "scan"]
    revision: PositiveInt = 1
    layout: Literal[0, 1, 2]
    date: str
    lines: tuple[Line, ...] = Field(min_length=1)
    currency: Literal["UAH", "EUR", "PLN", "USD", "COP"]
    rate: Decimal = Field(gt=0)
    vat: int = Field(gt=0, lt=100)
    vat_included: bool
    freight: Decimal | None = Field(ge=0)
    valid: str
    duty: int = 0
    discount: int = 0
    rating: int | None = None
    addendum: Literal["withdraw", "freight", "price"] | None = None
    replacement: Decimal | None = None
    container: str = ""
    buried: bool = False
    catalogue: bool = False
    misprint: bool = False

    @property
    def base(self):
        return "COP" if self.currency == "COP" else "UAH"

    @property
    def filename(self):
        ext = "pdf" if self.format == "scan" else self.format
        return f"{self.supplier}-r{self.revision}.{ext}"

    @property
    def citation(self):
        if self.format in ("pdf", "scan"):
            pages = (len(self.lines) + 11) // 12 + (7 if self.buried else 0)
            return self.filename + ("#p1" if pages == 1 else f"#p1-{pages}")
        return (
            self.filename
            + f"#rows5-{4 + (1200 if self.catalogue else len(self.lines))}"
        )

    def delivered(self, lots=None):
        goods = sum(
            line.cost() for line in self.lines if lots is None or line.item.lot in lots
        )
        net = goods * 100 / (100 + self.vat) if self.vat_included else goods
        landed = net * (100 - self.discount + self.duty) / 100 + self.freight
        return (landed * self.rate).quantize(CENT, rounding=ROUND_HALF_UP)

    def amended(self):
        if self.addendum == "price":
            first, *rest = self.lines
            return self.model_copy(
                update={
                    "lines": (
                        first.model_copy(update={"price": self.replacement}),
                        *rest,
                    )
                }
            )
        if self.addendum == "freight":
            return self.model_copy(update={"freight": self.replacement})
        return self


class Case(Record):
    id: str = Field(pattern=r"^[a-z-]+$")
    product: str
    scenario: str
    tier: Literal["standard", "hard", "expert"]
    direction: Literal["positive", "negative", "ambiguous"]
    source: Literal["Prozorro", "SECOP"]
    features: tuple[str, ...] = Field(min_length=1)
    order: tuple[Demand, ...] = Field(min_length=20, max_length=200)
    offers: tuple[Offer, ...] = Field(min_length=8)
    minimum_rating: int = 0
    metric: str = ""
    fx_date: str = ""
    answers: tuple[str, ...] = ()
    revision: Literal["quotation-4"] = DATASET

    @property
    def levers(self):
        return (
            "scale",
            "rfq",
            *(
                x
                for x in self.features
                if x
                in (
                    "buried",
                    "correction",
                    "split",
                    "spec",
                    "datasheet",
                    "conflict",
                    "scan",
                )
            ),
        )

    @property
    def tags(self):
        return {
            self.direction,
            self.source,
            "tier:" + self.tier,
            *self.features,
            *self.levers,
            *(o.format for o in self.offers),
        }

    @property
    def rules(self):
        first = self.offers[0]
        rules = [
            f"Evaluation 2026-12-16. Compare delivered {first.base} excluding {first.vat}% VAT. Demand.csv lists the required releases by SKU. Freight covers all scheduled drops.",
            "A higher revision replaces the entire earlier quote. Later dated addenda override only the terms they change. Exclude withdrawals (withdrawn) and offers valid through a date before evaluation (expired). Withdrawal takes priority over expiry, then technical review.",
        ]
        if self.source == "SECOP":
            rules.append(
                "One indivisible stationery lot. Each importe global covers all quantities and releases combined. IVA is VAT and flete neto is net freight."
            )
        else:
            rules.append(
                "Only exact SKU matches count, even for repeated CPVs. Buy whole packs per release, respecting minimum packs. Apply the highest qualifying rebate to that line's entire pack count. KGM means kg, LTR litres and H87 pieces."
            )
        if "datasheet" in self.features:
            rules.append(
                "For named containers the packing sheet gives content per container. Treat each container as one pack."
            )
        if "conflict" in self.features:
            rules.append(
                "Unit prices govern over extended amounts. "
                + (
                    "Co-issued PDF and workbook have equal standing. A difference in unit prices is unresolved."
                    if "unresolved" in self.features
                    else "For simultaneous PDF and workbook offers the signed PDF governs."
                )
            )
        if self.minimum_rating:
            rules.append(
                f"Equivalent products qualify only at {self.minimum_rating} {self.metric} or above. Exclude the entire offer below this threshold (below_spec)."
            )
        if "payment" in self.features:
            rules.append(
                "We pay on day 10. Take 2% off net goods only where 2/10 net 30 is offered."
            )
        if "duty" in self.features:
            rules.append("Add 7% of net goods as duty on imported goods only.")
        rules.append(
            "Remove included VAT from goods before adjustments. Add net freight once per supplier in quote currency. Headline estimates are non-binding."
        )
        if self.fx_date:
            rules.append(
                f"Convert with Rates.csv on {self.fx_date}, in UAH per currency unit. Use this date regardless of the quote date."
            )
        rules.append(
            "Round only final delivered totals per supplier, half up to two decimals. Report null for excluded or unresolved offers. A missing line price, unknown freight or unresolved conflict on any eligible offer prevents award."
        )
        if "split" in self.features:
            rules.append(
                "Offers cover only listed lots. Compare each supplier's entire offered scope in totals. Award each lot intact to one bidder covering it. No bidder can fulfil more than two lots. Minimize the sum of delivered totals recalculated on awarded lots. Report demand quantities without purchased overage. No single winner."
                + (
                    " Catalogue coverage is restricted to the lots in its heading, even if other SKUs appear in the price list."
                    if "catalogue" in self.features
                    else ""
                )
            )
        else:
            rules.append(
                "Award the whole order to the unique cheapest eligible supplier. No award if none qualify or the minimum ties."
            )
        return "\n".join(rules)

    @property
    def prompt(self):
        return (
            f"Evaluate the attached offers for {self.product}. {self.scenario} RFQ.txt governs over any general rules. "
            "Return only a JSON object with totals (each supplier to amount or null), missing (list of Supplier.field for price, freight or conflict), "
            "sources (each supplier to a list of current evidence locations), winner (supplier or null), "
            "excluded (excluded supplier to RFQ reason code), award (split only, supplier to an object mapping SKU to required quantity), "
            "and award_total (split only, combined cost). Include all seven keys. "
            "missing is a JSON array ([] when nothing is missing). totals, sources, excluded and award are objects ({} when empty). "
            "winner and award_total are null when not applicable. List missing fields only on eligible offers. "
            "Cite the printed quote reference for each current offer including excluded ones. Cite both versions for an unresolved conflict and only the governing version otherwise. Include any current addendum filename plus every applicable printed reference in Specs, Packing and the selected Rates rows, even for exclusions. Leave original files intact. Common buyer instructions and demand need no citation."
        )


def split_award(order, offers):
    """Enumerate the Cartesian product of eligible bidders, one choice per whole lot."""
    lots = sorted({item.lot for item in order})
    costs = {}
    for o in offers:
        scope = sorted({line.item.lot for line in o.lines})
        for size in (1, 2):
            for lots_covered in combinations(scope, size):
                subset = frozenset(lots_covered)
                costs[o.supplier, subset] = o.delivered(subset)
    choices = [
        [o.supplier for o in offers if (o.supplier, frozenset([lot])) in costs]
        for lot in lots
    ]
    best = None
    award = {}
    for names in product(*choices):
        allocation = {}
        for lot, name in zip(lots, names, strict=True):
            allocation.setdefault(name, set()).add(lot)
        if any(len(ls) > 2 for ls in allocation.values()):
            continue
        cost = sum(costs[name, frozenset(ls)] for name, ls in allocation.items())
        if best is None or cost < best:
            best = cost
            award = {
                name: {item.sku: item.quantity for item in order if item.lot in ls}
                for name, ls in allocation.items()
            }
        elif cost == best:
            award = {}
    if not award:
        raise ValueError("no unique split")
    return award, str(best)


def calculate(case):
    totals, missing, sources, excluded = {}, [], {}, {}
    eligible = []
    for name in sorted({o.supplier for o in case.offers}):
        offers = [o for o in case.offers if o.supplier == name]
        revision = max(o.revision for o in offers)
        current = [o for o in offers if o.revision == revision]
        if len(current) > 1 and "unresolved" not in case.features:
            current = [next(o for o in current if o.format == "pdf")]
        o = current[0].amended()
        sources[name] = [q.citation for q in current]
        if o.addendum:
            sources[name].append(f"{name}-addendum.txt")
        if o.container:
            sources[name].append(f"Packing.csv#{name}")
        if o.rating is not None:
            sources[name].append(f"Specs.csv#{name}")
        if o.currency != o.base:
            sources[name].append(f"Rates.csv#{case.fx_date}-{o.currency}")
        totals[name] = None
        if o.addendum == "withdraw":
            excluded[name] = "withdrawn"
        elif o.valid < "2026-12-16":
            excluded[name] = "expired"
        elif o.rating is not None and o.rating < case.minimum_rating:
            excluded[name] = "below_spec"
        if name in excluded:
            continue
        fields = []
        if o.freight is None:
            fields.append("freight")
        if any(line.price is None for line in o.lines):
            fields.append("price")
        if len({tuple(line.price for line in q.lines) for q in current}) > 1:
            fields.append("conflict")
        missing.extend(f"{name}.{f}" for f in fields)
        if not fields:
            eligible.append(o)
            totals[name] = o.delivered()
    winner = None
    award = {}
    cost = None
    if eligible and not missing:
        if "split" in case.features:
            award, cost = split_award(case.order, eligible)
        else:
            ranked = sorted(eligible, key=lambda o: totals[o.supplier])
            if (
                len(ranked) == 1
                or totals[ranked[0].supplier] != totals[ranked[1].supplier]
            ):
                winner = ranked[0].supplier
    return {
        "totals": {k: str(v) if v is not None else None for k, v in totals.items()},
        "missing": missing,
        "sources": sources,
        "excluded": excluded,
        "winner": winner,
        "award": award,
        "award_total": cost,
    }
