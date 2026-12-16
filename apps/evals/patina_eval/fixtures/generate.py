"""Seeded order construction and commercial perturbations, with no network or model."""

import json
from decimal import ROUND_HALF_UP
from decimal import Decimal as D
from random import Random

from . import DATA, read_snapshot
from .model import CENT, Case, Demand, Line, Offer

ALIASES = [
    "Alder",
    "Brisa",
    "Cedar",
    "Dalia",
    "Ember",
    "Flint",
    "Garnet",
    "Haze",
    "Indigo",
    "Juniper",
    "Kelso",
    "Linden",
    "Mica",
    "Nova",
    "Oriole",
    "Paloma",
    "Quartz",
    "Reed",
    "Sol",
    "Terra",
    "Vale",
    "Willow",
    "Yarrow",
]

# Each source process belongs to one order. The size is the number of
# delivery releases, independent of bid coverage and catalogue distractors.
ORDERS = (
    (
        "archivo",
        "standard",
        "positive",
        "5899516 5799418 5811563 5884186 4664943 4660359 4665642 4664803",
        20,
        "total-only spanish revision payment correction",
        "The records office is buying one stationery lot for its branches. Finance has funds for early settlement.",
    ),
    (
        "depot",
        "standard",
        "positive",
        "36009c e5e1cb",
        20,
        "duty correction",
        "A depot is replenishing its forecourts. The import desk charges duty on foreign stock.",
    ),
    (
        "clinic",
        "standard",
        "negative",
        "7d795d a2190f",
        24,
        "spec packs expiry",
        "A clinic network accepts equivalent collection kits subject to its capacity standard. The award meeting was postponed.",
    ),
    (
        "fleet",
        "hard",
        "positive",
        "f2c900 27b566",
        32,
        "currency buried correction payment",
        "Fleet services needs a firm local-currency comparison for a winter fuel call-off. Treasury fixed the conversion date.",
    ),
    (
        "kitchen",
        "hard",
        "positive",
        "4f9a58 e6f3ba e0ebf7",
        36,
        "packs minimum discount datasheet scan correction",
        "School kitchens order chilled portions by weight. Suppliers offer mixed case sizes and volume rebates.",
    ),
    (
        "reserve",
        "hard",
        "ambiguous",
        "c53b01 dd576f",
        28,
        "currency conflict unresolved duty",
        "The strategic reserve received parallel signed and electronic schedules. Identify anything that prevents a binding comparison.",
    ),
    (
        "ward",
        "hard",
        "positive",
        "ff96ce 0d87ca",
        40,
        "split packs minimum discount datasheet",
        "Hospitals share a dressing tender. Regional lots cannot be broken up and each contractor has limited dispatch capacity.",
    ),
    (
        "harbour",
        "hard",
        "negative",
        "7426f2 cf37a6",
        30,
        "spec none-qualify buried correction",
        "Harbour operators require a minimum flash point for every delivery. All bidders have offered substitutes.",
    ),
    (
        "pantry",
        "expert",
        "ambiguous",
        "30b341 213584",
        48,
        "catalogue missing-price missing-freight datasheet spec packs discount minimum correction",
        "Food stores are reconciling a grain framework against a distributor list. Report every price gap and any failed quality tests.",
    ),
    (
        "transit",
        "expert",
        "positive",
        "6c0b43 f293f6",
        64,
        "catalogue currency split conflict correction duty",
        "Transit districts share a fuel framework under regional capacity limits. Treasury and purchasing use different pricing dates.",
    ),
    (
        "runway",
        "expert",
        "negative",
        "3f9dfb c3b987",
        44,
        "spec scan conflict correction datasheet payment buried",
        "Airfield maintenance is sourcing fuel for ground vehicles. Technical and commercial bids were issued in separate packets.",
    ),
    (
        "network",
        "expert",
        "positive",
        "2fbf63 6bf5b0 de695d",
        80,
        "catalogue split datasheet buried correction expiry duty",
        "Remote service depots need packaged fuel. Award regional rounds subject to carrier availability and import charges.",
    ),
)


def unit_size(unit, retail):
    if (
        unit == "KGM"
        and retail["3626"]["unit"] == "g"
        and retail["3329"]["price_per"] == "KILOGRAM"
    ):
        return D(retail["3626"]["size"]) / 1000
    if (
        unit == "H87"
        and retail["2687"]["unit"] == "pcs"
        and retail["5706"]["price_per"] == "UNIT"
    ):
        return D(retail["2687"]["size"])
    raise ValueError("no matching pack basis")


def change_price(offer, factor, fmt, revision):
    first, *rest = offer.lines
    price = (first.price * factor).quantize(CENT, rounding=ROUND_HALF_UP)
    return offer.model_copy(
        update={
            "format": fmt,
            "revision": revision,
            "layout": 1,
            "lines": (first.model_copy(update={"price": price}), *rest),
        }
    )


def exchange(records, currency, day):
    # NBU publishes UAH/EUR, ECB publishes quote units per EUR.
    if currency in ("UAH", "COP"):
        return D(1)
    cross = D(1) if currency == "EUR" else D(records["ECB"][currency + "/" + day])
    return (D(records["NBU"][day]) / cross).quantize(
        D("0.00000001"), rounding=ROUND_HALF_UP
    )


def pack_terms(features, retail, index, pos, unit, qty, rng):
    pack = D(1)
    minimum = 1
    tiers = ()
    if "packs" in features and index % 2 == 0:
        pack = unit_size(unit, retail)
    if "minimum" in features and index == 0 and pos == 0:
        minimum = int(qty / pack) + rng.randint(2, 6)
    if "discount" in features and pos == 0:
        deal = retail["3961"]
        pct = int(100 * (1 - D(deal["price"]) / D(deal["regular"])))
        cutoff = int(qty / pack) + index * 10
        tiers = ((cutoff // 2, pct // 2), (cutoff, pct))
    return pack, minimum, tiers


def make_case(spec, records, seed, vat):
    key, tier, direction, ids, size, traits, scenario = spec
    features = traits.split()
    rng = Random(f"{seed}/{key}")
    source = "SECOP" if "total-only" in features else "Prozorro"
    pool = []
    for short in ids.split():
        [entry] = [
            (k, v)
            for k, v in records[source].items()
            if k.startswith(short) or k.endswith("." + short)
        ]
        pool.append(entry)
    labels = next(iter(records["CPV"].values()))
    retail = records["Open Prices"]
    anchor = pool[0][1]
    base = anchor["currency"]
    tax = vat[base]["percent"]
    tax_factor = 1 + D(tax) / 100
    scale = D(rng.randrange(107, 143)) / 100
    # SECOP totals remain indivisible. Branch releases describe the buyer's
    # schedule only, never invented unit prices for the Colombian offers.
    items = anchor.get("items", [("30192000-1", "H87", 25)])
    lots = 5 if key in ("network", "transit") else 4
    order = []
    for i, number in enumerate(rng.sample(range(1000, 9999), size)):
        code, unit, q = items[i % len(items)]
        quantity = max(
            1,
            (D(q) * scale * D(rng.randint(72, 126)) / 100).to_integral_value(
                rounding=ROUND_HALF_UP
            ),
        )
        order.append(
            Demand(
                sku=f"R{number}",
                lot=chr(65 + i % lots) if "split" in features else "A",
                cpv=code,
                label=labels[code[:8]],
                unit=unit,
                quantity=int(quantity),
            )
        )
    # Consume distinct source bids first. A seven-bid pool also supports
    # a separately priced distributor using one of the same upstream bids.
    bids = [
        (ref, bid, n) for ref, bid in pool for n in range(len(bid.get("bids", [None])))
    ]
    rng.shuffle(bids)
    if len(bids) < 8:
        bids.append(bids[0])
    aliases = rng.sample(ALIASES, len(bids))
    fx_date = {
        "fleet": "2026-12-08",
        "reserve": "2026-12-04",
        "transit": "2026-12-09",
    }.get(key, "")
    metric = {
        "clinic": "mL capacity",
        "pantry": "% grain purity",
        "harbour": "degrees C flash point",
        "runway": "cetane number",
    }.get(key, "")
    threshold = {"clinic": 750, "pantry": 97, "harbour": 60, "runway": 51}.get(key, 0)
    offers = []
    for index, (alias, (ref, bid, n)) in enumerate(zip(aliases, bids, strict=True)):
        day = bid["date"] if base != "COP" else "2026-12-04"
        currency = (
            (retail["3626"]["currency"], "USD", retail["3961"]["currency"], base)[
                index % 4
            ]
            if fx_date
            else base
        )
        rate = exchange(records, currency, fx_date)
        included = (
            index % 2 == 0 if base == "COP" else bid["bids"][n][0][1] ^ (index % 3 == 0)
        )
        lines = []
        container = ""
        for pos, item in enumerate(order):
            if "split" in features and (ord(item.lot) - 65 - index) % lots >= (
                3 if index % 3 == 0 else 2
            ):
                continue
            if base == "COP":
                native = D(bid["amount"])
                origin = ref
            else:
                matches = [
                    j
                    for j, (code, unit, _) in enumerate(bid["items"])
                    if (code, unit) == (item.cpv, item.unit)
                ]
                j = matches[pos % len(matches)]
                amount, gross = bid["bids"][n][j]
                native = D(amount) / (tax_factor if gross else 1)
                origin = f"{ref}/{n + 1}/{j + 1}"
            pack, minimum, tiers = pack_terms(
                features, retail, index, len(lines), item.unit, item.quantity, rng
            )
            if "datasheet" in features and index % 3 == 1:
                container = {"KGM": "pallet", "H87": "carton", "LTR": "drum"}[item.unit]
                pack = D(
                    {"KGM": (25, 50, 100), "H87": (12, 24, 48), "LTR": (180, 200, 210)}[
                        item.unit
                    ][index // 3 % 3]
                )
                tiers = ()
            # Different delivery windows carry different price spreads.
            spread = D(rng.randint(930, 1080)) / 1000
            price = (
                native * scale * spread * pack * (tax_factor if included else 1) / rate
            ).quantize(CENT if base == "COP" else D(".0001"), rounding=ROUND_HALF_UP)
            if "missing-price" in features and index == 2 and pos == size - 1:
                price = None
            lines.append(
                Line(
                    ref=origin,
                    item=item,
                    whole_order=base == "COP",
                    pack=pack,
                    price=price,
                    minimum=minimum,
                    tiers=tiers,
                )
            )
            if base == "COP":
                break
        freight = (
            D(rng.randint(50, 450)) * (100 if base == "COP" else 1) / rate
        ).quantize(CENT, rounding=ROUND_HALF_UP)
        fmt = ("pdf", "xlsx", "csv")[index % 3]
        if "scan" in features and index == 3:
            fmt = "scan"
        catalogue = "catalogue" in features and index == 1
        if catalogue:
            fmt = "csv" if key == "transit" else "xlsx"
        rating = None
        if threshold:
            rating = (
                threshold - (1 + index % 4)
                if "none-qualify" in features or index in (0, 5)
                else threshold + index % 3
            )
        amendment = None
        replacement = None
        if "correction" in features:
            if index == 4:
                amendment = "withdraw"
            elif index == 6:
                amendment = "freight"
                replacement = freight * 2
            elif index == 7 and base != "COP":
                amendment = "price"
                replacement = (lines[0].price * D(".91")).quantize(
                    CENT, rounding=ROUND_HALF_UP
                )
        offer = Offer(
            supplier=alias,
            format=fmt,
            layout=(index + size) % 3,
            lines=lines,
            date=day,
            rate=rate,
            currency=currency,
            vat=tax,
            vat_included=included,
            freight=None if index == 3 and "missing-freight" in features else freight,
            valid="2026-12-15"
            if index == 2 and "expiry" in features
            else ("2026-12-16" if index == 1 else "2026-12-31"),
            rating=rating,
            buried="buried" in features and index == (6 if key == "runway" else 0),
            catalogue=catalogue,
            container=container,
            duty=7 if "duty" in features and index % 2 else 0,
            discount=2 if "payment" in features and index % 2 else 0,
            misprint="conflict" in features and index == 2,
            addendum=amendment,
            replacement=replacement,
        )
        if index == 0 and "revision" in features:
            offers.append(offer)
            offer = change_price(offer, D(".90"), "xlsx", 2).model_copy(
                update={"date": "2026-12-10"}
            )
        if index == 6 and "conflict" in features:
            offers.append(
                change_price(offer, D(".85"), "xlsx", 1).model_copy(
                    update={"buried": False}
                )
            )
        offers.append(offer)
    return Case(
        id=key,
        product=f"{order[0].label} ({key})",
        scenario=scenario,
        tier=tier,
        direction=direction,
        source=source,
        features=(*features, "vat", "freight", "scaled", "recombined"),
        order=order,
        offers=offers,
        minimum_rating=threshold,
        metric=metric,
        fx_date=fx_date,
    )


def generate():
    snapshot = read_snapshot()
    records = {}
    for entry in snapshot["records"]:
        records.setdefault(entry["source"], {})[entry["id"]] = entry["data"]
    vat = json.loads((DATA / "vat.json").read_text())
    return tuple(make_case(spec, records, snapshot["seed"], vat) for spec in ORDERS)


def rate_table():
    records = {}
    for entry in read_snapshot()["records"]:
        records.setdefault(entry["source"], {})[entry["id"]] = entry["data"]
    for date in sorted(records["NBU"]):
        for currency in ("EUR", "USD", "PLN"):
            yield (
                date,
                currency,
                exchange(records, currency, date),
                f"Rates.csv#{date}-{currency}",
            )
