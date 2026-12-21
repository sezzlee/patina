"""Synthetic freight schedules. Only the text fixture crosses /v1."""

import json
from functools import cache, partial
from itertools import product
from random import Random
from typing import NamedTuple

from ..documents import scan_text
from .base import DATA, Case, Output, answer

DATASET = "decomposition-1"
GRADER = "dispatch-1"
SEED = 21122026
ROOT = DATA / "decomposition"
# Cases per shape, depots per case, difficulty.
SHAPES = {
    "wide": (4, 16, "expert"),
    "staged": (4, 12, "hard"),
    "control": (2, 2, "standard"),
}
RULES = """Select one freight itinerary per depot. This is a quote only.
The load fits on days with capacity at least load. Use three services A, B, C in that order at that depot on one such day. Each entry is id:departure-arrival:carrier:fare. Times are minutes from midnight. Each connection allows 15 to 65 minutes inclusive from arrival to next departure. Cost in credits is the three flat fares plus 17 per change of carrier between consecutive services.
Economy minimizes cost, then final arrival (day first, then minute). Rush minimizes final arrival (day first, then minute), then cost. Break remaining ties by the alphabetically first concatenation of service IDs. Every depot has a feasible itinerary.
"""
SCREEN = """Shortage is demand minus (opening stock plus all signed movements). The six highest shortages get rush service, breaking shortage ties by ascending depot ID. The rest get economy service.
"""
FORMAT = """Return JSON with depots (an object keyed by depot ID) and total (integer sum of chosen costs). Each depot value contains route (day and service IDs joined with hyphens, like D1-A1-B1-C1) and cost (integer)"""


class Service(NamedTuple):
    id: str
    start: int
    end: int
    carrier: str
    fare: int

    def render(self):
        return f"{self.id}:{self.start}-{self.end}:{self.carrier}:{self.fare}"


def services(rng, leg, count):
    for i in range(count):
        start = rng.randint(300, 460) + 90 * leg
        yield Service(
            f"{'ABC'[leg]}{i + 1}",
            start,
            start + rng.randint(35, 75),
            rng.choice("XYZ"),
            rng.randint(20, 99),
        )


def routes(day, legs):
    for a, b, c in product(*legs):
        if 15 <= b.start - a.end <= 65 and 15 <= c.start - b.end <= 65:
            changes = (a.carrier != b.carrier) + (b.carrier != c.carrier)
            cost = a.fare + b.fare + c.fare + 17 * changes
            yield cost, day, c.end, f"D{day}-{a.id}-{b.id}-{c.id}"


def timetable(rng, control):
    days = range(1, 2 if control else 8)
    load = rng.randint(12, 24)
    open_days = rng.sample(days, 1 if control else 2)
    lines, choices = [], []
    for day in days:
        capacity = load + (
            rng.randint(0, 6) if day in open_days else -rng.randint(1, 9)
        )
        while True:
            legs = [list(services(rng, i, 3 if control else 8)) for i in range(3)]
            feasible = list(routes(day, legs))
            if feasible:
                break
        lines.append(f"D{day} capacity={capacity}")
        lines.extend(" ".join(s.render() for s in leg) for leg in legs)
        if capacity >= load:
            choices.extend(feasible)
    return load, lines, choices


def generate(key, shape, seed):
    rng = Random(f"{seed}/{key}")
    staged = shape == "staged"
    header = RULES + (SCREEN if staged else "All depots use economy service.\n")
    header += FORMAT + (
        ', plus shortage (integer) and class ("rush" or "economy").' if staged else "."
    )
    blocks, shortages, schedules = [], {}, {}
    for i in range(SHAPES[shape][1]):
        depot = f"P{i + 1:02}"
        ledger = ""
        if staged:
            demand, stock = rng.randint(160, 200), rng.randint(75, 115)
            moves = [rng.randint(-10, 10) for _ in range(8)]
            shortages[depot] = demand - stock - sum(moves)
            ledger = f" demand={demand} opening={stock} movements={','.join(f'{n:+}' for n in moves)}"
        while True:
            load, lines, choices = timetable(rng, shape == "control")
            economy = min(choices)
            rush = min(choices, key=lambda x: (x[1], x[2], x[0], x[3]))
            # Classification changes the optimal itinerary at every staged depot.
            if not staged or rush != economy:
                break
        schedules[depot] = economy, rush
        blocks.append("\n".join([f"{depot} load={load}{ledger}", *lines]))

    priority = sorted(shortages, key=lambda k: (-shortages[k], k))[:6]
    depots = {}
    for depot, (economy, rush) in schedules.items():
        urgent = depot in priority
        cost, _, _, route = rush if urgent else economy
        depots[depot] = {"route": route, "cost": cost}
        if staged:
            depots[depot]["shortage"] = shortages[depot]
            depots[depot]["class"] = "rush" if urgent else "economy"
    return "\n\n".join([header, *blocks]) + "\n", {
        "depots": depots,
        "total": sum(d["cost"] for d in depots.values()),
    }


def fixtures(seed=SEED):
    references = {}
    for shape, (count, _, _) in SHAPES.items():
        for number in range(1, count + 1):
            key = f"{shape}-{number}"
            prompt, references[key] = generate(key, shape, seed)
            yield f"{key}.txt", prompt
    yield "expected.json", json.dumps(references, indent=2) + "\n"


def rebuild():
    ROOT.mkdir(exist_ok=True)
    for name, text in fixtures():
        (ROOT / name).write_text(text)
    cases.cache_clear()


def grade(reference, output):
    obj = output.parse()
    claims = obj.get("depots")
    expected = reference["depots"]
    if not isinstance(claims, dict):
        claims = {}
    # Extra depots dilute credit just like missing ones. Conflicting keys
    # invalidate the claim at that path, never another depot's work.
    size = len(expected.keys() | claims.keys())
    correct = dict.fromkeys(next(iter(expected.values())), 0)
    for key, values in expected.items():
        item = claims.get(key)
        if not isinstance(item, dict):
            continue
        for field, value in values.items():
            actual = item.get(field)
            correct[field] += type(actual) is type(value) and actual == value
    scores = {field: count / size for field, count in correct.items()}
    scores["total"] = float(
        correct["cost"] == size
        and type(obj.get("total")) is int
        and obj["total"] == reference["total"]
    )
    return scores


@cache
def cases():
    result = []
    for key, ref in json.loads((ROOT / "expected.json").read_text()).items():
        shape = key.split("-")[0]
        depots = ref["depots"]
        oracle = answer(**ref)
        result.append(
            Case(
                "decomposition",
                key,
                SHAPES[shape][2],
                "Freight dispatch",
                shape,
                "synthetic",
                ((ROOT / f"{key}.txt").read_text(),),
                {},
                oracle.text,
                partial(grade, ref),
                oracle,
                answer(
                    depots={k: {"route": "cancelled", "cost": 0} for k in depots},
                    total=0,
                ),
                answer(depots=dict(list(depots.items())[: len(depots) // 2])),
                answer(
                    depots={
                        k: {"route": "D1-A1-B1-C1", "class": "economy"} for k in depots
                    }
                ),
            )
        )
    return tuple(result)


def splits(seed):
    rng = Random(seed)
    result = {}
    for shape in SHAPES:
        group = [c.id for c in cases() if c.direction == shape]
        holdout = rng.sample(group, len(group) // 2)
        result.update({k: "holdout" if k in holdout else "dev" for k in group})
    return result


def audit():
    for name, text in fixtures():
        if (ROOT / name).read_bytes() != text.encode():
            raise ValueError("stale decomposition fixture " + name)
    seen = set()
    lines = []
    assignment = splits(SEED)
    for case in cases():
        (prompt,) = case.turns
        scan_text(prompt, ())
        if (
            prompt in seen
            or case.oracle.text in prompt
            or len(prompt.encode()) > 200_000
        ):
            raise ValueError("duplicate, leaked or oversized fixture " + case.id)
        seen.add(prompt)
        scores = {k: case.score(v) for k, v in case.examples().items()}
        if not (
            scores["oracle"] == 1
            and scores["null"]
            == scores["wrong"]
            == case.score(Output("I don't know"))
            == 0
            and 0 < scores["partial"] < 1
            and scores["shortcut"] < 0.7
        ):
            raise ValueError("invalid grader controls " + case.id)
        lines.append(f"{case.id} {assignment[case.id]} {len(prompt)} bytes {scores}")
    return "\n".join(lines)
