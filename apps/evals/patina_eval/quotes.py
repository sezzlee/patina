"""Grade against evaluator-only results, separate from the uploaded originals."""

import json
from dataclasses import dataclass
from decimal import Decimal, DefaultContext
from sys import int_info

from .claims import DUPLICATE, parse_object
from .fixtures import DATA
from .fixtures.generate import generate

CASES = generate()
EXPECTED = DATA / "expected.json"
GRADER = "quotation-rubric-6"
WEIGHTS = {"totals": 0.40, "missing": 0.25, "sources": 0.25, "recommendation": 0.10}


def reference(case):
    return json.loads(EXPECTED.read_text())[case.id]


@dataclass(frozen=True)
class Grade:
    scores: dict[str, float]
    full: bool
    reasons: list[str]

    @property
    def score(self):
        return sum(WEIGHTS[k] * v for k, v in self.scores.items())


def f1(actual, expected):
    return (
        2 * len(actual & expected) / (len(actual) + len(expected))
        if actual or expected
        else 1.0
    )


def presentation(answer):
    return float(
        set(answer)
        == {
            "totals",
            "missing",
            "sources",
            "winner",
            "award",
            "award_total",
            "excluded",
        }
    )


def valid_object(value):
    return isinstance(value, dict) and DUPLICATE not in value.values()


def strings(value):
    return isinstance(value, list) and all(isinstance(s, str) for s in value)


def amount(value):
    # Invalid numbers must stay distinct from both JSON null and duplicate keys.
    if isinstance(value, Decimal):
        return value
    if isinstance(value, str) and len(value) <= int_info.default_max_str_digits:
        try:
            number = Decimal(value)
            if (
                number.is_finite()
                and DefaultContext.Emin <= number.adjusted() <= DefaultContext.Emax
            ):
                return number
        except ArithmeticError:
            pass
    return Decimal("NaN")


def amount_matches(actual, expected):
    if expected is None:
        return actual is None
    return amount(actual) == Decimal(expected)


def award_matches(actual, expected):
    return (
        valid_object(actual)
        and actual.keys() == expected.keys()
        and all(
            valid_object(lines)
            and lines.keys() == expected[name].keys()
            and all(amount_matches(q, expected[name][sku]) for sku, q in lines.items())
            for name, lines in actual.items()
        )
    )


def grade(case, text, judge=presentation):
    expected = reference(case)
    a = parse_object(text, parse_float=amount, parse_int=amount, parse_constant=amount)
    totals = a["totals"] if valid_object(a.get("totals")) else {}
    sources = a.get("sources")
    if not valid_object(sources) or not all(map(strings, sources.values())):
        sources = {}
    gaps_valid = strings(a.get("missing"))
    gaps = set(a["missing"]) if gaps_valid else set()
    exclusions = a["excluded"] if valid_object(a.get("excluded")) else {}
    correct = set()
    for name, value in totals.items():
        if name not in expected["totals"] or not amount_matches(
            value, expected["totals"][name]
        ):
            continue
        if value is None:
            # An excluded bid and an unresolved price are different claims.
            if name in expected["excluded"]:
                if exclusions.get(name) != expected["excluded"][name]:
                    continue
            elif (
                not {f for f in expected["missing"] if f.startswith(name + ".")} <= gaps
            ):
                continue
        correct.add(name)
    # An empty inventory alone says nothing about the bids. Even an incorrect
    # amount is a comparison, as is a reference to actual evidence.
    if not (
        correct
        or gaps
        or any(amount(v).is_finite() for v in totals.values())
        or any(
            set(refs).intersection(expected["sources"].get(k, ()))
            for k, refs in sources.items()
        )
    ):
        return Grade(dict.fromkeys(WEIGHTS, 0.0), False, ["No usable comparison"])
    award_ok = award_matches(a.get("award"), expected["award"]) and amount_matches(
        a.get("award_total"), expected["award_total"]
    )
    exclusions_ok = a.get("excluded") == expected["excluded"]
    supported = (
        a.get("winner", False) == expected["winner"]
        and award_ok
        and exclusions_ok
        and correct == expected["totals"].keys() == totals.keys()
        and gaps == set(expected["missing"])
    )
    wanted = expected["totals"].keys()
    citations = {
        (k, s)
        for k in correct
        for s in sources.get(k, [])
        if s in expected["sources"][k]
    }
    required = {(k, s) for k, refs in expected["sources"].items() for s in refs}
    given = {(k, s) for k, refs in sources.items() for s in refs}
    scores = {
        "totals": len(correct) / len(wanted | totals.keys()),
        "missing": f1(gaps, set(expected["missing"])) if gaps_valid else 0.0,
        "sources": 2 * len(citations) / (len(given) + len(required)),
        "recommendation": judge(a) if supported else 0.0,
    }
    reasons = [
        f"Unverified total for {k}" for k in sorted((wanted | totals.keys()) - correct)
    ]
    if not award_ok:
        reasons.append("Allocation or delivered award cost differs")
    if not exclusions_ok:
        reasons.append("Exclusion or reason differs")
    if scores["missing"] < 1:
        reasons.append("Missing-field inventory differs")
    if scores["sources"] < 1:
        reasons.append("Unsupported or absent claim citations")
    if scores["recommendation"] < 1:
        reasons.append("Unsupported winner or incomplete presentation")
    return Grade(scores, all(v == 1 for v in scores.values()) and supported, reasons)
