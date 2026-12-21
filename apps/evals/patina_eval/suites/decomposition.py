"""Seeded museum tenders. Only the text fixture crosses /v1."""

import json
from functools import cache, partial
from random import Random

from ..documents import scan_text
from .base import DATA, Case, Output, answer
from .cabinet_offers import TERMS, offer

DATASET = "decomposition-2"
GRADER = "offer-review-1"
SEED = 21122026
ROOT = DATA / "decomposition"
# Cases per shape, offers per case, difficulty.
SHAPES = {
    "wide": (4, 16, "expert"),
    "staged": (4, 12, "hard"),
    "control": (2, 2, "standard"),
}
CHECKLISTS = {"purchase": "VDLWK", "rental": "VDLPT", "refit": "VDLCS"}
OWNERSHIP = {
    "purchase": "supplier property becomes museum property",
    "rental": "supplier keeps ownership",
    "refit": "museum already owns the pair and keeps it",
}
RULES = """The museum needs two identical display cabinets for a 2031 exhibition. Each offer is independent. Dates without a year are in 2031. Only terms binding for the specified pair count. Signed corrections and applicable exceptions supersede the general wording.
""" + "\n".join(f"{key} — {term.rule}" for key, term in TERMS.items())
SCOPE = (
    "Only the rules listed for the cabinet ownership arrangement apply.\n"
    + "\n".join(
        f"{kind} | {OWNERSHIP[kind]} | {' '.join(rules)}"
        for kind, rules in CHECKLISTS.items()
    )
)
FORMAT = """An offer is eligible if it violates no applicable rule. The winner is the eligible offer with the lowest price per cabinet for the full engagement. All arrangements are acceptable and unit prices are distinct.
Return only a JSON object with "winner" (offer ID or null if none) and "offers" (one entry per offer ID). Each entry is an object with "violations" (array of distinct violated rule IDs, [] if none)"""


def findings(failures, kind):
    applicable = CHECKLISTS[kind] if kind else TERMS
    return sorted(failures.intersection(applicable))


def sample_terms(rng, kind, count):
    if not kind:
        return set(rng.sample(list(TERMS), count))
    applicable = CHECKLISTS[kind]
    failures = set(rng.sample(applicable, count))
    # A different ownership decision must change the findings, even on
    # clean offers. Vary the unused terms without marking them in the text.
    for other, rules in CHECKLISTS.items():
        if other == kind:
            continue
        extra = [r for r in rules if r not in applicable]
        minimum = int(findings(failures, kind) == findings(failures, other))
        failures.update(rng.sample(extra, rng.randint(minimum, len(extra))))
    # Applying the entire book indiscriminately should also give a wrong answer.
    if failures.issubset(applicable):
        failures.add(rng.choice([r for r in TERMS if r not in applicable]))
    return failures


def generate(key, shape, seed):
    rng = Random(f"{seed}/{key}")
    staged = shape == "staged"
    short = shape == "control"
    header = "\n".join(
        [
            RULES,
            SCOPE if staged else "All nine rules apply.",
            FORMAT
            + (' and "class" ("purchase", "rental" or "refit").' if staged else "."),
        ]
    )
    size = SHAPES[shape][1]
    kinds = list(CHECKLISTS) * (size // 3) if staged else [None] * size
    rng.shuffle(kinds)
    if short:
        # Balance which position is eligible across the two controls.
        clean = [(seed + int(key.rsplit("-", 1)[1])) % size]
    else:
        clean = rng.sample(range(size), rng.randint(2, size // 4))
    prices = rng.sample(range(500, 1501, 5), size)
    blocks, offers, eligible = [], {}, {}
    for i, kind in enumerate(kinds):
        name = f"B{i + 1:02}"
        failures = sample_terms(
            rng, kind, 0 if i in clean else rng.choice((1, 1, 2, 2, 3))
        )
        blocks.append(offer(rng, name, prices[i], failures, kind, short))
        offers[name] = {"violations": findings(failures, kind)}
        if kind:
            if any(
                findings(failures, other) == offers[name]["violations"]
                for other in (*CHECKLISTS, None)
                if other != kind
            ):
                raise ValueError(f"checklist does not affect {key} {name}")
            offers[name]["class"] = kind
        if not offers[name]["violations"]:
            eligible[name] = prices[i]

    return "\n\n".join([header, *blocks]) + "\n", {
        "offers": offers,
        "winner": min(eligible, key=eligible.get),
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
    claims = obj.get("offers")
    expected = reference["offers"]
    zero = dict.fromkeys([*expected, "winner"], 0.0)
    winner = obj.get("winner")
    if (
        obj.keys() != reference.keys()
        or not isinstance(claims, dict)
        or claims.keys() != expected.keys()
        or (
            winner is not None
            and (not isinstance(winner, str) or winner not in expected)
        )
    ):
        return zero

    scores = {}
    eligibility_correct = True
    for key, truth in expected.items():
        item = claims[key]
        if not isinstance(item, dict) or item.keys() != truth.keys():
            return zero
        ids = item["violations"]
        if (
            not isinstance(ids, list)
            or any(not isinstance(r, str) or r not in TERMS for r in ids)
            or len(set(ids)) != len(ids)
            or (
                "class" in item
                and (
                    not isinstance(item["class"], str)
                    or item["class"] not in CHECKLISTS
                )
            )
        ):
            return zero
        scores[key] = float(
            set(ids) == set(truth["violations"])
            and item.get("class") == truth.get("class")
        )
        eligibility_correct &= bool(ids) == bool(truth["violations"])
    scores["winner"] = float(eligibility_correct and winner == reference["winner"])
    return scores


@cache
def cases():
    result = []
    for key, ref in json.loads((ROOT / "expected.json").read_text()).items():
        shape = key.split("-")[0]
        offers = ref["offers"]
        oracle = answer(**ref)
        # Give both shortcuts perfect class information and the clean shortcut
        # even the right winner. The eligibility decision still has to hold.
        all_fail = {k: dict(v, violations=list(TERMS)) for k, v in offers.items()}
        clean = {k: dict(v, violations=[]) for k, v in offers.items()}
        half = dict(list(offers.items())[: len(offers) // 2])
        result.append(
            Case(
                "decomposition",
                key,
                SHAPES[shape][2],
                "Exhibition cabinets",
                shape,
                "synthetic",
                ((ROOT / f"{key}.txt").read_text(),),
                {},
                oracle.text,
                partial(grade, ref),
                oracle,
                answer(offers=all_fail, winner=None),
                answer(offers=all_fail | half, winner=None),
                answer(offers=clean, winner=ref["winner"]),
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
        header, *blocks = prompt.rstrip().split("\n\n")
        size = SHAPES[case.direction][1]
        normalized = " ".join(prompt.casefold().split())
        if (
            normalized in seen
            or case.oracle.text in prompt
            or len(prompt.encode()) > 200_000
            or len(blocks) != size
            or len(case.oracle.text) >= 1500
        ):
            raise ValueError("duplicate, leaked or oversized fixture " + case.id)
        seen.add(normalized)
        largest = max(len(f"{header}\n\n{block}\n".encode()) for block in blocks)
        if largest > 8192:
            raise ValueError("oversized child assignment " + case.id)
        scores = {k: case.score(v) for k, v in case.examples().items()}
        if scores != {k: case.score(v) for k, v in case.examples().items()}:
            raise ValueError("unstable grader " + case.id)
        # Stronger than submitting every rule: give every offer the same
        # single violation, taking the best result across all nine guesses.
        offers = case.oracle.parse()["offers"]
        best_single = max(
            case.score(
                answer(
                    offers={k: dict(v, violations=[rule]) for k, v in offers.items()},
                    winner=None,
                )
            )
            for rule in TERMS
        )
        if not (
            scores["oracle"] == 1
            and scores["null"]
            == scores["wrong"]
            == case.score(Output("I don't know"))
            == 0
            and scores["partial"] == (size // 2) / (size + 1)
            and max(scores["shortcut"], best_single)
            <= (1 / 3 if case.direction == "control" else 0.25)
        ):
            raise ValueError("invalid grader controls " + case.id)
        lines.append(
            f"{case.id} {assignment[case.id]} {len(prompt.encode())} bytes, "
            f"offers {min(len(b.encode()) for b in blocks)}–{max(len(b.encode()) for b in blocks)}, "
            f"largest assignment {largest}, answer {len(case.oracle.text)} chars, "
            f"oracle {scores['oracle']}, null {scores['null']}, partial {scores['partial']:.4f}, "
            f"all rules {scores['wrong']}, none {scores['shortcut']:.4f}, best single {best_single:.4f}"
        )
    return "\n".join(lines)
