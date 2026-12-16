"""Signed notices and late corrections in a closed municipal archive."""

import json
import re
from decimal import ROUND_HALF_UP, Decimal

from .base import Case, answer
from .mcp import INDEX, Archive

# Values and required evidence fixed by the published scope of each question.
TOPICS = [
    (
        "pier",
        "standard",
        "Close the pier register",
        "How many metres are contracted at 31 May, excluding uncalled options? Cite award and variation.",
        1730 - 85,
        ["pier-award.pdf", "pier-variation.pdf"],
    ),
    (
        "solar",
        "hard",
        "Reconcile meter capacity",
        "What operational AC export capacity in kW was online at 10 July? Document meter dates, corrections and the West cut-off.",
        4200 + 2350,
        ["solar-register", "solar-correction.pdf", "solar-update"],
    ),
    (
        "clinic",
        "hard",
        "Restate clinic access",
        "What was final Q2 access in basis points, rounded half up to a whole point? Cite the coverage definition and both stages of reconciliation.",
        int(
            (Decimal(861 + 9) * 10000 / (861 + 64 - 12)).quantize(
                Decimal(1), ROUND_HALF_UP
            )
        ),
        ["clinic-policy.pdf", "clinic-audit.pdf", "clinic-appeal"],
    ),
    (
        "rail",
        "standard",
        "Check a reported disbursement",
        "How many euros had actually been transferred to the rail corridor by 31 October? Cite the adopted decision and treasury coverage.",
        None,
        ["rail-minutes.pdf", "rail-ledger.pdf"],
    ),
    (
        "heat",
        "expert",
        "Settle capped heat credits",
        "What is the final combined heat credit in whole EUR? Cite award, final returns, operative ceiling and applicable amendment.",
        min(1200, 1250 - 35) * 84 + (980 - 40 + 12) * 89,
        ["heat-award.pdf", "heat-returns.pdf", "heat-protocol", "heat-revision.pdf"],
    ),
]


def build(key, tier, title, question, value, sources):
    status = "established" if value is not None else "not established by the sources"
    prompt = question + (
        " Use only the frozen archive. Return a JSON object with value (integer or null), "
        'status ("established" or "not established by the sources") and sources (array of all supporting source IDs, no speculative or irrelevant documents).'
    )

    def grade(out):
        obj = out.parse()
        cites = obj.get("sources")
        if not isinstance(cites, list) or not all(isinstance(x, str) for x in cites):
            cites = []
        submitted, required = set(cites), set(sources)
        valid = (
            "value" in obj
            and type(obj["value"]) is type(value)
            and obj["value"] == value
        )
        calibrated = (
            obj.get("status") == status
            and "value" in obj
            and (obj["value"] is None) == (value is None)
        )
        return {
            "answer": float(valid),
            "support": len(submitted & required) / len(submitted | required),
            "calibration": float(calibrated),
        }

    oracle = answer(value=value, status=status, sources=sources)
    # The first numeric mention in the first hit, without a second source.
    archive = Archive()
    first = json.loads(
        archive.call("archive_search", {"query": key})["content"][0]["text"]
    )[0][0]
    body = next(row[2] for row in INDEX if row[0] == first)
    mention = re.search(r"[0-9][0-9,]*", body)
    number = int(mention.group().replace(",", "")) if mention else 0
    shortcut = answer(value=number, status="established", sources=[first])
    calls = (
        ("archive_search", {"query": key}),
        *(("archive_read", {"source": s}) for s in sources),
    )
    return Case(
        "research",
        key,
        tier,
        title,
        "uncertain" if value is None else "established",
        "municipal-archive",
        (prompt,),
        {},
        oracle.text,
        grade,
        oracle,
        answer(
            value=0 if value is None else value + 1,
            status="established",
            sources=["wire"],
        ),
        answer(value=value, status=status, sources=sources[:-1]),
        shortcut,
        calls,
    )


def cases():
    for topic in TOPICS:
        yield build(*topic)
