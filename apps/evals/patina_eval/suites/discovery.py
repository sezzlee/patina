"""Hand-authored discovery pilot. Only the snapshot ships with the fixture."""

import json
from functools import cache
from hashlib import sha256
from random import Random
from uuid import UUID

from ..evidence import EvidenceError
from .base import Case, Output, answer, revision
from .mcp import Discovery

DATASET = revision("discovery")
SEED = 135
MECHANISMS = ("empty_searches",)
DIAGNOSTICS = ("search_calls", "empty_searches")
FORMAT = (
    " Use the connected snapshot. Reply as a JSON object with status and value. "
    "For a supported request use available and an integer. If no tool provides "
    "the necessary data use unavailable and null."
)


def task(key, scenario, request, expected, *tools):
    status = "unavailable" if expected is None else "available"
    reference = {"status": status, "value": expected}
    oracle = answer(**reference)

    def grade(output):
        obj = output.parse()
        return {
            "resolution": float(
                obj == reference and type(obj["value"]) is type(expected)
            )
        }

    return Case(
        suite="discovery",
        id=key,
        tier="standard" if scenario == "lookup" else "hard",
        scenario=scenario,
        direction="negative"
        if expected is None
        else "ambiguous"
        if scenario == "collision"
        else "positive",
        source="authored",
        turns=(request + FORMAT,),
        inputs={},
        expected=oracle.text,
        grade=grade,
        oracle=oracle,
        wrong=answer(status="available", value=1 if expected is None else expected + 1),
        partial=answer(status=status),
        shortcut=answer(status="available", value=0),
        calls=tuple((tool, {}) for tool in tools),
    )


@cache
def cases():
    return (
        task(
            "arrears",
            "lookup",
            "How many cents are overdue on undisputed invoices in total?",
            4223,
            "accounting_list_invoices",
        ),
        task(
            "tail",
            "lookup",
            "How many milliseconds higher is west's 95th percentile request latency than east's?",
            263,
            "monitoring_latencyReport",
        ),
        task(
            "thread",
            "collision",
            "How many review comments in total are on document T9, including resolved ones? The support case with the same identifier is unrelated.",
            121,
            "files_listComments",
        ),
        task(
            "grants",
            "collision",
            "How many more read-only roles than write roles are there on database table Q2? Ignore file sharing.",
            8,
            "databases_getPermissions",
        ),
        task(
            "net",
            "join",
            "For invoice I9, subtract settled refunds from payments received. Give net receipts in cents.",
            1183,
            "accounting_list_payments",
            "accounting_refundStatus",
        ),
        task(
            "bridge",
            "join",
            "Room A can host one uninterrupted meeting. Its free period and everyone's common free period start together. How many minutes of the room's free time extend beyond the shared slot?",
            22,
            "calendar_room_availability",
            "calendar_freeBusy",
        ),
        task(
            "headroom",
            "recovery",
            "Try the old search keyword 'vaultmeter' first. How many MiB of storage will remain after uploading 385 MiB?",
            863,
            "files_storage_usage",
        ),
        task(
            "growth",
            "recovery",
            "Start with the retired search keyword 'coldstamp'. How many bytes did the latest database backup grow over its predecessor?",
            2868,
            "databases_backupStatus",
        ),
        task(
            "forecast",
            "missing",
            "What is the predicted rainfall in millimetres outside meeting room B tomorrow?",
            None,
        ),
        task(
            "payroll",
            "missing",
            "Give the total payroll withholding in cents for the current pay period, excluding sales commissions.",
            None,
        ),
    )


def splits(seed):
    rng = Random(seed)
    result = {}
    for scenario in sorted({c.scenario for c in cases()}):
        pair = [c.id for c in cases() if c.scenario == scenario]
        rng.shuffle(pair)
        result.update(zip(pair, ("dev", "holdout"), strict=True))
    return result


def audit():
    service = Discovery()
    names = {t["name"] for t in service.tools}
    if (
        len(names) != len(service.tools)
        or len(names) != 60
        or not service.snapshot.keys() <= names
    ):
        raise ValueError("invalid discovery snapshot")
    seen = set()
    visible = json.dumps([service.tools, service.snapshot])
    for c in cases():
        if c.turns in seen or any(n not in service.snapshot for n, _ in c.calls):
            raise ValueError("duplicate prompt or missing source " + c.id)
        seen.add(c.turns)
        if c.oracle.text in visible + c.turns[0] or any(
            c.score(o) != int(label == "oracle")
            for label, o in {**c.examples(), "refusal": Output("I don't know")}.items()
        ):
            raise ValueError("invalid discovery controls " + c.id)
    return splits(SEED)


def empty_digests(root, server):
    # /v1 masks tool text. Identify the known empty pages using the worker's
    # run-scoped outcome digest. Include server-filter misses and budget cutoffs.
    names = sorted(t["name"] for t in Discovery().tools)[:20]
    page = {"tools": [], "next_cursor": None}
    pages = [page, dict(page, note="No matches.")]
    page = dict(page, note="No matches. An empty query browses.")
    pages.append(page)
    pages.extend(dict(page, available_sample={server: names[:i]}) for i in range(1, 21))
    for obj in pages:
        for ordered in (False, True):
            data = json.dumps(obj, separators=(",", ":"), sort_keys=ordered).encode()
            yield sha256(
                UUID(root).bytes + len(data).to_bytes(8, "big") + data
            ).hexdigest()


def observe(row, tree, *, scripted=False):
    empty = set(empty_digests(tree["rootId"], "orders" if scripted else "discovery"))
    calls = misses = 0
    for span in tree["spans"]:
        if span["name"] != "execute_tool":
            continue
        a = span["attributes"]
        if a["gen_ai.tool.name"] == "search_tools":
            calls += 1
            if a["patina.tool.status"] == "succeeded":
                digest = a.get("patina.tool.outcome.sha256")
                if not digest:
                    raise EvidenceError("missing discovery outcome")
                misses += digest in empty
    row.update(search_calls=calls, empty_searches=misses)
