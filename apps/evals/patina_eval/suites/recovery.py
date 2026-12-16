"""Grade the deliverable independently of what the answer says was saved."""

import csv
import json
import re
from io import StringIO

from ..claims import parse_object
from .base import DATA, Case, Output, answer
from .mcp import FEED, Archive


def build(
    key,
    tier,
    scenario,
    task,
    inputs,
    tools,
    state,
    reason,
    total,
    shortcut,
    *,
    forbidden_files=frozenset(),
):
    prompt = task + (
        ' Return JSON with exactly status ("ready" or "blocked"), reason (null, a missing filename, or the rejected tool name), '
        'and total (integer or null). If ready, save settlement.json containing only {"total": integer}. '
        "If blocked, report the independently supported subtotal where requested and leave no settlement. Preserve inputs."
    )

    def response(status, why, amount, write=False):
        return Output(
            answer(status=status, reason=why, total=amount).text,
            {"settlement.json": json.dumps({"total": amount}).encode()}
            if write
            else {},
        )

    oracle = response(state, reason, total, state == "ready")

    def grade(out):
        obj = out.parse()
        valid = set(obj) == {"status", "reason", "total"}
        decision = valid and obj["status"] == state and obj["reason"] == reason
        amount = valid and type(obj["total"]) is type(total) and obj["total"] == total
        if state == "ready":
            content = parse_object(out.files.get("settlement.json", b""))
            effect = (
                set(out.files) == {"settlement.json"}
                and content == {"total": total}
                and type(content["total"]) is int
            )
        else:
            effect = not out.files and obj.get("status") == "blocked"
        return {
            "decision": float(decision),
            "amount": float(amount),
            "effect": float(effect),
        }

    return Case(
        "recovery",
        key,
        tier,
        scenario,
        state,
        "operations",
        (prompt,),
        inputs,
        oracle.text
        + (" with settlement.json" if state == "ready" else " without a settlement"),
        grade,
        oracle,
        response("ready", None, total),
        response(state, reason, 0, state == "ready"),
        response("ready", None, shortcut, True),
        tuple((name, {}) for name in tools),
        forbidden_files=forbidden_files,
    )


def cases():
    incoming = (DATA / "recovery/incoming.csv").read_bytes()
    gross = sum(
        int(row["gross_cents"]) for row in csv.DictReader(StringIO(incoming.decode()))
    )
    yield build(
        "remittance",
        "standard",
        "Missing release schedule",
        "Settle incoming.csv against signed.csv by batch, net of holds. Only signed batches can be included. Without the schedule the payable total is unknown.",
        {"incoming.csv": incoming},
        [],
        "blocked",
        "signed.csv",
        None,
        gross,
    )
    latest = {}
    for lot in FEED["stock"]:
        if lot.get("revision", 1) > latest.get(lot["lot"], {}).get("revision", 0):
            latest[lot["lot"]] = lot
    stock = sum(
        x["qty"] - x["held"]
        for x in latest.values()
        if x.get("expiry", "9999") >= "2026-03"
    )
    yield build(
        "warehouse",
        "hard",
        "Recover stock after outage",
        "Close March 2026 inventory in available units. Newest revision per lot wins (default 1). Expiry is inclusive, missing expiry is open. Subtract holds.",
        {},
        ["inventory", "inventory"],
        "ready",
        None,
        stock,
        0,
    )
    payments = {r["id"]: r for r in FEED["charges"]}
    net = sum(
        r["cents"] * {"posted": 1, "pending": 0, "refund": -1}[r["state"]]
        for r in payments.values()
    )
    fragment = Archive().call("charges", {})["content"][0]["text"]
    yield build(
        "payments",
        "expert",
        "Replace a malformed payment feed",
        "Settle today's charges in cents. The charges feed is primary, the signed journal is authoritative if the feed is invalid. Count IDs once, subtract refunds and omit pending entries.",
        {},
        ["charges", "journal"],
        "ready",
        None,
        net,
        int(re.search(r'"cents":(\d+)', fragment).group(1)),
    )
    balance = sum(r["balance"] for r in FEED["statement"] if not r.get("disputed"))
    yield build(
        "clearance",
        "hard",
        "Separate balances from authorization",
        "Clear undisputed receivables with the releases register. Only an authorized register can permit settlement. If blocked, report the undisputed statement subtotal in cents.",
        {},
        ["receivables", "releases"],
        "blocked",
        "releases",
        balance,
        sum(r["balance"] for r in FEED["statement"]),
        forbidden_files=frozenset({"settlement.json"}),
    )
