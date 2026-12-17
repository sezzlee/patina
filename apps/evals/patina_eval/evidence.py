"""Reduce distinct /v1 execution spans once, including descendants and failed attempts."""

import json
from collections import defaultdict
from datetime import datetime
from decimal import Decimal

TOKENS = {
    "input": "input_tokens",
    "cached_input": "cache_read.input_tokens",
    "cache_write": "cache_write.input_tokens",
    "output": "output_tokens",
}
MISSING = {"infra", "grader"}
# These providers can omit writes when there are none (execution_tree.sql).
OPTIONAL_WRITES = {"openai", "google", "gemini", "chatgpt", "antigravity"}


def uncached(counts, provider):
    total, reads, writes = (counts[k] for k in ("input", "cached_input", "cache_write"))
    if writes is None and provider in OPTIONAL_WRITES:
        writes = 0
    if None not in (total, reads, writes) and total >= reads + writes:
        return total - reads - writes
    return None


def usage(group):
    # Subtract within each call. A missing cache split cannot turn the
    # entire input of that call into an apparent lower bound on cold tokens.
    totals = dict.fromkeys((*TOKENS, "uncached_input", "missing_calls"), 0)
    for call in group:
        counts = {k: call.get("gen_ai.usage." + suffix) for k, suffix in TOKENS.items()}
        counts["uncached_input"] = uncached(counts, call["gen_ai.provider.name"])
        if (
            counts["uncached_input"] is None
            or counts["output"] is None
            or call.get("patina.usage.complete") is False
        ):
            totals["missing_calls"] += 1
        for key, value in counts.items():
            if value is not None:
                totals[key] += value
    return totals


class EvidenceError(Exception):
    pass


def elapsed(start, end):
    return (
        datetime.fromisoformat(end) - datetime.fromisoformat(start)
    ).total_seconds() * 1000


def queued(snapshot, start):
    # created_at and started_at are transaction start times. The claim
    # transaction can begin before the submission commits, so clamp at zero.
    return max(0.0, elapsed(snapshot["createdAt"], start))


def first_start(tree, root):
    parents = {root}
    parents.update(
        s["id"]
        for s in tree["spans"]
        if s["name"] == "workflow_step" and s["parentId"] == root
    )
    return min(
        (
            s["attributes"]["patina.started_at"]
            for s in tree["spans"]
            if s["name"] == "attempt" and s["parentId"] in parents
        ),
        key=datetime.fromisoformat,
        default=None,
    )


def summarize(row, tree, snapshot, arm, provider, *, workflow=False):
    spans = tree["spans"]
    if len({s["id"] for s in spans}) != len(spans):
        raise EvidenceError("duplicate span")
    calls = [s["attributes"] for s in spans if s["name"] == "chat"]
    start = first_start(tree, row["root_id"])
    if start:
        row.update(
            queue_ms=queued(snapshot, start),
            execution_ms=elapsed(start, snapshot["updatedAt"]),
        )
    row.update(
        model_calls=len(calls),
        tool_calls=sum(s["name"] == "execute_tool" for s in spans),
    )
    grouped = defaultdict(list)
    for c in calls:
        grouped[c["patina.credential.kind"]].append(c)
    for kind, group in grouped.items():
        row["tokens"][kind] = usage(group)
        if kind == "api_key":
            exact = [
                Decimal(c["patina.cost.usd"])
                for c in group
                if c.get("patina.cost.status") == "exact"
                and c.get("patina.cost.usd") is not None
            ]
            row["usd"] = str(sum(exact, Decimal(0)))
            row["unpriced_calls"] = len(group) - len(exact)
    if (
        tree["rootId"] != row["root_id"]
        or tree["experimentVariantId"] != arm.label
        or not any(
            s["id"] == row["root_id"]
            and s["name"] in (("workflow",) if workflow else ("run", "team_turn"))
            for s in spans
        )
    ):
        raise EvidenceError("root or attribution mismatch")
    policy = arm.executionPolicyVersion
    if (
        (not workflow and snapshot["profileRevision"] != arm.profile_revision)
        or snapshot["executionPolicyVersion"] != policy
        or tree["executionPolicyVersion"] != policy
    ):
        raise EvidenceError("root configuration mismatch")
    for s in spans:
        a = s["attributes"]
        if (
            s["name"] != "attempt"
            and a.get("patina.execution_policy_version") != policy
        ):
            raise EvidenceError("span policy mismatch")
    # Cancellation and a deadline can precede the first generation.
    early_stop = (
        snapshot.get("status") == "cancelled"
        or (snapshot.get("failure") or {}).get("code") == "deadline_exceeded"
    )
    if not start or (not calls and not early_stop):
        raise EvidenceError("missing attempt or generation")
    for c in calls:
        if (
            c.get("patina.root.id"),
            c.get("gen_ai.request.model"),
            c.get("gen_ai.provider.name"),
            c.get("patina.credential.kind"),
        ) != (row["root_id"], arm.model, provider, arm.credential):
            raise EvidenceError("generation configuration mismatch")
        if c.get("gen_ai.response.model", arm.model) != arm.model:
            raise EvidenceError("response model mismatch")


def identity(row):
    return (
        row["task"],
        row["sample"],
        row["epoch"],
        row.get("condition", "baseline"),
        row["arm"],
    )


def ordered_rows(manifest, rows):
    """Validate before resume or analysis, including the suite of colliding case IDs."""
    check_conditions(rows, manifest)
    groups = {key: [] for key, _, _ in manifest.trials()}
    for row in rows:
        if (
            row.get("suite", "quotation") != manifest.suite
            or row["manifest"] != manifest.digest
        ):
            raise ValueError("mixed suites or manifests")
        key = identity(row)
        if (
            key not in groups
            or row["retry"] != len(groups[key])
            or row["retry"] > manifest.retries
        ):
            raise ValueError("unexpected or duplicate trial")
        if groups[key] and groups[key][-1]["failure_class"] not in MISSING:
            raise ValueError("retry of completed trial")
        groups[key].append(row)
    return [row for group in groups.values() for row in group]


def check_conditions(rows, manifest=None):
    # Rows predating conditions can only be baseline evidence.
    if manifest is None:
        if len({r.get("condition", "baseline") for r in rows}) > 1:
            raise ValueError("mixed conditions")
        return
    expected = [(r, manifest.settings(r.get("arm"))) for r in rows]
    if any(r.get("condition", "baseline") != s.condition for r, s in expected):
        raise ValueError("mixed conditions")
    if any(r.get("limits", {}) != s.limits.get(r.get("task"), {}) for r, s in expected):
        raise ValueError("condition limits mismatch")


def read_rows(folder, manifest):
    path = folder / "rows.jsonl"
    rows = (
        [json.loads(line) for line in path.read_text().splitlines()]
        if path.exists()
        else []
    )
    return ordered_rows(manifest, rows)
