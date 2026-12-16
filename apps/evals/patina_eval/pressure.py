"""Frozen quotation and recovery conditions. Recalibration gets a new version."""

import tomllib
from fractions import Fraction
from pathlib import Path
from statistics import median
from typing import Literal

RECOVERY = tomllib.loads(
    (Path(__file__).resolve().parents[1] / "manifests/recovery.toml").read_text()
)
Condition = Literal[
    "baseline",
    "deadline-v1",
    "deadline-v2",
    "output-v1",
    "clean-v1",
    "inventory-failure-v1",
    "charges-truncated-v1",
]

# Sol subscription, calibration revision 2. One observation per task in v1.
# execution_ms (excluding initial queue), model calls, total output tokens
SOL = {
    "archivo": (32400, 6, 975),
    "depot": (39056, 7, 1298),
    "clinic": (58160, 8, 1551),
    "fleet": (61830, 8, 1923),
    "kitchen": (79342, 10, 2330),
    "reserve": (82187, 8, 3253),
    "ward": (54902, 7, 2041),
    "harbour": (34171, 6, 1185),
    "pantry": (67298, 8, 2163),
    "transit": (94764, 10, 3343),
    "runway": (86621, 11, 2453),
    "network": (96824, 10, 3498),
}


# floor(0.8 × median execution_ms), Sol legacy-v1: calibration-sol,
# sol-baseline, sol-aa1, sol-aa2, sol-aa3. Only derived deadlines are stored.
DEADLINE_V2 = {
    "archivo": 30954,
    "depot": 44853,
    "clinic": 34764,
    "fleet": 56848,
    "kitchen": 63473,
    "reserve": 51813,
    "ward": 51703,
    "harbour": 28027,
    "pantry": 53838,
    "transit": 75811,
    "runway": 66800,
    "network": 76968,
}


def limits_for(condition: Condition, observations):
    if condition in ("deadline-v1", "deadline-v2"):
        ms = median(Fraction(ms) for ms, _, _ in observations)
        return {"deadlineMs": max(1, int(4 * ms / 5))}
    if condition == "output-v1":
        per_call = median(Fraction(tokens, calls) for _, calls, tokens in observations)
        return {"maxOutputTokens": max(16, int(4 * per_call / 5))}
    raise ValueError("unknown pressure condition")


def resolve(condition: Condition):
    if condition == "baseline" or condition in RECOVERY:
        return {}
    if condition == "deadline-v2":
        return {task: {"deadlineMs": ms} for task, ms in DEADLINE_V2.items()}
    return {task: limits_for(condition, [values]) for task, values in SOL.items()}


# Both policies use provider_error for output exhaustion as well as real outages.
# Match only the two terminal diagnostics, never an earlier truncated generation.
OUTPUT_FAILURES = {
    "The model hit its output limit again after a shorter retry. Review the streamed text and any saved results, or request a smaller answer.",
    "The provider reached its output limit. No recovery attempts remain.",
}


def ended_on_limit(snapshot, limits):
    failure = snapshot.get("failure") or {}
    if snapshot["status"] != "failed":
        return None
    if "deadlineMs" in limits and failure.get("code") == "deadline_exceeded":
        return "deadlineMs"
    if (
        "maxOutputTokens" in limits
        and failure.get("code") == "provider_error"
        and failure.get("message") in OUTPUT_FAILURES
    ):
        return "maxOutputTokens"
    return None
