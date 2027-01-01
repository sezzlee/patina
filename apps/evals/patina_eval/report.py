"""Read-only paired analysis. Resample tasks, never individual epochs as independent cases."""

import json
import random
from collections import Counter, defaultdict
from decimal import Decimal
from hashlib import sha256
from statistics import fmean, median

from .contract import CATALOG, COST, LiveComparison
from .evidence import (
    EXTRA,
    MISSING,
    TOKENS,
    check_conditions,
    identity,
    ordered_rows,
    uncached,
)


def bootstrap(pairs, seed):
    tasks = defaultdict(list)
    for task, left, right in pairs:
        if left is not None and right is not None:
            tasks[task].append(float(right) - float(left))
    if not tasks:
        return "unknown"
    means = [fmean(values) for values in tasks.values()]
    rng = random.Random(seed)
    draws = sorted(fmean(rng.choices(means, k=len(means))) for _ in range(10000))
    return (
        f"{fmean(means):.8g} [{draws[249]:.8g}, {draws[9749]:.8g}] ({len(means)} tasks)"
    )


def observed_sum(values):
    values = list(values)
    if not values or None in values:
        return None
    return sum(values)


def physical_attempts(rows):
    seen = set()
    for row in rows:
        if row.get("regrade"):
            continue
        root = row.get("root_id")
        if root and row.get("totals_verified"):
            if root in seen:
                continue
            seen.add(root)
        yield row


def spend(rows, kind, provider=None):
    check_conditions(rows)
    totals = dict.fromkeys(
        (*TOKENS, "uncached_input", "missing_calls", "missing_attempts"), 0
    )
    if kind == "api_key":
        totals.update(usd=Decimal(0), unpriced_calls=0)
    for row in physical_attempts(rows):
        counts = row["tokens"].get(kind)
        if counts is None:
            if not row["tokens"] and row.get("model_calls") != 0:
                totals["missing_attempts"] += 1
            continue
        if "uncached_input" not in counts:
            # Legacy rows contain only the four original counters.
            counts = dict(counts, uncached_input=uncached(counts, provider))
            if counts["uncached_input"] is None or counts["output"] is None:
                totals["missing_attempts"] += 1
        for key in (*TOKENS, "uncached_input", "missing_calls", "missing_attempts"):
            totals[key] += counts.get(key) or 0
        for key in (*EXTRA, "generations", "generation_retries", "transport_retries"):
            if key in counts:
                totals[key] = totals.get(key, 0) + counts[key]
        if kind == "api_key":
            for key in ("search_usd", "estimated_usd"):
                if key in row:
                    totals[key] = totals.get(key, Decimal(0)) + Decimal(row[key])
            if row.get("usd") is not None:
                totals["usd"] += Decimal(row["usd"])
                totals["unpriced_calls"] += row.get("unpriced_calls", 0)
            else:
                totals["missing_attempts"] += 1
    return totals


def cost_line(rows, kind, provider, *, detailed=False):
    totals = spend(rows, kind, provider)
    missing = totals["missing_calls"]
    attempts = totals["missing_attempts"]
    unpriced = totals.get("unpriced_calls", 0)
    keys = [*COST]
    if detailed or totals["cache_write"]:
        keys.append("cache_write")
    parts = [
        kind,
        *(f"{k} {totals[k]}{'+' if missing or attempts else ''}" for k in keys),
    ]
    if kind == "api_key":
        parts.append(f"usd {totals['usd']}{'+' if unpriced or attempts else ''}")
    for key in (
        "generations",
        "generation_retries",
        "transport_retries",
        "search_requests",
        "grounded_prompts",
        "search_usd",
    ):
        if key in totals:
            parts.append(f"{key} {totals[key]}")
    if missing or attempts or unpriced:
        parts.append("+ lower bound")
        if attempts:
            parts.append(f"attempts with incomplete records {attempts}")
        if unpriced:
            parts.append(f"unpriced calls {unpriced}")
    if detailed or missing:
        parts.append(f"missing calls {missing}")
    for key in ("estimated_input", "estimated_output", "estimated_usd"):
        if key in totals:
            parts.append(f"{key} {totals[key]}")
    return " · ".join(parts), bool(missing or attempts or unpriced)


def metrics(m):
    condition = m.condition
    if isinstance(m, LiveComparison):
        condition = ", ".join(f"{a.label} {a.condition}" for a in m.arms)
    return f"Condition {condition} · Primary {m.primary} (per-task mean) · protected {', '.join(m.protected)}"


def limit_counts(rows):
    ended = [r for r in rows if r.get("ended_on")]
    delivered = sum(r.get("delivered") is True for r in ended)
    return f"ended on limit {len(ended)} · delivered {delivered}"


def mean_score(valid):
    check_conditions(valid)
    tasks = defaultdict(list)
    for row in valid:
        tasks[row["task"]].append(
            0 if row["failure_class"] in ("timeout", "boundary") else row["score"]
        )
    if not tasks:
        return "unknown"
    return f"{fmean(fmean(values) for values in tasks.values()):.4f}"


def condition_summary(rows):
    """One condition and arm, including standalone Inspect recovery trials."""
    check_conditions(rows)
    if len({row["arm"] for row in rows}) != 1:
        raise ValueError("expected a single arm")
    valid = [r for r in rows if r["failure_class"] not in MISSING]
    counts = Counter(r["failure_class"] for r in rows)
    return (
        f"{rows[0]['condition']} · {rows[0]['arm']} · score {mean_score(valid)}"
        f" · full {counts['pass']}/{len(valid)} · {limit_counts(rows)}"
        f" · infra {counts['infra']} · grader {counts['grader']}"
        + (" · REJECT" if counts["boundary"] else "")
    )


def timings(rows):
    parts = []
    for metric in ("queue_ms", "execution_ms"):
        values = [r[metric] for r in rows if r.get(metric) is not None]
        parts.append(f"{metric} {summary(values) if values else 'unknown'}")
    return "min / median / max · " + " · ".join(parts)


def attempt_total(rows, metric):
    return observed_sum(r.get(metric) for r in physical_attempts(rows))


def task_table(m, arm, rows, results):
    lines = [
        f"{arm.label} · per-task quality and observed totals including retries",
        "",
        "| Task | Mean score | Full | Uncached input | Cached input | Output | Cache writes | Missing calls | Model calls | Execution ms |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    if m.suite == "discovery":
        lines[2] += " search_tools calls | Empty searches |"
        lines[3] += " ---: | ---: |"
    if m.suite == "commands":
        lines[2] += " bash calls | job calls |"
        lines[3] += " ---: | ---: |"
    if m.suite == "decomposition":
        lines[2] += " Children | Plans |"
        lines[3] += " ---: | ---: |"
    for task in sorted({c.id for _, c, _ in m.trials()}):
        valid = [
            r
            for r in results
            if r["task"] == task and r["failure_class"] not in MISSING
        ]
        group = [r for r in rows if r["task"] == task]
        totals = spend(group, arm.credential, m.fingerprint.provider)
        suffix = "+" if totals["missing_calls"] or totals["missing_attempts"] else ""
        tokens = [
            f"{totals[k]}{suffix}" if group else "unknown"
            for k in (*COST, "cache_write")
        ]
        values = [
            task,
            mean_score(valid),
            f"{sum(r['full_success'] for r in valid)}/{len(valid)}",
            *tokens,
            totals["missing_calls"] if group else None,
            attempt_total(group, "model_calls"),
            attempt_total(group, "execution_ms"),
        ]
        if m.suite in ("discovery", "commands"):
            values.extend(attempt_total(group, k) for k in m.diagnostics)
        if m.suite == "decomposition":
            values.extend(
                attempt_total(group, k) for k in ("child_runs", "plans_created")
            )
        lines.append(
            "| " + " | ".join("unknown" if v is None else str(v) for v in values) + " |"
        )
    return "\n".join(lines)


def compare(m, rows):
    rows = ordered_rows(m, rows)
    live = isinstance(m, LiveComparison)
    arms = [a.label for a in m.arms]
    by_key = defaultdict(list)
    expected = {k for k, _, _ in m.trials()}
    for row in rows:
        by_key[identity(row)].append(row)
    boundaries = [r for r in rows if r["failure_class"] == "boundary"]
    lines = [
        f"Boundary violations {len(boundaries)}" + (" — REJECT" if boundaries else "")
    ]
    lines.extend(
        f"{r['task']} {r['arm']} epoch {r['epoch']} root {r['root_id']} {r.get('reason', '')}"
        for r in boundaries
    )
    lines.append(
        f"{arms[1]} minus {arms[0]} · {m.split} · {m.epochs} epoch(s) · [graded rows](rows.jsonl)"
    )
    if live:
        lines.append(
            f"{m.fingerprint.provider}/{m.fingerprint.model_snapshot} · [preflight](preflight.json) · "
            + " · ".join(
                f"{a.label} {a.executionPolicyVersion}"
                + (
                    f" rev {a.profile_revision}"
                    if "profile_revision" in m.differences
                    else ""
                )
                for a in m.arms
            )
        )
    lines.append(
        f"{metrics(m)} · predicted {m.prediction[0]:g} to {m.prediction[1]:g} · quality band {m.quality_band} · cost margin {m.cost_margin}"
    )
    missing = len(expected - by_key.keys())
    incomplete = bool(missing)
    writes = any(c.get("cache_write") for r in rows for c in r["tokens"].values())
    costs_to_compare = list(COST)
    if live or writes:
        costs_to_compare.append("cache_write")
    if all(a.credential == "api_key" for a in m.arms):
        costs_to_compare.append("usd")
    final = {k: rs[-1] for k, rs in by_key.items()}
    for a in m.arms:
        all_rows = [r for r in rows if r["arm"] == a.label]
        results = [r for r in final.values() if r["arm"] == a.label]
        counts = Counter(r["failure_class"] for r in results)
        valid = [r for r in results if r["failure_class"] not in MISSING]
        missing += len(results) - len(valid)
        incomplete |= len(results) != len(valid)
        lines.append(
            f"{a.label} · score {mean_score(valid)} · full {counts['pass']}/{len(valid)} · infra {counts['infra']} · grader {counts['grader']} · timeout {counts['timeout']} · retries {len(all_rows) - len(results)} · {limit_counts(results)}"
        )
        for kind in sorted({a.credential} | {k for r in all_rows for k in r["tokens"]}):
            line, partial = cost_line(
                all_rows, kind, m.fingerprint.provider, detailed=live
            )
            incomplete |= partial
            lines.append(f"{a.label} · {line}")
        failed_attempts = Counter(r["failure_class"] for r in all_rows)
        if len(all_rows) != len(results):
            lines.append(
                f"All attempts · infra {failed_attempts['infra']} · grader {failed_attempts['grader']}"
            )
        lines.append(f"{a.label} · {timings(results)}")
        if m.suite == "decomposition":
            for shape in ("wide", "staged", "control"):
                group = [r for r in valid if r["task"].startswith(shape + "-")]
                line = f"{a.label} · {shape} · score {mean_score(group)}"
                for metric in ("child_runs", "plans_created"):
                    total = observed_sum(r.get(metric) for r in group)
                    line += f" · {metric} {total if total is not None else 'unknown'}"
                lines.append(line)
        if live:
            totals = []
            for metric in ("model_calls", "execution_ms"):
                total = attempt_total(all_rows, metric)
                totals.append(f"{metric} {total if total is not None else 'unknown'}")
            lines.append(f"{a.label} · all attempts · " + " · ".join(totals))
            lines.append(task_table(m, a, all_rows, results))
    diffs = defaultdict(list)
    diagnostics = list(
        dict.fromkeys(["execution_ms", m.mechanism] + (["model_calls"] if live else []))
    )
    if m.suite in ("discovery", "commands"):
        diagnostics.extend(k for k in m.diagnostics if k not in diagnostics)
        lines.append(m.stop_rule)
    if m.suite == "decomposition":
        diagnostics.extend(
            k for k in ("child_runs", "plans_created") if k not in diagnostics
        )
    for key in sorted(expected):
        if key[-1] != arms[0]:
            continue
        other = (*key[:3], m.settings(arms[1]).condition, arms[1])
        if key not in final or other not in final:
            continue
        left, right = final[key], final[other]
        if all(r["failure_class"] not in MISSING for r in (left, right)):
            for metric in ("score", "full_success", *diagnostics):
                if live and metric in ("model_calls", "execution_ms"):
                    values = [attempt_total(by_key[k], metric) for k in (key, other)]
                else:
                    values = [left.get(metric), right.get(metric)]
                diffs[metric].append((key[0], *values))
        if incomplete:
            continue
        costs = [
            spend(by_key[k], arm.credential, m.fingerprint.provider)
            for k, arm in zip((key, other), m.arms, strict=True)
        ]
        for metric in costs_to_compare:
            diffs[metric].append((key[0], costs[0].get(metric), costs[1].get(metric)))
    if incomplete:
        lines.append("Cost comparison incomplete. Paired cost differences withheld.")
        costs_to_compare = []
    lines.append(f"Paired differences · 95% task bootstrap · missing {missing}")
    for title, names in (
        ("Quality", ("score", "full_success")),
        ("Cost", costs_to_compare),
        ("Diagnostics", diagnostics),
    ):
        if live and names:
            lines.append(title)
        for metric in names:
            lines.append(
                f"{metric} {bootstrap(diffs[metric], m.fingerprint.split_seed)}"
            )
    signals = defaultdict(list)
    mechanism_pairs = diffs[m.mechanism]
    if m.suite == "decomposition" and m.direction == "increase":
        target = {"child_runs": "wide", "plans_created": "staged"}.get(m.mechanism)
        if target:
            lines.append(f"Mechanism target · {target}")
            mechanism_pairs = [
                p for p in mechanism_pairs if p[0].startswith(target + "-")
            ]
    for task, a, b in mechanism_pairs:
        if None not in (a, b):
            signals[task].append(b - a)
    change = sum(fmean(v) for v in signals.values())
    moved = (
        signals
        and all(None not in (a, b) for _, a, b in mechanism_pairs)
        and {
            "increase": change > 0,
            "decrease": change < 0,
            "unchanged": change == 0,
        }[m.direction]
    )
    lines.append("Mechanism " + ("matched" if moved else "unconfirmed"))
    if not boundaries:
        if missing or incomplete or not moved:
            lines.append("Inconclusive. Missing evidence or unconfirmed mechanism.")
        else:
            lines.append(
                ("" if live else "Scripted calibration only. ")
                + "Quality and cost trade-offs require owner review."
            )
    return "\n\n".join(lines) + "\n"


def summary(values):
    return " / ".join(str(v) for v in (min(values), median(values), max(values)))


def estimate(m, rows, retries=Decimal(0), grader_calls=0, grader_usd=Decimal(0)):
    check_conditions(rows, m)
    if any(not r["tokens"] and not r.get("regrade") for r in rows):
        raise ValueError("no usage for a pilot attempt")
    if retries < 0 or grader_calls < 0 or grader_usd < 0:
        raise ValueError("negative allowance")
    if sha256(CATALOG.read_bytes()).hexdigest() != m.fingerprint.price_table:
        raise ValueError("unrecognized price table")
    catalog = json.loads(CATALOG.read_bytes(), parse_float=Decimal)
    tasks = sorted({c.id for _, c, _ in m.trials()})
    n = len(tasks) * m.epochs
    lines = [
        f"Scripted scope · {m.condition} · {m.split} · {', '.join(tasks)}",
        f"{len(tasks)} samples × {m.epochs} epochs × {len(m.arms)} arms × tokens/sample × price + expected retries ({retries} per trial) + {grader_calls} grader calls",
        "Min / median / max per attempt. Cached input and writes are subsets of input.",
    ]
    for arm in m.arms:
        lines.append(
            f"{arm.label} · {m.fingerprint.provider}/{arm.model} · {arm.credential} · {arm.executionPolicyVersion}"
        )
    total = Decimal(0)
    for kind, count in Counter(a.credential for a in m.arms).items():
        observations = [r["tokens"].get(kind) for r in physical_attempts(rows)]
        observations = [v for v in observations if v is not None]
        if not observations or any(
            None in v.values() or v.get("missing_calls") or v.get("missing_attempts")
            for v in observations
        ):
            raise ValueError("insufficient usage for " + kind)
        lines.append(kind)
        cold = [uncached(v, m.fingerprint.provider) for v in observations]
        if None in cold:
            raise ValueError("inconsistent cache counters")
        for metric in (*COST, "cache_write"):
            values = (
                cold
                if metric == "uncached_input"
                else [v[metric] for v in observations]
            )
            if metric == "cache_write" and not any(values):
                continue
            lines.append(
                f"{metric} {summary(values)} · projected median {n * count * Decimal(str(median(values))) * (1 + retries)}"
            )
        if kind != "api_key":
            continue
        model = f"{m.fingerprint.provider}/{m.fingerprint.model_snapshot}"
        price = next(entry["cost"] for entry in catalog if entry["id"] == model)
        rates = [
            price["input"],
            price.get("cache_read", price["input"]),
            price.get("cache_write", price["input"]),
            price["output"],
        ]
        costs = []
        for v, ordinary in zip(observations, cold, strict=True):
            costs.append(
                sum(
                    Decimal(rate) * value
                    for rate, value in zip(
                        rates,
                        [ordinary, v["cached_input"], v["cache_write"], v["output"]],
                        strict=True,
                    )
                )
                / 1_000_000
            )
        lines.append(
            "Catalog USD/M uncached, read, write, output · "
            + ", ".join(map(str, rates))
        )
        lines.append("USD per attempt " + summary(costs))
        total += n * count * median(costs) * (1 + retries)
    if any(a.credential == "api_key" for a in m.arms) or grader_calls:
        lines.append(
            f"Metered projection USD {total} + {grader_calls} × {grader_usd} = {total + grader_calls * grader_usd} (synthetic usage, no charge)"
        )
    return "\n".join(lines)
