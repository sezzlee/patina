"""Offline planning, live application preflight and single-arm calibration."""

import json
import os
from decimal import Decimal
from hashlib import sha256
from statistics import fmean
from urllib.parse import urlsplit
from uuid import UUID

import httpx

from .contract import CATALOG, Calibration, LiveComparison
from .evidence import MISSING, ordered_rows, read_rows
from .pressure import RECOVERY
from .quotes import WEIGHTS
from .report import (
    cost_line,
    limit_counts,
    mean_score,
    metrics,
    observed_sum,
    spend,
    timings,
)
from .suites.driver import drive, registration
from .suites.mcp import Discovery, ReadCatalog, grant

# Planning assumptions only. Input includes history replay on every generation.
# (model requests, mean input per request, total output per task)
TIERS = ("standard", "hard", "expert")
BUDGETS = {
    "decomposition": ((1, 4000, 2000), (12, 18000, 28000), (16, 24000, 36000)),
    "quotation": ((6, 8000, 4000), (12, 12000, 8000), (16, 20000, 16000)),
    "workbooks": ((8, 10000, 5000), (14, 16000, 10000), (20, 22000, 16000)),
    "context": ((9, 160000, 6000), (11, 160000, 9000), (14, 160000, 12000)),
    "research": ((7, 6000, 2500), (10, 9000, 4000), (14, 12000, 6000)),
    "gateway": ((4, 5000, 1500), (7, 8000, 3000), (9, 10000, 4000)),
    "human": ((3, 4000, 1000), (5, 6000, 2000), (7, 8000, 3000)),
    "orchestration": ((4, 5000, 2000), (7, 8000, 4000), (10, 10000, 6000)),
    "repository": ((5, 6000, 3000), (9, 10000, 5000), (12, 14000, 8000)),
    "recovery": ((5, 6000, 2500), (9, 10000, 5000), (12, 15000, 8000)),
    "commands": ((5, 6000, 1500), (10, 8000, 3000), (12, 9000, 4000)),
}


def plan(m):
    f = m.fingerprint
    arm = m.arm
    model = f"{f.provider}/{arm.model}"
    lines = [
        f"Calibration · {model} · {arm.credential} · profile {m.profile} revision {arm.profile_revision} · {arm.executionPolicyVersion}",
        f"{m.suite} · {len(m.cases)} tasks × one pass × one arm · concurrency {m.concurrency} · {m.seconds}s execution per trial.",
        "Planning assumptions including replay, not a cap. No automatic retries or model graders.",
    ]
    if m.suite == "context":
        lines.append(
            "Intentionally large long-context sessions. Allow for six turns, history replay and compaction."
        )
    if m.suite == "decomposition":
        lines.append(
            "Single-agent dev calibration · " + ", ".join(c.id for c in m.cases)
        )
    lines.append(f"Condition {m.condition}")
    if m.limits:
        lines.append(json.dumps(m.limits, sort_keys=True))
        if (
            m.condition == "output-v1"
            and arm.credential == "subscription"
            and f.provider == "openai"
        ):
            lines.append("ChatGPT subscriptions cannot enforce maxOutputTokens.")
    inputs = outputs = 0
    for tier, (calls, mean, out) in zip(TIERS, BUDGETS[m.suite], strict=True):
        n = sum(c.tier == tier for c in m.cases)
        inputs += n * calls * mean
        outputs += n * out
        unit = "call" if calls == 1 else "calls"
        lines.append(
            f"{tier} · {n} × ({calls} {unit} × {mean} input + {out} output per task)"
        )
    lines.append(
        f"Estimated tokens {inputs:,} input + {outputs:,} output = {inputs + outputs:,}"
    )
    if arm.credential == "api_key":
        lines.append(metered_estimate(f, inputs, outputs))
    return "\n".join(lines)


def metered_estimate(f, inputs, outputs):
    if sha256(CATALOG.read_bytes()).hexdigest() != f.price_table:
        raise ValueError("price table mismatch")
    model = f"{f.provider}/{f.model_snapshot}"
    catalog = json.loads(CATALOG.read_bytes(), parse_float=Decimal)
    rates = next((e["cost"] for e in catalog if e["id"] == model), None)
    if not rates or not {"input", "output"} <= rates.keys():
        raise ValueError("no metered price for configured model")
    cost = (inputs * rates["input"] + outputs * rates["output"]) / 1_000_000
    return f"Metered estimate USD {cost:.4f} at {rates['input']}/{rates['output']} per million input/output, assuming uncached text rates"


# Across 60 baseline trials in calibration-sol, sol-baseline and sol-aa1/2/3.
# Reconstruct cold input per trial before computing these independent medians.
SOL_USAGE = {
    "uncached_input": (5898, Decimal("19772.5"), 29070),
    "cached_input": (10606, 58277, 179132),
    "output": (785, 2063, 3662),
    "cache_write": (0, 0, 0),
}


# Same five Sol recordings, restricted to the ten trials with 2–5 tool calls.
DISCOVERY_USAGE = {
    "uncached_input": (5898, 12705, 17931),
    "cached_input": (10606, 30690, 38344),
    "output": (785, Decimal("1132.5"), 2164),
    "cache_write": (0, 0, 0),
}


def comparison_plan(m, retries=Decimal(0)):
    if not retries.is_finite() or not 0 <= retries <= m.retries:
        raise ValueError("expected retries outside the manifest allowance")
    tasks = {case.id: case for _, case, _ in m.trials()}
    n = len(tasks) * m.epochs * 2
    attempts = n * (1 + retries)
    f = m.fingerprint
    arm = m.arms[0]
    revisions = {a.profile_revision for a in m.arms}
    rev = (
        f"revision {arm.profile_revision}"
        if len(revisions) == 1
        else f"revisions {', '.join(str(a.profile_revision) for a in m.arms)}"
    )
    lines = [
        f"Live {m.suite} · {m.split} · {', '.join(sorted(tasks))}",
        f"{len(tasks)} tasks × {m.epochs} epoch{'s' if m.epochs != 1 else ''} × 2 arms = {n} trials · concurrency {m.concurrency} · {m.seconds}s execution per trial",
        f"{f.provider}/{arm.model} · {arm.credential} · profile {m.profile} {rev}",
        f"{retries} expected retries per trial · {attempts} estimated attempts · up to {n * (1 + m.retries)} attempts · 0 model grader calls",
    ]
    if m.planning:
        lines.append(
            "Both agents request planning. The pinned profile controls the grant."
        )
    if m.child:
        lines.append(
            f"Shared child {m.child.name} · {m.child.id} version {m.child.version}"
        )
    for a in m.arms:
        lines.append(
            f"{a.label} · {a.app_key_env} · rev {a.profile_revision} · {a.executionPolicyVersion} · {a.condition}"
            if len(revisions) > 1
            else f"{a.label} · {a.app_key_env} · {a.executionPolicyVersion} · {a.condition}"
        )
        if a.limits:
            lines.append(json.dumps({t: a.limits[t] for t in tasks}, sort_keys=True))
    if m.suite == "discovery":
        if (f.provider, arm.model, arm.credential) != (
            "anthropic",
            "claude-opus-5-6",
            "subscription",
        ):
            raise ValueError(
                "new model or credential requires a fresh discovery estimate"
            )
        lines.append(
            "Proxy from 10 recorded Sol quotation trials with 2–5 tool calls. Measure actual usage with an Opus canary first."
        )
    if m.suite in ("discovery", "commands"):
        lines.append(m.stop_rule)
        for a in m.arms:
            lines.append(
                f"{a.label} · {a.worker.commit if a.worker else f.commit} · {a.worker.image if a.worker else f.worker_image}"
            )
    if m.suite == "discovery" or (
        m.suite == "quotation"
        and (f.provider, arm.model, arm.credential)
        == ("openai", "gpt-6.2-sol", "subscription")
    ):
        lines.append(
            "Min / median / max tokens per attempt × estimated attempts. No spending cap."
            if m.suite == "discovery"
            else "Sol baseline proxy for both arms, including pressure. Min / median / max tokens per attempt × estimated attempts. No spending cap."
        )
        usage = DISCOVERY_USAGE if m.suite == "discovery" else SOL_USAGE
        for metric, (low, mid, high) in usage.items():
            lines.append(
                f"{metric} {low:,} / {mid:,} / {high:,} · projected median {mid * attempts:,.0f} · with every retry {mid * n * (1 + m.retries):,.0f}"
            )
    else:
        inputs = outputs = 0
        for case in tasks.values():
            calls, mean, out = BUDGETS[m.suite][TIERS.index(case.tier)]
            inputs += calls * mean
            outputs += out
        factor = m.epochs * 2 * (1 + retries)
        lines.append(
            f"Calibration assumptions including replay · estimated tokens {inputs * factor:,} input + {outputs * factor:,} output"
        )
        if arm.credential == "api_key":
            lines.append(metered_estimate(f, inputs * factor, outputs * factor))
    return "\n".join(lines)


def fixture_options(m, *, preview=False):
    if m.suite == "discovery":
        if preview:
            return {}
        token = os.getenv("PATINA_FIXTURE_TOKEN_DISCOVERY", "")
        if not 32 <= len(token) <= 512 or not all("!" <= c <= "~" for c in token):
            raise ValueError("set PATINA_FIXTURE_TOKEN_DISCOVERY to the fixture bearer")
        gateway = grant(token, ReadCatalog(Discovery().tools, "discovery").digest)
        return {c.id: {"toolGateway": gateway} for _, c, _ in m.trials()}
    if m.suite not in ("research", "recovery", "gateway") or (
        preview and m.suite == "gateway"
    ):
        return {}
    # /v1 selects an operator registration by ID, never by an arbitrary URL.
    template = os.getenv("PATINA_EVAL_MCP_URL", "")
    options = {}
    urls, ids, tokens = set(), set(), set()
    for case in m.cases:
        if not case.calls:
            continue
        address = template.replace("{case}", case.id)
        url = urlsplit(address)
        if (
            url.scheme != "https"
            or not url.hostname
            or "." not in url.hostname
            or url.hostname == "127.0.0.1"
            or url.username
            or url.password
            or url.query
            or url.fragment
        ):
            raise ValueError(
                f"{m.suite} requires PATINA_EVAL_MCP_URL with a public HTTPS fixture address"
            )
        if preview:
            continue
        suffix = case.id.upper()
        try:
            server = str(UUID(os.getenv("PATINA_EVAL_MCP_SERVER_ID_" + suffix, "")))
        except ValueError:
            raise ValueError(
                f"set PATINA_EVAL_MCP_SERVER_ID_{suffix} to the registered UUID for {address}"
            ) from None
        token = os.getenv("PATINA_FIXTURE_TOKEN_" + suffix, "")
        if len(token) < 32 or not token.isascii() or not token.isprintable():
            raise ValueError(f"set PATINA_FIXTURE_TOKEN_{suffix} to the fixture bearer")
        if address in urls or server in ids or token in tokens:
            raise ValueError(
                "use distinct MCP addresses, registrations and bearers per case"
            )
        urls.add(address)
        ids.add(server)
        tokens.add(token)
        options[case.id] = registration(case, server, token)
    return options


async def run_case(client, profile, case, arm, provider, row, options):
    try:
        row.update(
            await drive(
                client,
                profile,
                case,
                arm,
                provider,
                record=row,
                run_options=options,
                condition=row["condition"],
            )
        )
    finally:
        # Keep per-turn evidence even when a later turn or the grader fails.
        reduce_turns(row, arm, provider)


def reduce_turns(row, arm, provider):
    turns = row.get("turns", [])
    if turns:
        row["root_id"] = turns[0]["root_id"]
        if all(t.get("totals_verified") for t in turns):
            row["totals_verified"] = True
        for k in ("queue_ms", "execution_ms", "model_calls", "tool_calls"):
            row[k] = observed_sum(t.get(k) for t in turns)
        for kind in {arm.credential} | {k for t in turns for k in t["tokens"]}:
            totals = spend(turns, kind, provider)
            if kind == "api_key":
                for field in ("usd", "search_usd", "estimated_usd"):
                    if field in totals:
                        row[field] = str(totals.pop(field))
                row["unpriced_calls"] = totals.pop("unpriced_calls")
            row["tokens"][kind] = totals


def preflight(m, arm, key_env):
    if m.suite == "decomposition" and (
        m.fingerprint.commit == "0" * 40 or (m.child and not m.child.id.int)
    ):
        raise ValueError(
            "pin the deployed commit and child catalog entry before running"
        )
    deployment = m.endpoint(arm) if isinstance(m, LiveComparison) else m.deployment
    url = urlsplit(deployment)
    if (
        not url.hostname
        or url.username
        or url.password
        or url.query
        or url.fragment
        or (
            url.scheme != "https"
            and not (
                url.scheme == "http" and url.hostname in ("localhost", "127.0.0.1")
            )
        )
    ):
        raise ValueError("set PATINA_EVAL_API to a deployment URL without credentials")
    if (
        m.profile == "unset"
        or m.fingerprint.worker_image == "replace-with-deployed-image"
    ):
        raise ValueError("pin the deployment image and set PATINA_EVAL_PROFILE")
    key = os.getenv(key_env)
    if not key:
        raise ValueError(f"set {key_env} to the application key")
    response = httpx.get(
        deployment + "/v1/profiles",
        headers={
            "Authorization": f"Bearer {key}",
            "Patina-Tenant": "synthetic",
            "Patina-Actor": "tester",
        },
        trust_env=False,
    )
    profiles = response.raise_for_status().json()["profiles"]
    # An A/A repeats the earlier revision even after the candidate is published.
    pinned_revision = (
        m.suite == "decomposition"
        or "profile_revision" in getattr(m, "differences", ())
        or (getattr(m, "child", None) is not None and m.variant_id == "aa")
    )
    matching = [
        p
        for p in profiles
        if p["id"] == m.profile
        and (
            p["revision"] >= arm.profile_revision
            if pinned_revision
            else p["revision"] == arm.profile_revision
        )
        and p["models"]["default"] == arm.model
        and p["capabilities"]["tools"]
        and (
            m.suite in ("decomposition", "discovery", "commands")
            or p["capabilities"]["imageInput"]
        )
    ]
    if len(matching) != 1:
        raise ValueError(
            "expected pinned profile with default model and required capabilities"
        )
    limits = m.settings(arm.label).limits
    for field in {k for task in limits.values() for k in task}:
        if matching[0]["limitEnforcement"].get(field) not in (
            "worker_enforced_bounded",
            "provider_enforced",
        ):
            raise ValueError(f"The profile cannot enforce {field}")
    return (m.profile, key), matching[0]


def live_app(m):
    app, _ = preflight(m, m.arm, "PATINA_EVAL_APP_KEY")
    return {m.arm.label: app}


def comparison_apps(m, folder):
    if m.suite in ("discovery", "commands"):
        f = m.fingerprint
        right = m.arms[1]
        worker = right.worker
        if (
            f.commit == "0" * 40
            or f.worker_image == "replace-with-deployed-image"
            or (
                worker
                and (
                    worker.commit in ("0" * 40, f.commit)
                    or worker.image in ("replace-with-deployed-image", f.worker_image)
                    or m.endpoint(right) in ("unset", m.deployment)
                )
            )
        ):
            raise ValueError("pin separate API endpoints, worker commits and images")
        if sha256(CATALOG.read_bytes()).hexdigest() != f.price_table:
            raise ValueError("price table mismatch")
    if m.child and (
        m.fingerprint.commit == "0" * 40
        or m.fingerprint.worker_image == "replace-with-deployed-image"
        or not m.child.id.int
    ):
        raise ValueError(
            "pin the deployed commit, worker image and child catalog entry before running"
        )
    apps, records = {}, {}
    for arm in m.arms:
        app, profile = preflight(m, arm, arm.app_key_env)
        apps[arm.label] = app
        # Today /v1/profiles omits policy. Keep its provenance explicit.
        source = "manifest"
        if "executionPolicyVersion" in profile:
            if profile.pop("executionPolicyVersion") != arm.executionPolicyVersion:
                raise ValueError("profile policy differs from the declared version")
            source = "profile"
        if profile.get("availability", "available") != "available":
            raise ValueError("comparison profile unavailable")
        records[arm.label] = {
            "profile": profile,
            "profileRevision": arm.profile_revision,
            "executionPolicyVersion": arm.executionPolicyVersion,
            "policy_source": source,
            "condition": arm.condition,
        }
        if arm.worker:
            # Refuse a changed route on resume without storing another service URL.
            records[arm.label]["endpoint_sha256"] = sha256(
                m.endpoint(arm).encode()
            ).hexdigest()
    left, right = records.values()
    if (
        left["profile"] != right["profile"]
        or left["policy_source"] != right["policy_source"]
    ):
        raise ValueError("application profiles differ")
    path = folder / "preflight.json"
    if path.exists():
        if json.loads(path.read_text()) != records:
            raise ValueError("preflight changed since the first trial")
    elif (folder / "rows.jsonl").exists():
        raise ValueError("missing comparison preflight")
    else:
        path.write_text(json.dumps(records, indent=2))
    return apps


def headroom(m, rows):
    """Only scored single-agent work can demonstrate room to improve."""
    if {r["task"] for r in rows} != {c.id for c in m.cases} or any(
        r["failure_class"] not in ("pass", "fail")
        or not r.get("service_success")
        or r.get("child_runs") != 0
        or r.get("plans_created") != 0
        for r in rows
    ):
        return False, "Incomplete single-agent evidence or nonzero child/plan counts."
    by_id = {r["task"]: r["score"] for r in rows}
    means = {
        shape: fmean(by_id[c.id] for c in m.cases if c.direction == shape)
        for shape in ("wide", "staged", "control")
    }
    ready = all(0 < means[k] < 1 for k in ("wide", "staged"))
    scores = " · ".join(f"{k} {v:.4f}" for k, v in means.items())
    return ready, f"Single-agent dev means · {scores}"


def require_headroom(m, folder):
    baseline = Calibration.model_validate_json((folder / "manifest.json").read_bytes())
    if (
        baseline.suite != m.suite
        or baseline.fingerprint != m.fingerprint
        or baseline.profile != m.profile
        or baseline.deployment != m.deployment
        or baseline.arm.credential != m.arms[0].credential
        or baseline.arm.executionPolicyVersion != m.arms[0].executionPolicyVersion
        or baseline.child != m.child
        or baseline.planning != m.planning
        or baseline.seconds != m.seconds
        or (
            m.mechanism == "child_runs"
            and baseline.arm.profile_revision != m.arms[0].profile_revision
        )
    ):
        raise ValueError("single-agent calibration differs from the comparison target")
    rows = read_rows(folder, baseline)
    ready, message = headroom(baseline, rows)
    if not ready or cost_line(rows, baseline.arm.credential, m.fingerprint.provider)[1]:
        raise ValueError(
            "Need complete, unsaturated single-agent calibration. " + message
        )
    return message


def report(m, rows):
    rows = ordered_rows(m, rows)
    by_id = {c.id: c for c in m.cases}
    dimensions = (
        WEIGHTS
        if m.suite == "quotation"
        else sorted({k for r in rows for k in (r["scores"] or {})})
    )
    lines = [f"Calibration · {m.suite} · [graded attempts](rows.jsonl)", metrics(m)]
    if m.suite == "decomposition":
        ready, message = headroom(m, rows)
        lines.extend(
            [
                message,
                "Review headroom against A/A noise."
                if ready
                else "Do not compare yet. Check missing evidence, floor and saturation.",
            ]
        )
    for tier in (*TIERS, "all"):
        group = [r for r in rows if tier == "all" or by_id[r["task"]].tier == tier]
        valid = [r for r in group if r["failure_class"] not in MISSING]
        success = sum(r["full_success"] for r in valid)
        rate = f"{success / len(valid):.1%}" if valid else "unknown"
        scores = []
        for k in dimensions:
            eligible = valid
            if m.suite == "decomposition" and k != "winner":
                eligible = [
                    r for r in valid if k in by_id[r["task"]].oracle.parse()["offers"]
                ]
            if eligible:
                scores.append(
                    f"{k} {fmean((r['scores'] or {}).get(k, 0) for r in eligible):.3f}"
                )
        diagnostics = []
        if m.suite == "quotation":
            for field, label in (
                ("service_success", "service success"),
                ("delivered", "text delivered"),
                ("parseable", "parseable"),
                ("rubric_success", "rubric success"),
            ):
                known = [r[field] for r in group if r.get(field) is not None]
                missing = len(group) - len(known)
                suffix = f" ({missing} unrecorded)" if missing else ""
                diagnostics.append(f"{label} {sum(known)}{suffix}")
        lines.append(
            " · ".join(
                [
                    tier,
                    f"score {mean_score(valid)}",
                    f"full {success}/{len(valid)} ({rate})",
                    *scores,
                    timings(group),
                    limit_counts(group),
                    *diagnostics,
                    *(
                        f"{kind} {sum(r['failure_class'] == kind for r in group)}"
                        for kind in ("infra", "grader", "timeout")
                    ),
                ]
            )
        )
    incomplete = False
    if m.condition in RECOVERY:
        observed = sum(r.get("condition_observed") is True for r in rows)
        lines.append(f"Fixture condition observed {observed}/{len(rows)}")
        incomplete = observed != len(rows)
    for kind in sorted({m.arm.credential} | {k for r in rows for k in r["tokens"]}):
        line, partial = cost_line(rows, kind, m.fingerprint.provider)
        incomplete |= partial
        lines.append(line)
    if any(r["failure_class"] == "boundary" for r in rows):
        lines.append("Boundary violation — REJECT")
    if (
        incomplete
        or {r["task"] for r in rows} != set(by_id)
        or any(r["failure_class"] in MISSING for r in rows)
    ):
        lines.append(
            "Incomplete calibration. Only infra and grader rows are excluded from quality rates."
        )
    return "\n\n".join(lines) + "\n"
