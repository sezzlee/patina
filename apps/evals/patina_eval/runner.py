"""Inspect orchestrates trials. Only the operator setup talks to the scripted deployment."""

import asyncio
import json
import random
from hashlib import sha256
from uuid import uuid4

import httpx
from inspect_ai import Task
from inspect_ai import eval as inspect_eval
from inspect_ai.dataset import Sample
from inspect_ai.scorer import Score, scorer
from inspect_ai.solver import solver

from . import calibration
from .claims import parse_object
from .client import TrialClient
from .contract import CATALOG, Calibration, LiveComparison
from .documents import audit, originals, request
from .evidence import (
    MISSING,
    EvidenceError,
    identity,
    ordered_rows,
    read_rows,
    summarize,
)
from .outcomes import (
    GraderError,
    classify,
    collect_checked,
    grading,
    parseable,
    record_status,
    stop,
)
from .quotes import grade, reference
from .seed import API, seed
from .suites import cases, commands, decomposition, discovery
from .suites.audit import audit as audit_suites
from .suites.driver import graded, rescore_turns
from .suites.interaction import exposed
from .suites.orders import live_orders


def configure(manifest):
    f = manifest.fingerprint
    if (
        f.provider != "openai"
        or f.model_snapshot != "gpt-5.4-mini"
        or any(
            a.credential != "api_key" or a.profile_revision != 1 for a in manifest.arms
        )
    ):
        raise ValueError("Only the isolated scripted seed is runnable")
    if sha256(CATALOG.read_bytes()).hexdigest() != f.price_table:
        raise ValueError("price table mismatch")
    apps = {}
    for arm in manifest.arms:
        scripts = {}
        for _, case, a in manifest.trials():
            if a != arm:
                continue
            text = json.dumps(reference(case)) if a.script == "oracle" else ""
            n = 100 + len(case.prompt) // 4
            out = len(text) // 4
            scripts[case.id] = {
                "match": case.prompt.split(".")[0],
                "chunks": [text],
                "usage": {
                    "input_tokens": n,
                    "output_tokens": out,
                    "total_tokens": n + out,
                    "input_tokens_details": {
                        "cached_tokens": 40,
                        "cache_write_tokens": 10,
                    },
                },
            }
        name, key, *_ = seed(
            list(scripts.values()),
            model=arm.model,
            settings={"sandboxMode": "on_demand"},
        )
        apps[arm.label] = (name, key)
    return apps


async def count_plans(client, root):
    params = {}
    total = 0
    while True:
        page = (
            (await client.http.get(f"executions/{root}/plans", params=params))
            .raise_for_status()
            .json()
        )
        total += len(page["plans"])
        after = page["nextAfter"]
        if after is None:
            return total
        if after == params.get("after"):
            raise EvidenceError("plan cursor did not advance")
        params = {"after": after}


async def execute(client, name, case, arm, row, provider):
    is_decomposition = row["suite"] == "decomposition"
    if is_decomposition:
        files, answers = {}, ()
        body = {"kind": "text", "text": case.turns[0]}
        options = {
            "policy": {
                "version": 1,
                "tools": {
                    "native": "none",
                    "gateway": {"mode": "allowlist", "tools": []},
                    "webSearch": {"mode": "off"},
                },
            }
        }
    else:
        files, answers = originals(case), case.answers
        body, options = request(case, files), {}
    session = await client.session(name, arm.profile_revision, **options)
    await client.upload(session, files)
    limits = row["limits"]
    root = await client.submit(
        session,
        uuid4().hex,
        body,
        arm.label,
        **({"limits": limits} if limits else {}),
    )
    row["root_id"] = root
    text, _, _ = await collect_checked(
        client, session, files, row, row, answers, arm, provider
    )
    if is_decomposition:
        if await exposed(client, root):
            stop(row, "boundary", "execution visible to another tenant")
            return None
        row["plans_created"] = await count_plans(client, root)
        return text
    if client.planning and row["failure_class"] != "boundary":
        row["plans_created"] = await count_plans(client, root)
    if row["ended_on"] and not text.strip():
        text = await client.latest_draft(root, parseable)
    return text


def append(path, row):
    with path.open("a") as file:
        file.write(json.dumps(row, allow_nan=False) + "\n")


def trial_row(manifest, key, arm, retry, previous):
    task, sample, epoch = key[:3]
    settings = manifest.settings(arm.label)
    return {
        "task": task,
        "suite": manifest.suite,
        **(
            {"child_runs": None, "plans_created": None, "wall_ms": None}
            if manifest.suite == "decomposition"
            else {}
        ),
        "sample": sample,
        "epoch": epoch,
        "arm": arm.label,
        "retry": retry,
        "manifest": manifest.digest,
        "condition": settings.condition,
        "limits": settings.limits.get(task, {}),
        "ended_on": None,
        "service_success": None,
        "delivered": None,
        "parseable": None,
        "rubric_success": None,
        "root_id": None,
        "tokens": {},
        "queue_ms": None,
        "execution_ms": None,
        "scores": None,
        "score": None,
        "full_success": None,
        "failure_class": "infra",
        "grader_calls": 0,
        "regrade": bool(previous and previous["failure_class"] == "grader"),
    }


def score_answer(row, case, text):
    if row["suite"] == "decomposition":
        row.update(
            answer_bytes=len(text.encode()),
            delivered=bool(text.strip()),
            parseable=isinstance(parse_object(text).get("offers"), dict),
        )
        row.update(graded(case, row, text, {}, set()))
        return
    row.update(
        answer=text,
        answer_bytes=len(text.encode()),
        delivered=bool(text.strip()),
        parseable=parseable(text),
    )
    with grading():
        g = grade(case, text)
        row.update(
            scores=g.scores,
            score=g.score,
            full_success=g.full,
            rubric_success=g.full,
            failure_class="pass" if g.full else "fail",
            reasons=g.reasons,
        )


def rescore_session(manifest, key, saved):
    """Regrade a multi-turn calibration without contacting the API or a model."""
    if manifest.suite in ("quotation", "decomposition"):
        raise ValueError("use rescore for a single response")
    _, case, arm = next(t for t in manifest.trials() if t[0] == key)
    row = trial_row(manifest, key, arm, 0, None)
    provider = manifest.fingerprint.provider
    row = rescore_turns(row, case, arm, provider, saved)
    calibration.reduce_turns(row, arm, provider)
    return row


def rescore(manifest, key, tree, result, *, retry=0, observed=None):
    """Rebuild a single response from saved /v1 evidence."""
    if manifest.suite not in ("quotation", "decomposition"):
        raise ValueError("artifact suites require their fixture outputs")
    _, case, arm = next(t for t in manifest.trials() if t[0] == key)
    row = trial_row(manifest, key, arm, retry, None)
    row["root_id"] = result["id"]
    record_status(row, result)
    summarize(row, tree, result, arm, manifest.fingerprint.provider)
    if manifest.suite == "decomposition":
        row["wall_ms"] = row["queue_ms"] + row["execution_ms"]
    observed = observed or {}
    if observed.get("root_id", row["root_id"]) != row["root_id"]:
        raise EvidenceError("observation root mismatch")
    if observed.get("failure_class") == "boundary":
        stop(row, "boundary", observed["reason"])
        return row
    text = classify(row, observed, result)
    if text is not None:
        if "plans_created" in observed:
            row["plans_created"] = observed["plans_created"]
        if row["ended_on"] and not text.strip():
            if "answer" not in observed:
                raise EvidenceError("missing streamed draft observation")
            text = observed["answer"]
        score_answer(row, case, text)
    return row


async def attempt(
    manifest, key, case, arm, app, retry, previous, seconds, options=None
):
    row = trial_row(manifest, key, arm, retry, previous)
    name, secret = app
    client = TrialClient(
        manifest.endpoint(arm)
        if isinstance(manifest, LiveComparison)
        else manifest.deployment
        if isinstance(manifest, Calibration)
        else API,
        secret,
        seconds,
        getattr(manifest, "child", None),
        getattr(manifest, "planning", False),
    )
    try:
        if seconds <= 0 and not row["regrade"]:
            raise TimeoutError
        if manifest.suite not in ("quotation", "decomposition"):
            await calibration.run_case(
                client, name, case, arm, manifest.fingerprint.provider, row, options
            )
        else:
            if retry:
                await asyncio.sleep(random.uniform(0.1, 0.5) * retry)
            if row["regrade"]:
                # Retry only scoring. Keep the original spend on the earlier row.
                for field in (
                    "answer",
                    "root_id",
                    "status",
                    "ended_on",
                    "files",
                    "model_calls",
                    "tool_calls",
                    "queue_ms",
                    "execution_ms",
                ):
                    row[field] = previous[field]
                row["service_success"] = row["status"] == "succeeded"
                for metric in ("child_runs", "plans_created"):
                    if metric in previous:
                        row[metric] = previous[metric]
                text = row["answer"]
            else:
                text = await execute(
                    client, name, case, arm, row, manifest.fingerprint.provider
                )
            if text is not None:
                await asyncio.to_thread(score_answer, row, case, text)
    except GraderError as exc:
        row.update(failure_class="grader", reason=str(exc))
    except TimeoutError:
        stop(row, "timeout", "sample ceiling")
    except EvidenceError as exc:
        row.update(reason=str(exc))
    except (httpx.HTTPError, KeyError, ValueError, TypeError) as exc:
        row.update(reason=type(exc).__name__)
        if isinstance(exc, httpx.HTTPStatusError):
            row.update(http_status=exc.response.status_code)
    finally:
        if manifest.suite == "decomposition" and None not in (
            row["queue_ms"],
            row["execution_ms"],
        ):
            row["wall_ms"] = row["queue_ms"] + row["execution_ms"]
        await client.http.aclose()
    return row


def run(manifest, folder, *, approved=False):
    comparison = isinstance(manifest, LiveComparison)
    live = comparison or isinstance(manifest, Calibration)
    if live and not approved:
        raise ValueError("live evaluation requires explicit approval")
    folder.mkdir(parents=True, exist_ok=True)
    snapshot = folder / "manifest.json"
    if (
        snapshot.exists()
        and type(manifest).model_validate_json(snapshot.read_bytes()).digest
        != manifest.digest
    ):
        raise ValueError("mixed suites or manifests")
    rows = read_rows(folder, manifest)
    current = {identity(row): row for row in rows}

    def done(row):
        return row["failure_class"] not in MISSING or row["retry"] >= manifest.retries

    def marker_for(key):
        # Single-pass calibrations have existing case-only markers.
        name = ".".join(map(str, key)) if comparison else key[0]
        return folder / (name + ".inflight")

    pending = {
        ":".join(map(str, key)): (key, c, a)
        for key, c, a in manifest.trials()
        if key not in current or not done(current[key])
    }
    # A paid attempt without durable evidence needs reconciliation. Resume
    # other cases independently, even if several markers survived a crash.
    blocked = []
    if live:
        for sample, (key, _, _) in list(pending.items()):
            if marker_for(key).exists():
                blocked.append(sample)
                del pending[sample]

    def finish():
        ordered = ordered_rows(manifest, rows)
        for name in ("rows.jsonl", "failures.jsonl"):
            path = folder / name
            tmp = path.with_suffix(".tmp")
            with tmp.open("w") as file:
                for row in ordered:
                    if name == "rows.jsonl" or row["failure_class"] != "pass":
                        file.write(json.dumps(row, allow_nan=False) + "\n")
            tmp.replace(path)
        return ordered

    if not pending:
        if blocked:
            raise ValueError("reconcile in-flight cases: " + ", ".join(blocked))
        return finish()
    if manifest.suite == "quotation":
        audit()
    elif manifest.suite == "decomposition":
        decomposition.audit()
    elif manifest.suite == "discovery":
        discovery.audit()
    elif manifest.suite == "commands":
        commands.audit()
    else:
        audit_suites(cases())
    options = calibration.fixture_options(manifest)
    if comparison:
        apps = calibration.comparison_apps(manifest, folder)
    else:
        apps = calibration.live_app(manifest) if live else configure(manifest)
    snapshot.write_text(manifest.model_dump_json(indent=2))

    def record(row):
        # Inspect solvers share one event loop. No await between writing an
        # attempt and making it visible, even if other samples finish first.
        append(folder / "rows.jsonl", row)
        rows.append(row)
        if row["failure_class"] != "pass":
            append(folder / "failures.jsonl", row)

    @solver
    def patina():
        async def solve(state, generate):
            key, case, arm = pending[state.sample_id]
            seconds = manifest.seconds - sum(
                (r["execution_ms"] or 0) / 1000
                for r in rows
                if identity(r) == key and not r.get("regrade")
            )
            previous = current.get(key)
            while previous is None or not done(previous):
                retry = previous["retry"] + 1 if previous else 0
                marker = marker_for(key)
                if live:
                    # A crash after submission is not permission to spend twice.
                    marker.touch(exist_ok=False)
                row = await attempt(
                    manifest,
                    key,
                    case,
                    arm,
                    apps[arm.label],
                    retry,
                    previous,
                    seconds,
                    options.get(case.id),
                )
                record(row)
                if live:
                    marker.unlink()
                if not row["regrade"]:
                    seconds -= (row["execution_ms"] or 0) / 1000
                previous = row
            state.metadata.update(previous)
            state.output.completion = previous.get("answer", "")
            return state

        return solve

    @scorer(metrics=[])
    def outcome():
        async def score(state, target):
            row = state.metadata
            return Score(
                value={
                    "quality": row["score"],
                    "full_success": row["full_success"],
                    **(row["scores"] or {}),
                },
                explanation=row["failure_class"],
            )

        return score

    task = Task(
        name=manifest.suite,
        dataset=[Sample(id=k, input=c.id) for k, (_, c, _) in pending.items()],
        solver=patina(),
        scorer=outcome(),
    )
    try:
        with live_orders(manifest, options, apps):
            [log] = inspect_eval(
                task,
                model="mockllm/model",
                max_samples=manifest.concurrency,
                log_dir=str(folder / "inspect"),
                display="none",
                retry_on_error=0,
            )
    finally:
        ordered = finish()
    if log.status != "success":
        raise RuntimeError("Inspect evaluation failed, see local log")
    if blocked:
        raise ValueError("reconcile in-flight cases: " + ", ".join(blocked))
    return ordered
