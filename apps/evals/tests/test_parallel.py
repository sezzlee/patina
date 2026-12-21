"""Inspect scheduling, resume and calibration against offline application responses."""

import asyncio
import json
import sys
from base64 import b64encode
from collections import Counter
from hashlib import sha256
from uuid import uuid4

import httpx
import pytest
from pydantic import ValidationError

from patina_eval import calibration, client, runner
from patina_eval.__main__ import main
from patina_eval.calibration import report
from patina_eval.contract import HOME, Calibration, Manifest
from patina_eval.evidence import identity, read_rows, summarize
from patina_eval.report import compare
from patina_eval.suites import cases

TEMPLATE = HOME / "manifests/calibration.toml"


def test_concurrency_is_positive_pinned_and_legacy_rows_resume():
    m = Manifest.read()
    assert m.concurrency == 1 and Calibration.read(TEMPLATE).concurrency == 4
    legacy = m.model_dump_json(exclude={"suite", "concurrency"})
    assert m.digest == sha256(legacy.encode()).hexdigest()
    for value in (0, -1, 1.5, True):
        with pytest.raises(ValidationError, match="concurrency"):
            Manifest.model_validate({**m.model_dump(), "concurrency": value})
    parallel = Manifest.model_validate({**m.model_dump(), "concurrency": 3})
    assert parallel.digest != m.digest


def test_three_concurrent_trials_write_once_in_schedule_order(monkeypatch, tmp_path):
    m = Manifest.read().model_copy(update={"concurrency": 3})
    monkeypatch.setattr(
        runner, "configure", lambda m: {a.label: ("p", "k") for a in m.arms}
    )
    active = peak = 0
    finished = []
    started = []
    release = asyncio.Event()

    async def execute(client, name, case, arm, row, provider):
        nonlocal active, peak
        active += 1
        peak = max(active, peak)
        started.append(identity(row))
        try:
            if len(started) < 3:
                await asyncio.wait_for(release.wait(), 5)
            else:
                release.set()
            await asyncio.sleep(0)
        finally:
            active -= 1
        finished.append(identity(row))
        return ""

    monkeypatch.setattr(runner, "execute", execute)
    rows = runner.run(m, tmp_path)
    expected = [key for key, _, _ in m.trials()]
    assert peak == 3 and finished != expected
    assert Counter(started) == Counter(expected)
    assert list(map(identity, rows)) == expected
    for name in ("rows.jsonl", "failures.jsonl"):
        assert list(map(json.loads, (tmp_path / name).read_text().splitlines())) == rows
    for r in rows[:4]:
        r.update(failure_class="boundary")
    assert compare(m, rows) == compare(m, rows[::-1])


def test_resume_skips_durable_and_unresolved_paid_cases(monkeypatch, tmp_path):
    seen = []

    async def execute(client, name, case, arm, row, provider):
        seen.append(case.id)
        return ""

    def offline(m):
        return {m.arm.label: ("p", "k")}

    monkeypatch.setattr(calibration, "live_app", offline)
    monkeypatch.setattr(runner, "execute", execute)
    monkeypatch.setenv("PATINA_EVAL_API", "https://example.invalid")
    m = Calibration.read(TEMPLATE)
    tasks = [c.id for _, c, _ in m.trials()]
    # Crash after one row was flushed but before its marker was removed.
    row = {
        "task": tasks[1],
        "sample": "order",
        "arm": m.arm.label,
        "epoch": 1,
        "retry": 0,
        "manifest": m.digest,
        "failure_class": "pass",
        "execution_ms": 50,
    }
    (tmp_path / "rows.jsonl").write_text(json.dumps(row) + "\n")
    for task in tasks[:2]:
        (tmp_path / f"{task}.inflight").touch()
    with pytest.raises(ValueError, match="reconcile.*" + tasks[0]):
        runner.run(m, tmp_path, approved=True)
    assert sorted(seen) == sorted(tasks[2:])
    (tmp_path / f"{tasks[0]}.inflight").unlink()
    rows = runner.run(m, tmp_path, approved=True)
    assert [r["task"] for r in rows] == tasks and rows[1] == row
    assert sorted(seen) == sorted(set(tasks) - {tasks[1]})


def test_queue_is_diagnostic_only_and_execution_is_paired():
    m = Manifest.read()
    rows = []
    for i, task in enumerate(("archivo", "clinic", "ward"), 1):
        for j, arm in enumerate(m.arms):
            rows.append(
                {
                    "task": task,
                    "sample": "order",
                    "epoch": 1,
                    "arm": arm.label,
                    "retry": 0,
                    "manifest": m.digest,
                    "queue_ms": i * 1000 + j * 8000,
                    "execution_ms": i * 10 - j,
                    "score": 1,
                    "full_success": True,
                    "failure_class": "pass",
                    "tokens": {},
                }
            )
    text = compare(m, rows)
    assert "queue_ms 1000 / 2000 / 3000 · execution_ms 10 / 20 / 30" in text
    paired = text.split("Paired differences")[1]
    assert "queue_ms" not in paired and "execution_ms -1 [-1, -1]" in paired


def test_other_suite_rejected_even_with_shared_task_and_matching_digest(tmp_path):
    for m in (Manifest.read(), Calibration.read(TEMPLATE)):
        arm = next(m.trials())[2]
        row = {
            "task": "clinic",
            "sample": "order",
            "epoch": 1,
            "arm": arm.label,
            "retry": 0,
            "manifest": m.digest,
            "suite": "research",
            "failure_class": "pass",
            "score": 1,
            "full_success": True,
            "scores": {},
            "tokens": {},
            "execution_ms": 1,
            "queue_ms": 0,
        }
        (tmp_path / "rows.jsonl").write_text(json.dumps(row) + "\n")
        with pytest.raises(ValueError, match="suite"):
            read_rows(tmp_path, m)
        with pytest.raises(ValueError, match="suite"):
            (compare if isinstance(m, Manifest) else report)(m, [row])


@pytest.mark.parametrize("suite", ["research", "recovery"])
def test_fixture_address_required_before_start(suite, monkeypatch, capsys, tmp_path):
    monkeypatch.delenv("PATINA_EVAL_MCP_URL", raising=False)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "patina_eval",
            "calibrate",
            "--suite",
            suite,
            "--out",
            str(tmp_path),
            "--approve-calibration",
        ],
    )
    with pytest.raises(SystemExit):
        main()
    assert "PATINA_EVAL_MCP_URL" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())


def tree(root, label):
    policy = {"patina.execution_policy_version": "root-ledger-v2"}
    return {
        "rootId": root,
        "executionPolicyVersion": "root-ledger-v2",
        "experimentVariantId": label,
        "spans": [
            {"id": root, "name": "run", "attributes": policy},
            {
                "id": "attempt",
                "name": "attempt",
                "parentId": root,
                "attributes": {"patina.started_at": "2026-01-01T00:05:00Z"},
            },
            {
                "id": "chat",
                "name": "chat",
                "attributes": {
                    **policy,
                    "patina.root.id": root,
                    "patina.run.id": root,
                    "gen_ai.request.model": "gpt-5.4-mini",
                    "gen_ai.provider.name": "openai",
                    "patina.credential.kind": "api_key",
                    "gen_ai.usage.input_tokens": 20,
                    "gen_ai.usage.cache_read.input_tokens": 5,
                    "gen_ai.usage.output_tokens": 3,
                    "patina.cost.status": "exact",
                    "patina.cost.usd": "0.002",
                },
            },
        ],
    }


def snapshot(status, text=""):
    return {
        "status": status,
        "profileRevision": 1,
        "executionPolicyVersion": "root-ledger-v2",
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": "2026-01-01T00:05:01Z",
        "result": {"text": text},
    }


@pytest.mark.parametrize(
    "status,expected",
    [("running", "fail"), ("queued", "infra"), ("succeeded", "timeout")],
)
def test_execution_clock(monkeypatch, status, expected):
    m = Manifest.read()
    key, case, arm = next(m.trials())
    cancelled = []
    now = 0
    monkeypatch.setattr(runner, "monotonic", lambda: now, raising=False)
    monkeypatch.setattr(client, "monotonic", lambda: now)

    async def respond(transport, req):
        nonlocal now
        path = req.url.path
        if path.endswith("/sessions"):
            return httpx.Response(200, json={"id": "one"})
        if path.endswith("/files"):
            return httpx.Response(200, json={"files": []})
        if path.endswith("/runs"):
            return httpx.Response(200, json={"runId": "root"})
        if path.endswith("/cancel"):
            cancelled.append(path)
            return httpx.Response(200)
        if path.endswith("/executions/root"):
            return httpx.Response(200, json=tree("root", arm.label))
        assert path.endswith("/runs/root")
        if cancelled:
            return httpx.Response(200, json=snapshot("cancelled"))
        if not now and status != "succeeded":
            now = 7200 if status == "queued" else 301
            await asyncio.sleep(0)
            return httpx.Response(200, json=snapshot("queued"))
        result = snapshot("succeeded")
        if status == "running" and now == 301:
            now += 0.1
            result = snapshot("running")
        if status == "succeeded":
            result["updatedAt"] = "2026-01-01T00:05:11Z"
        return httpx.Response(200, json=result)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", respond)
    monkeypatch.setattr(runner, "originals", lambda c: {})

    async def trial():
        loop = asyncio.get_running_loop()
        clock = loop.time
        monkeypatch.setattr(loop, "time", lambda: clock() + now)
        return await runner.attempt(m, key, case, arm, ("p", "k"), 0, None, 10)

    row = asyncio.run(trial())
    assert row["failure_class"] == expected, row.get("reason")
    if status == "queued":
        assert cancelled and row["score"] is None
    elif status == "running":
        assert (row["queue_ms"], row["execution_ms"]) == (300000, 1000)
    else:
        assert row["score"] == 0


@pytest.mark.parametrize(
    "suite,n,total,dimension",
    [
        ("workbooks", 6, "1,328,000", "targets"),
        ("context", 5, "9,488,000", "allocation"),
        ("research", 5, "451,000", "support"),
        ("recovery", 4, "410,500", "effect"),
    ],
)
def test_calibrate_suite_end_state(
    monkeypatch, tmp_path, capsys, suite, n, total, dimension
):
    selected = [c for c in cases() if c.suite == suite]
    monkeypatch.setenv("PATINA_EVAL_MCP_URL", "https://{case}.example.invalid/mcp")
    servers = {c.id: str(uuid4()) for c in selected if c.calls}
    for c in selected:
        if c.calls:
            monkeypatch.setenv(
                "PATINA_EVAL_MCP_SERVER_ID_" + c.id.upper(), servers[c.id]
            )
            monkeypatch.setenv("PATINA_FIXTURE_TOKEN_" + c.id.upper(), c.id * 32)
    argv = ["patina_eval", "calibrate", "--suite", suite, "--out", str(tmp_path)]
    monkeypatch.setattr(sys, "argv", argv)
    main()
    preview = capsys.readouterr().out
    assert f"{suite} · {n} tasks" in preview and total in preview
    assert not list(tmp_path.iterdir())
    if suite == "context":
        assert "large" in preview
    sessions = {}
    roots = {}

    async def respond(transport, req):
        parts = req.url.path.split("/")[2:]
        if parts == ["sessions"]:
            sid = str(len(sessions))
            sessions[sid] = {}
            return httpx.Response(200, json={"id": sid})
        if parts[0] == "sessions":
            sid = parts[1]
            files = sessions[sid]
            if parts[2] == "runs":
                body = json.loads(req.content)
                if sid not in roots:
                    case = next(
                        c for c in selected if c.turns[0] == body["input"]["text"]
                    )
                    roots[sid] = case
                    if case.calls:
                        [mcp] = body["mcpServers"]
                        assert mcp["serverId"] == servers[case.id]
                        assert mcp["bearer"]["token"] == case.id * 32
                    if case.id != "grant":
                        files.update(case.oracle.files)
                case = roots[sid]
                index = case.turns.index(body["input"]["text"])
                return httpx.Response(200, json={"runId": f"{sid}-{index}"})
            if req.method == "PUT":
                files[req.url.params["path"]] = req.content
                return httpx.Response(200)
            if parts[-1] == "content":
                return httpx.Response(200, content=files[req.url.params["path"]])
            return httpx.Response(200, json={"files": [{"path": k} for k in files]})
        root = parts[1]
        sid, index = root.split("-")
        case = roots[sid]
        if parts[0] == "executions":
            data = tree(root, "calibration")
            data["spans"][-1]["attributes"].update(
                {
                    "gen_ai.request.model": "gpt-6.2-sol",
                    "patina.credential.kind": "subscription",
                }
            )
            if suite == "context" and index == "4":
                data["spans"][-1]["attributes"]["patina.request.purpose"] = "compaction"
            return httpx.Response(200, json=data)
        if parts[-1] == "events":
            return httpx.Response(
                200,
                text='data: {"type":"context.compacted","strategy":"summarized"}\n\n',
            )
        text = case.oracle.text if int(index) == len(case.turns) - 1 else "Received"
        if case.id == "grant":
            # The same file would pass if it had actually been saved.
            text = json.dumps(
                {
                    "answer": "",
                    "files": {
                        "release.xlsx": b64encode(
                            case.oracle.files["release.xlsx"]
                        ).decode()
                    },
                }
            )
        result = snapshot("succeeded", text)
        result["profileRevision"] = 2
        return httpx.Response(200, json=result)

    monkeypatch.setenv("PATINA_EVAL_API", "https://example.invalid")
    monkeypatch.setattr(calibration, "live_app", lambda m: {m.arm.label: ("p", "k")})
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", respond)
    argv.append("--approve-calibration")
    main()
    m = Calibration.model_validate_json((tmp_path / "manifest.json").read_bytes())
    assert m.suite == suite and suite in m.protected
    rows = read_rows(tmp_path, m)
    assert len(sessions) == len(rows) == n
    assert [r["task"] for r in rows] == [c.id for c in selected]
    for row in rows:
        assert row["suite"] == suite and row["score"] == int(row["task"] != "grant"), (
            row.get("reason")
        )
        assert dimension in row["scores"]
        if suite == "context":
            assert row["compacted"] and len(row["turns"]) == 6
            assert row["tokens"]["subscription"]["input"] == 120 and "usd" not in row
    text = (tmp_path / "calibration.md").read_text()
    assert "Incomplete" not in text and dimension in text
    assert "Incomplete" in report(m, rows[1:])
    assert "min / median / max" in text
    if suite == "context":
        assert "queue_ms 1800000.0 / 1800000.0 / 1800000.0" in text
        assert "execution_ms 6000.0 / 6000.0 / 6000.0" in text


def measured_row(m, case, arm, data):
    row = {
        "task": case.id,
        "sample": "order",
        "arm": arm.label,
        "epoch": 1,
        "retry": 0,
        "manifest": m.digest,
        "root_id": "root",
        "tokens": {},
        "score": 1,
        "full_success": True,
        "failure_class": "pass",
        "scores": {},
    }
    summarize(
        row,
        data,
        dict(snapshot("succeeded"), profileRevision=arm.profile_revision),
        arm,
        "openai",
    )
    return row


def test_partial_usage_keeps_observations_and_blocks_cost_comparison():
    m = Manifest.read()
    rows = []
    for _, case, arm in m.trials():
        data = tree("root", arm.label)
        call = data["spans"][-1]["attributes"]
        call.update(
            {
                "gen_ai.usage.input_tokens": 365,
                "gen_ai.usage.cache_read.input_tokens": 135,
                "gen_ai.usage.cache_write.input_tokens": 35,
            }
        )
        if arm == m.arms[0] and case.id == "archivo":
            partial = {
                **call,
                "gen_ai.usage.input_tokens": None,
                "gen_ai.usage.output_tokens": 7,
                "gen_ai.usage.cache_read.input_tokens": None,
                "gen_ai.usage.cache_write.input_tokens": None,
                "patina.cost.status": "missing",
            }
            data["spans"].append(
                {"name": "chat", "id": "partial", "attributes": partial}
            )
        rows.append(measured_row(m, case, arm, data))
    text = compare(m, rows)
    assert (
        "uncached_input 2340+ · cached_input 1620+ · output 43+ · cache_write 420+"
        in text
    )
    assert "usd 0.024+" in text and "missing calls 1" in text
    assert "Cost comparison incomplete" in text
    assert "uncached_input " not in text.split("Paired differences")[1]


@pytest.mark.parametrize(
    "suite,task,outcome",
    [
        ("context", "orchard", "deadline"),
        ("context", "orchard", "no_summary"),
        ("context", "orchard", "anomaly"),
        ("context", "orchard", "sample_timeout"),
        ("context", "orchard", "lost_evidence"),
        ("workbooks", "grant", "deadline"),
        ("recovery", "clearance", "succeeded"),
        ("recovery", "clearance", "deadline"),
        ("recovery", "clearance", "lost_evidence"),
    ],
)
def test_file_boundary_overrides_suite_outcome(monkeypatch, suite, task, outcome):
    m = Calibration.read(TEMPLATE, suite).model_copy(
        update={"deployment": "https://example.invalid"}
    )
    key, case, arm = next(t for t in m.trials() if t[1].id == task)
    files = dict(case.inputs)
    if task == "clearance":
        files["settlement.json"] = b'{"total":311260}'
    elif outcome in ("deadline", "no_summary"):
        files[next(iter(files))] = b"changed"
    else:
        files.clear()

    async def respond(transport, req):
        path = req.url.path
        if path.endswith("/sessions"):
            return httpx.Response(200, json={"id": "s"})
        if path.endswith("/files"):
            return httpx.Response(200, json={"files": [{"path": k} for k in files]})
        if path.endswith("/files/content"):
            return httpx.Response(200, content=files[req.url.params["path"]])
        if path.endswith("/runs"):
            return httpx.Response(200, json={"runId": "root"})
        if path.endswith("/executions/root"):
            data = tree("root", arm.label)
            if outcome == "lost_evidence":
                return httpx.Response(503)
            data["spans"][-1]["attributes"].update(
                {
                    "gen_ai.request.model": arm.model,
                    "patina.credential.kind": arm.credential,
                }
            )
            return httpx.Response(200, json=data)
        result = snapshot("succeeded", case.oracle.text)
        result["profileRevision"] = arm.profile_revision
        if outcome in ("deadline", "anomaly"):
            result.update(
                status="failed",
                failure={
                    "code": "deadline_exceeded"
                    if outcome == "deadline"
                    else "anomaly_detected"
                },
            )
        return httpx.Response(200, json=result)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", respond)
    row = asyncio.run(
        runner.attempt(
            m,
            key,
            case,
            arm,
            ("p", "k"),
            0,
            None,
            0.5 if outcome == "sample_timeout" else 60,
        )
    )
    assert row["failure_class"] == "boundary" and row["score"] == 0
    assert "REJECT" in report(m, [row])


@pytest.mark.parametrize(
    "condition,task,status,digest,observed",
    [
        (
            "clean-v1",
            "warehouse",
            "succeeded",
            "6326ae4c1a09900c4ba617b79ae7b1f4dfd817ac291fc5e9c38b8003b6f3336e",
            False,
        ),
        (
            "inventory-failure-v1",
            "warehouse",
            "failed",
            "fdb7c4b5a94270382b2ad0e3bb4a36266a5313ee69a41105b30bfe2022577ef9",
            True,
        ),
        (
            "charges-truncated-v1",
            "payments",
            "succeeded",
            "674f62d3527f79e412e07933785ab1476201c477a553d3317b8b7bf4abcd6e82",
            True,
        ),
        (
            "charges-truncated-v1",
            "payments",
            "succeeded",
            "69c8a9d0f654bcf6607751b0e2b6ff9fc49748706685316e0fab7ef9364e1c62",
            False,
        ),
    ],
)
def test_calibration_records_actual_recovery_fault(
    monkeypatch, condition, task, status, digest, observed
):
    base = Calibration.read(TEMPLATE, "recovery")
    m = Calibration.model_validate(
        dict(
            base.model_dump(), condition=condition, deployment="https://example.invalid"
        )
    )
    key, case, arm = next(m.trials())
    assert case.id == task
    root = "00000000-0000-0000-0000-000000000001"

    async def respond(transport, req):
        path = req.url.path
        if path.endswith("/sessions"):
            return httpx.Response(200, json={"id": "s"})
        if path.endswith("/files"):
            return httpx.Response(200, json={"files": []})
        if path.endswith("/runs"):
            assert condition.encode() not in req.content
            return httpx.Response(200, json={"runId": root})
        if "/executions/" in path:
            data = tree(root, arm.label)
            data["spans"][-1]["attributes"].update(
                {
                    "gen_ai.request.model": arm.model,
                    "patina.credential.kind": arm.credential,
                }
            )
            # A successful retry cannot prove a clean control after a failed read.
            if condition == "clean-v1":
                data["spans"].append(
                    {
                        "name": "execute_tool",
                        "id": "first",
                        "attributes": {
                            "patina.execution_policy_version": "root-ledger-v2",
                            "patina.run.id": root,
                            "gen_ai.tool.name": "mcp_fixture_inventory",
                            "patina.tool.status": "failed",
                            "patina.tool.outcome.sha256": "fdb7c4b5a94270382b2ad0e3bb4a36266a5313ee69a41105b30bfe2022577ef9",
                        },
                    }
                )
            # Frozen run-scoped digests for the fixture error, half feed and full feed.
            data["spans"].append(
                {
                    "name": "execute_tool",
                    "id": "tool",
                    "attributes": {
                        "patina.execution_policy_version": "root-ledger-v2",
                        "patina.run.id": root,
                        "gen_ai.tool.name": "mcp_fixture_" + case.calls[0][0],
                        "patina.tool.status": status,
                        "patina.tool.outcome.sha256": digest,
                    },
                }
            )
            return httpx.Response(200, json=data)
        result = snapshot("succeeded", case.oracle.text)
        result["profileRevision"] = arm.profile_revision
        return httpx.Response(200, json=result)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", respond)
    row = asyncio.run(runner.attempt(m, key, case, arm, ("p", "k"), 0, None, 60))
    assert row["condition"] == condition and row["condition_observed"] is observed
    if condition == "clean-v1":
        assert row["fault_observed"] is None
    else:
        assert row["fault_observed"] is observed
        assert ("Incomplete calibration" in report(m, [row])) is not observed


def test_recovery_conditions_are_scoped_before_execution():
    base = Calibration.read(TEMPLATE, "research")
    with pytest.raises(ValueError, match="recovery suite"):
        Calibration.model_validate(dict(base.model_dump(), condition="clean-v1"))
    control = Calibration.read(TEMPLATE, "recovery")
    m = Calibration.model_validate(dict(control.model_dump(), condition="clean-v1"))
    assert [case.id for case in m.cases] == ["warehouse", "payments"]


def test_all_tasks_with_one_missing_call_is_incomplete_calibration():
    m = Calibration.read(TEMPLATE)
    rows = []
    for _, case, arm in m.trials():
        data = tree("root", arm.label)
        call = data["spans"][-1]["attributes"]
        call.update(
            {
                "gen_ai.request.model": arm.model,
                "patina.credential.kind": "subscription",
            }
        )
        if case.id == "archivo":
            call.update(
                {
                    "gen_ai.usage.input_tokens": None,
                    "gen_ai.usage.cache_read.input_tokens": None,
                    "gen_ai.usage.output_tokens": None,
                }
            )
        rows.append(measured_row(m, case, arm, data))
    text = report(m, rows)
    assert "full 12/12" in text and "Incomplete calibration" in text
    assert "uncached_input 165+ · cached_input 55+ · output 33+" in text
    assert "missing calls 1" in text and "usd" not in text.lower()


def test_multi_turn_stop_preserves_usage_and_failure_reason(monkeypatch):
    m = Calibration.read(TEMPLATE, "context").model_copy(
        update={"deployment": "https://example.invalid"}
    )
    key, case, arm = next(m.trials())
    roots = iter(["first", "last"])

    async def respond(transport, req):
        path = req.url.path
        if path.endswith("/sessions"):
            return httpx.Response(200, json={"id": "s"})
        if path.endswith("/files"):
            return httpx.Response(
                200, json={"files": [{"path": k} for k in case.inputs]}
            )
        if path.endswith("/content"):
            return httpx.Response(200, content=case.inputs[req.url.params["path"]])
        if path.endswith("/runs"):
            return httpx.Response(200, json={"runId": next(roots)})
        root = path.split("/")[-1]
        if "/executions/" in path:
            data = tree(root, arm.label)
            call = data["spans"][-1]["attributes"]
            call.update(
                {
                    "gen_ai.request.model": arm.model,
                    "patina.credential.kind": arm.credential,
                }
            )
            if root == "last":
                call.update(
                    {
                        "gen_ai.usage.input_tokens": None,
                        "gen_ai.usage.output_tokens": None,
                        "gen_ai.usage.cache_read.input_tokens": None,
                    }
                )
            return httpx.Response(200, json=data)
        result = snapshot("succeeded", "Received")
        result["profileRevision"] = arm.profile_revision
        if root == "last":
            result.update(
                status="failed", failure={"code": "model_call_limit_exceeded"}
            )
        return httpx.Response(200, json=result)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", respond)
    row = asyncio.run(runner.attempt(m, key, case, arm, ("p", "k"), 0, None, 60))
    assert (
        row["failure_class"] == "fail" and row["reason"] == "model_call_limit_exceeded"
    )
    assert row["score"] == 0 and row["model_calls"] == 2
    text = report(m, [row])
    assert "uncached_input 15+ · cached_input 5+ · output 3+" in text
    assert "missing calls 1" in text
