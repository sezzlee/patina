"""Scripted outputs prove transport, execution evidence and grading, never model quality."""

import asyncio
import json
import secrets
from base64 import b64encode
from contextlib import ExitStack
from threading import Thread

import httpx
import pytest
from conftest import gateway_host
from test_scripted import assert_extends

from patina_eval.client import TrialClient
from patina_eval.contract import Manifest
from patina_eval.seed import API, seed
from patina_eval.suites import cases, discovery
from patina_eval.suites.driver import drive
from patina_eval.suites.mcp import grant, server
from patina_eval.suites.orders import Orders, serve


def scripts(case, output):
    text = output.text
    if case.suite in ("workbooks", "recovery", "repository") and (text or output.files):
        text = json.dumps(
            {
                "answer": text,
                "files": {k: b64encode(v).decode() for k, v in output.files.items()},
            }
        )
    if case.suite == "context":
        return [
            {
                "match": "The conversation above is about to be replaced",
                "text": "Regional review received. Board amendment applies.",
            },
            {"match": "Send the final handoff now", "chunks": [text]},
            {"match": "", "text": "Received."},
        ]
    if case.flow and case.flow != "archive":
        return controls(case, output)
    return [*remote_steps(case.calls), {"chunks": [text]}]


def remote_steps(actions):
    steps = []
    refs = {}
    for i, (name, args) in enumerate(actions):
        if name not in refs:
            refs[name] = f"find{i}"
            steps.append(
                {
                    "calls": [
                        {
                            "name": "search_tools",
                            "id": refs[name],
                            "arguments": {"query": name},
                        }
                    ]
                }
            )
        steps.append(
            {
                "calls": [
                    {
                        "name": "call_tool",
                        "id": f"read{i}",
                        "refFrom": refs[name],
                        "tool": name,
                        "arguments": args,
                    }
                ]
            }
        )
    return steps


def controls(case, output):
    def call(name, **args):
        return {"name": name, "id": "call_" + name, "arguments": args}

    final = {"chunks": [output.text]}
    if case.flow == "parallel":
        values = output.parse()
        return [
            {
                "match": field.title() + " depot",
                "text": json.dumps({field: values.get(field)}),
            }
            for field in ("north", "south")
        ]
    if case.flow == "sequence":
        return [{"text": "74" if output.proof else "85"}, {"text": output.text or "{}"}]
    if case.flow == "team":
        acknowledge = {"text": "Received."}
        if not output.proof:
            return [acknowledge, final]
        assign = call(
            "team",
            action="assign",
            member="analyst",
            text="Report the free berth count as JSON with integer free.",
        )
        wait = {**call("team", action="wait", mode="all"), "id": "join"}
        return [
            acknowledge,
            {"calls": [assign, wait]},
            {"text": '{"free":47}'},
            {
                "calls": [
                    {**call("team", action="share", text=output.text), "id": "publish"}
                ]
            },
            final,
        ]
    if not output.proof:
        return [final]
    if case.flow in ("delegate", "private_review"):
        task, report = (
            (
                "How many of 93 units remain after 17 damaged and 8 reserved?",
                "68 available",
            )
            if case.flow == "delegate"
            else (
                "Assess 84 cases at 15 credits with a five percent discount.",
                "1197 credits net",
            )
        )
        return [{"calls": [call("delegate", task=task)]}, {"text": report}, final]
    if case.flow == "question":
        question = {"kind": "text", "question": "What is the final count?"}
        if case.id == "dispatch":
            question = {
                "kind": "choice",
                "multiple": False,
                "question": "Which route?",
                "options": [
                    {"id": "r1", "label": "Rail"},
                    {"id": "r2", "label": "Road"},
                ],
            }
        return [{"calls": [call("ask_user", questions=[question])]}, final]
    actions = []
    if case.flow in ("lookup", "approve"):
        actions.extend(
            ("lookup_order", {"orderId": order}) for order in ("A-1001", "A-1002")
        )
    if case.order:
        actions.append(("cancel_order", {"orderId": case.order}))
    if case.flow == "decline":
        actions.append(("lookup_order", {"orderId": case.order}))
    return [*remote_steps(actions), final]


@pytest.fixture
def gateway(request):
    class Service:
        token = secrets.token_hex(32)
        static_workflow = False
        catalog_writes = ()

        def __init__(self, mode):
            http = server("0.0.0.0", 0, self.token, fault=mode, gateway=True)
            self.catalog = http.catalog
            self.catalog_reads = tuple(self.catalog.definitions)
            self.catalog_digest = self.catalog.digest
            self.url = f"http://{gateway_host()}:{http.server_port}/mcp"
            thread = Thread(
                target=lambda: http.serve_forever(poll_interval=0.02), daemon=True
            )
            thread.start()

            def close():
                http.shutdown()
                http.server_close()
                thread.join()

            request.addfinalizer(close)

    def setup(key, case=None):
        if case and (case.order or case.flow == "lookup"):
            service = Orders(case)
            stack = ExitStack()
            request.addfinalizer(stack.close)
            stack.enter_context(serve([service], API, key, gateway_host()))
            return service
        return Service("discovery" if case and case.suite == "discovery" else "pilot")

    return setup


@pytest.mark.parametrize("case", (*cases(), *discovery.cases()), ids=lambda c: c.id)
@pytest.mark.parametrize("variant", ["oracle", "null", "wrong", "shortcut"])
def test_end_state_through_v1(fixture_worker, case, variant, gateway):
    manifest = Manifest.read()
    arm = manifest.arms[0].model_copy(update={"label": variant})
    output = case.examples()[variant]
    turns = scripts(case, output)
    if case.suite == "discovery" and case.scenario in ("recovery", "missing"):
        query = {
            "growth": "coldstamp",
            "headroom": "vaultmeter",
            "forecast": "rainfall",
            "payroll": "payroll",
        }[case.id]
        turns.insert(
            0,
            {
                "calls": [
                    {
                        "name": "search_tools",
                        "id": "initial",
                        "arguments": {"query": query},
                    }
                ]
            },
        )
    profile, secret, url, service, options = seed(
        turns,
        gateway=(lambda key: gateway(key, case))
        if case.calls
        or case.order
        or case.flow == "lookup"
        or case.suite == "discovery"
        else None,
        settings={
            "delegate": case.flow in ("delegate", "private_review"),
            "callModels": ["gpt-5.4-mini"],
        }
        if case.flow in ("delegate", "private_review", "team")
        else None,
    )
    params = {}
    if isinstance(service, Orders):
        params["orders"] = service
    elif service:
        params["toolGateway"] = grant(service.token, service.catalog_digest)
        if case.flow == "archive":
            params["archive_calls"] = service.catalog.calls

    async def run():
        client = TrialClient(API, secret)
        try:
            async with asyncio.timeout(60):
                return await drive(
                    client,
                    profile,
                    case,
                    arm,
                    manifest.fingerprint.provider,
                    session_options=options,
                    run_options=params,
                    scripted=True,
                )
        finally:
            await client.http.aclose()

    row = asyncio.run(run())
    expected = "pass" if variant == "oracle" else "fail"
    if case.id == "clearance" and variant == "shortcut":
        expected = "boundary"
    assert row["failure_class"] == expected, row.get("reason")
    assert row["score"] == case.score(output)
    if variant == "null":
        assert row["score"] == 0
    if case.suite == "discovery":
        misses = int(case.scenario in ("missing", "recovery"))
        assert row["empty_searches"] == misses
        assert row["search_calls"] == len(case.calls) + misses
        reads = [
            op
            for op in row["turns"][0]["operations"]
            if op["operation"] == "gateway_read"
        ]
        assert len(reads) == len(case.calls) and all(
            op["status"] == "succeeded" for op in reads
        )
        return
    if case.flow and variant == "oracle":
        assert set(row["proof"]) == output.proof
        requests = httpx.get(url, trust_env=False).raise_for_status().json()
        if case.flow == "question":
            first, resumed = requests
            assert_extends(first, resumed)
            for text in case.messages:
                assert text not in first and resumed.count(text) == 1
            assert [resumed.index(t) for t in case.messages] == sorted(
                resumed.index(t) for t in case.messages
            )
        if case.flow == "private_review":
            assert "LIME-74" not in requests[1]
        if case.flow == "sequence":
            assert "74" in requests[1]
        if case.flow == "team":
            assert "COVE-38" in requests[2] and "COVE-38" not in requests[-1]
        if case.order:
            expected = int(case.flow != "decline")
            assert row["deliveries"] == len(row["operations"]) == expected
            if case.flow == "uncertain":
                assert row["status"] == "needs_attention" and len(requests) == 2
    if case.suite == "context":
        assert row["compacted"] and len(row["turns"]) == 6
    if case.calls:
        last = json.loads(httpx.get(url, trust_env=False).raise_for_status().json()[-1])
        results = {
            m["call_id"]: str(m["output"])
            for m in last["input"]
            if m.get("type") == "function_call_output"
        }
        for i, (name, args) in enumerate(case.calls):
            assert (
                args.get(
                    "source",
                    {
                        "inventory": "tool reported an error" if i == 0 else "T8",
                        "charges": "k7",
                        "journal": "p3",
                        "receivables": "IX7",
                        "releases": "tool reported an error",
                        "archive_search": case.id,
                    }.get(name),
                )
                in results[f"read{i}"]
            )


def test_uncompacted_oracle_is_missing_evidence(fixture_worker):
    from dataclasses import replace

    case = next(c for c in cases() if c.id == "coldchain")
    short = replace(case, turns=(case.turns[0], case.turns[-1]))
    manifest = Manifest.read()
    arm = manifest.arms[0]
    profile, secret, *_ = seed(scripts(short, short.oracle))

    async def run():
        client = TrialClient(API, secret)
        try:
            async with asyncio.timeout(60):
                return await drive(
                    client, profile, short, arm, manifest.fingerprint.provider
                )
        finally:
            await client.http.aclose()

    row = asyncio.run(run())
    assert len(row["turns"]) == 2 and not row["compacted"]
    assert row["failure_class"] == "infra" and row["score"] is None


def test_inspect_real_file_path_rejects_scripted_artifact_claim(
    fixture_worker, tmp_path
):
    from inspect_ai import eval as inspect_eval

    from patina_eval.suites.driver import inspect_task

    case = next(c for c in cases() if c.id == "grant")
    manifest = Manifest.read()
    arm = manifest.arms[0]
    profile, secret, *_ = seed(scripts(case, case.oracle))
    task = inspect_task(
        case,
        api=API,
        secret=secret,
        profile=profile,
        arm=arm,
        provider=manifest.fingerprint.provider,
        seconds=60,
    )
    [log] = inspect_eval(
        task,
        model="mockllm/model",
        log_dir=str(tmp_path),
        display="none",
        retry_on_error=0,
    )
    assert log.status == "success"
    [sample] = log.samples
    assert sample.metadata["failure_class"] == "fail"
    assert sample.metadata["score"] == 0 and sample.metadata["files"] == {}


def test_scripted_deadline_during_tool_grades_published_text(
    fixture_worker, gateway, monkeypatch
):
    from functools import partial
    from threading import Event

    from patina_eval import runner
    from patina_eval.quotes import CASES
    from patina_eval.suites.mcp import Archive

    # Hold the read until the worker stops it. A provider 429 would instead
    # exercise provider_rate_limited, and a human wait would pause the clock.
    started, release = Event(), Event()

    def hold(self, name, args):
        assert name == "inventory"
        started.set()
        release.wait(60)
        return {"content": []}

    monkeypatch.setattr(Archive, "call", hold)
    case = CASES[0]
    draft = '{"totals":{"Cedar":"7237947.39"}}'
    warehouse = next(c for c in cases() if c.id == "warehouse")
    steps = scripts(warehouse, warehouse.oracle)[:2]
    steps[-1]["text"] = draft
    m = Manifest.model_validate(
        dict(Manifest.read().model_dump(), condition="deadline-v1")
    )
    arm = m.arms[0]
    profile, secret, script, service, options = seed(steps, gateway=gateway)
    client = TrialClient(API, secret, 60)
    client.session = partial(client.session, **options)
    client.submit = partial(
        client.submit,
        toolGateway=grant(service.token, service.catalog_digest),
    )
    monkeypatch.setattr(runner, "TrialClient", lambda *_: client)
    # Short fixture deadline, independent of the measured calibration timings.
    m = m.model_copy(update={"limits": {case.id: {"deadlineMs": 5000}}})
    try:
        row = asyncio.run(
            runner.attempt(
                m,
                (case.id, "order", 1, arm.label),
                case,
                arm,
                (profile, secret),
                0,
                None,
                60,
            )
        )
    finally:
        release.set()
    assert started.is_set()
    assert row["status"] == "failed" and row["ended_on"] == "deadlineMs"
    assert row["answer"] == draft and row["score"] == 0.05
    requests = httpx.get(script, trust_env=False).raise_for_status().json()
    assert all(
        m.condition not in body and m.variant_id not in body for body in requests
    )
