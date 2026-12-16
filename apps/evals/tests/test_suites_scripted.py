"""Scripted outputs prove transport, execution evidence and grading, never model quality."""

import asyncio
import json
import secrets
from base64 import b64encode
from threading import Thread

import httpx
import pytest
from conftest import gateway_host

from patina_eval.client import TrialClient
from patina_eval.contract import Manifest
from patina_eval.seed import API, seed
from patina_eval.suites import cases
from patina_eval.suites.driver import drive
from patina_eval.suites.mcp import server


def scripts(case, output):
    text = output.text
    if case.suite in ("workbooks", "recovery") and (text or output.files):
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
    steps = []
    refs = {}
    for i, (name, args) in enumerate(case.calls):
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
    return [*steps, {"chunks": [text]}]


@pytest.fixture
def gateway(request):
    class Service:
        token = secrets.token_hex(32)

        def __init__(self):
            http = server("0.0.0.0", 0, self.token)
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

    return lambda key: Service()


@pytest.mark.parametrize("case", cases(), ids=lambda c: c.id)
@pytest.mark.parametrize("variant", ["oracle", "null", "wrong", "shortcut"])
def test_end_state_through_v1(fixture_worker, case, variant, gateway):
    manifest = Manifest.read()
    arm = manifest.arms[0].model_copy(update={"label": variant})
    output = case.examples()[variant]
    profile, secret, url, service, options = seed(
        scripts(case, output),
        policy=arm.executionPolicyVersion,
        gateway=gateway if case.calls else None,
    )
    params = {}
    if service:
        params["toolGateway"] = {
            "mode": "fenced-v1",
            "token": service.token,
            "productFence": 1,
            "grantGeneration": 1,
        }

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
    profile, secret, *_ = seed(
        scripts(short, short.oracle), policy=arm.executionPolicyVersion
    )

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
    profile, secret, *_ = seed(
        scripts(case, case.oracle), policy=arm.executionPolicyVersion
    )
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
    profile, secret, script, service, options = seed(
        steps, policy=arm.executionPolicyVersion, gateway=gateway
    )
    client = TrialClient(API, secret, 60)
    client.session = partial(client.session, **options)
    client.submit = partial(
        client.submit,
        toolGateway={
            "mode": "fenced-v1",
            "token": service.token,
            "productFence": 1,
            "grantGeneration": 1,
        },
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
