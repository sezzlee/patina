"""An explicitly selected workflow shares one slot with its caller."""

import tomllib
from datetime import UTC, datetime, timedelta
from time import monotonic, sleep
from uuid import uuid4

import httpx
import pytest
from test_scripted import assert_extends, usage
from test_split_scripted import call, output

from patina_eval.client import Patina
from patina_eval.contract import HOME, Configuration
from patina_eval.evidence import summarize
from patina_eval.seed import API, seed

TASK = tomllib.loads((HOME / "manifests/scripted.toml").read_text())["nested"]
CONFIG = Configuration.model_validate(TASK["configuration"])


def script(allowed):
    invoke = call("call_tool", "invoke")
    invoke["calls"][0].update(refFrom="find", tool="review")
    turns = [call("search_tools", "find", server="workflows"), invoke]
    if allowed:
        turns.append({"text": "Dock 17", "usage": usage(110, 8, 0, 0)})
    return [*turns, {"text": "Complete", "usage": usage(200, 10, 0, 0)}]


def submit(api, profile, pin):
    agent = {
        "type": "inline",
        "definition": {
            "formatVersion": 1,
            "profile": {"id": profile, "revision": CONFIG.profile_revision},
            "tools": {"workflows": [pin]},
        },
    }
    body = {
        "definition": {
            "type": "inline",
            "definition": {
                "formatVersion": 1,
                "inputSchema": {},
                "outputSchema": {"type": "string"},
                "root": {
                    "kind": "agent",
                    "id": "caller",
                    "agent": agent,
                    "prompt": ["Request a review."],
                },
            },
        },
        "input": {},
        "limits": {"maxInvocations": 2, "maxParallel": 1, "maxAttempts": 1},
        "experimentVariantId": CONFIG.label,
        "deadlineAt": (datetime.now(UTC) + timedelta(seconds=TASK["seconds"]))
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
    }
    deadline = monotonic() + TASK["seconds"]
    flow = (
        api.http.post("workflows", json=body, headers={"Idempotency-Key": uuid4().hex})
        .raise_for_status()
        .json()
    )
    path = f"workflows/{flow['id']}"
    try:
        while flow["status"] == "running":
            if monotonic() >= deadline:
                raise TimeoutError("Outer workflow did not finish")
            sleep(0.1)
            flow = api.http.get(path).raise_for_status().json()
    finally:
        if flow["status"] == "running":
            api.http.post(path + "/cancel").raise_for_status()
    assert flow["status"] == "succeeded", flow.get("failure")
    assert flow["result"] == "Complete"
    [step] = (
        api.http.get(path + "/invocations").raise_for_status().json()["invocations"]
    )
    assert step["profileId"] == profile and step["nodeId"] == "caller"
    assert step["profileRevision"] == CONFIG.profile_revision and step["attempts"] == 1
    return flow, step["runId"]


@pytest.mark.parametrize("allowed", [True, False])
def test_workflow_step_uses_only_granted_pins(fixture_worker, request, allowed):
    profile, secret, url, review, _ = seed(
        script(allowed),
        model=CONFIG.model,
        policy=CONFIG.executionPolicyVersion,
        nested={**TASK, "allowed": allowed},
    )
    api = Patina(API, secret, "synthetic", "tester")
    request.addfinalizer(api.close)
    pin = {"type": "catalog", "id": review["entryId"], "version": review["version"]}
    flow, caller = submit(api, profile, pin)
    root = flow["id"]
    tree = api.execution(root)
    row = {"root_id": root}
    summarize(row, tree, flow, CONFIG, "openai", workflow=True)
    assert row["totals_verified"] and not row["tokens"]["api_key"]["missing_calls"]
    requests = httpx.get(url, trust_env=False).raise_for_status().json()
    assert len(requests) == row["model_calls"] == (4 if allowed else 3)
    first, discovered, *inner, resumed = requests
    assert_extends(first, discovered)
    assert_extends(discovered, resumed)
    [tool] = output(discovered, "find")["tools"]
    assert (tool["kind"], tool["name"], tool["version"]) == (
        "workflow",
        "review",
        pin["version"],
    )
    assert "Workflow calls remaining 1." in first
    assert "Invocations remaining in this branch 1." in first
    children = [s for s in tree["spans"] if s["name"] == "workflow" and s["id"] != root]
    if not allowed:
        assert not children and not inner
        assert (
            "The caller lacks permission for this workflow or one of its steps."
            in resumed
        )
        return
    [child] = children
    assert child["parentId"] == caller
    path = f"workflows/{child['id']}"
    nested = api.http.get(path).raise_for_status().json()
    assert nested["definition"] == {**pin, "digest": review["digest"]}
    assert nested["executionRootId"] == root
    [leaf] = (
        api.http.get(path + "/invocations").raise_for_status().json()["invocations"]
    )
    assert leaf["profileId"] == profile and leaf["nodeId"] == "write"
    assert leaf["attempts"] == 1 and leaf["profileRevision"] == 1
    assert nested["status"] == "succeeded" and nested["result"] == "Dock 17"
    assert output(resumed, "invoke") == {
        "status": "succeeded",
        "result": nested["result"],
    }
    assert "Workflow calls remaining 0." in resumed
    assert "Invocations remaining in this branch 0." in resumed
