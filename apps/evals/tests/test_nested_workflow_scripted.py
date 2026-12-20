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


def agent(profile, pin=None):
    definition = {
        "formatVersion": 1,
        "profile": {"id": profile, "revision": CONFIG.profile_revision},
    }
    if pin:
        definition["tools"] = {"workflows": [pin]}
    return {"type": "inline", "definition": definition}


def submit(api, profile, pin):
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
                    "agent": agent(profile, pin),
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
    check_review(api, tree, caller, profile, pin, review, requests, allowed)


def check_review(api, tree, caller, profile, pin, review, requests, allowed):
    root = tree["rootId"]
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
    [step] = [s for s in tree["spans"] if s["id"] == leaf["runId"]]
    assert step["name"] == "workflow_step" and step["parentId"] == child["id"]
    assert nested["status"] == "succeeded" and nested["result"] == "Dock 17"
    assert output(resumed, "invoke") == {
        "status": "succeeded",
        "result": nested["result"],
    }
    assert "Workflow calls remaining 0." in resumed
    assert "Invocations remaining in this branch 0." in resumed


def team_job(api, profile, pin, label):
    team = (
        api.http.post(
            "teams",
            json={
                "limits": {
                    "maxMessages": 0,
                    "maxTasks": 1,
                    "maxTurns": 6,
                    "maxParallel": 1,
                    "durationMs": TASK["seconds"] * 1000,
                    "credits": 1000000,
                },
                "members": [
                    {
                        "name": name,
                        "agent": agent(profile, pin if name == "peer" else None),
                        "assign": name == "lead",
                        "send": False,
                        "wake": False,
                    }
                    for name in ("lead", "peer")
                ],
            },
        )
        .raise_for_status()
        .json()
    )
    lead = next(m for m in team["members"] if m["name"] == "lead")
    deadline = monotonic() + TASK["seconds"]
    root = api.submit(
        lead["sessionId"],
        uuid4().hex,
        input={"kind": "text", "text": "Request a dock review."},
        experimentVariantId=label,
    )
    view = None
    try:
        while monotonic() < deadline:
            view = api.wait(root, timeout=deadline - monotonic())
            if view["status"] != "waiting":
                assert view["status"] == "succeeded", view.get("failure")
                return team["id"], root, view
            assert view["waitReason"] == "member"
            sleep(0.1)
        raise TimeoutError("Team did not finish")
    finally:
        if view is None or view["status"] == "waiting":
            api.cancel(root)


@pytest.mark.parametrize("allowed", [True, False])
def test_member_calls_pinned_review_while_lead_waits(fixture_worker, request, allowed):
    # Hand-authored issue 21 case. The assignment replaces the outer workflow step.
    config = CONFIG.model_copy(update={"label": "team-member-review"})
    assign = call("team", "assign", action="assign", member="peer", text="Check dock")
    assign["calls"].extend(call("team", "join", action="wait")["calls"])
    final = {"text": "Reviewed", "usage": usage(240, 8, 0, 0)}
    profile, secret, url, review, _ = seed(
        [assign, *script(allowed), final],
        model=config.model,
        policy=config.executionPolicyVersion,
        nested={
            **TASK,
            "allowed": allowed,
            "counters": {**TASK["counters"], "maxTasks": 1, "maxInvocations": 1},
        },
    )
    api = Patina(API, secret, "synthetic", "tester")
    request.addfinalizer(api.close)
    pin = {"type": "catalog", "id": review["entryId"], "version": review["version"]}
    team, root, view = team_job(api, profile, pin, config.label)
    tree = api.execution(root)
    row = {"root_id": root}
    summarize(row, tree, view, config, "openai")
    assert row["totals_verified"] and not row["tokens"]["api_key"]["missing_calls"]
    requests = httpx.get(url, trust_env=False).raise_for_status().json()
    assert len(requests) == row["model_calls"] == (6 if allowed else 5)
    first, *member_requests, joined = requests
    assert_extends(first, joined)
    [task] = api.http.get(f"teams/{team}").raise_for_status().json()["tasks"]
    assert task["rootId"] == root and task["member"] == "peer"
    assert task["status"] == "succeeded" and task["text"] == "Complete"
    [reply] = output(joined, "join")
    assert reply["runId"] == task["runId"] and reply["text"] == task["text"]
    [member] = [
        s for s in tree["spans"] if s["name"] == "team_turn" and s["id"] != root
    ]
    assert member["id"] == task["runId"] and member["parentId"] == root
    assert "Workflow calls remaining" not in first
    assert "Remaining depth 2." in member_requests[0]
    check_review(
        api, tree, member["id"], profile, pin, review, member_requests, allowed
    )
