"""Hand-authored owner plans on the local Responses fixture, observed through /v1."""

import itertools
import json
import tomllib
from datetime import UTC, datetime, timedelta
from time import monotonic
from uuid import uuid4

import httpx
import pytest
from test_nested_workflow_scripted import finish as finish_workflow
from test_scripted import ASK, assert_extends, usage
from test_split_scripted import (
    ANSWER,
    PRIVATE,
    REPLY,
    answer_child,
    call,
    output,
    wait_for_owner,
)

from patina_eval.client import Patina
from patina_eval.contract import HOME, Configuration
from patina_eval.evidence import summarize
from patina_eval.seed import API, seed

TASK = tomllib.loads((HOME / "manifests/scripted.toml").read_text())["planning"]
CONFIG = Configuration.model_validate(TASK["configuration"])
FINAL = {"text": "Complete", "usage": usage(200, 12, 0, 0)}
OLD = "Obsolete loading instructions"
TOOLS = {"plan_read", "plan_amend", "plan_start"}


def amend(call_id, revision, text, width=1):
    return call(
        "plan_amend",
        call_id,
        baseRevision=revision,
        startedStages=0,
        remaining=[
            {
                "id": "review",
                "tasks": [
                    {"id": f"check_{i}", "agent": "writer", "task": text}
                    for i in range(width)
                ],
            }
        ],
    )


@pytest.fixture
def plan_run(fixture_worker, request):
    def start(turns, *, operator=True, agent=True, reuse=()):
        name, secret, url, writer, _ = seed(
            [*turns, *reuse],
            model=CONFIG.model,
            policy=CONFIG.executionPolicyVersion,
            split={
                **TASK,
                "enabled": True,
                "planning": operator,
                "publication": bool(reuse),
            },
        )
        api = Patina(API, secret, "synthetic", "tester")
        request.addfinalizer(api.close)
        tools = {
            "children": [
                {
                    "name": "writer",
                    "purpose": "Confirm a loading dock.",
                    "id": writer["entryId"],
                    "version": writer["version"],
                }
            ]
        }
        if agent:
            tools["planning"] = True
        session = api.session(
            {
                "type": "inline",
                "definition": {
                    "formatVersion": 1,
                    "profile": {"id": name, "revision": CONFIG.profile_revision},
                    "tools": tools,
                },
            }
        )
        deadline = monotonic() + TASK["seconds"]
        root = api.submit(
            session,
            uuid4().hex,
            experimentVariantId=CONFIG.label,
            input={"kind": "text", "text": "Owner-only reference A12"},
        )

        def finish(children=0):
            result = wait_for_owner(api, root, deadline, asking=False)
            assert result["result"]["text"] == "Complete"
            row = {"root_id": root}
            summarize(row, api.execution(root), result, CONFIG, "openai")
            requests = httpx.get(url, trust_env=False).raise_for_status().json()
            assert row["model_calls"] == len(requests) == len(turns)
            assert (
                row["totals_verified"] and not row["tokens"]["api_key"]["missing_calls"]
            )
            assert row["child_runs"] == children
            return requests

        return api, root, finish, url

    return start


def plans(api, root):
    return api.http.get(f"executions/{root}/plans").raise_for_status().json()["plans"]


def declared(raw):
    return {tool.get("name") for tool in json.loads(raw)["tools"]} & TOOLS


def test_replacement_admits_only_the_new_task_and_resumes_its_owner(plan_run):
    join = call("children", "join", action="wait")
    join["calls"][0]["groupFrom"] = "start"
    turns = [
        amend("first", 0, OLD),
        amend("change", 1, PRIVATE),
        call("resources", "limits"),
        call("plan_start", "start", baseRevision=2, stage="review"),
        join,
        ASK,
        {"text": ANSWER, "usage": usage(160, 10, 0, 0)},
        call("plan_read", "progress"),
        FINAL,
    ]
    api, root, finish, _ = plan_run(turns)
    child, key = answer_child(api, root, monotonic() + TASK["seconds"])
    requests = finish(1)
    owner = requests[:5] + requests[7:]
    for before, after in itertools.pairwise(owner):
        assert_extends(before, after)
    assert all(declared(r) == TOOLS for r in owner)
    asking, answered = requests[5:7]
    assert_extends(asking, answered)
    assert not declared(asking) and PRIVATE in asking and OLD not in asking
    assert "Owner-only reference" not in asking and REPLY in answered
    assert output(owner[2], "change")["revision"] == 2
    limits = output(owner[3], "limits")
    for name, value in TASK["limits"].items():
        assert limits["effectiveResourceLimits"][name] == value
    assert limits["planning"]["reserved"]["children"] == 1
    assert limits["planning"]["reserved"]["modelCalls"] == 2
    assert output(owner[4], "start")["key"] == output(owner[5], "join")["key"]
    assert output(owner[5], "join")["results"][0]["text"] == ANSWER
    assert output(owner[6], "progress")["position"] == "complete"
    [head] = plans(api, root)
    assert head["ownerNodeId"] == head["visibleRunId"] == root
    assert head["activeRevision"] == 2 and head["state"] == "closed"
    path = f"executions/{root}/plans/{head['planId']}"
    detail = api.http.get(path).raise_for_status().json()
    [attempt] = detail["progress"]["attempts"]
    assert attempt["childNodeId"] == child and attempt["startedRevision"] == 2
    assert not attempt["pendingInputIds"]
    assert detail["revision"]["stages"][0]["tasks"][0]["task"] == PRIVATE
    events = list(api.events(root))
    assert [e["type"] for e in events if e["type"].startswith("plan.")] == [
        "plan.created",
        "plan.amended",
        "plan.stage.started",
        "plan.step.completed",
        "plan.completed",
    ]
    assert [e["inputId"] for e in events if e["type"] == "input.requested"] == [key]
    for secret in (PRIVATE, OLD, REPLY, ANSWER):
        assert secret not in json.dumps(events), "boundary: child content in telemetry"


@pytest.mark.parametrize("operator,agent", [(True, False), (False, True)])
def test_missing_opt_in_blocks_fabricated_writes(plan_run, operator, agent):
    api, root, finish, _ = plan_run(
        [amend("forged", 0, PRIVATE), FINAL], operator=operator, agent=agent
    )
    before, after = finish()
    assert_extends(before, after)
    assert not declared(before) and "Planning is available" not in before
    assert not plans(api, root), "boundary: unauthorized plan"


def test_limit_and_stale_requests_preserve_the_last_accepted_revision(plan_run):
    api, root, finish, _ = plan_run(
        [
            amend("wide", 0, PRIVATE, 3),
            amend("first", 0, OLD),
            amend("stale", 0, PRIVATE),
            FINAL,
        ]
    )
    requests = finish()
    limit = output(requests[1], "wide")
    assert limit == {
        "status": "rejected",
        "code": "plan_limit_exceeded",
        "dimension": "children",
        "required": 3,
        "available": 2,
    }
    assert output(requests[3], "stale")["code"] == "revision_conflict"
    [plan] = plans(api, root)
    assert plan["activeRevision"] == 1 and plan["abandonedStages"] == ["review"]
    assert not plan["startedStages"]
    assert not any(e["type"] == "plan.stage.started" for e in api.events(root))


def test_owner_can_answer_without_creating_a_plan(plan_run):
    api, root, finish, _ = plan_run([FINAL])
    [first] = finish()
    assert declared(first) == TOOLS
    assert not plans(api, root)


def test_published_plan_renders_and_answers_for_a_different_customer(plan_run):
    join = call("children", "join", action="wait")
    join["calls"][0]["groupFrom"] = "start"
    turns = [
        amend("first", 0, PRIVATE),
        call("plan_start", "start", baseRevision=1, stage="review"),
        join,
        {"text": ANSWER, "usage": usage(160, 10, 0, 0)},
        FINAL,
    ]
    expected = "Dock 29 for B34"
    api, root, finish, url = plan_run(
        turns, reuse=[{"text": expected, "usage": usage(100, 8, 0, 0)}]
    )
    finish(1)
    [head] = plans(api, root)
    path = f"executions/{root}/plans/{head['planId']}/publication"
    mapping = {
        "revision": head["activeRevision"],
        "destination": {"type": "create", "name": "dock", "displayName": "Dock"},
        "templates": [
            {
                "slot": "task_1_1",
                "parts": [
                    {
                        "type": "text",
                        "text": "Confirm dock for ",
                        "applicationAuthored": True,
                    },
                    {"type": "input", "name": "customer"},
                ],
            }
        ],
    }
    review = api.http.post(path + "/preview", json=mapping).raise_for_status().json()
    assert review["valid"]
    version = (
        api.http.post(
            path,
            headers={"Idempotency-Key": uuid4().hex},
            json={
                **mapping,
                "approval": {"approved": True, "previewToken": review["previewToken"]},
            },
        )
        .raise_for_status()
        .json()["version"]
    )
    assert version["digest"] == review["definitionDigest"]
    body = {
        "definition": {
            "type": "catalog",
            "id": version["entryId"],
            "version": version["version"],
        },
        "input": {"customer": "B34"},
        "limits": {"maxInvocations": 1, "maxParallel": 1, "maxAttempts": 1},
        "experimentVariantId": CONFIG.label,
        "deadlineAt": (datetime.now(UTC) + timedelta(seconds=TASK["seconds"]))
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
    }
    flow = (
        api.http.post("workflows", json=body, headers={"Idempotency-Key": uuid4().hex})
        .raise_for_status()
        .json()
    )
    flow = finish_workflow(api, flow, monotonic() + TASK["seconds"])
    assert flow["status"] == "succeeded" and flow["result"] == [expected]
    [step] = (
        api.http.get(f"workflows/{flow['id']}/invocations")
        .raise_for_status()
        .json()["invocations"]
    )
    assert step["profileRevision"] == 1 and step["attempts"] == 1
    row = {"root_id": flow["id"]}
    summarize(row, api.execution(flow["id"]), flow, CONFIG, "openai", workflow=True)
    requests = httpx.get(url, trust_env=False).raise_for_status().json()
    assert (
        row["totals_verified"] and row["model_calls"] == len(requests) - len(turns) == 1
    )
    assert "Confirm dock for B34" in requests[-1]
    assert all(
        value not in requests[-1]
        for value in (PRIVATE, ANSWER, "Owner-only reference A12")
    )
