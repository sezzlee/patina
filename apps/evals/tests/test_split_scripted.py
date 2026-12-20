"""One slot forces the parent to park before the scripted child can ask."""

import json
import tomllib
from time import monotonic, sleep
from uuid import uuid4

import httpx
import pytest
from test_scripted import ASK, assert_extends, usage

from patina_eval.client import Patina
from patina_eval.contract import HOME, Configuration
from patina_eval.evidence import summarize
from patina_eval.seed import API, seed

TASK = tomllib.loads((HOME / "manifests/scripted.toml").read_text())["split"]
CONFIG = Configuration.model_validate(TASK["configuration"])
PRIVATE = "Private loading dock assignment"
REPLY = "Dock 17"
ANSWER = "Loading dock confirmed"
resource_arms = pytest.mark.parametrize(
    "expanded", [False, True], ids=["default", "delegation-resources"]
)


def resource_settings(expanded):
    return {"delegationResources": True} if expanded else {}


def call(name, call_id, **arguments):
    return {
        "calls": [{"name": name, "id": call_id, "arguments": arguments}],
        "usage": usage(120, 16, 0, 0),
    }


def script(enabled):
    split = call(
        "children",
        "start",
        action="split",
        key="loading",
        tasks=[{"agent": "writer", "task": PRIVATE}],
    )
    final = {"text": "Complete", "usage": usage(180, 10, 0, 0)}
    if not enabled:
        # A provider may name a tool even when the declaration is absent.
        return [split, final]
    return [
        split,
        call("resources", "inspect"),
        call("children", "join", action="wait", key="loading"),
        ASK,
        {"text": ANSWER, "usage": usage(160, 10, 0, 0)},
        final,
    ]


def output(raw, call_id):
    [result] = [
        item["output"]
        for item in json.loads(raw)["input"]
        if item.get("type") == "function_call_output" and item["call_id"] == call_id
    ]
    return json.loads(result if isinstance(result, str) else result[0]["text"])


def wait_for_owner(api, root, deadline, *, asking):
    while monotonic() < deadline:
        view = api.wait(root, timeout=deadline - monotonic())
        if view["status"] != "waiting":
            assert not asking and view["status"] == "succeeded", view.get("failure")
            return view
        assert view["waitReason"] == "children"
        if asking and view["pendingInputs"]:
            return view
        sleep(0.1)
    raise TimeoutError("Split owner did not advance")


def answer_child(api, root, deadline):
    parent = wait_for_owner(api, root, deadline, asking=True)
    [pending] = parent["pendingInputs"]
    key = pending["inputId"]
    detail = api.input(root, key)
    assert detail["runId"] == root
    assert detail["origin"] == pending["origin"] == {"agent": "writer", "taskIndex": 0}
    assert detail["request"]["question"]["question"] == "Where should we deliver?"
    [child] = [
        s["id"]
        for s in api.execution(root)["spans"]
        if s["name"] == "run" and s.get("parentId") == root
    ]
    assert api.http.get(f"runs/{child}").status_code == 404
    assert api.http.get(f"runs/{child}/inputs/{key}").status_code == 404
    receipt = api.answer(root, key, action="answer", value=REPLY)
    assert receipt["runId"] == root and receipt["inputId"] == key
    return child, key


def check_join(api, root, child, key, requests, expanded):
    first, started, waiting, asking, answered, joined = requests
    for before, after in [
        (first, started),
        (started, waiting),
        (asking, answered),
        (waiting, joined),
    ]:
        assert_extends(before, after)
    assert output(started, "start") == {"key": "loading", "children": 1}
    assert "Owner-only reference" not in asking + answered
    assert PRIVATE in asking and REPLY in answered and REPLY not in joined
    assert output(joined, "join") == {
        "key": "loading",
        "remaining": 0,
        "results": [
            {"agent": "writer", "index": 0, "status": "succeeded", "text": ANSWER}
        ],
    }
    events = list(api.events(root))
    assert any(e.get("waitReason") == "children" for e in events)
    for kind in ("input.requested", "input.resolved"):
        assert [e["inputId"] for e in events if e["type"] == kind] == [key]
    public = json.dumps(events)
    for hidden in (PRIVATE, REPLY, ANSWER, child, "Where should we deliver?"):
        assert hidden not in public, "boundary: private child data in owner events"

    evidence = api.http.get(f"executions/{root}/resources").raise_for_status().json()
    shown = output(waiting, "inspect")
    assert shown["executionRootId"] == evidence["executionRootId"] == root
    for limit, value in TASK["limits"].items():
        assert shown["effectiveResourceLimits"][limit] == value
        assert evidence["effectiveResourceLimits"][limit] == value
    for counter, field in [
        ("children", "maxChildren"),
        ("descendants", "maxDescendants"),
    ]:
        ceiling = TASK["counters"][field]
        assert (
            evidence["counters"][counter]
            == shown["counters"][counter]
            == {
                "consumed": 1,
                "ceiling": ceiling,
            }
        )
        assert shown["resources"]["work"]["remaining" + counter.title()] == ceiling - 1
    assert (
        "Direct children available here 2."
        if expanded
        else "Children remaining here 2."
    ) in first
    assert ("Parallel slots available 0 of 1." in first) == expanded
    assert "Workflow calls remaining" not in first
    assert "Descendants remaining in this branch 2." in started
    assert ("Remaining depth 1." in asking) == (not expanded)
    assert ("Parallel slots in use 1 of 1." in asking) == (not expanded)
    assert "Direct children available" not in asking


def start_split(request, operator, listed, expanded):
    enabled = operator and listed
    name, secret, url, writer, _ = seed(
        script(enabled),
        model=CONFIG.model,
        policy=CONFIG.executionPolicyVersion,
        settings=resource_settings(expanded),
        split={**TASK, "enabled": operator},
    )
    api = Patina(API, secret, "synthetic", "tester")
    request.addfinalizer(api.close)
    definition = {
        "formatVersion": 1,
        "profile": {"id": name, "revision": CONFIG.profile_revision},
    }
    if listed:
        definition["tools"] = {
            "children": [
                {
                    "name": "writer",
                    "purpose": "Confirm a loading dock.",
                    "id": writer["entryId"],
                    "version": writer["version"],
                }
            ]
        }
    session = api.session({"type": "inline", "definition": definition})
    deadline = monotonic() + TASK["seconds"]
    config = (
        CONFIG.model_copy(update={"label": CONFIG.label + "-expanded"})
        if expanded
        else CONFIG
    )
    root = api.submit(
        session,
        uuid4().hex,
        experimentVariantId=config.label,
        input={"kind": "text", "text": "Owner-only reference A12"},
    )
    return api, root, url, deadline, config


@resource_arms
@pytest.mark.parametrize(
    "operator,listed", [(False, True), (True, False), (True, True)]
)
def test_split_owner_question(fixture_worker, request, operator, listed, expanded):
    api, root, url, deadline, config = start_split(request, operator, listed, expanded)
    enabled = operator and listed
    if enabled:
        child, key = answer_child(api, root, deadline)
    result = wait_for_owner(api, root, deadline, asking=False)
    assert result["result"]["text"] == "Complete"
    tree = api.execution(root)
    row = {"root_id": root}
    summarize(row, tree, result, config, "openai")
    assert row["totals_verified"] and not row["tokens"]["api_key"]["missing_calls"]
    requests = httpx.get(url, trust_env=False).raise_for_status().json()
    assert row["model_calls"] == len(requests) == (6 if enabled else 2)
    assert row["child_runs"] == int(enabled)
    runs = [s for s in tree["spans"] if s["name"] == "run"]
    assert {s["id"] for s in runs} == ({root, child} if enabled else {root})
    assert all(s["attributes"]["patina.status"] == "succeeded" for s in runs)
    for index, raw in enumerate(requests):
        offered = enabled and index not in (3, 4)
        tools = [t.get("name") for t in json.loads(raw)["tools"]]
        assert tools.count("children") == int(offered)
        assert ("Confirm a loading dock." in raw) == offered
    if enabled:
        check_join(api, root, child, key, requests, expanded)
    else:
        assert_extends(*requests)
        assert "Direct children available" not in requests[0]


@resource_arms
def test_delegate_observation_replays_across_turns(scenario, expanded):
    case = scenario(
        call("delegate", "review", task="Check the dock number."),
        {"text": "Dock 17", "usage": usage(110, 8, 0, 0)},
        {"text": "Reviewed", "usage": usage(170, 8, 0, 0)},
        {"text": "Confirmed", "usage": usage(210, 8, 0, 0)},
        policy=CONFIG.executionPolicyVersion,
        settings={
            "delegate": True,
            "callModels": [CONFIG.model],
            **resource_settings(expanded),
        },
    )
    root = case.run("Review dock 17.")
    assert case.api.wait(root)["result"]["text"] == "Reviewed"
    assert case.api.wait(case.run("Confirm receipt."))["result"]["text"] == "Confirmed"
    first, private, resumed, continued = case.requests()
    assert_extends(first, resumed)
    assert_extends(resumed, continued)
    assert ("Direct children available here" in first) == expanded
    assert ("Remaining depth 1." in first) == expanded
    assert ("Inline delegates share this run's slot." in first) == expanded
    assert "Workflow calls remaining" not in first
    assert "Direct children available here" not in private
    assert "Dock 17" in resumed


@resource_arms
def test_cancel_split_during_child_question(fixture_worker, request, expanded):
    api, root, url, deadline, _ = start_split(request, True, True, expanded)
    parent = wait_for_owner(api, root, deadline, asking=True)
    [pending] = parent["pendingInputs"]
    assert pending["origin"] == {"agent": "writer", "taskIndex": 0}
    api.cancel(root)
    while monotonic() < deadline:
        view = api.wait(root, timeout=deadline - monotonic())
        runs = [s for s in api.execution(root)["spans"] if s["name"] == "run"]
        if (
            view["status"] == "cancelled"
            and len(runs) == 2
            and all(s["attributes"]["patina.status"] == "cancelled" for s in runs)
        ):
            assert not view.get("pendingInputs")
            break
        sleep(0.1)
    else:
        raise TimeoutError("Split cancellation did not settle")
    first, started, waiting, asking = (
        httpx.get(url, trust_env=False).raise_for_status().json()
    )
    assert_extends(first, started)
    assert_extends(started, waiting)
    assert PRIVATE in asking
