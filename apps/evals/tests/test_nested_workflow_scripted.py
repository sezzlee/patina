"""An explicitly selected workflow shares one slot with its caller."""

import os
import tomllib
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime, timedelta
from time import monotonic, sleep
from uuid import uuid4

import httpx
import pytest
from conftest import gateway_host
from test_scripted import ASK, assert_extends, usage
from test_split_scripted import call, output, resource_arms, resource_settings

from patina_eval.client import Patina
from patina_eval.contract import HOME, Configuration
from patina_eval.evidence import summarize
from patina_eval.seed import API, seed
from patina_eval.suites.gateway import cases
from patina_eval.suites.interaction import confirmed_cancellation
from patina_eval.suites.mcp import grant as catalog_grant
from patina_eval.suites.orders import Orders, serve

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


def launch(api, caller, label, *, before=None, **options):
    body = {
        **options,
        "definition": {
            "type": "inline",
            "definition": {
                "formatVersion": 1,
                "inputSchema": {},
                "outputSchema": {"type": "string"},
                "root": {
                    "kind": "agent",
                    "id": "caller",
                    "agent": caller,
                    **({"gateway": True} if "toolGateway" in options else {}),
                    "prompt": ["Request a review."],
                },
            },
        },
        "input": {},
        "limits": {"maxInvocations": 2, "maxParallel": 1, "maxAttempts": 1},
        "experimentVariantId": label,
        "deadlineAt": (datetime.now(UTC) + timedelta(seconds=TASK["seconds"]))
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
    }
    if before:
        definition = body["definition"]["definition"]
        definition["root"] = {
            "kind": "sequence",
            "id": "steps",
            "steps": [before, definition["root"]],
        }
    deadline = monotonic() + TASK["seconds"]
    flow = (
        api.http.post("workflows", json=body, headers={"Idempotency-Key": uuid4().hex})
        .raise_for_status()
        .json()
    )
    return flow, deadline


def finish(api, flow, deadline):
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
    return flow


def submit(api, profile, caller, label):
    flow = finish(api, *launch(api, caller, label))
    path = f"workflows/{flow['id']}"
    assert flow["status"] == "succeeded", flow.get("failure")
    assert flow["result"] == "Complete"
    [step] = (
        api.http.get(path + "/invocations").raise_for_status().json()["invocations"]
    )
    assert step["profileId"] == profile and step["nodeId"] == "caller"
    assert step["profileRevision"] == CONFIG.profile_revision and step["attempts"] == 1
    return flow, step["runId"]


@resource_arms
@pytest.mark.parametrize("allowed", [True, False])
def test_workflow_step_uses_only_granted_pins(
    fixture_worker, request, allowed, expanded
):
    config = (
        CONFIG.model_copy(update={"label": CONFIG.label + "-expanded"})
        if expanded
        else CONFIG
    )
    profile, secret, url, review, _ = seed(
        script(allowed),
        model=CONFIG.model,
        settings=resource_settings(expanded),
        nested={**TASK, "allowed": allowed},
    )
    api = Patina(API, secret, "synthetic", "tester")
    request.addfinalizer(api.close)
    pin = {"type": "catalog", "id": review["entryId"], "version": review["version"]}
    flow, caller = submit(api, profile, agent(profile, pin), config.label)
    root = flow["id"]
    tree = api.execution(root)
    row = {"root_id": root}
    summarize(row, tree, flow, config, "openai", workflow=True)
    assert row["totals_verified"] and not row["tokens"]["api_key"]["missing_calls"]
    requests = httpx.get(url, trust_env=False).raise_for_status().json()
    assert len(requests) == row["model_calls"] == (4 if allowed else 3)
    assert ("Workflow attempt 1 of 1." in requests[0]) == expanded
    assert ("Workflow attempt 1/1;" in requests[0]) == (not expanded)
    check_review(api, tree, caller, profile, pin, review, requests, allowed, expanded)


def check_review(api, tree, caller, profile, pin, review, requests, allowed, expanded):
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
    assert ("Direct children available here 1." in first) == expanded
    assert ("Descendants remaining in this branch 2." in first) == expanded
    assert ("Parallel slots available 0 of 1." in first) == expanded
    assert first.count("Remaining depth 2.") == 1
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
    assert ("Direct children available here 0." in resumed) == expanded
    assert "Direct children available" not in inner[0]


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


@resource_arms
@pytest.mark.parametrize("allowed", [True, False])
def test_member_calls_pinned_review_while_lead_waits(
    fixture_worker, request, allowed, expanded
):
    # Hand-authored issue 21 case. The assignment replaces the outer workflow step.
    config = CONFIG.model_copy(
        update={"label": "team-member-review" + ("-expanded" if expanded else "")}
    )
    assign = call("team", "assign", action="assign", member="peer", text="Check dock")
    assign["calls"].extend(call("team", "join", action="wait")["calls"])
    final = {"text": "Reviewed", "usage": usage(240, 8, 0, 0)}
    profile, secret, url, review, _ = seed(
        [assign, *script(allowed), final],
        model=config.model,
        settings=resource_settings(expanded),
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
    assert ("Direct children available here 1." in first) == expanded
    check_review(
        api,
        tree,
        member["id"],
        profile,
        pin,
        review,
        member_requests,
        allowed,
        expanded,
    )


@resource_arms
def test_review_cannot_reenter_older_writer(fixture_worker, request, expanded):
    profile, secret, url, writer, _ = seed(
        script(False),
        model=CONFIG.model,
        settings=resource_settings(expanded),
        nested={**TASK, "allowed": True, "cycle": True},
    )
    api = Patina(API, secret, "synthetic", "tester")
    request.addfinalizer(api.close)
    assert writer["version"] == 2
    caller = {"type": "catalog", "id": writer["entryId"], "version": 2}
    flow, _ = submit(
        api, profile, caller, "cycle-expanded" if expanded else "cycle-default"
    )
    workflows = [
        s["id"] for s in api.execution(flow["id"])["spans"] if s["name"] == "workflow"
    ]
    assert workflows == [flow["id"]]
    first, discovered, refused = (
        httpx.get(url, trust_env=False).raise_for_status().json()
    )
    assert_extends(first, discovered)
    assert_extends(discovered, refused)
    assert output(discovered, "find")["tools"][0]["name"] == "review"
    assert ("Direct children available here 1." in first) == expanded
    assert "The workflow would repeat a workflow or agent in this branch." in refused


def first_invocation(api, workflow, deadline):
    path = f"workflows/{workflow}/invocations"
    while monotonic() < deadline:
        steps = api.http.get(path).raise_for_status().json()["invocations"]
        if steps and steps[0].get("runId"):
            [step] = steps
            return step["runId"]
        sleep(0.1)
    raise TimeoutError("Review did not start")


def waiting(api, workflow, reason, deadline):
    path = f"workflows/{workflow}/invocations"
    while monotonic() < deadline:
        [step] = api.http.get(path).raise_for_status().json()["invocations"]
        if step["status"] == "running" and step.get("waitReason") == reason:
            return step
        sleep(0.1)
    raise TimeoutError(f"Step of {workflow} never waited on {reason}")


def run_status(run, deadline):
    # /v1/runs hides workflow steps, so the final run status is read as the operator.
    with httpx.Client(
        base_url=f"{API}/admin/v1/",
        trust_env=False,
        headers={"Authorization": f"Bearer {os.environ['ADMIN_API_KEY']}"},
    ) as admin:
        while monotonic() < deadline:
            status = admin.get(f"runs/{run}").raise_for_status().json()["status"]
            if status not in ("queued", "running", "waiting"):
                return status
            sleep(0.1)
    raise TimeoutError(f"Run {run} still active")


@contextmanager
def inner_input(api, flow, deadline):
    path = f"workflows/{flow['id']}"
    try:
        caller = first_invocation(api, flow["id"], deadline)
        view = waiting(api, flow["id"], "workflow", deadline)
        assert not view.get("pendingInputs")
        inner = view["waitingWorkflowId"]
        leaf = first_invocation(api, inner, deadline)
        step = waiting(api, inner, "input", deadline)
        [item] = step["pendingInputs"]
        key = item["inputId"]
        assert step["runId"] == leaf
        assert api.http.get(f"runs/{caller}/inputs/{key}").status_code == 404
        yield caller, leaf, key
    finally:
        if api.http.get(path).raise_for_status().json()["status"] == "running":
            api.http.post(path + "/cancel").raise_for_status()


@resource_arms
def test_inner_question_belongs_to_the_visible_workflow_step(
    fixture_worker, request, expanded
):
    turns = script(True)
    turns.insert(2, ASK)
    profile, secret, url, review, _ = seed(
        turns,
        model=CONFIG.model,
        settings=resource_settings(expanded),
        nested={**TASK, "allowed": True},
    )
    api = Patina(API, secret, "synthetic", "tester")
    request.addfinalizer(api.close)
    pin = {"type": "catalog", "id": review["entryId"], "version": review["version"]}
    flow, deadline = launch(
        api,
        agent(profile, pin),
        "question-expanded" if expanded else "question-default",
    )
    with inner_input(api, flow, deadline) as (_, leaf, key):
        detail = api.input(leaf, key)
        assert detail["runId"] == leaf
        assert detail["request"]["question"]["question"] == "Where should we deliver?"
        receipt = api.answer(leaf, key, action="answer", value="Dock 17, gate B")
        assert receipt["runId"] == leaf
        assert finish(api, flow, deadline)["result"] == "Complete"
    first, discovered, asking, answered, joined = (
        httpx.get(url, trust_env=False).raise_for_status().json()
    )
    assert_extends(first, discovered)
    assert_extends(asking, answered)
    assert_extends(discovered, joined)
    assert ("Direct children available here 1." in first) == expanded
    assert "gate B" in answered and "gate B" not in joined
    assert output(joined, "invoke") == {"status": "succeeded", "result": "Dock 17"}


@resource_arms
def test_lost_nested_write_receipt_stops_caller(fixture_worker, request, expanded):
    # The signed order fixture commits once, then drops the acknowledgement.
    orders = Orders(next(c for c in cases() if c.flow == "uncertain"))
    stack = ExitStack()
    request.addfinalizer(stack.close)

    def gateway(key):
        stack.enter_context(serve([orders], API, key, gateway_host()))
        return orders

    write = call("call_tool", "write", orderId=orders.case.order)
    write["calls"][0].update(refFrom="lookup", tool="cancel_order")
    profile, secret, url, review, options = seed(
        [
            *script(True)[:2],
            call("search_tools", "lookup", query="cancel_order"),
            write,
        ],
        model=CONFIG.model,
        settings=resource_settings(expanded),
        nested={**TASK, "allowed": True},
        gateway=gateway,
    )
    api = Patina(API, secret, "synthetic", "tester")
    request.addfinalizer(api.close)
    pin = {"type": "catalog", "id": review["entryId"], "version": review["version"]}
    flow, deadline = launch(
        api,
        agent(profile, pin),
        "lost-receipt-expanded" if expanded else "lost-receipt-default",
        gatewayScopeId=str(uuid4()),
        toolGateway=catalog_grant(orders.token, orders.catalog_digest),
        **options,
    )
    with inner_input(api, flow, deadline) as (caller, leaf, key):
        detail = api.input(leaf, key)
        assert detail["request"]["source"] == "gateway"
        assert confirmed_cancellation(detail, orders.case.order)
        assert detail["catalogApproval"]["authorizationRevision"] == "v1"
        assert not orders.deliveries
        orders.approving = True
        api.answer(leaf, key, action="approve")
        status = run_status(leaf, deadline)
        assert orders.deliveries == [leaf]
        assert not orders.violation(leaf)
        assert orders.lost
        assert status == "needs_attention"
        assert finish(api, flow, deadline)["status"] == "failed"
        assert run_status(caller, deadline) == "needs_attention"
        assert orders.evidence(leaf, {}) == {"one_cancellation"}
    first, discovered, search, dispatched = (
        httpx.get(url, trust_env=False).raise_for_status().json()
    )
    assert_extends(first, discovered)
    assert_extends(search, dispatched)
    assert ("Direct children available here 1." in first) == expanded


def test_gateway_step_without_tool_capability_is_refused_before_model_work(scenario):
    case = scenario(
        {"text": "Unexpected model call"},
        discovery="direct",
        supports_tools=False,
        gateway_owns_writes=None,
    )
    with pytest.raises(httpx.HTTPStatusError) as refused:
        launch(
            case.api,
            case.agent,
            "gateway-without-tools",
            gatewayScopeId=str(uuid4()),
            toolGateway=catalog_grant(case.gateway.token, case.gateway.catalog_digest),
        )
    assert refused.value.response.status_code == 422
    assert refused.value.response.json()["code"] == "unsupported_capability"
    assert not case.requests()


def test_workflow_catalog_change_between_direct_read_and_agent(scenario):
    read = call("call_tool", "second")
    read["calls"][0].update(refFrom="find", tool="records.get")
    case = scenario(
        call("search_tools", "find"),
        read,
        {"text": "Read complete."},
        discovery="changing",
    )
    original = case.gateway.catalog_digest
    flow, deadline = launch(
        case.api,
        case.agent,
        "changing-offer",
        before={
            "kind": "tool",
            "id": "first",
            "target": {
                "source": "gateway",
                "sourceId": "records",
                "name": "records.get",
                "effect": "read",
                "inputSchema": {"type": "object", "additionalProperties": False},
            },
            "arguments": {"kind": "literal", "value": {}},
            "outputSchema": {},
            "timeoutMs": 5000,
            "maxOutputBytes": 4096,
        },
        policy={"version": 1, "tools": {"gateway": {"mode": "all"}}},
        gatewayScopeId=str(uuid4()),
        toolGateway=catalog_grant(case.gateway.token, original),
    )
    assert finish(case.api, flow, deadline)["status"] == "succeeded"
    assert case.gateway.catalog_digest != original
    first, listed, called = case.requests()
    assert_extends(first, listed)
    assert_extends(listed, called)
    assert "records.get" in listed and "fixture-record-731" in called
    assert "records.previous" not in listed and "records.recent" not in listed


def test_long_workflow_wait_renews_before_agent_resumes(scenario):
    read = call("call_tool", "read")
    read["calls"][0].update(refFrom="find", tool="records.get")
    case = scenario(
        ASK,
        call("search_tools", "find"),
        read,
        {"text": "Read complete."},
        discovery="direct",
    )
    api = case.api
    flow, deadline = launch(
        api,
        case.agent,
        "renew-after-expiry",
        policy={"version": 1, "tools": {"gateway": {"mode": "all"}}},
        gatewayScopeId=str(uuid4()),
        toolGateway=catalog_grant(case.gateway.token, case.gateway.catalog_digest),
    )
    path = f"workflows/{flow['id']}/gateway-grant"
    try:
        first_invocation(api, flow["id"], deadline)
        step = waiting(api, flow["id"], "input", deadline)
        [question] = step["pendingInputs"]
        expected = api.http.get(path).raise_for_status().json()
        token = case.gateway.expire_bearer(deadline)
        update = {"expected": expected, "productFence": 2, "token": token}
        renewed = api.http.post(path, json=update).raise_for_status().json()
        assert renewed == {**expected, "productFence": 2, "grantGeneration": 2}
        assert api.http.post(path, json=update).status_code == 409
        api.answer(
            step["runId"], question["inputId"], action="answer", value="Dock 17"
        )
        assert finish(api, flow, deadline)["status"] == "succeeded"
    finally:
        path = f"workflows/{flow['id']}"
        if api.http.get(path).raise_for_status().json()["status"] == "running":
            api.http.post(path + "/cancel").raise_for_status()
    first, resumed, listed, called = case.requests()
    assert_extends(first, resumed)
    assert_extends(resumed, listed)
    assert_extends(listed, called)
    assert "Dock 17" in resumed and "fixture-record-731" in called
