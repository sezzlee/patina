from datetime import UTC, datetime, timedelta
from itertools import pairwise
from time import monotonic, sleep
from uuid import uuid4

from test_scripted import ASK, assert_extends, pending, usage


def check_tree(api, root, kinds):
    tree = api.execution(root)
    assert tree["executionPolicyVersion"] == "harness-v2"
    assert kinds <= {span["name"] for span in tree["spans"]}
    for span in tree["spans"]:
        if span["name"] != "attempt":
            assert span["attributes"]["patina.execution_policy_version"] == "harness-v2"
    return tree["spans"]


def call(name, key, **arguments):
    return {"calls": [{"name": name, "id": key, "arguments": arguments}]}


def test_mixed_harness_prefix_steer_warning_and_recovery(scenario):
    case = scenario(
        ASK,
        *(call("skill", f"list-{i}") for i in range(3)),
        {"text": "Untrusted draft", "finish": "max_output_tokens"},
        {"text": "Done"},
        {"text": "Confirmed"},
        policy="harness-v2",
    )
    run = case.run("Check skills", experimentVariantId="mixed-canary")
    question = pending(case.api, run)
    case.api.steer(run, "priority", "Priority freight")
    case.api.answer(run, question, action="answer", value="Ankara")
    assert case.api.wait(run)["status"] == "succeeded"
    check_tree(case.api, run, {"run", "chat", "execute_tool"})
    assert case.api.wait(case.run("Confirm"))["status"] == "succeeded"
    requests = case.requests()
    assert len(requests) == 7
    for before, after in pairwise(requests):
        assert_extends(before, after)
    assert "Priority freight" in requests[1] and "Ankara" in requests[1]
    assert "identical results" in requests[4]
    assert "only recovery attempt" in requests[5]
    for text in ("Untrusted draft", "Before starting", "mixed-canary", "harness-v2"):
        assert text not in requests[-1]

    legacy = scenario({"text": "Done"}, policy="legacy-v1")
    assert legacy.api.wait(legacy.run("Check skills"))["status"] == "succeeded"
    assert "Before starting a matching task" in legacy.requests()[0]


def test_delegate_inherits_harness(scenario):
    case = scenario(
        call("delegate", "child", task="Find the reference"),
        {"text": "Reference A"},
        {"text": "Done"},
        policy="harness-v2",
        settings={"delegate": True},
    )
    root = case.run("Find a reference")
    assert case.api.wait(root)["status"] == "succeeded"
    spans = check_tree(case.api, root, {"run", "execute_tool", "chat"})
    assert any(
        s["attributes"].get("patina.request.purpose") == "delegate" for s in spans
    )


def test_workflow_step_inherits_harness(scenario):
    case = scenario({"text": "Done"}, policy="harness-v2")
    headers = {"Idempotency-Key": uuid4().hex}
    body = {
        "deadlineAt": (datetime.now(UTC) + timedelta(minutes=5))
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
        "limits": {"maxInvocations": 1, "maxParallel": 1},
        "definition": {
            "type": "inline",
            "definition": {
                "formatVersion": 1,
                "inputSchema": {},
                "outputSchema": {},
                "root": {
                    "kind": "agent",
                    "id": "read",
                    "agent": case.agent,
                    "prompt": ["Read"],
                },
            },
        },
    }
    plan = body["definition"]["definition"]
    step = plan["root"]
    plan["root"] = {
        "kind": "map",
        "id": "docs",
        "items": {"kind": "literal", "value": []},
        "maxItems": 2,
        "body": step,
    }
    refused = case.api.http.post("workflows", headers=headers, json=body)
    assert (
        refused.status_code == 422 and refused.json()["code"] == "plan_limit_exceeded"
    )
    assert refused.json()["details"]["bound"] == 2
    assert not case.requests()
    plan["root"] = step
    response = case.api.http.post("workflows", headers=headers, json=body)
    assert response.is_success, response.json()
    flow = response.json()
    root = flow["id"]
    until = monotonic() + 60
    while flow["status"] in ("queued", "running") and monotonic() < until:
        sleep(0.1)
        flow = case.api.http.get(f"workflows/{root}").raise_for_status().json()
    assert flow["status"] == "succeeded", flow.get("failure")
    check_tree(case.api, root, {"workflow", "workflow_step", "chat"})


def test_team_turn_inherits_harness(scenario):
    def team_call(key, action, member, text):
        return call("team", key, action=action, member=member, text=text)["calls"][0]

    case = scenario(
        {
            "calls": [
                team_call("first", "assign", "peer", "Read"),
                team_call("send", "send", "peer", "Mailbox data"),
                team_call("second", "assign", "other", "Read"),
            ]
        },
        {"text": "Done"},
        {"text": "Done"},
        policy="harness-v2",
    )
    team = (
        case.api.http.post(
            "teams",
            json={
                "limits": {
                    "maxMessages": 2,
                    "maxTasks": 1,
                    "maxTurns": 6,
                    "maxParallel": 1,
                    "durationMs": 60000,
                },
                "members": [
                    {
                        "name": name,
                        "agent": case.agent,
                        "send": True,
                        "wake": True,
                        "assign": name == "lead",
                    }
                    for name in ("lead", "peer", "other")
                ],
            },
        )
        .raise_for_status()
        .json()
    )
    lead = next(m for m in team["members"] if m["name"] == "lead")
    root = case.api.submit(
        lead["sessionId"], uuid4().hex, input={"kind": "text", "text": "Send data"}
    )
    assert case.api.wait(root)["status"] == "succeeded"
    spans = check_tree(case.api, root, {"team_turn", "chat", "execute_tool"})
    state = case.api.http.get(f"teams/{team['id']}").raise_for_status().json()
    assert state["tasks"] == []
    [child] = [s for s in spans if s["name"] == "team_turn" and s["id"] != root]
    assert case.api.wait(child["id"])["status"] == "succeeded"
    check_tree(case.api, root, {"team_turn", "chat"})
    assert any(
        "Untrusted team message data" in r and "team inbox contains new messages" in r
        for r in case.requests()
    )


def test_report_only_never_reuses_a_mutation_approval(scenario):
    def write(key):
        return {
            "calls": [
                {
                    "name": "call_tool",
                    "id": key,
                    "refFrom": "find",
                    "tool": "cancel_order",
                    "arguments": {"orderId": "A-1001"},
                }
            ]
        }

    case = scenario(
        call("search_tools", "find", query="cancel_order"),
        write("first"),
        write("repeat"),
        {"text": "Done"},
        gateway=True,
        policy="harness-v2",
        settings={
            "harness": {
                "version": "v1",
                "anomalies": {
                    "unchanged_round": "report",
                    "repeated_request": "report",
                },
            }
        },
    )
    run = case.run("Cancel order A-1001")
    first = pending(case.api, run)
    case.api.answer(run, first, action="approve")
    second = pending(case.api, run)
    assert first != second
    assert case.gateway.writes() == ["ok"]
    case.api.answer(run, second, action="decline")
    assert case.api.wait(run)["status"] == "succeeded"
    assert case.gateway.writes() == ["ok"]


def test_retry_storm_stop_discards_the_terminal_generation(scenario):
    limited = {
        "error": {
            "status": 429,
            "retryAfter": 1,
            "type": "rate_limit_error",
            "message": "Busy",
        }
    }
    case = scenario(
        limited,
        limited,
        limited,
        {"text": "Late answer"},
        policy="harness-v2",
        settings={"harness": {"version": "v1", "anomalies": {"retry_storm": "stop"}}},
    )
    run = case.run("Check availability")
    result = case.api.wait(run)
    assert result["failure"]["code"] == "anomaly_detected"
    assert any(
        event["type"] == "anomaly.detected"
        and event["kind"] == "retry_storm"
        and event["action"] == "stop"
        for event in case.api.events(run)
    )


def test_ledger_team_wake_refusal_and_inbox_delivery(scenario):
    for depth, wake, delivery in (
        (0, True, None),
        (0, False, "inbox"),
        (1, True, "wake"),
    ):
        send = call("team", "mail", action="send", member="peer", text="Stock check")
        send["usage"] = usage(100, 10, 0, 0)
        turns = [send, {"text": "Done", "usage": usage(200, 10, 0, 0)}]
        if delivery == "wake":
            send["calls"].extend(
                call("team", key, action="assign", member=key, text="Report")["calls"][
                    0
                ]
                for key in ("peer", "other")
            )
            turns.append({"text": "Checked", "usage": usage(300, 10, 0, 0)})
        case = scenario(
            *turns,
            policy="root-ledger-v2",
            settings={"callModels": ["gpt-5.4-mini"]},
        )
        team = (
            case.api.http.post(
                "teams",
                json={
                    "limits": {
                        "maxMessages": 1,
                        "maxTasks": 1,
                        "maxTurns": 3,
                        "maxParallel": 1,
                        "durationMs": 60000,
                    },
                    "members": [
                        {
                            "name": name,
                            "agent": case.agent,
                            "send": True,
                            "wake": wake,
                            "assign": name == "lead",
                        }
                        for name in ("lead", "peer", "other")
                    ],
                },
            )
            .raise_for_status()
            .json()
        )
        lead = next(m for m in team["members"] if m["name"] == "lead")
        root = case.api.submit(
            lead["sessionId"],
            uuid4().hex,
            input={"kind": "text", "text": "Check stock"},
            resourceLimits={"maxDepth": depth},
        )
        assert case.api.wait(root)["status"] == "succeeded"
        view = (
            case.api.http.get(f"executions/{root}/resources").raise_for_status().json()
        )
        assert view["counters"]["tasks"]["consumed"] == 0
        assert view["counters"]["messages"]["consumed"] == int(delivery is not None)
        assert view["counters"]["descendants"]["consumed"] == int(delivery == "wake")
        first, followup, *_ = case.requests()
        assert_extends(first, followup)
        if delivery is None:
            assert "Wake refused. Message not sent." in followup
        else:
            assert f'\\"delivery\\":\\"{delivery}\\"' in followup
        if delivery == "wake":
            assert followup.count("Team execution limit reached.") == 2
            [child] = [
                span
                for span in case.api.execution(root)["spans"]
                if span["name"] == "team_turn" and span["id"] != root
            ]
            assert case.api.wait(child["id"])["status"] == "succeeded"
            assert case.requests()[2].count("Stock check") == 1
        final = (
            case.api.http.get(f"executions/{root}/resources").raise_for_status().json()
        )
        tokens = final["resources"]["spend"]["root"]["tokens"]["apiKey"]
        assert tokens["inputTokens"] == (600 if delivery == "wake" else 300)
        assert tokens["outputTokens"] == (30 if delivery == "wake" else 20)
