import json
from decimal import Decimal
from hashlib import sha256
from itertools import pairwise

import pytest

from patina_eval.suites.interaction import confirmed_cancellation


def usage(total, output, read, write):
    return {
        "input_tokens": total,
        "output_tokens": output,
        "total_tokens": total + output,
        "input_tokens_details": {"cached_tokens": read, "cache_write_tokens": write},
    }


ASK = {
    "calls": [
        {
            "id": "call_ask",
            "name": "ask_user",
            "arguments": {
                "questions": [{"kind": "text", "question": "Where should we deliver?"}]
            },
        }
    ],
    "usage": usage(120, 16, 45, 15),
}


def pending(api, run):
    snapshot = api.wait(run)
    assert snapshot["status"] == "waiting", snapshot.get("failure")
    assert snapshot["waitReason"] == "input"
    [item] = snapshot["pendingInputs"]
    return item["inputId"]


def chats(api, run):
    tree = api.execution(run)
    assert tree["rootId"] == run
    attempts = {
        s["id"]
        for s in tree["spans"]
        if s["name"] == "attempt" and s["parentId"] == run
    }
    calls = [s for s in tree["spans"] if s["name"] == "chat"]
    for span in calls:
        assert span["parentId"] in attempts
        assert span["attributes"]["patina.root.id"] == run
        assert span["attributes"]["patina.credential.kind"] == "api_key"
    return [s["attributes"] for s in calls]


def assert_extends(before, after):
    # Compare the original HTTP bytes on both sides of the growing input array.
    pos = before.index('"input":') + len('"input":')
    _, end = json.JSONDecoder().raw_decode(before, pos)
    prefix_matches = after.startswith(before[: end - 1] + ",")
    suffix_matches = after.endswith(before[end - 1 :])
    assert prefix_matches and suffix_matches, (
        "Provider request changed before or outside appended input"
    )


def assert_prefix_measurement(raw, call):
    body = json.loads(raw)
    parts = [*body["tools"]]
    for key in ("instructions", "reasoning", "text", "tool_choice"):
        if key in body:
            parts.append(body[key])
    parts.extend(body["input"])
    prefix = b"".join(
        json.dumps(part, ensure_ascii=False, separators=(",", ":")).encode()
        for part in parts
    )
    assert call["patina.prefix.bytes"] == len(prefix)
    assert call["patina.prefix.sha256"] == sha256(prefix).hexdigest()


def test_problem_is_visible_without_ending_the_run(scenario):
    report = {"category": "missing_input", "message": "No delivery address"}
    case = scenario(
        {
            "calls": [{"id": "issue", "name": "report_problem", "arguments": report}],
            "usage": usage(120, 16, 0, 0),
        },
        {"text": "Draft saved", "usage": usage(180, 10, 0, 0)},
    )
    run = case.run("Draft a shipment")
    assert case.api.wait(run)["status"] == "succeeded"
    [event] = [e for e in case.api.events(run) if e["type"] == "problem.reported"]
    assert {key: event[key] for key in report} == report
    first, second = case.requests()
    assert "report_problem" in [tool["name"] for tool in json.loads(first)["tools"]]
    assert_extends(first, second)


def test_ask_steer_replay_and_accounting(scenario):
    case = scenario(
        ASK,
        {"chunks": ["Parcel ", "booked."], "usage": usage(245, 12, 90, 20)},
        {"text": "Confirmed.", "usage": usage(300, 9, 0, 0)},
    )
    api = case.api
    run = case.run("Book a shipment", experimentVariantId="attribution-canary")
    input_id = pending(api, run)
    assert (
        api.input(run, input_id)["request"]["question"]["question"]
        == "Where should we deliver?"
    )
    message = api.steer(run, "priority", "Send by rail")
    api.answer(run, input_id, action="answer", value="Ankara")
    result = api.wait(run)
    assert result["status"] == "succeeded", result.get("failure")
    events = list(api.events(run))
    assert events[-1]["type"] == "run.succeeded"
    assert (
        "".join(e["delta"] for e in events if e["type"] == "text.delta")
        == result["result"]["text"]
        == "Parcel booked."
    )
    assert [e["messageId"] for e in events if e["type"] == "message.applied"] == [
        message["messageId"]
    ]
    assert [e["inputId"] for e in events if e["type"] == "input.resolved"] == [input_id]
    next_run = case.run("Confirm the booking")
    assert api.wait(next_run)["status"] == "succeeded"
    first, resumed, continued = case.requests()
    assert_extends(first, resumed)
    assert_extends(resumed, continued)
    body = json.loads(first)
    assert body["stream"] is True and body["model"] == "gpt-5.4-mini"
    assert len(body["prompt_cache_key"]) == 64
    assert "ask_user" in [tool["name"] for tool in body["tools"]]
    assert "Book a shipment" in first
    assert "attribution-canary" not in continued and "root-ledger-v2" not in continued
    assert (
        continued.index("Ankara")
        < continued.index("Send by rail")
        < continued.index("Parcel booked.")
        < continued.index("Confirm the booking")
    )
    assert continued.count("Send by rail") == 1
    assert api.execution(run)["experimentVariantId"] == "attribution-canary"
    [follow_up] = chats(api, next_run)
    assert_prefix_measurement(continued, follow_up)
    calls = sorted(chats(api, run), key=lambda c: c["gen_ai.usage.input_tokens"])
    assert len(calls) == 2
    assert_prefix_measurement(first, calls[0])
    assert_prefix_measurement(resumed, calls[1])
    for call, counts in zip(
        calls, [(120, 16, 45, 15, 60), (245, 12, 90, 20, 135)], strict=True
    ):
        assert (
            call["gen_ai.usage.input_tokens"],
            call["gen_ai.usage.output_tokens"],
            call["gen_ai.usage.cache_read.input_tokens"],
            call["gen_ai.usage.cache_write.input_tokens"],
            call["patina.usage.uncached_input_tokens"],
        ) == counts
        assert call["gen_ai.response.finish_reasons"] == ["completed"]
        assert call["patina.cost.status"] == "exact"
        assert call["patina.usage.complete"]
    assert calls[0]["patina.prefix.bytes"] < calls[1]["patina.prefix.bytes"]
    totals = result["usage"]
    assert (
        totals["inputTokens"],
        totals["outputTokens"],
        totals["cachedInputTokens"],
    ) == (365, 28, 135)
    # usage.reported is cumulative. Reconcile only the final observation.
    observations = [
        e["usage"]["observation"] for e in events if e["type"] == "usage.reported"
    ]
    final = totals["observation"]
    assert observations[-1] == final
    assert final["basis"] == "run_cumulative" and final["finality"] == "final"
    assert final["coverage"] == "complete"
    assert (
        final["inputTotalTokens"],
        final["outputTotalTokens"],
        final["cacheReadTokens"],
        final["cacheWriteTokens"],
        final["inputUncachedTokens"],
    ) == (365, 28, 135, 35, 195)
    assert (
        Decimal(totals["costUsd"])
        == sum(Decimal(c["patina.cost.usd"]) for c in calls)
        > 0
    )


def test_retry_and_missing_usage(scenario):
    case = scenario(
        {
            "error": {
                "status": 429,
                "retryAfter": 1,
                "type": "rate_limit_error",
                "message": "Busy",
            }
        },
        {"text": "Available"},
    )
    run = case.run("Check availability")
    result = case.api.wait(run)
    assert result["status"] == "succeeded"
    initial, retry = case.requests()
    assert sha256(initial.encode()).digest() == sha256(retry.encode()).digest()
    calls = chats(case.api, run)
    assert len(calls) == 2
    assert {c["patina.stop_reason"] for c in calls} == {"request_error", "completed"}
    [missing] = [c for c in calls if c["patina.stop_reason"] == "completed"]
    assert not missing["patina.usage.complete"]
    assert missing["gen_ai.usage.input_tokens"] is None
    assert missing["patina.cost.status"] == "missing"
    # The usage report stays incomplete. Spend includes the prompt estimate.
    assert result["usage"].get("costUsd") is None
    view = case.api.http.get(f"executions/{run}/resources").raise_for_status().json()
    spend = view["resources"]["spend"]["root"]
    assert spend["usd"] == spend["estimatedUsd"] > 0


def test_cancel_parked_root(scenario):
    case = scenario(ASK, {"text": "Continued", "usage": usage(180, 8, 0, 0)})
    run = case.run("Arrange delivery")
    pending(case.api, run)
    case.api.cancel(run)
    assert case.api.wait(run)["status"] == "cancelled"
    types = [e["type"] for e in case.api.events(run)]
    assert types.count("run.cancelled") == types.count("input.resolved") == 1
    assert len(case.requests()) == 1
    assert case.api.wait(case.run("Continue delivery"))["status"] == "succeeded"
    _, continued = case.requests()
    items = json.loads(continued)["input"]
    assert [
        item.get("type") for item in items if item.get("call_id") == "call_ask"
    ] == ["function_call", "function_call_output"]
    assert "This turn ended without an answer: the run was cancelled." in continued
    assert continued.index("the run was cancelled.") < continued.index(
        "Continue delivery"
    )


def cancel_order_scenario(scenario, *, gateway_owns_writes=False):
    return scenario(
        {
            "usage": usage(170, 14, 0, 0),
            "calls": [
                {
                    "id": "find",
                    "name": "search_tools",
                    "arguments": {"query": "cancel_order"},
                }
            ],
        },
        {
            "usage": usage(240, 25, 0, 0),
            "calls": [
                {
                    "id": "write",
                    "name": "call_tool",
                    "refFrom": "find",
                    "tool": "cancel_order",
                    "arguments": {"orderId": "A-1001"},
                }
            ],
        },
        {"text": "Order cancelled.", "usage": usage(390, 12, 0, 0)},
        gateway=True,
        gateway_owns_writes=gateway_owns_writes,
    )


@pytest.mark.parametrize("owned", [True, None], ids=["explicit", "no-policy"])
def test_gateway_owned_write_without_input(scenario, owned):
    case = cancel_order_scenario(scenario, gateway_owns_writes=owned)
    api = case.api
    run = case.run("Cancel order A-1001")
    assert api.wait(run)["status"] == "succeeded"
    assert all(event["type"] != "input.requested" for event in api.events(run))
    assert case.gateway.writes() == ["ok"]
    search, write, result = case.requests()
    assert_extends(search, write)
    assert_extends(write, result)


def test_approval_replay_sends_one_write(scenario):
    case = cancel_order_scenario(scenario)
    api = case.api
    run = case.run("Cancel order A-1001")
    input_id = pending(api, run)
    detail = api.input(run, input_id)
    assert detail["request"]["tool"] and detail["request"]["tool"] != "cancel_order"
    assert confirmed_cancellation(detail, "A-1001")
    assert case.gateway.writes() == []
    receipt = api.answer(run, input_id, action="approve")
    result = api.wait(run)
    assert result["status"] == "succeeded", result.get("failure")
    # Replay after the effect has settled, independent of worker scheduling.
    assert api.answer(run, input_id, action="approve") == receipt
    assert api.wait(run)["status"] == "succeeded"
    assert case.gateway.writes() == ["ok"]
    search, write, resumed = case.requests()
    assert_extends(search, write)
    assert_extends(write, resumed)
    [outcome] = [
        item["output"]
        for item in json.loads(resumed)["input"]
        if item.get("type") == "function_call_output" and item["call_id"] == "write"
    ]
    assert "cancelled" in str(outcome) and "A-1001" in str(outcome)


def test_rejected_history_repair_is_metered_and_replayed(scenario):
    case = scenario(
        ASK,
        {"error": {"status": 503, "type": "server_error", "message": "Unavailable"}},
        {
            "error": {
                "status": 400,
                "type": "invalid_request_error",
                "message": "Invalid result",
            }
        },
        {"text": "Recovered", "usage": usage(210, 8, 0, 0)},
        {"text": "Confirmed", "usage": usage(260, 9, 0, 0)},
    )
    api = case.api
    first = case.run("Arrange delivery")
    api.answer(first, pending(api, first), action="answer", value="Ankara")
    assert api.wait(first)["status"] == "failed"
    run = case.run("Continue delivery")
    assert api.wait(run)["status"] == "succeeded"
    calls = chats(api, run)
    assert len(calls) == 2
    assert {c["patina.stop_reason"] for c in calls} == {"request_error", "completed"}
    assert api.wait(case.run("Confirm delivery"))["status"] == "succeeded"
    _, _, rejected, retry, continued = case.requests()
    assert "Ankara" in rejected and "Ankara" not in retry
    assert "Result omitted:" in retry and "Continue delivery" in retry
    assert_extends(retry, continued)


def test_rejection_is_terminal_and_sanitized(scenario):
    case = scenario(
        {
            "error": {
                "status": 400,
                "type": "invalid_request_error",
                "message": "synthetic-diagnostic",
            }
        }
    )
    run = case.run("Check a rejected request")
    snapshot = case.api.wait(run)
    assert snapshot["status"] == "failed"
    assert snapshot["failure"]["code"] == "provider_error"
    assert "synthetic-diagnostic" not in json.dumps(snapshot)
    assert len(case.requests()) == 1


def test_incomplete_call_never_opens_input(scenario):
    case = scenario(
        {
            "finish": "max_output_tokens",
            "calls": [
                {
                    "name": "ask_user",
                    "id": "cut",
                    "status": "in_progress",
                    "arguments": ASK["calls"][0]["arguments"],
                }
            ],
            "usage": usage(90, 1024, 10, 0),
        },
        {"text": "Recovered", "usage": usage(180, 8, 0, 0)},
    )
    run = case.run("Check an interrupted question")
    result = case.api.wait(run)
    assert result["status"] == "succeeded", result.get("failure")
    assert result["result"]["text"] == "Recovered"
    assert len(case.requests()) == 2
    assert not any(event["type"] == "input.requested" for event in case.api.events(run))
    assert any(
        call["patina.truncated"]
        and call["gen_ai.response.finish_reasons"] == ["max_output_tokens"]
        for call in chats(case.api, run)
    )


def test_ledger_retry_and_inspection_share_one_budget(scenario):
    case = scenario(
        {
            "error": {
                "status": 429,
                "retryAfter": 1,
                "type": "rate_limit_error",
                "message": "Busy",
            }
        },
        {
            "calls": [{"id": "inspect", "name": "resources", "arguments": {}}],
            "usage": usage(150, 10, 0, 0),
        },
        {"text": "Ready", "usage": usage(300, 20, 0, 0)},
    )
    run = case.run("Check the available resources", resourceLimits={"maxModelTurns": 2})
    result = case.api.wait(run)
    assert result["status"] == "succeeded", result.get("failure")
    first, retry, fresh = case.requests()
    assert first == retry
    assert "Model turns remaining: 2." in first
    assert "Model turns remaining: 1." in fresh
    assert_extends(retry, fresh)
    view = case.api.http.get(f"executions/{run}/resources").raise_for_status().json()
    assert view["executionNodeId"] == view["executionRootId"] == run
    resources = view["resources"]
    tokens = resources["spend"]["root"]["tokens"]["apiKey"]
    assert (tokens["inputTokens"], tokens["outputTokens"]) == (450, 30)
    assert len(chats(case.api, run)) == 3
    assert resources["work"]["remainingModelTurns"] == 0


def test_ledger_delegate_is_private_and_refusals_spend_no_child_turn(scenario):
    allowed = {"delegate": True, "callModels": ["gpt-5.4-mini"]}
    for max_depth, settings, refusal in (
        (0, allowed, "call_depth_exceeded"),
        (1, {"delegate": True}, "authority_exceeded"),
        (1, allowed, None),
    ):
        admitted = int(refusal is None)
        turns = [
            {
                "calls": [
                    {
                        "id": "check",
                        "name": "delegate",
                        "arguments": {"task": "Check stock"},
                    }
                ],
                "usage": usage(100, 10, 0, 0),
            },
        ]
        if admitted:
            turns.append({"text": "Stock verified", "usage": usage(200, 10, 0, 0)})
        case = scenario(
            *turns,
            {"text": "Done", "usage": usage(300, 10, 0, 0)},
            settings=settings,
        )
        run = case.run("Check stock", resourceLimits={"maxDepth": max_depth})
        result = case.api.wait(run)
        assert result["status"] == "succeeded", result.get("failure")
        requests = case.requests()
        assert len(requests) == 2 + admitted
        events = list(case.api.events(run))
        started = [e for e in events if e["type"] == "subagent.started"]
        assert len(started) == admitted
        if admitted:
            assert "Stock verified" in requests[-1]
            assert "Delegated turns remaining" not in requests[-1]
            node = started[0]["executionNodeId"]
        else:
            assert refusal in requests[-1]
            node = run
        view = (
            case.api.http.get(f"executions/{run}/resources", params={"nodeId": node})
            .raise_for_status()
            .json()
        )
        assert view["resources"]["work"]["depth"] == admitted
        spend = view["resources"]["spend"]
        root = spend["root"]["tokens"]["apiKey"]
        assert root["inputTokens"] == 400 + admitted * 200
        assert root["outputTokens"] == 20 + admitted * 10
        node_tokens = spend["node"]["tokens"]["apiKey"]
        assert node_tokens["inputTokens"] == (200 if admitted else 400)
        updates = [e["spend"] for e in events if e["type"] == "spend.updated"]
        assert updates[-1]["root"] == spend["root"]


def test_ledger_turn_exhaustion_stops_before_another_send(scenario):
    case = scenario(
        {
            "calls": [{"id": "inspect", "name": "resources", "arguments": {}}],
            "usage": usage(150, 10, 0, 0),
        },
        {"text": "Ready", "usage": usage(300, 20, 0, 0)},
    )
    run = case.run("Check the available resources", resourceLimits={"maxModelTurns": 1})
    result = case.api.wait(run)
    assert result["status"] == "waiting"
    assert result["waitReason"] == "limit"
    assert result["limit"] == {"reason": "model_calls"}
    assert len(case.requests()) == 1
    for code in (202, 200):
        reply = case.api.http.post(
            f"runs/{run}/resume",
            headers={"Idempotency-Key": "one-more"},
            json={"extraModelCalls": 1},
        )
        assert reply.status_code == code
        assert reply.json() == {"runId": run}
    assert case.api.wait(run)["status"] == "succeeded"
    assert len(case.requests()) == 2


def test_provider_credit_waits_for_operator_resume(scenario):
    case = scenario(
        {"error": {"status": 429, "type": "insufficient_quota", "message": "Quota"}},
        {"text": "Ready", "usage": usage(100, 10, 0, 0)},
    )
    run = case.run("Check availability")
    result = case.api.wait(run)
    assert result["waitReason"] == "limit"
    assert result["limit"]["reason"] == "provider_credit"
    assert len(case.requests()) == 1
    denied = case.api.http.post(
        f"runs/{run}/resume",
        headers={"Idempotency-Key": "funded"},
        json={},
    )
    assert denied.status_code == 409
    assert case.api.wait(run)["limit"] == result["limit"]
    assert len(case.requests()) == 1


def test_ledger_human_pause_preserves_prefix_across_runs(scenario):
    case = scenario(
        ASK,
        {"text": "Booked.", "usage": usage(200, 8, 0, 0)},
        {"text": "Confirmed.", "usage": usage(300, 8, 0, 0)},
    )
    run = case.run("Book a shipment")
    question = pending(case.api, run)
    view = case.api.http.get(f"executions/{run}/resources").raise_for_status().json()
    assert view["resources"]["time"]["pausedForHuman"]
    assert view["resources"]["work"]["activeSlots"] == 0
    case.api.answer(run, question, action="answer", value="Ankara")
    assert case.api.wait(run)["status"] == "succeeded"
    other = case.run("Confirm the booking")
    assert case.api.wait(other)["executionRootId"] == other != run
    first, resumed, continued = case.requests()
    assert_extends(first, resumed)
    assert_extends(resumed, continued)


@pytest.mark.parametrize(
    "mode,targets",
    [("wrapper", ["find_records", "invoke_record"]), ("direct", ["records.get"])],
)
def test_record_discovery_reaches_same_record_with_one_less_gateway_call(
    scenario, mode, targets
):
    script = [{"calls": [{"name": "search_tools", "id": "find", "arguments": {}}]}]
    for index, target in enumerate(targets):
        script.append(
            {
                "calls": [
                    {
                        "name": "call_tool",
                        "id": f"read{index}",
                        "refFrom": "find",
                        "tool": target,
                        "arguments": {"name": "records.get"}
                        if mode == "wrapper"
                        else {},
                    }
                ]
            }
        )
    script.append({"text": "Read complete."})
    case = scenario(*script, discovery=mode)
    run = case.run("Read the record")
    assert case.api.wait(run)["status"] == "succeeded"
    requests = case.requests()
    assert len(requests) == (4 if mode == "wrapper" else 3)
    assert "fixture-record-731" in requests[-1]
    for before, after in pairwise(requests):
        assert_extends(before, after)
    if mode == "wrapper":
        assert "records.get" in requests[2]
        assert "fixture-record-731" not in requests[2]
    else:
        assert "records.get" in requests[1]
        assert "records.get" not in json.dumps(list(case.api.events(run)))
    calls = [
        row["outcome"]
        for line in case.gateway.log.read_text().splitlines()
        if (row := json.loads(line)).get("method") == "tools/call"
    ]
    assert calls == (["ok", "ok"] if mode == "wrapper" else ["ok"])


def test_unavailable_gateway_tool_is_reported_only_to_the_application(scenario):
    case = scenario({"text": "Ready."}, discovery="direct")
    case.session = case.api.session(
        case.agent,
        policy={
            "version": 1,
            "tools": {
                "gateway": {
                    "mode": "allowlist",
                    "tools": ["records.get", "records.missing"],
                }
            },
        },
    )
    run = case.run("Read the record")
    snapshot = case.api.wait(run)
    assert snapshot["status"] == "succeeded"
    assert snapshot["unavailableTools"] == [
        {"name": "records.missing", "reason": "not_offered"}
    ]
    [request] = case.requests()
    assert "records.missing" not in request
    assert "unavailableTools" not in request


def test_catalog_change_removes_a_pinned_read_without_adding_its_replacement(scenario):
    case = scenario(
        {"calls": [{"name": "search_tools", "id": "find", "arguments": {}}]},
        {
            "calls": [
                {
                    "name": "call_tool",
                    "id": key,
                    "refFrom": "find",
                    "tool": tool,
                    "arguments": {},
                }
                for key, tool in [
                    ("first", "records.get"),
                    ("removed", "records.previous"),
                ]
            ]
        },
        {"calls": [{"name": "search_tools", "id": "refresh", "arguments": {}}]},
        {"text": "Read complete."},
        {"calls": [{"name": "search_tools", "id": "next", "arguments": {}}]},
        {"text": "Search complete."},
        discovery="changing",
    )
    run = case.run("Read both records")
    assert case.api.wait(run)["status"] == "succeeded"
    requests = case.requests()
    initial, listed, changed, refreshed = requests
    assert_extends(initial, listed)
    assert_extends(changed, refreshed)
    assert "records.previous" in listed
    assert all("records.recent" not in request for request in requests)
    for request in (changed, refreshed):
        assert "records.get" in request
        assert "records.previous" not in request
    outputs = {
        item["call_id"]: str(item["output"])
        for item in json.loads(refreshed)["input"]
        if item.get("type") == "function_call_output"
    }
    assert "records.get" in outputs["find"]
    assert "records.get" in outputs["refresh"]
    assert "fixture-record-731" in outputs["first"]
    assert "Tool unavailable. Search again with search_tools." in outputs["removed"]
    calls = [
        (row.get("tool"), row["outcome"])
        for line in case.gateway.log.read_text().splitlines()
        if (row := json.loads(line)).get("method") == "tools/call"
    ]
    assert calls == [("records.get", "ok")]

    second = case.run("List the current records")
    assert case.api.wait(second)["status"] == "succeeded"
    continued, listed_again = case.requests()[len(requests) :]
    assert_extends(continued, listed_again)
    assert "records.recent" in listed_again and "records.previous" not in listed_again
