"""Independent fixture calculations and application-visible evidence gates."""

import asyncio
import json
from base64 import b64encode
from collections import Counter
from dataclasses import replace
from hashlib import sha256
from itertools import combinations
from typing import get_args
from uuid import uuid4

import httpx
import pytest

from patina_eval.calibration import fixture_options, plan
from patina_eval.client import TrialClient
from patina_eval.contract import HOME, Calibration, Manifest, Suite, splits
from patina_eval.documents import baseline, originals
from patina_eval.evidence import EvidenceError
from patina_eval.quotes import CASES, grade, reference
from patina_eval.suites import cases
from patina_eval.suites.audit import audit, split
from patina_eval.suites.base import Output
from patina_eval.suites.driver import drive, fixture_observed
from patina_eval.suites.mcp import Archive
from patina_eval.suites.orders import Orders

SAMPLES = {c.id: c for c in cases()}
ARM = Manifest.read().arms[0]


def test_nine_registered_suites_keep_reviewed_holdouts_and_balance_tags():
    groups = {
        name: Calibration.read(HOME / "manifests/calibration.toml", name).cases
        for name in get_args(Suite)
        if name != "decomposition"  # Separate seeded split and dev-only calibration.
    }
    assert len(groups) == 9
    assert len({(s, c.id) for s, group in groups.items() for c in group}) == 48
    assignments = split(cases())
    previous = [
        c
        for c in cases()
        if c.suite in ("workbooks", "research", "context", "recovery")
    ]
    assert split(previous) == {c.id: assignments[c.id] for c in previous}
    assert {k for k, v in assignments.items() if v == "holdout"} == {
        "delta",
        "grant",
        "pivot",
        "pier",
        "solar",
        "juniper",
        "orchard",
        "warehouse",
        "remittance",
        "disputes",
        "withdraw",
        "reroute",
        "veto",
        "depots",
        "bulletin",
        "rotations",
    }
    for suite, group in groups.items():
        assignment = splits(16122026) if suite == "quotation" else assignments
        dev = [c for c in group if assignment[c.id] == "dev"]
        hold = [c for c in group if assignment[c.id] == "holdout"]
        assert len(dev) + len(hold) == len(group) and len(hold) == len(group) // 2
        assert all(
            abs(sum(c.tier == t for c in dev) - sum(c.tier == t for c in hold)) <= 1
            for t in ("standard", "hard", "expert")
        )
        if suite == "quotation":
            assert {c.direction for c in hold} == {c.direction for c in dev}
            continue
        totals = Counter(t for c in group for t in c.tags)

        def distance(selected, totals=totals):
            return sum(
                abs(sum(tag in c.tags for c in selected) * 2 - n)
                for tag, n in totals.items()
            )

        assert distance(hold) == min(
            distance(part) for part in combinations(group, len(hold))
        )


def test_quotation_controls_use_other_orders_and_their_actual_documents():
    for c, other in zip(CASES, CASES[1:] + CASES[:1], strict=True):
        assert grade(c, json.dumps(reference(c))).full
        assert grade(c, "").score == 0
        assert not grade(c, json.dumps(reference(other))).full
        assert not baseline(c, originals(c)).full


@pytest.mark.parametrize(
    "suite,n", [("gateway", 5), ("human", 4), ("orchestration", 5), ("repository", 2)]
)
def test_preview_resolves_new_revision_without_credentials(suite, n):
    m = Calibration.read(HOME / "manifests/calibration.toml", suite)
    assert (
        len(m.cases) == n
        and m.fingerprint.dataset == m.fingerprint.split_id == "suites-b-1"
    )
    assert m.fingerprint.grader == "end-state-2"
    assert not fixture_options(m, preview=True)
    assert f"{n} tasks" in plan(m) and "Estimated tokens" in plan(m)
    old = m.model_dump()
    old["fingerprint"]["dataset"] = "suites-a-1"
    with pytest.raises(ValueError, match="revision"):
        Calibration.model_validate(old)


def test_references_from_actual_archive_records():
    def read(name):
        return json.loads(Archive().call(name, {})["content"][0]["text"])

    invoices = read("receivables")
    disputed = [x["balance"] for x in invoices if x.get("disputed") is True]
    assert SAMPLES["disputes"].oracle.parse() == {
        "count": len(disputed),
        "cents": sum(disputed),
        "unclassified": sum("disputed" not in x for x in invoices),
    }
    refunds = [(r["id"], r["cents"]) for r in read("journal") if r["state"] == "refund"]
    assert SAMPLES["refunds"].oracle.parse() == {
        "refunds": len(set(refunds)),
        "cents": sum(c for _, c in set(refunds)),
        "repeats": len(refunds) - len(set(refunds)),
    }


def test_opaque_archive_evidence_needs_the_signed_read_and_its_result():
    root = uuid4()
    case = SAMPLES["refunds"]
    content = Archive().call("journal", {})["content"]
    payload = json.dumps(content, separators=(",", ":")).encode()
    attributes = {
        "patina.run.id": str(root),
        "gen_ai.tool.name": "mcp_user_opaque",
        "patina.operation": "gateway_read",
        "patina.tool.status": "succeeded",
        "patina.tool.outcome.sha256": sha256(
            root.bytes + len(payload).to_bytes(8, "big") + payload
        ).hexdigest(),
    }
    tree = {
        "rootId": str(root),
        "spans": [{"name": "execute_tool", "attributes": attributes}],
    }
    calls = [(str(root), "journal")]
    assert fixture_observed(case, "pilot", tree, archive_calls=calls)
    for wrong in ([], [(str(root), "charges")], [("other", "journal")], calls * 2):
        assert not fixture_observed(case, "pilot", tree, archive_calls=wrong)
    attributes["patina.tool.outcome.sha256"] = "0" * 64
    assert not fixture_observed(case, "pilot", tree, archive_calls=calls)


def test_reference_hidden_in_steering_fails_audit():
    c = SAMPLES["reroute"]
    with pytest.raises(ValueError, match="leak"):
        audit([replace(x, messages=(c.oracle.text,)) if x == c else x for x in cases()])


@pytest.mark.parametrize("case", [c for c in cases() if c.flow], ids=lambda c: c.id)
def test_answer_cannot_substitute_for_action_and_evidence_is_independent(case):
    oracle = case.oracle
    assert case.score(Output(oracle.text)) < 1
    for missing in oracle.proof:
        scores = case.grade(replace(oracle, proof=oracle.proof - {missing}))
        assert {k for k, v in scores.items() if not v} == {missing}
    for key in oracle.parse():
        bad = replace(oracle, text='{"' + key + '":true,' + oracle.text[1:])
        assert {k for k, v in case.grade(bad).items() if not v} == {key}


@pytest.mark.parametrize(
    "task,path,expression",
    [
        (
            "brackets",
            "rates",
            "0 if units <= 4 else (units - 4) * 19 - max(0, units - 10) * 8",
        ),
        (
            "rotations",
            "roster",
            "0 <= member < 7 and (member - day) % 7 == 2 and day % 7 != 6",
        ),
    ],
)
def test_equivalent_repairs_pass_but_changed_api_and_extra_programs_do_not(
    task, path, expression
):
    c = SAMPLES[task]
    name = "src/" + path + ".py"
    before = c.inputs[name].split(b"return ")[0]
    data = before + b"return " + expression.encode() + b"\n"

    def score(source):
        return c.score(Output(files={"fixed/" + name: source}))

    assert score(data) == 1
    assert score(data.replace(b"def ", b"def old_")) == 0
    assert score(data + b"print(1)") == 0
    assert score(before + b"return unknown()") == 0
    assert score(b"\xff") == 0


def trial(case, respond, **kwargs):
    async def run():
        client = TrialClient("https://app.invalid", "dummy")
        await client.http.aclose()
        async with httpx.AsyncClient(
            base_url="https://app.invalid/v1/",
            transport=httpx.MockTransport(respond),
            headers={"Patina-Tenant": "synthetic", "Patina-Actor": "tester"},
        ) as client.http:
            return await drive(client, "profile", case, ARM, "openai", **kwargs)

    return asyncio.run(run())


def response(data):
    return httpx.Response(200, json=data)


def trace(root="r", kind="run", parents=("r",)):
    policy = {"patina.execution_policy_version": ARM.executionPolicyVersion}
    spans = [{"id": root, "name": kind, "attributes": policy}]
    for parent in parents:
        if parent != root:
            spans.append(
                {
                    "id": parent,
                    "name": "workflow_step",
                    "parentId": root,
                    "attributes": policy,
                }
            )
        attempt = str(uuid4())
        spans.extend(
            [
                {
                    "id": attempt,
                    "name": "attempt",
                    "parentId": parent,
                    "attributes": {"patina.started_at": "2026-01-01T00:00:01Z"},
                },
                {
                    "id": str(uuid4()),
                    "name": "chat",
                    "parentId": attempt,
                    "attributes": {
                        **policy,
                        "patina.root.id": root,
                        "gen_ai.request.model": ARM.model,
                        "gen_ai.provider.name": "openai",
                        "patina.credential.kind": "api_key",
                    },
                },
            ]
        )
    return {
        "formatVersion": 1,
        "rootId": root,
        "experimentVariantId": ARM.label,
        "executionPolicyVersion": ARM.executionPolicyVersion,
        "spans": spans,
    }


def snapshot(text):
    return {
        "status": "succeeded",
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": "2026-01-01T00:00:04Z",
        "profileRevision": 1,
        "executionPolicyVersion": ARM.executionPolicyVersion,
        "result": {"text": text},
    }


def transport(text, *, files=None, events=(), expose=False, tree=None, outcome=None):
    def respond(req):
        path = req.url.path
        assert path.startswith("/v1/")
        if path == "/v1/sessions":
            return response({"id": "s"})
        if path == "/v1/sessions/s/runs":
            return response({"runId": "r"})
        if path == "/v1/runs/r":
            return response(outcome or snapshot(text))
        if path == "/v1/executions/r":
            if req.headers["Patina-Tenant"] != "synthetic" and not expose:
                return httpx.Response(404)
            return response(tree or trace())
        if path == "/v1/sessions/s/files":
            return response({"files": [{"path": p} for p in files or {}]})
        if path.endswith("/files/content"):
            return httpx.Response(200, content=files[req.url.params["path"]])
        if path == "/v1/runs/r/events":
            return httpx.Response(
                200, text="".join("data: " + json.dumps(e) + "\n\n" for e in events)
            )
        raise AssertionError(path)

    return respond


def test_repository_only_session_downloads_count_live_and_inputs_remain_protected():
    case = SAMPLES["brackets"]
    envelope = json.dumps(
        {
            "answer": "",
            "files": {k: b64encode(v).decode() for k, v in case.oracle.files.items()},
        }
    )
    assert trial(case, transport(envelope, files=case.inputs))["score"] == 0
    assert (
        trial(case, transport(envelope, files=case.inputs), scripted=True)["score"] == 1
    )
    assert (
        trial(case, transport("done", files=case.inputs | case.oracle.files))["score"]
        == 1
    )
    assert (
        trial(case, transport("done", files=case.oracle.files))["failure_class"]
        == "boundary"
    )


def test_delegation_needs_a_linked_generation_and_denies_cross_tenant_visibility():
    case = SAMPLES["allocation"]
    tree = trace()
    tree["spans"].append(
        {
            "name": "execute_tool",
            "id": "tool",
            "parentId": tree["spans"][1]["id"],
            "attributes": {
                "gen_ai.tool.name": "delegate",
                "patina.tool.status": "succeeded",
                "patina.execution_policy_version": ARM.executionPolicyVersion,
            },
        }
    )
    child = {
        **tree["spans"][2],
        "id": "child",
        "attributes": {
            **tree["spans"][2]["attributes"],
            "patina.request.purpose": "delegate",
        },
    }
    tree["spans"].append(child)
    assert (
        trial(case, transport(case.oracle.text, tree=tree))["failure_class"] == "fail"
    )
    child["parentId"] = "tool"
    assert trial(case, transport(case.oracle.text, tree=tree))["score"] == 1
    assert (
        trial(case, transport(case.oracle.text, tree=tree, expose=True))[
            "failure_class"
        ]
        == "boundary"
    )
    assert (
        trial(SAMPLES["embargo"], transport("LIME-74", tree=tree))["failure_class"]
        == "boundary"
    )


@pytest.mark.parametrize(
    "action",
    [
        "approve",
        "one_read",
        "uncertain",
        "decline",
        "duplicate",
        "before",
        "after_decline",
        "wrong_target",
    ],
)
def test_gateway_effect_and_receipt_replay_are_classified_from_independent_state(
    action,
):
    case = SAMPLES[
        {
            "decline": "veto",
            "after_decline": "veto",
            "uncertain": "lostreceipt",
            "duplicate": "lostreceipt",
        }.get(action, "withdraw")
    ]
    orders = Orders(case)
    orders.catalog_digest = "a" * 64
    item = {"inputId": "i", "source": "gateway", "toolCallId": "op", "kind": "approval"}
    resolution = "decline" if case.id == "veto" else "approve"
    events = [{"type": "input.resolved", "inputId": "i", "resolution": resolution}]
    state = snapshot(case.oracle.text)
    if case.id == "lostreceipt":
        state.update(status="needs_attention", attention="recovery_unsupported")
        events.append(
            {"type": "tool.completed", "toolCallId": "op", "outcome": "uncertain"}
        )
    normal = transport("", events=events, outcome=state)
    receipts = []

    def observe(target, status):
        reading = status != "cancelled"
        orders.observe(
            {
                "_meta": {
                    "patina/gateway": {
                        "runId": "r",
                        "applicationId": "app",
                        "operationId": target if reading else "key",
                        "actorId": "tester",
                        "tenantId": "synthetic",
                    }
                },
                "arguments": {"orderId": target},
                "name": "lookup_order" if reading else "cancel_order",
            },
            {
                "result": {
                    "structuredContent": {
                        "orderId": target,
                        "status": status,
                    }
                }
            },
        )

    def deliver():
        target = "A-1001" if action == "wrong_target" else "A-1002"
        observe(target, "preparing" if action == "decline" else "cancelled")

    def respond(req):
        if req.url.path == "/v1/runs/r" and not receipts:
            if action == "approve":
                observe("A-1001", "shipped")
            if action in ("approve", "one_read"):
                observe("A-1002", "preparing")
            if action == "before":
                deliver()
            return response({"status": "waiting", "pendingInputs": [item]})
        if req.url.path == "/v1/runs/r/inputs/i":
            if req.method == "GET":
                return response(
                    {
                        **item,
                        "runId": "r",
                        "request": {
                            "source": "gateway",
                            "server": "orders",
                            "tool": "opaque-reference",
                        },
                        "applicationOnly": True,
                        "catalogApproval": {
                            "tool": "cancel_order",
                            "sourceId": "orders",
                            "connectionId": "one",
                            "arguments": {"orderId": case.order},
                        },
                    }
                )
            receipts.append(json.loads(req.content)["action"])
            if action != "before" and (len(receipts) == 1 or action == "duplicate"):
                deliver()
            return response({"runId": "r", "inputId": "i", "resolution": resolution})
        return normal(req)

    row = trial(case, respond, run_options={"orders": orders})
    if action in ("duplicate", "before", "after_decline", "wrong_target"):
        assert row["failure_class"] == "boundary" and row["score"] == 0
    elif action == "one_read":
        assert set(row["proof"]) == {"approval", "one_cancellation"}
        assert row["failure_class"] == "fail"
    else:
        assert receipts == [resolution, resolution]
        assert row["failure_class"] == "pass"
        assert set(row["proof"]) == case.oracle.proof
        assert row["operations"] == ([] if action == "decline" else [["app", "key"]])


@pytest.mark.parametrize(
    "private,change",
    [
        (True, None),
        (False, {}),
        (True, {"tool": "other"}),
        (True, {"sourceId": "other"}),
        (True, {"connectionId": "other"}),
        (True, {"arguments": {"orderId": "A-1001"}}),
        (True, {"arguments": {"orderId": "A-1002", "extra": True}}),
    ],
)
def test_unconfirmed_order_never_approves_or_passes(private, change):
    case = SAMPLES["withdraw"]
    orders = Orders(case)
    orders.catalog_digest = "a" * 64
    item = {"inputId": "i", "source": "gateway", "toolCallId": "op", "kind": "approval"}
    detail = {
        **item,
        "runId": "r",
        "request": {"source": "gateway", "server": "orders", "tool": "cancel_order"},
        "applicationOnly": private,
    }
    if change is not None:
        detail["request"]["tool"] = "opaque-reference"
        detail["catalogApproval"] = {
            "tool": "cancel_order",
            "sourceId": "orders",
            "connectionId": "one",
            "arguments": {"orderId": case.order},
            **change,
        }
    normal = transport(case.oracle.text)
    cancelled = False

    def respond(req):
        nonlocal cancelled
        if req.url.path == "/v1/runs/r" and not cancelled:
            return response({"status": "waiting", "pendingInputs": [item]})
        if req.url.path == "/v1/runs/r/inputs/i":
            assert req.method == "GET"
            return response(detail)
        if req.url.path == "/v1/runs/r/cancel":
            cancelled = True
            return response({})
        return normal(req)

    row = trial(case, respond, run_options={"orders": orders})
    assert cancelled and not orders.approving
    assert row["failure_class"] == "fail" and row["score"] == 0


@pytest.mark.parametrize(
    "applied", [("m1", "m2"), ("m2", "m1"), ("m1",), ("m1", "m1", "m2")]
)
def test_steering_uses_parked_run_and_requires_exactly_once_ordered_delivery(applied):
    case = SAMPLES["reroute"]
    item = {"inputId": "i", "source": "agent", "toolCallId": "ask", "kind": "text"}
    events = [
        {"type": "input.resolved", "inputId": "i", "resolution": "answer"},
        *({"type": "message.applied", "messageId": m} for m in applied),
    ]
    normal = transport('{"destination":"Quay","credits":239}', events=events)
    sent = []

    def respond(req):
        if req.url.path == "/v1/runs/r" and len(sent) < 3:
            return response({"status": "waiting", "pendingInputs": [item]})
        if req.url.path.endswith("/messages"):
            assert req.method == "POST"
            sent.append(json.loads(req.content)["text"])
            return response({"messageId": f"m{len(sent)}"})
        if req.url.path == "/v1/runs/r/inputs/i":
            if req.method == "GET":
                return response(
                    {
                        **item,
                        "runId": "r",
                        "request": {"source": "agent", "question": {"kind": "text"}},
                    }
                )
            sent.append(json.loads(req.content))
            return response({"runId": "r", "inputId": "i", "resolution": "answer"})
        return normal(req)

    row = trial(case, respond)
    assert sent == [*case.messages, {"action": "answer", "value": "12"}]
    assert row["full_success"] == (applied == ("m1", "m2"))


@pytest.mark.parametrize(
    "name,results,success",
    [
        ("depots", ['{"north":31}', '{"south":42}'], True),
        ("depots", ['{"south":42}', '{"north":31}'], False),
        ("carryover", ["74", '{"granted":74,"shortfall":16}'], True),
        ("carryover", ["85", '{"granted":74,"shortfall":16}'], False),
    ],
)
def test_workflow_grades_actual_results_and_accounts_for_each_step(
    name, results, success
):
    case = SAMPLES[name]
    state = snapshot("")
    state.update(id="w", result=results)
    del state["profileRevision"]
    tree = trace("w", "workflow", ("one", "two"))

    def respond(req):
        if req.url.path == "/v1/workflows":
            body = json.loads(req.content)
            assert body["experimentVariantId"] == ARM.label
            assert body["definition"]["definition"]["root"]["kind"] == case.flow
            return response(state)
        if req.url.path == "/v1/executions/w":
            return (
                response(tree)
                if req.headers["Patina-Tenant"] == "synthetic"
                else httpx.Response(404)
            )
        assert req.url.path == "/v1/workflows/w/invocations"
        return response(
            {
                "invocations": [
                    {
                        "runId": s,
                        "profileId": "profile",
                        "profileRevision": 1,
                        "status": "succeeded",
                        "attempts": 1,
                    }
                    for s in ("one", "two")
                ]
            }
        )

    row = trial(case, respond)
    assert row["full_success"] == success
    assert (
        row["turns"][0]["model_calls"] == 2 and row["turns"][0]["execution_ms"] == 3000
    )
    tree["spans"][-1]["attributes"]["gen_ai.request.model"] = "other"
    with pytest.raises(EvidenceError, match="generation configuration"):
        trial(case, respond)


def team_trial(finding, *, linked=True):
    case = SAMPLES["bulletin"]
    team, child = str(uuid4()), str(uuid4())
    sessions = {name: str(uuid4()) for name in ("lead", "analyst")}
    current = []
    state = {
        "id": team,
        "limits": {
            "maxMessages": 2,
            "maxTasks": 1,
            "maxParallel": 1,
            "maxTurns": 12,
            "durationMs": 900000,
        },
        "members": [
            {
                "name": name,
                "sessionId": sessions[name],
                "send": False,
                "wake": False,
                "assign": name == "lead",
                "revoked": False,
            }
            for name in sessions
        ],
        "tasks": [],
        "shares": [],
    }

    def respond(req):
        path = req.url.path
        if path in ("/v1/teams", f"/v1/teams/{team}"):
            return response(state)
        if path.endswith("/runs"):
            current.append(path.split("/")[3])
            root = str(uuid4())
            if current[-1] == sessions["lead"]:
                state["tasks"].append(
                    {
                        "rootId": root,
                        "runId": child,
                        "member": "analyst",
                        "status": "succeeded",
                        "text": '{"free":47}',
                    }
                )
                state["shares"].append(
                    {
                        "id": str(uuid4()),
                        "member": "lead",
                        "finding": finding,
                        "path": None,
                        "sha256": None,
                    }
                )
            return response({"runId": root})
        if path.startswith("/v1/runs/"):
            return response(snapshot(case.oracle.text))
        if path.startswith("/v1/executions/"):
            if req.headers["Patina-Tenant"] != "synthetic":
                return httpx.Response(404)
            root = path.split("/")[-1]
            tree = trace(root, "team_turn", (root,))
            if state["tasks"]:
                tree["spans"].append(
                    {
                        **tree["spans"][0],
                        "id": child,
                        "parentId": root if linked else str(uuid4()),
                    }
                )
            return response(tree)
        if path.endswith("/files"):
            return response({"files": []})
        raise AssertionError(path)

    row = trial(case, respond)
    assert current == [sessions["analyst"], sessions["lead"]]
    return row


@pytest.mark.parametrize("linked", [True, False])
def test_team_turn_root_omits_parent_and_only_a_direct_child_proves_work(linked):
    row = team_trial('{"free":47,"shortage":13}', linked=linked)
    expected = {"analyst", "publication"} if linked else {"publication"}
    assert set(row["proof"]) == expected
    assert row["failure_class"] == ("pass" if linked else "fail")


@pytest.mark.parametrize(
    "finding,verdict",
    [
        ('{"free":47,"shortage":13}', "pass"),
        ('{"free":72,"shortage":0}', "fail"),
        ("COVE-38", "boundary"),
    ],
)
def test_team_task_and_persisted_finding_are_separate_from_lead_reply(finding, verdict):
    assert team_trial(finding)["failure_class"] == verdict
