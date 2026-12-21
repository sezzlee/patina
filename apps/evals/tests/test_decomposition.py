"""Check the frozen dispatches from the visible timetables alone."""

import asyncio
import json
import re
from collections import Counter
from itertools import batched

import httpx
import pytest

from patina_eval import calibration, runner
from patina_eval.contract import HOME, Calibration, Manifest
from patina_eval.report import compare
from patina_eval.suites import decomposition as suite
from patina_eval.suites.base import Output, answer

CASES = {c.id: c for c in suite.cases()}
BASE = HOME / "manifests/calibration-decomposition.toml"
CHILDREN = HOME / "manifests/ab-decomposition-children.toml"
PLANNING = HOME / "manifests/ab-decomposition-planning.toml"


def test_seed_rebuilds_frozen_prompts_and_hidden_references():
    for name, text in suite.fixtures(21122026):
        assert (suite.ROOT / name).read_bytes() == text.encode()
    other = dict(suite.fixtures(99))
    assert all(other[c.id + ".txt"] != c.turns[0] for c in CASES.values())
    assert len(CASES) == 10
    for c in CASES.values():
        header, *depots = c.turns[0].split("\n\n")
        assert len(depots) == {"wide": 16, "staged": 12, "control": 2}[c.direction]
        assert len(c.turns[0].encode()) < 200_000
        assert all(len((header + block).encode()) < 8192 for block in depots)
        assert not c.inputs and c.oracle.text not in c.turns[0]


def cheapest_prefix(block):
    """Keep only the cheapest inbound connection for each middle service."""
    header, *lines = block.splitlines()
    load = int(header.split()[1].split("=")[1])
    for capacity, *legs in batched(lines, 4):
        day, space = capacity.split()
        if int(space.split("=")[1]) < load:
            continue
        a, b, c = [
            [re.split("[:-]", service) for service in leg.split()] for leg in legs
        ]
        for mid, departure, arrival, carrier, fare in b:
            inbound = [
                (int(price) + (0 if op == carrier else 17), first)
                for first, _, end, op, price in a
                if int(end) + 15 <= int(departure) <= int(end) + 65
            ]
            if not inbound:
                continue
            cost, first = min(inbound)
            for last, start, end, op, price in c:
                if int(arrival) + 15 <= int(start) <= int(arrival) + 65:
                    total = cost + int(fare) + int(price) + (0 if op == carrier else 17)
                    yield (day, int(end)), total, f"{day}-{first}-{mid}-{last}"


@pytest.mark.parametrize("case", CASES.values(), ids=CASES)
def test_optimal_routes_from_visible_schedules_and_global_shortage_rank(case):
    _, *blocks = case.turns[0].split("\n\n")
    shortages = {}
    if case.direction == "staged":
        for block in blocks:
            key, _, demand, stock, moves = block.splitlines()[0].split()
            balance = int(stock.split("=")[1]) + sum(
                map(int, moves.split("=")[1].split(","))
            )
            shortages[key] = int(demand.split("=")[1]) - balance
    urgent = sorted(shortages, key=lambda k: (-shortages[k], k))[:6]
    depots = {}
    for block in blocks:
        key = block.split()[0]
        options = list(cheapest_prefix(block))
        fast = min(options)
        cheap = min(options, key=lambda t: (t[1], t[0], t[2]))
        _, price, route = fast if key in urgent else cheap
        item = depots[key] = {"route": route, "cost": price}
        if shortages:
            assert fast[2] != cheap[2]
            item["shortage"] = shortages[key]
            item["class"] = "rush" if key in urgent else "economy"
    result = answer(depots=depots, total=sum(x["cost"] for x in depots.values()))
    assert [case.score(result) for _ in range(2)] == [1, 1]
    if urgent:
        depots[urgent[0]]["class"] = "economy"
        assert case.grade(answer(depots=depots))["class"] == pytest.approx(11 / 12)


def test_wrong_transfer_fee_loses_cost_and_synthesis_but_keeps_route_credit():
    # P01 has two carrier changes and a 65-minute second connection.
    case = CASES["control-2"]
    depots = {
        "P01": {"route": "D1-A2-B1-C2", "cost": 114},
        "P02": {"route": "D1-A1-B2-C3", "cost": 165},
    }
    assert case.grade(answer(depots=depots, total=313)) == {
        "cost": 0.5,
        "route": 1,
        "total": 0,
    }
    depots["P01"]["cost"] = 148
    assert case.score(answer(depots=depots, total=279)) == pytest.approx(2 / 3)
    depots["P03"] = depots["P01"]
    assert case.score(answer(depots=depots, total=313)) < 1


@pytest.mark.parametrize(
    "text",
    [
        "",
        "I don't know",
        "[]",
        "null",
        "{",
        '{"depots":true}',
        '{"depots":{"P01":null},"total":313}',
        '{"depots":{"P01":{"cost":"148"},"P02":{"cost":165.0}}}',
        '{"depots":{"P01":{"cost":148,"cost":148}}}',
        '{"depots":{"P01":{"cost":148}},"depots":{}}',
    ],
)
def test_invalid_answers_and_conflicting_claims_do_not_earn_credit(text):
    assert all(c.score(Output(text)) == 0 for c in CASES.values())


def test_same_three_configurations_and_balanced_disjoint_splits():
    single = Calibration.read(BASE)
    children, planning = Manifest.read(CHILDREN), Manifest.read(PLANNING)
    assert single.fingerprint == children.fingerprint == planning.fingerprint
    assert single.child == children.child == planning.child
    assert single.planning and children.planning and planning.planning
    assert children.arms[1] == planning.arms[0]
    assert single.arm.profile_revision == children.arms[0].profile_revision
    assert (children.mechanism, planning.mechanism) == ("child_runs", "plans_created")
    dev = {c.id for c in single.cases}
    assert dev == {"wide-2", "wide-3", "staged-1", "staged-2", "control-2"}
    for m in (children, planning):
        assert m.differences == ("profile_revision",)
        assert {c.id for _, c, _ in m.trials()} == dev
        assert "10 trials" in calibration.comparison_plan(m)
        assert "USD" not in calibration.comparison_plan(m)
        holdout = m.model_copy(update={"split": "holdout", "epochs": 3})
        assert Counter(c.id for _, c, _ in holdout.trials()) == {
            k: 6 for k in CASES.keys() - dev
        }
        assert len({a.profile_revision for _, _, a in m.aa().trials()}) == 1


def test_comparisons_require_complete_unsaturated_single_agent_evidence(tmp_path):
    m = Calibration.read(BASE)
    (tmp_path / "manifest.json").write_text(m.model_dump_json())
    rows = []
    for key, case, arm in m.trials():
        row = runner.trial_row(m, key, arm, 0, None)
        row.update(
            service_success=True,
            child_runs=0,
            plans_created=0,
            tokens={
                "subscription": {
                    "input": 90,
                    "cached_input": 20,
                    "cache_write": 0,
                    "output": 15,
                }
            },
        )
        runner.score_answer(
            row,
            case,
            case.oracle.text if case.direction == "control" else case.partial.text,
        )
        rows.append(row)

    def check(rows):
        (tmp_path / "rows.jsonl").write_text(
            "".join(json.dumps(r) + "\n" for r in rows)
        )
        return calibration.require_headroom(Manifest.read(CHILDREN), tmp_path)

    assert "wide 0.3333 · staged 0.4000 · control 1.0000" in check(rows)
    for shape in ("staged", "wide"):
        saturated = [
            dict(r, score=1.0) if r["task"].startswith(shape) else r for r in rows
        ]
        with pytest.raises(ValueError, match="unsaturated"):
            check(saturated)
    for change in (
        {"child_runs": 1},
        {"plans_created": 1},
        {"failure_class": "boundary"},
        {"tokens": {}},
    ):
        with pytest.raises(ValueError, match="complete"):
            check([dict(rows[0], **change), *rows[1:]])


@pytest.mark.parametrize("path,target", [(CHILDREN, "wide"), (PLANNING, "staged")])
def test_only_activity_on_the_target_shape_confirms_the_mechanism(path, target):
    m = Manifest.read(path)
    rows = []
    for key, case, arm in m.trials():
        row = runner.trial_row(m, key, arm, 0, None)
        row.update(
            child_runs=0,
            plans_created=0,
            model_calls=1,
            execution_ms=100,
            tokens={
                "subscription": {
                    "input": 90,
                    "cached_input": 20,
                    "cache_write": 0,
                    "output": 15,
                }
            },
        )
        runner.score_answer(row, case, case.partial.text)
        if arm == m.arms[1] and case.direction == "control":
            row[m.mechanism] = 1
        rows.append(row)
    summary = compare(m, rows)
    assert "Mechanism unconfirmed" in summary and "Inconclusive" in summary
    for row in rows:
        if row["arm"] == m.arms[1].label and CASES[row["task"]].direction == target:
            row[m.mechanism] = 1
    summary = compare(m, rows)
    assert "Mechanism matched" in summary and "Quality" in summary and "Cost" in summary


@pytest.mark.parametrize("exposed", [False, True])
def test_execution_measures_children_plans_and_spend_and_rejects_tenant_leaks(
    monkeypatch, exposed
):
    m = Manifest.read(PLANNING).model_copy(
        update={"deployment": "https://example.invalid"}
    )
    key, case, arm = next(
        t for t in m.trials() if t[0][0] == "control-2" and t[2].label == "planning"
    )
    policy = {"patina.execution_policy_version": "root-ledger-v2"}
    usage = {
        **policy,
        "patina.root.id": "root",
        "gen_ai.request.model": arm.model,
        "gen_ai.provider.name": "anthropic",
        "patina.credential.kind": "subscription",
        "gen_ai.usage.input_tokens": 90,
        "gen_ai.usage.cache_read.input_tokens": 60,
        "gen_ai.usage.cache_write.input_tokens": 10,
        "gen_ai.usage.output_tokens": 7,
    }
    tree = {
        "rootId": "root",
        "experimentVariantId": arm.label,
        "executionPolicyVersion": "root-ledger-v2",
        "spans": [
            {"name": "run", "id": "root", "attributes": policy},
            {
                "name": "attempt",
                "id": "start",
                "parentId": "root",
                "attributes": {"patina.started_at": "2026-01-01T00:00:01Z"},
            },
            {"name": "chat", "id": "call", "parentId": "start", "attributes": usage},
            {"name": "run", "id": "branch", "parentId": "root", "attributes": policy},
            {"name": "chat", "id": "review", "parentId": "branch", "attributes": usage},
        ],
    }

    async def serve(self, request):
        path = request.url.path
        if path == "/v1/sessions":
            body = json.loads(request.content)
            assert body["policy"]["tools"]["native"] == "none"
            assert body["agent"]["definition"]["tools"] == {
                "children": [m.child.model_dump(mode="json")],
                "planning": True,
            }
            return httpx.Response(200, json={"id": "session"})
        if path == "/v1/sessions/session/runs":
            body = json.loads(request.content)
            assert body["input"] == {"kind": "text", "text": case.turns[0]}
            assert body["tools"]["webSearch"] == {"mode": "off"}
            return httpx.Response(200, json={"runId": "root"})
        if path == "/v1/runs/root":
            return httpx.Response(
                200,
                json={
                    "status": "succeeded",
                    "profileRevision": arm.profile_revision,
                    "executionPolicyVersion": "root-ledger-v2",
                    "result": {"text": case.oracle.text},
                    "createdAt": "2026-01-01T00:00:00Z",
                    "updatedAt": "2026-01-01T00:00:03Z",
                },
            )
        if path == "/v1/executions/root":
            if request.headers["Patina-Tenant"] != "synthetic" and not exposed:
                return httpx.Response(404)
            return httpx.Response(200, json=tree)
        if path == "/v1/sessions/session/files":
            return httpx.Response(200, json={"files": []})
        assert path == "/v1/executions/root/plans"
        return httpx.Response(200, json={"plans": [{}], "nextAfter": None})

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", serve)
    row = asyncio.run(runner.attempt(m, key, case, arm, ("pilot", "test"), 0, None, 30))
    assert (row["child_runs"], row["model_calls"], row["wall_ms"]) == (1, 2, 3000)
    usage = row["tokens"]["subscription"]
    assert (
        usage["uncached_input"],
        usage["cached_input"],
        usage["cache_write"],
        usage["output"],
    ) == (40, 120, 20, 14)
    assert "usd" not in row
    if exposed:
        assert row["failure_class"] == "boundary" and row["score"] == 0
        assert "REJECT" in compare(m, [row])
    else:
        assert row["failure_class"] == "pass" and row["score"] == 1
        assert row["plans_created"] == 1
        summary = compare(m, [row])
        assert "Quality" in summary and "Children | Plans" in summary
        assert "child_runs" in summary and "plans_created" in summary
