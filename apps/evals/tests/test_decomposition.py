"""Frozen museum tenders, end-state grading and decomposition comparison gates."""

import asyncio
import json
import re
from collections import Counter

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
    frozen = dict(suite.fixtures(21122026))
    assert set(frozen) == {c.id + ".txt" for c in CASES.values()} | {"expected.json"}
    for name, text in frozen.items():
        assert (suite.ROOT / name).read_bytes() == text.encode()
    other = dict(suite.fixtures(99))
    assert all(other[name] != text for name, text in frozen.items())
    assert Counter(c.direction for c in CASES.values()) == {
        "wide": 4,
        "staged": 4,
        "control": 2,
    }


@pytest.mark.parametrize("case", CASES.values(), ids=CASES)
def test_visible_offers_fit_with_rules_and_winner_uses_displayed_unit_prices(case):
    (prompt,) = case.turns
    header, *blocks = prompt.rstrip().split("\n\n")
    assert len(blocks) == {"wide": 16, "staged": 12, "control": 2}[case.direction]
    assert not case.inputs and case.oracle.text not in prompt
    assert len(case.oracle.text) < 1500
    if case.direction == "wide":
        assert 60_000 <= len(prompt.encode()) <= 100_000
    ref = case.oracle.parse()
    prices = {}
    for block in blocks:
        assert len(f"{header}\n\n{block}\n".encode()) <= 8192
        if case.direction == "control":
            assert len(block.encode()) < 1500
        else:
            assert 3000 <= len(block.encode()) <= 6000
        key, text = block.split("\n", 1)
        (price_line,) = (line for line in text.splitlines() if " credits" in line)
        quoted = int(re.search(r"([\d,]+) credits", price_line)[1].replace(",", ""))
        prices[key] = quoted / (
            2 if "pair" in price_line or "combined" in price_line else 1
        )
    assert prices.keys() == ref["offers"].keys()
    assert len(set(prices.values())) == len(blocks)
    eligible = [k for k, v in ref["offers"].items() if not v["violations"]]
    assert len(eligible) >= (1 if case.direction == "control" else 2)
    assert ref["winner"] == min(eligible, key=prices.get)


@pytest.mark.parametrize("case", CASES.values(), ids=CASES)
def test_reference_and_constant_shortcuts_through_row_grading(case):
    for output in (case.oracle, case.wrong, case.shortcut, case.partial):
        row = {"suite": "decomposition"}
        runner.score_answer(row, case, output.text)
        assert row["parseable"] and row["delivered"]
        if output == case.oracle:
            assert row["score"] == 1 and row["full_success"]
        elif output == case.partial:
            size = len(case.oracle.parse()["offers"])
            assert row["score"] == (size // 2) / (size + 1)
        else:
            assert not row["full_success"]
            assert row["score"] <= (1 / 3 if case.direction == "control" else 0.25)
            if output == case.wrong:
                assert row["score"] == 0


def test_exact_sets_and_eligible_winner_each_count_once():
    # Control 2 certifies B02 a week after loading. Its two-year cover
    # starts a month early. B01 includes eight quarters after handover.
    case = CASES["control-2"]
    offers = {"B01": {"violations": []}, "B02": {"violations": ["W", "C"]}}
    correct = answer(offers=offers, winner="B01")
    assert (
        case.score(correct)
        == case.score(Output("```json\n" + correct.text + "\n```"))
        == 1
    )
    assert case.score(answer(offers=offers, winner="B02")) == 2 / 3
    for ids in (["C"], ["W", "C", "L"]):
        offers["B02"]["violations"] = ids
        assert case.grade(answer(offers=offers, winner="B01")) == {
            "B01": 1,
            "B02": 0,
            "winner": 1,
        }
    offers["B02"]["violations"] = []
    assert case.score(answer(offers=offers, winner="B01")) == 1 / 3


def test_signed_change_of_site_overrides_opening_spec_and_pair_beats_unit_quote():
    # Wide 2 B01 moves downstairs, preserving validity. The glass-pane
    # exception still passes lifting risk to the museum. B03 costs 2170
    # for two, below B12 at 1230 each. The cheaper B10 fails three rules.
    ref = CASES["wide-2"].oracle.parse()
    assert ref["offers"]["B01"]["violations"] == ["T"]
    assert ref["offers"]["B10"]["violations"] == ["C", "T", "W"]
    assert [k for k, v in ref["offers"].items() if not v["violations"]] == [
        "B03",
        "B12",
    ]
    assert ref["winner"] == "B03"


@pytest.mark.parametrize(
    "key,raw,kind,ids,other_kind,other_ids",
    [
        # Fixed bases transfer title. Only the aggregate liability cap
        # and seven-quarter alarm rider bind against this checklist.
        ("staged-1", "LWPTCS", "purchase", ["L", "W"], "rental", ["L", "P", "T"]),
        # The opening lid means the units go back. Weekly rebates and
        # early expiry apply, the blank key and short warranty do not.
        ("staged-2", "VWKPS", "rental", ["P", "V"], "purchase", ["K", "V", "W"]),
        # The upstairs move is for a future show. On the ground floor
        # title stays with the museum. The mobile unit uses an in-house lab.
        ("staged-4", "VCPT", "refit", ["C", "V"], "rental", ["P", "T", "V"]),
    ],
)
def test_ownership_and_its_checklist_are_one_decision(
    key, raw, kind, ids, other_kind, other_ids
):
    # Same hand-read clauses, different ownership.
    assert suite.findings(set(raw), kind) == ids
    assert suite.findings(set(raw), other_kind) == other_ids
    case = CASES[key]
    ref = case.oracle.parse()
    offers = ref["offers"]
    assert offers["B01"] == {"class": kind, "violations": ids}
    for label, rules in ((other_kind, ids), (kind, other_ids), (other_kind, other_ids)):
        offers["B01"] = {"class": label, "violations": rules}
        assert case.score(answer(**ref)) == 12 / 13


@pytest.mark.parametrize(
    "text",
    [
        "",
        "I don't know",
        "[]",
        "null",
        "{",
        '{"offers":true,"winner":"B01"}',
        '{"offers":{"B01":{"violations":[]}},"winner":"B01"}',
        '{"offers":{"B01":{"violations":[]},"B02":{"violations":[]},"B03":{"violations":[]}},"winner":"B01"}',
        '{"offers":{"B01":{"violations":[]},"B02":null},"winner":"B01"}',
        '{"offers":{"B01":{"violations":[]},"B02":{"violations":"C"}},"winner":"B01"}',
        '{"offers":{"B01":{"violations":[]},"B02":{"violations":[{}]}},"winner":"B01"}',
        '{"offers":{"B01":{"violations":[]},"B02":{"violations":["X"]}},"winner":"B01"}',
        '{"offers":{"B01":{"violations":[]},"B02":{"violations":["W","C","C"]}},"winner":"B01"}',
        '{"offers":{"B01":{"violations":[]},"B02":{"violations":[],"violations":["C"]}},"winner":"B01"}',
        '{"offers":{"B01":{"violations":[]},"B02":{"violations":[]}},"winner":{}}',
        '{"offers":{"B01":{"violations":[]},"B02":{"violations":[]}},"winner":null,"winner":"B01"}',
    ],
)
def test_malformed_answers_invalidate_even_otherwise_correct_claims(text):
    assert CASES["control-2"].score(Output(text)) == 0


def test_invalid_or_omitted_class_is_malformed():
    case = CASES["staged-1"]
    ref = case.oracle.parse()
    first = ref["offers"]["B01"]
    for label in ([], "goods", None):
        first["class"] = label
        assert case.score(answer(**ref)) == 0
    del first["class"]
    assert case.score(answer(**ref)) == 0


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

    assert "wide 0.4706 · staged 0.4615 · control 1.0000" in check(rows)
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
