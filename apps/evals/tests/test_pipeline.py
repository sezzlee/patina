import json

from patina_eval import runner
from patina_eval.contract import Manifest
from patina_eval.runner import run


def test_scripted_grader_gate(fixture_worker, tmp_path, monkeypatch):
    manifest = Manifest.read().model_copy(update={"concurrency": 3})
    rows = run(manifest, tmp_path)
    assert len(rows) == 24, [
        (r["task"], r["arm"], r.get("reason"), r.get("http_status"))
        for r in rows
        if r["failure_class"] in ("infra", "grader")
    ]
    for row in rows:
        correct = row["arm"] == "oracle"
        assert row["full_success"] is correct
        assert row["score"] == int(correct)
        assert set(row["scores"].values()) == {int(correct)}
        assert {"RFQ.txt", "Demand.csv"} <= row["files"].keys()
        assert "expected.json" not in row["files"]
        assert row["tokens"]["api_key"]["cache_write"] == 10
        assert row["queue_ms"] >= 0 and row["execution_ms"] >= 0
    assert len((tmp_path / "failures.jsonl").read_text().splitlines()) == 12
    assert len({r["root_id"] for r in rows}) == 24
    assert run(manifest, tmp_path) == rows
    assert len(list((tmp_path / "inspect").glob("*.eval"))) == 1

    # Resume with exactly one missing oracle. Reject a provider request once.
    missing = next(r for r in rows if r["arm"] == "oracle")
    remaining = [r for r in rows if r != missing]
    (tmp_path / "rows.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in remaining)
    )
    seed = runner.seed

    def interrupted(turns, **kwargs):
        return seed(
            [
                {
                    "error": {
                        "status": 400,
                        "type": "invalid_request_error",
                        "message": "fixture rejection",
                    }
                },
                {"text": missing["answer"], "usage": turns[0]["usage"]},
            ],
            **kwargs,
        )

    monkeypatch.setattr(runner, "seed", interrupted)
    resumed = run(manifest, tmp_path)
    index = rows.index(missing)
    assert resumed[:index] + resumed[index + 2 :] == remaining
    failure, recovered = resumed[index : index + 2]
    assert failure["failure_class"] == "infra" and failure["score"] is None
    assert recovered["retry"] == 1 and recovered["failure_class"] == "pass"
    assert recovered["task"] == missing["task"] and recovered["arm"] == "oracle"
    assert failure["root_id"] and failure["root_id"] != recovered["root_id"]


def test_scripted_human_answer_and_retry_spend(fixture_worker, monkeypatch):
    import asyncio

    import httpx

    from patina_eval.quotes import CASES
    from patina_eval.report import spend
    from patina_eval.seed import seed

    m = Manifest.read()
    c = CASES[0].model_copy(update={"answers": ("Ankara",)})
    arm = m.arms[0]
    usage = {
        "input_tokens": 100,
        "output_tokens": 10,
        "total_tokens": 110,
        "input_tokens_details": {"cached_tokens": 0, "cache_write_tokens": 0},
    }
    name, key, script, *_ = seed(
        [
            {
                "calls": [
                    {
                        "name": "ask_user",
                        "id": "q",
                        "arguments": {
                            "questions": [{"kind": "text", "question": "Which city?"}]
                        },
                    }
                ],
                "usage": usage,
            },
            {"text": "I don't know", "usage": usage},
        ],
        policy=arm.executionPolicyVersion,
        settings={"sandboxMode": "on_demand", "tools": "full"},
    )

    def unavailable(*args):
        raise RuntimeError("grader offline")

    trial = (m, (c.id, "order", 1, arm.label), c, arm, (name, key))
    with monkeypatch.context() as grading:
        grading.setattr(runner, "grade", unavailable)
        first = asyncio.run(runner.attempt(*trial, 0, None, m.seconds))
    assert first["failure_class"] == "grader" and first["score"] is None
    second = asyncio.run(runner.attempt(*trial, 1, first, m.seconds))
    assert second["failure_class"] == "fail" and second["score"] == 0
    cost = spend([first, second], "api_key")
    assert (cost["uncached_input"], cost["cached_input"], cost["output"]) == (
        200,
        0,
        20,
    )
    requests = httpx.get(script, trust_env=False).raise_for_status().json()
    assert len(requests) == 2 and "Ankara" in requests[1]
    assert all(
        "legacy-v1" not in raw
        and all(v not in raw for v in runner.reference(c)["totals"].values() if v)
        and "web_search" not in raw
        and '"bash"' in raw
        for raw in requests
    )
    timeout = asyncio.run(runner.attempt(*trial, 0, None, 0))
    assert timeout["failure_class"] == "timeout" and timeout["score"] == 0
