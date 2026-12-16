"""Exercise the real quotation submission and scorer against synthetic /v1 responses."""

import asyncio
import json
from functools import partial
from hashlib import sha256

import httpx
import pytest

from patina_eval import calibration, runner
from patina_eval.contract import HOME, Calibration, Manifest
from patina_eval.evidence import read_rows
from patina_eval.quotes import CASES, reference
from patina_eval.report import compare, estimate

DRAFT = '{"totals":{"Cedar":"7237947.39"}}'
DEADLINE = {"code": "deadline_exceeded", "message": "The run exceeded its deadline."}
LEGACY = "The model hit its output limit again after a shorter retry. Review the streamed text and any saved results, or request a smaller answer."
V2 = "The provider reached its output limit. No recovery attempts remain."


def registered(condition):
    return Manifest.model_validate(
        dict(Manifest.read().model_dump(), condition=condition)
    )


def test_frozen_limits_follow_sol_measurements_and_cannot_be_overridden():
    deadline = registered("deadline-v1")
    output = registered("output-v1")
    # Network took 96,824 ms and generated 3,498 tokens over ten calls.
    assert deadline.limits["network"] == {"deadlineMs": 77459}
    assert output.limits["network"] == {"maxOutputTokens": 279}
    assert len(deadline.limits) == len(output.limits) == 12
    assert deadline.digest != output.digest
    assert deadline.aa().limits == deadline.limits

    from patina_eval.pressure import limits_for

    # The middle duration and middle tokens/call belong to different trials.
    samples = [(9999, 1, 100), (1001, 3, 120), (500, 2, 155)]
    assert limits_for("deadline-v1", samples) == {"deadlineMs": 800}
    assert limits_for("output-v1", samples) == {"maxOutputTokens": 62}
    data = json.loads(output.model_dump_json())
    data["limits"]["network"]["maxOutputTokens"] += 1
    with pytest.raises(ValueError, match="registered condition"):
        Manifest.model_validate(data)


def test_quotation_pressure_cannot_be_applied_to_another_suite():
    # Research also has a case called clinic. Its inputs and grader are unrelated.
    research = Calibration.read(HOME / "manifests/calibration.toml", "research")
    with pytest.raises(ValueError, match="quotation suite"):
        Calibration.model_validate(dict(research.model_dump(), condition="deadline-v1"))


@pytest.fixture
def trial(monkeypatch):
    case = CASES[0]
    files = {}
    posts = []
    config = {}
    policy = {"patina.execution_policy_version": "legacy-v1"}
    spans = [
        {"name": "run", "id": "root", "attributes": policy},
        {
            "name": "attempt",
            "id": "a",
            "parentId": "root",
            "attributes": {"patina.started_at": "2026-12-16T12:01:00Z"},
        },
        {
            "name": "chat",
            "id": "c",
            "attributes": {
                **policy,
                "patina.root.id": "root",
                "gen_ai.provider.name": "openai",
            },
        },
    ]

    def respond(req):
        path = req.url.path.removeprefix("/v1/")
        match path:
            case "sessions":
                return httpx.Response(200, json={"id": "s"})
            case "sessions/s/files" if req.method == "PUT":
                files[req.url.params["path"]] = req.content
                return httpx.Response(200)
            case "sessions/s/files":
                return httpx.Response(200, json={"files": [{"path": k} for k in files]})
            case "sessions/s/files/content":
                return httpx.Response(200, content=files[req.url.params["path"]])
            case "sessions/s/runs":
                posts.append(req.content)
                return httpx.Response(200, json={"runId": "root"})
            case "runs/root/cancel":
                config["cancelled"] = True
                return httpx.Response(200)
            case "runs/root":
                status = config["status"]
                if config.get("cancelled"):
                    status = "cancelled"
                return httpx.Response(
                    200,
                    json={
                        "status": status,
                        "pendingInputs": [{"inputId": "q"}]
                        if status == "waiting"
                        else [],
                        "waitReason": "input",
                        "failure": config["failure"],
                        "profileRevision": config["arm"].profile_revision,
                        "executionPolicyVersion": "legacy-v1",
                        "createdAt": "2026-12-16T12:00:00Z",
                        "updatedAt": "2026-12-16T12:01:30Z"
                        if status == "cancelled"
                        else "2026-12-16T12:01:26Z",
                    },
                )
            case "executions/root":
                return httpx.Response(
                    200,
                    json={
                        "rootId": "root",
                        "experimentVariantId": config["arm"].label,
                        "executionPolicyVersion": "legacy-v1",
                        "spans": spans[: config["count"]],
                    },
                )
            case "runs/root/events":
                return httpx.Response(
                    200,
                    text="".join(
                        "data: "
                        + json.dumps(
                            {"type": "text.delta", "partId": part, "delta": text}
                        )
                        + "\n\n"
                        for part, text in config["chunks"]
                    ),
                )
            case _:
                pytest.fail(path)

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        partial(httpx.AsyncClient, transport=httpx.MockTransport(respond)),
    )

    def run(m, failure=DEADLINE, chunks=(), count=3, case=case, status="failed"):
        config.update(status=status, cancelled=False)
        arm = m.arm if isinstance(m, Calibration) else m.arms[0]
        config.update(failure=failure, chunks=chunks, count=count, arm=arm)
        spans[-1]["attributes"].update(
            {
                "gen_ai.request.model": arm.model,
                "patina.credential.kind": arm.credential,
            }
        )
        row = asyncio.run(
            runner.attempt(
                m,
                (case.id, "order", 1, arm.label),
                case,
                arm,
                ("profile", "test"),
                0,
                None,
                60,
            )
        )
        return row, posts[-1]

    return run


def test_only_registered_limits_change_the_wire_bytes(trial):
    m = Manifest.read()
    _, baseline = trial(m)
    # Captured on 243301e. No limits, condition or variant changes in the input.
    assert (
        sha256(baseline).hexdigest()
        == "7c03a6b666c305130a116d7fc5909f35fb9e4b24a10a9f73381601b85454b5a6"
    )
    for name, expected in [
        ("deadline-v1", b'{"deadlineMs":25920}'),
        ("output-v1", b'{"maxOutputTokens":130}'),
    ]:
        row, body = trial(registered(name))
        assert body == b'{"limits":' + expected + b"," + baseline[1:]
        assert row["condition"] == name and row["limits"] == json.loads(expected)


def test_deadline_grades_latest_part_even_without_completion(trial):
    m = registered("deadline-v1")
    row, _ = trial(
        m, chunks=[("old", "progress"), ("new", DRAFT[:8]), ("new", DRAFT[8:])]
    )
    assert row["score"] == 0.05 and row["answer"] == DRAFT
    assert row["ended_on"] == "deadlineMs" and row["delivered"]
    assert row["failure_class"] == "fail"
    summary = compare(m, [row])
    assert "score 0.0500 · full 0/1" in summary
    assert "ended on limit 1 · delivered 1" in summary


def test_deadline_before_generation_is_measured_zero(trial):
    m = registered("deadline-v1")
    row, _ = trial(m, count=2)
    assert row["failure_class"] == "fail" and row["score"] == 0
    assert not row["delivered"] and row["model_calls"] == 0
    assert "ended on limit 1 · delivered 0" in compare(m, [row])


@pytest.mark.parametrize(
    "message",
    [LEGACY, V2, "The provider could not complete the request."],
    ids=["legacy", "v2", "outage"],
)
def test_output_limit_distinguished_from_outage(trial, message):
    row, _ = trial(
        registered("output-v1"),
        {"code": "provider_error", "message": message},
        [("p", DRAFT)],
    )
    if message in (LEGACY, V2):
        assert row["failure_class"] == "fail" and row["score"] == 0.05
        assert row["ended_on"] == "maxOutputTokens"
    else:
        assert row["failure_class"] == "infra" and row["score"] is None
        assert row["condition"] == "output-v1" and row["ended_on"] is None


def test_reports_and_resume_reject_mixed_conditions_even_with_same_digest(tmp_path):
    m = Manifest.read()
    rows = [
        {
            "task": task,
            "sample": "order",
            "epoch": 1,
            "arm": "oracle",
            "retry": 0,
            "manifest": m.digest,
            "condition": name,
            "full_success": False,
            "score": 0,
            "failure_class": "fail",
            "scores": {},
            "queue_ms": 0,
            "execution_ms": 1,
            "tokens": {
                "api_key": {
                    "input": 10,
                    "cached_input": 0,
                    "cache_write": 0,
                    "output": 2,
                }
            },
        }
        for task, name in [("archivo", "baseline"), ("depot", "deadline-v1")]
    ]
    (tmp_path / "rows.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    cal = Calibration.read(HOME / "manifests/calibration.toml")
    for operation, args in [
        (compare, (m, rows)),
        (estimate, (m, rows)),
        (calibration.report, (cal, rows)),
        (read_rows, (tmp_path, m)),
    ]:
        with pytest.raises(ValueError, match="mixed conditions"):
            operation(*args)


def test_pressure_calibration_counts_full_drafts_and_empty_deadlines(trial):
    m = Calibration.read(HOME / "manifests/pressure.toml", "quotation").model_copy(
        update={"deployment": "https://example.invalid"}
    )
    full, _ = trial(m, chunks=[("answer", json.dumps(reference(CASES[0])))])
    empty, _ = trial(m, case=CASES[1])
    summary = calibration.report(m, [empty, full])
    assert "Condition deadline-v1" in summary
    assert "all · score 0.5000 · full 1/2" in summary
    assert "ended on limit 2 · delivered 1" in summary
    assert "queue_ms 60000.0 / 60000.0 / 60000.0" in summary
    assert "execution_ms 26000.0 / 26000.0 / 26000.0" in summary
    with pytest.raises(ValueError, match="condition limits"):
        calibration.report(m, [dict(full, limits=empty["limits"])])


def test_calibration_refuses_unsupported_output_before_submission(monkeypatch):
    template = Calibration.read(HOME / "manifests/calibration.toml").model_dump()
    template["fingerprint"].update(worker_image="test", model_snapshot="gpt-6.2-sol")
    template["arm"].update(
        profile_revision=2, model="gpt-6.2-sol", credential="subscription"
    )
    m = Calibration.model_validate(
        dict(
            template,
            condition="output-v1",
            profile="calibration",
            deployment="https://example.invalid",
        )
    )
    monkeypatch.setenv("PATINA_EVAL_APP_KEY", "test")

    def profiles(url, **kwargs):
        return httpx.Response(
            200,
            request=httpx.Request("GET", url),
            json={
                "profiles": [
                    {
                        "id": "calibration",
                        "revision": 2,
                        "models": {"default": m.arm.model},
                        "capabilities": {"tools": True, "imageInput": True},
                        "limitEnforcement": {"maxOutputTokens": "unsupported"},
                    }
                ]
            },
        )

    monkeypatch.setattr(httpx, "get", profiles)
    assert "cannot enforce maxOutputTokens" in calibration.plan(m)
    with pytest.raises(ValueError, match="cannot enforce maxOutputTokens"):
        calibration.live_app(m)


def test_recovery_conditions_keep_the_same_authoritative_data():
    from patina_eval.suites.driver import RECOVERY
    from patina_eval.suites.mcp import Archive

    def fixture(name):
        return Archive(RECOVERY[name]["fault"])

    clean = fixture("clean-v1")
    outage = fixture("inventory-failure-v1")
    assert outage.call("inventory", {})["isError"]
    assert outage.call("inventory", {}) == clean.call("inventory", {})
    cut = fixture("charges-truncated-v1")
    primary = clean.call("charges", {})["content"][0]["text"]
    assert json.loads(primary)
    assert cut.call("charges", {})["content"][0]["text"] == primary[: len(primary) // 2]
    assert cut.call("journal", {}) == clean.call("charges", {})


def test_scripted_exhausted_recovery_grades_last_streamed_part(fixture_worker):
    from test_scripted import assert_extends, usage

    m = registered("output-v1")
    arm = m.arms[0]
    case = CASES[0]
    profile, secret, script, *_ = runner.seed(
        [
            {
                "text": text,
                "finish": "max_output_tokens",
                "usage": usage(400, 130, 0, 0),
            }
            for text in ("First draft", DRAFT)
        ],
        policy=arm.executionPolicyVersion,
        settings={"sandboxMode": "on_demand", "tools": "full"},
    )
    row = asyncio.run(
        runner.attempt(
            m,
            (case.id, "order", 1, arm.label),
            case,
            arm,
            (profile, secret),
            0,
            None,
            60,
        )
    )
    assert row["status"] == "failed" and row["ended_on"] == "maxOutputTokens"
    assert row["score"] == 0.05 and row["answer"] == DRAFT
    first, retry = httpx.get(script, trust_env=False).raise_for_status().json()
    assert_extends(first, retry)
    for body in (first, retry):
        assert json.loads(body)["max_output_tokens"] == 130
        assert m.condition not in body and m.variant_id not in body


@pytest.mark.parametrize(
    "failure,status,reason",
    [
        ({"code": "anomaly_detected"}, "failed", "anomaly_detected"),
        ({"code": "model_call_limit_exceeded"}, "failed", "model_call_limit_exceeded"),
        ({"code": "provider_error", "message": LEGACY}, "failed", "output_limit"),
        ({"code": "provider_error", "message": V2}, "failed", "output_limit"),
        (
            {"code": "provider_error", "reason": "output_schema_mismatch"},
            "failed",
            "output_schema_mismatch",
        ),
        (None, "cancelled", "cancelled"),
        (None, "waiting", "unexpected_input"),
    ],
)
def test_candidate_stops_stay_in_quality(trial, failure, status, reason):
    m = Manifest.read()
    row, _ = trial(m, failure, status=status)
    assert row["failure_class"] == "fail" and row["score"] == 0
    assert row["reason"] == reason
    assert "score 0.0000 · full 0/1" in compare(m, [row])
    if status == "waiting":
        assert row["status"] == "cancelled" and row["execution_ms"] == 30000


def test_draft_selection_ignores_later_progress_and_reports_distinct_outcomes(trial):
    m = Calibration.read(HOME / "manifests/pressure.toml").model_copy(
        update={"deployment": "https://example.invalid"}
    )
    full = json.dumps(reference(CASES[0]))
    row, _ = trial(m, chunks=[("answer", full), ("progress", '{"working":true}')])
    assert row["answer"] == full and row["score"] == 1
    partial, _ = trial(m, chunks=[("answer", full), ("revision", DRAFT)], case=CASES[1])
    assert partial["answer"] == DRAFT
    prose, _ = trial(m, chunks=[("p", "Working")], case=CASES[2])
    assert prose["delivered"] and not prose["parseable"]
    assert not row["service_success"] and row["parseable"] and row["rubric_success"]
    assert (
        "service success 0 · text delivered 3 · parseable 2 · rubric success 1"
        in calibration.report(m, [row, partial, prose])
    )


def test_limit_grader_exception_is_missing_evidence(trial, monkeypatch):
    def broken(*args):
        raise ValueError("grader offline")

    monkeypatch.setattr(runner, "grade", broken)
    row, _ = trial(registered("deadline-v1"), chunks=[("p", DRAFT)])
    assert row["failure_class"] == "grader" and row["score"] is None
    assert row["delivered"] and row["parseable"] and row["rubric_success"] is None


def test_cancellation_before_first_generation_stays_in_quality(trial):
    row, _ = trial(Manifest.read(), None, status="cancelled", count=2)
    assert row["failure_class"] == "fail" and row["score"] == 0
    assert row["reason"] == "cancelled" and row["model_calls"] == 0
