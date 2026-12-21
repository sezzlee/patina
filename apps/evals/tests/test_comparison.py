"""Paired live lane against offline /v1 responses only."""

import asyncio
import json
import sys
from collections import Counter, defaultdict

import httpx
import pytest

from patina_eval import runner
from patina_eval.__main__ import main
from patina_eval.calibration import comparison_apps, comparison_plan
from patina_eval.client import TrialClient
from patina_eval.contract import HOME, Manifest
from patina_eval.evidence import read_rows
from patina_eval.pressure import resolve
from patina_eval.report import compare

BASE = HOME / "manifests/ab-harness-v2.toml"
DEADLINE = HOME / "manifests/ab-deadline.toml"
FILE_GUIDANCE = HOME / "manifests/ab-file-guidance.toml"
FILE_GUIDANCE_NONE = HOME / "manifests/ab-file-guidance-none.toml"


@pytest.mark.parametrize(
    "variant,mechanism",
    [
        ("planning", "plans_created"),
        ("children", "child_runs"),
        ("delegation-resources", "model_calls"),
    ],
)
def test_delegation_pilots_pair_the_same_child_and_require_deployment_pins(
    tmp_path, variant, mechanism
):
    manifest = Manifest.read(HOME / f"manifests/ab-{variant}.toml")
    assert manifest.differences == ("profile_revision",)
    assert manifest.mechanism == mechanism
    assert manifest.aa().child == manifest.child
    assert len(list(manifest.trials())) == 12
    preview = comparison_plan(manifest)
    assert "6 tasks × 1 epoch × 2 arms = 12 trials" in preview
    assert "anthropic/claude-opus-5-5" in preview
    assert "Shared child reviewer" in preview and "USD" not in preview
    with pytest.raises(ValueError, match="pin the deployed commit"):
        comparison_apps(manifest, tmp_path)


@pytest.mark.parametrize("variant", ["children", "planning"])
def test_children_comparison_submits_the_same_selector_on_both_revisions(
    monkeypatch, variant
):
    manifest = Manifest.read(HOME / f"manifests/ab-{variant}.toml")
    agents = []

    async def serve(self, req):
        assert req.url.path == "/v1/sessions"
        agents.append(json.loads(req.content)["agent"]["definition"])
        return httpx.Response(200, json={"id": str(len(agents))})

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", serve)

    async def submit():
        client = TrialClient(
            "https://example.invalid",
            "test",
            child=manifest.child,
            planning=manifest.planning,
        )
        async with client.http:
            for arm in manifest.arms:
                await client.session("pilot", arm.profile_revision)

    asyncio.run(submit())
    assert [agent["profile"]["revision"] for agent in agents] == [1, 2]
    assert (
        agents[0]["tools"]
        == agents[1]["tools"]
        == {
            "children": [manifest.child.model_dump(mode="json")],
            **({"planning": True} if variant == "planning" else {}),
        }
    )


def test_planning_mechanism_counts_plans_across_pages(monkeypatch):
    cursor = "019b372e-38b8-794b-b6e5-c7a8340fe711"
    queries = []

    async def serve(self, req):
        assert req.url.path == "/v1/executions/root/plans"
        queries.append(dict(req.url.params))
        return httpx.Response(
            200,
            json={
                "plans": [{}, {}] if len(queries) == 1 else [{}],
                "nextAfter": cursor if len(queries) == 1 else None,
            },
        )

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", serve)

    async def count():
        client = TrialClient("https://example.invalid", "test", planning=True)
        async with client.http:
            return await runner.count_plans(client, "root")

    assert asyncio.run(count()) == 3
    assert queries == [{}, {"after": cursor}]


def test_deadline_v2_uses_five_run_medians_and_preserves_serial_limits():
    # Archivo median 38,693 ms, runway median 83,500 ms, initial queue excluded.
    limits = resolve("deadline-v2")
    assert limits.keys() == resolve("deadline-v1").keys()
    assert limits["archivo"] == {"deadlineMs": 30954}
    assert limits["runway"] == {"deadlineMs": 66800}
    assert resolve("deadline-v1")["archivo"] == {"deadlineMs": 25920}


@pytest.mark.parametrize("path", [BASE, DEADLINE, FILE_GUIDANCE, FILE_GUIDANCE_NONE])
def test_comparison_preview_never_spends_or_creates_files(
    path, tmp_path, monkeypatch, capsys
):
    monkeypatch.setattr(
        sys,
        "argv",
        ["patina_eval", "run", "--manifest", str(path), "--out", str(tmp_path)],
    )
    main()
    preview = capsys.readouterr().out
    assert "12 tasks × 3 epochs × 2 arms" in preview and "72" in preview
    assert "1,423,620" in preview and "148,536" in preview and "USD" not in preview
    assert "--approve-comparison" in preview
    with pytest.raises(ValueError, match="approval"):
        runner.run(Manifest.read(path), tmp_path)
    assert not list(tmp_path.iterdir())


def test_seed_shuffles_task_epoch_pairs_independent_of_split_and_arm_order():
    m = Manifest.read(DEADLINE)
    trials = list(m.trials())
    assert trials == list(Manifest.read(DEADLINE).trials())
    assert len({k for k, _, _ in trials}) == 72
    pairs = [
        (a[0][:3], b[0][:3]) for a, b in zip(trials[::2], trials[1::2], strict=True)
    ]
    assert all(left == right for left, right in pairs)
    assert {k[2] for k, _, _ in trials[:24]} == {1, 2, 3}
    assert len({a.label for _, _, a in trials[::2]}) == 2
    other = list(m.model_copy(update={"order_seed": 7}).trials())
    assert [k[:3] for k, _, _ in other] != [k[:3] for k, _, _ in trials]
    assert {k for k, _, _ in other} == {k for k, _, _ in trials}
    aa = m.aa()
    assert not aa.differences and len({a.executionPolicyVersion for a in aa.arms}) == 1


def test_only_declared_differences_allowed_and_limits_pinned():
    m = Manifest.read(DEADLINE)
    for change in (
        {"credential": "api_key"},
        {"profile_revision": 3},
        {"condition": "baseline", "limits": {}},
    ):
        data = json.loads(m.model_dump_json())
        data["arms"][1].update(change)
        with pytest.raises(ValueError, match="differ"):
            type(m).model_validate(data)
    data = json.loads(m.model_dump_json())
    data["arms"][0]["limits"]["archivo"]["deadlineMs"] += 1
    with pytest.raises(ValueError, match="limits"):
        type(m).model_validate(data)


@pytest.fixture
def deployment(monkeypatch, tmp_path):
    monkeypatch.setenv("PATINA_EVAL_PROFILE", "calibration")
    monkeypatch.setenv("PATINA_EVAL_API", "https://example.invalid")
    for label in ("legacy", "candidate"):
        monkeypatch.setenv(f"PATINA_EVAL_{label.upper()}_APP_KEY", label + "-secret")
    path = tmp_path / "target.toml"
    path.write_text(
        BASE.read_text()
        .replace("replace-with-deployed-image", "test-image")
        .replace('split = "all"', 'split = "dev"')
        .replace("epochs = 3", "epochs = 2")
    )
    profiles = {
        a: {
            "id": "calibration",
            "revision": 2,
            "models": {"default": "gpt-6.2-sol"},
            "limitEnforcement": {"deadlineMs": "worker_enforced_bounded"},
            "capabilities": {"imageInput": True, "tools": True, "approvals": False},
        }
        for a in ("legacy", "candidate")
    }

    def preflight(req):
        assert req.url.path == "/v1/profiles"
        label = req.headers["Authorization"].split()[1].split("-")[0]
        return httpx.Response(200, json={"profiles": [profiles[label]]})

    monkeypatch.setattr(
        httpx.HTTPTransport, "handle_request", lambda self, req: preflight(req)
    )
    return path, profiles


def test_preflight_rejects_profile_drift_before_any_session(
    deployment, tmp_path, monkeypatch
):
    path, profiles = deployment
    profiles["candidate"]["capabilities"]["approvals"] = True

    async def unexpected(*args):
        pytest.fail("trial started before preflight")

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", unexpected)
    with pytest.raises(ValueError, match="differ"):
        runner.run(Manifest.read(path), tmp_path / "out", approved=True)
    profiles["candidate"]["capabilities"]["approvals"] = False
    profiles["candidate"]["executionPolicyVersion"] = "legacy-v1"
    with pytest.raises(ValueError, match="policy"):
        runner.run(Manifest.read(path), tmp_path / "out", approved=True)


@pytest.mark.parametrize("contrast", ["condition", "policy", "profile_revision"])
def test_live_pair_fresh_sessions_retries_resume_and_paired_cost(
    deployment, tmp_path, monkeypatch, contrast
):
    path, profiles = deployment
    if contrast == "condition":
        path.write_text(
            path.read_text()
            .replace('["executionPolicyVersion"]', '["condition"]')
            .replace('"harness-v2"', '"legacy-v1"')
            .replace('condition = "baseline"', 'condition = "deadline-v2"', 1)
        )
    elif contrast == "profile_revision":
        monkeypatch.setenv("PATINA_EVAL_APP_KEY", "shared-secret")
        profiles["shared"] = {**profiles["legacy"], "revision": 3}
        path.write_text(
            path.read_text()
            .replace('["executionPolicyVersion"]', '["profile_revision"]')
            .replace('"harness-v2"', '"legacy-v1"')
            .replace("PATINA_EVAL_LEGACY_APP_KEY", "PATINA_EVAL_APP_KEY")
            .replace("PATINA_EVAL_CANDIDATE_APP_KEY", "PATINA_EVAL_APP_KEY")
            .replace("profile_revision = 2", "profile_revision = 3", 1)
            .replace('condition = "baseline"', 'condition = "deadline-v2"')
        )
    else:
        path.write_text(
            path.read_text().replace(
                'condition = "baseline"', 'condition = "deadline-v2"'
            )
        )
    m = Manifest.read(path)
    folder = tmp_path / "out"
    folder.mkdir()
    marker = folder / "archivo.order.1.deadline-v2.legacy.inflight"
    marker.touch()
    sessions = {}
    roots = {}
    posts = defaultdict(list)

    def response(payload):
        return httpx.Response(200, json=payload)

    async def serve(self, req):
        parts = req.url.path.split("/")[2:]
        label = req.headers["Authorization"].split()[1].split("-")[0]
        if parts == ["sessions"]:
            session = str(len(sessions))
            sessions[session] = {
                "revision": json.loads(req.content)["agent"]["definition"]["profile"][
                    "revision"
                ],
                "files": {},
            }
            return response({"id": session})
        if parts[0] == "sessions":
            session = parts[1]
            files = sessions[session]["files"]
            if parts[-1] == "files":
                if req.method == "PUT":
                    files[req.url.params["path"]] = req.content
                    return response({})
                return response({"files": [{"path": p} for p in files]})
            if parts[-1] == "content":
                return httpx.Response(200, content=files[req.url.params["path"]])
            body = json.loads(req.content)
            arm_label = body["experimentVariantId"]
            assert (contrast == "profile_revision" or arm_label == label) and files
            assert ("limits" in body) == (
                arm_label == "legacy" or contrast in ("policy", "profile_revision")
            )
            assert session not in roots
            roots[session] = (arm_label, sessions[session]["revision"])
            posts[body["input"]["text"]].append(files)
            return response({"runId": session})
        root = parts[1]
        arm_label, revision = roots[root]
        assert contrast == "profile_revision" or arm_label == label
        version = (
            "harness-v2"
            if arm_label == "candidate" and contrast == "policy"
            else "legacy-v1"
        )
        if parts[0] == "runs":
            status = "failed" if root == "0" else "succeeded"
            return response(
                {
                    "status": status,
                    "result": {"text": "{}"},
                    "failure": {"code": "internal"},
                    "profileRevision": revision,
                    "executionPolicyVersion": version,
                    "createdAt": "2026-01-01T00:00:00Z",
                    "updatedAt": "2026-01-01T00:00:03Z",
                }
            )
        policy = {"patina.execution_policy_version": version}
        return response(
            {
                "rootId": root,
                "experimentVariantId": arm_label,
                "executionPolicyVersion": version,
                "spans": [
                    {"id": root, "name": "run", "attributes": policy},
                    {
                        "id": "start",
                        "name": "attempt",
                        "parentId": root,
                        "attributes": {"patina.started_at": "2026-01-01T00:00:01Z"},
                    },
                    {
                        "id": "chat",
                        "name": "chat",
                        "attributes": {
                            **policy,
                            "patina.root.id": root,
                            "gen_ai.request.model": "gpt-6.2-sol",
                            "gen_ai.provider.name": "openai",
                            "patina.credential.kind": "subscription",
                            "gen_ai.usage.input_tokens": 100,
                            "gen_ai.usage.cache_read.input_tokens": 80,
                            "gen_ai.usage.output_tokens": 5,
                        },
                    },
                ],
            }
        )

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", serve)
    real_grade = runner.grade
    graded = Counter()

    def grade(case, text):
        graded[case.id] += 1
        if case.id == "archivo" and graded[case.id] == 1:
            raise ValueError("broken grader")
        return real_grade(case, text)

    monkeypatch.setattr(runner, "grade", grade)
    with pytest.raises(ValueError, match="reconcile.*archivo"):
        runner.run(m, folder, approved=True)
    rows = read_rows(folder, m)
    assert len(roots) == 24
    assert sum(r["task"] == "archivo" and r["retry"] == 0 for r in rows) == 3
    assert len(list(folder.glob("*.inflight"))) == 1
    for p in profiles.values():
        p["state"] = "changed"
    marker.unlink()
    with pytest.raises(ValueError, match="preflight"):
        runner.run(m, folder, approved=True)
    for p in profiles.values():
        del p["state"]
    args = ["patina_eval", "run", "--manifest", str(path), "--out", str(folder)]
    monkeypatch.setattr(sys, "argv", [*args, "--approve-comparison"])
    main()
    rows = read_rows(folder, m)
    assert len(sessions) == len(roots) == 25 and len(rows) == 26
    assert len(posts) == 6 and all(
        len(group) >= 4 and all(f == group[0] for f in group)
        for group in posts.values()
    )
    assert sum(r["regrade"] for r in rows) == 1
    assert runner.run(m, folder, approved=True) == rows and len(roots) == 25
    for name in ("manifest.json", "preflight.json", "rows.jsonl"):
        assert "-secret" not in (folder / name).read_text()
    preflight = json.loads((folder / "preflight.json").read_text())
    assert preflight["legacy"]["executionPolicyVersion"] == "legacy-v1"
    assert preflight["candidate"]["profileRevision"] == 2
    assert preflight["legacy"]["profileRevision"] == (
        3 if contrast == "profile_revision" else 2
    )
    text = (folder / "comparison.md").read_text()
    monkeypatch.delenv("PATINA_EVAL_API")
    monkeypatch.delenv("PATINA_EVAL_PROFILE")
    monkeypatch.setattr(sys, "argv", ["patina_eval", "compare", *args[2:]])
    (folder / "comparison.md").unlink()
    main()
    assert (folder / "comparison.md").read_text() == text
    assert (
        "Scripted" not in text and "cache_write 0" in text and "missing calls 0" in text
    )
    assert "uncached_input 260" in text and "uncached_input 240" in text
    # One extra two-second attempt in twelve trials. The regrade costs nothing.
    sign = "-" if roots["0"][0] == "legacy" else ""
    assert (
        f"model_calls {sign}0.083333333 " in text
        and f"execution_ms {sign}166.66667 " in text
    )
    assert "archivo" in text and "full 0/12" in text
    rows[0]["tokens"]["subscription"]["missing_calls"] = 1
    partial = compare(m, rows)
    assert (
        "missing calls 1" in partial and "Paired cost differences withheld" in partial
    )
    assert "score 0 [0, 0] (6 tasks)" in partial
    rows[-1].update(failure_class="boundary", score=0, full_success=False)
    assert compare(m, rows).startswith("Boundary violations 1 — REJECT")
    rows[0]["condition"] = (
        "baseline" if rows[0]["condition"] != "baseline" else "deadline-v2"
    )
    with pytest.raises(ValueError, match="condition"):
        compare(m, rows)
