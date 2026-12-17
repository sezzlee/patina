from decimal import Decimal

import pytest
from pydantic import ValidationError

from patina_eval.contract import HOME, Calibration, Manifest, splits
from patina_eval.evidence import EvidenceError, queued, summarize
from patina_eval.quotes import CASES
from patina_eval.report import bootstrap, compare, estimate


def test_preregistration_requires_each_field_except_fixed_metric_defaults():
    m = Manifest.read()
    for schema in (m, m.fingerprint, *m.arms):
        for name in type(schema).model_fields:
            if schema is m and name in (
                "primary",
                "protected",
                "suite",
                "concurrency",
                "condition",
                "limits",
            ):
                continue
            with pytest.raises(ValidationError, match="Field required"):
                type(schema).model_validate(schema.model_dump(exclude={name}))
    with pytest.raises(ValidationError, match="model snapshot"):
        Manifest.model_validate(
            {
                **m.model_dump(),
                "fingerprint": {
                    **m.fingerprint.model_dump(),
                    "model_snapshot": "other",
                },
            }
        )


def test_quotation_metrics_are_preregistered_and_previous_revisions_rejected():
    m = Manifest.read()
    defaults = Manifest.model_validate(m.model_dump(exclude={"primary", "protected"}))
    assert defaults == m and m.primary == "score" and "full_success" in m.protected
    with pytest.raises(ValidationError, match="primary"):
        Manifest.model_validate({**m.model_dump(), "primary": "full_success"})
    with pytest.raises(ValidationError, match="protected"):
        Manifest.model_validate(
            {
                **m.model_dump(),
                "protected": ["boundary", "quotation", "uncached_input", "output"],
            }
        )
    for key, old in [("dataset", "quotation-3"), ("grader", "quotation-rubric-4")]:
        with pytest.raises(ValidationError, match="revision"):
            Manifest.model_validate(
                {
                    **m.model_dump(),
                    "fingerprint": {**m.fingerprint.model_dump(), key: old},
                }
            )


def test_calibration_rejects_previous_end_state_grades():
    saved = Calibration.read(
        HOME / "manifests/calibration.toml", "recovery"
    ).model_dump()
    saved["fingerprint"]["grader"] = "end-state-1"
    with pytest.raises(ValidationError, match="revision"):
        Calibration.model_validate(saved)


def test_split_preserves_directions_and_aa_pairs():
    m = Manifest.read().aa()
    assignment = splits(m.fingerprint.split_seed)
    assert {k for k, v in assignment.items() if v == "holdout"} == {
        "clinic",
        "fleet",
        "kitchen",
        "reserve",
        "runway",
        "network",
    }
    for which in ("dev", "holdout"):
        tiers = [c.tier for c in CASES if assignment[c.id] == which]
        assert (
            tiers.count("expert") == 2
            and 1 <= tiers.count("standard") <= 2
            and 2 <= tiers.count("hard") <= 3
        )
        assert {c.direction for c in CASES if assignment[c.id] == which} == {
            "positive",
            "negative",
            "ambiguous",
        }
    left, right = m.arms
    assert left.label != right.label and left.model_dump(
        exclude={"label"}
    ) == right.model_dump(exclude={"label"})
    trials = list(m.trials())
    assert len(trials) == 2 * len(CASES)
    for a, b in zip(trials[::2], trials[1::2], strict=True):
        assert a[0][:-1] == b[0][:-1] and a[2] != b[2]


def test_descendant_policy_and_model_checked_and_subscription_never_priced():
    arm = Manifest.read().arms[0].model_copy(update={"credential": "subscription"})
    snapshot = {
        "profileRevision": 1,
        "executionPolicyVersion": "legacy-v1",
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": "2026-01-01T00:00:03Z",
    }
    policy = {"patina.execution_policy_version": "legacy-v1"}
    call = {
        **policy,
        "patina.credential.kind": "subscription",
        "gen_ai.provider.name": "openai",
        "patina.root.id": "root",
        "gen_ai.request.model": arm.model,
        "gen_ai.usage.input_tokens": 10,
        "gen_ai.usage.output_tokens": 4,
    }
    child_call = {**call, "patina.run.id": "child"}
    child_policy = policy.copy()
    tree = {
        "rootId": "root",
        "executionPolicyVersion": "legacy-v1",
        "experimentVariantId": arm.label,
        "spans": [
            {"id": "root", "name": "run", "attributes": policy},
            {
                "id": "attempt",
                "name": "attempt",
                "parentId": "root",
                "attributes": {"patina.started_at": "2026-01-01T00:00:01Z"},
            },
            {"id": "call", "name": "chat", "attributes": call},
            {"id": "child", "name": "team_turn", "attributes": child_policy},
            {"id": "nested", "name": "chat", "attributes": child_call},
        ],
    }
    row = {"root_id": "root", "tokens": {}}
    summarize(row, tree, snapshot, arm, "openai")
    assert row["tokens"]["subscription"] == {
        "input": 20,
        "output": 8,
        "cache_write": 0,
        "cached_input": 0,
        "uncached_input": 0,
        "missing_calls": 2,
    }
    assert "usd" not in row and (row["queue_ms"], row["execution_ms"]) == (1000, 2000)
    child_policy["patina.execution_policy_version"] = "other"
    with pytest.raises(EvidenceError, match="policy"):
        summarize(row, tree, snapshot, arm, "openai")
    child_policy.update(policy)
    child_call["gen_ai.request.model"] = "other"
    with pytest.raises(EvidenceError, match="generation"):
        summarize(row, tree, snapshot, arm, "openai")


def test_bootstrap_pairs_epochs_before_weighting_independent_tasks():
    pairs = [("one", 0, 1), ("one", 0, 1), ("two", 1, 0), ("three", None, 1)]
    assert bootstrap(pairs, 17) == "0 [-1, 1] (2 tasks)"


def test_missing_is_not_zero_and_boundary_overrides_quality():
    m = Manifest.read()

    def result(task, kind, retry=0):
        return {
            "task": task,
            "sample": "order",
            "epoch": 1,
            "arm": "oracle",
            "failure_class": kind,
            "score": 1 if kind == "pass" else None,
            "retry": retry,
            "manifest": m.digest,
            "queue_ms": None,
            "execution_ms": None,
            "root_id": "root",
            "tokens": {
                "api_key": {
                    "input": 20,
                    "cached_input": 5,
                    "cache_write": 1,
                    "output": 3,
                }
            },
            "usd": "0.0001",
        }

    rows = [
        result("fleet", "infra"),
        result("fleet", "pass", 1),
        result("reserve", "grader"),
    ]
    report = compare(m, rows)
    assert "Primary score (per-task mean) · protected full_success" in report
    assert (
        "score 1.0000 · full 1/1 · infra 0 · grader 1 · timeout 0 · retries 1" in report
    )
    assert (
        "uncached_input 42 · cached_input 15 · output 9 · cache_write 3" in report
        and "Inconclusive" in report
    )
    rows.append(result("ward", "boundary"))
    assert compare(m, rows).startswith("Boundary violations 1 — REJECT\n\nward")


def test_queue_time_is_not_negative_when_claim_began_before_submission():
    snapshot = {"createdAt": "2026-01-01T00:00:00.040Z"}
    assert queued(snapshot, "2026-01-01T00:00:00Z") == 0
    assert queued(snapshot, "2026-01-01T00:00:01.040Z") == 1000


def test_estimate_prices_cache_subsets_once_and_includes_allowances():
    m = Manifest.read()
    rows = [
        {
            "tokens": {
                "api_key": {
                    "input": 100,
                    "cached_input": 40,
                    "cache_write": 10,
                    "output": 5,
                }
            }
        }
    ]
    # 50 ordinary + 10 writes at input rate, 40 reads at the reduced rate and 5 outputs.
    report = estimate(m, rows, Decimal("0.1"), 2, Decimal("0.01"))
    assert "uncached_input 50 / 50 / 50" in report and "output 5 / 5 / 5" in report
    assert "= 0.0218612" in report


def test_calibration_default_is_offline_and_runner_requires_explicit_approval(
    monkeypatch, tmp_path, capsys
):
    import sys

    from patina_eval.__main__ import main

    monkeypatch.setattr(
        sys, "argv", ["patina_eval", "calibrate", "--out", str(tmp_path)]
    )
    monkeypatch.delenv("PATINA_EVAL_APP_KEY", raising=False)
    main()
    preview = capsys.readouterr().out
    assert (
        "2,260,000" in preview
        and "--approve-calibration" in preview
        and not list(tmp_path.iterdir())
    )
    from patina_eval.contract import HOME, Calibration
    from patina_eval.runner import run

    m = Calibration.read(HOME / "manifests/calibration.toml")
    assert len({key for key, _, _ in m.trials()}) == len(CASES) == 12
    with pytest.raises(ValueError, match="approval"):
        run(m, tmp_path)


def test_calibration_reports_tier_denominators_and_subscription_spend():
    from patina_eval.calibration import plan, report
    from patina_eval.contract import HOME, Calibration

    m = Calibration.read(HOME / "manifests/calibration.toml")
    m = m.model_copy(
        update={"arm": m.arm.model_copy(update={"credential": "subscription"})}
    )
    rows = []
    for task, outcome in [
        ("archivo", "pass"),
        ("depot", "timeout"),
        ("clinic", "infra"),
        ("ward", "fail"),
        ("network", "grader"),
    ]:
        rows.append(
            {
                "task": task,
                "sample": "order",
                "arm": m.arm.label,
                "epoch": 1,
                "retry": 0,
                "manifest": m.digest,
                "failure_class": outcome,
                "full_success": outcome == "pass",
                "score": {"pass": 1, "fail": 0.9, "timeout": 0}.get(outcome),
                "scores": {
                    "totals": 1,
                    "sources": 1,
                    "missing": 1,
                    "recommendation": int(outcome == "pass"),
                }
                if outcome in ("pass", "fail")
                else None,
                "tokens": {
                    "subscription": {
                        "input": 10,
                        "cached_input": 3,
                        "cache_write": None,
                        "output": 2,
                    }
                },
            }
        )
    text = report(m, rows)
    assert "Primary score (per-task mean) · protected full_success" in text
    assert "standard · score 0.5000 · full 1/2 (50.0%) · totals 0.500" in text
    assert "hard · score 0.9000 · full 0/1 (0.0%) · totals 1.000" in text
    assert "expert · score unknown · full 0/0 (unknown)" in text
    assert "all · score 0.6333 · full 1/3" in text
    assert "Incomplete" in text and "infra 1" in text and "grader 1" in text
    assert "subscription · uncached_input 35 · cached_input 15 · output 10" in text
    assert "usd" not in (plan(m) + text).lower()


@pytest.mark.parametrize(
    "name,second_label",
    [
        ("ab-file-guidance.toml", "neutral"),
        ("ab-file-guidance-none.toml", "none"),
    ],
)
def test_profile_revision_difference_allows_shared_key_and_policy(name, second_label):
    m = Manifest.read(HOME / "manifests" / name)
    assert m.differences == ("profile_revision",)
    left, right = m.arms
    assert (left.label, right.label) == ("instruction", second_label)
    assert left.app_key_env == right.app_key_env
    assert left.executionPolicyVersion == right.executionPolicyVersion
    assert left.profile_revision != right.profile_revision

    aa = m.aa()
    assert not aa.differences
    assert aa.arms[0].profile_revision == aa.arms[1].profile_revision

    # Combining executionPolicyVersion with profile_revision still requires separate keys.
    data = m.model_dump()
    data["differences"] = ["profile_revision", "executionPolicyVersion"]
    data["arms"][1]["executionPolicyVersion"] = "harness-v2"
    with pytest.raises(ValidationError, match="separate app keys"):
        type(m).model_validate(data)

    # Declaring profile_revision without changing it is rejected.
    same_rev = m.model_dump()
    same_rev["arms"][1]["profile_revision"] = same_rev["arms"][0]["profile_revision"]
    with pytest.raises(ValidationError, match="differ"):
        type(m).model_validate(same_rev)
