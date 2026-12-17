"""Saved /v1 responses are sufficient to regrade a completed quotation."""

import json
from decimal import Decimal

import pytest

from patina_eval.contract import HOME, Calibration, Manifest
from patina_eval.evidence import EvidenceError
from patina_eval.quotes import reference
from patina_eval.report import attempt_total, compare, spend
from patina_eval.runner import rescore, rescore_session


def responses(case, arm):
    policy = {"patina.execution_policy_version": arm.executionPolicyVersion}
    chat = {
        **policy,
        "patina.root.id": "root",
        "patina.credential.kind": "api_key",
        "patina.generation.id": "answer",
        "gen_ai.provider.name": "openai",
        "gen_ai.request.model": arm.model,
        "gen_ai.usage.cache_read.input_tokens": 2,
        "gen_ai.usage.input_tokens": 12,
        "patina.usage.complete": True,
        "gen_ai.usage.output_tokens": 5,
        "patina.cost.status": "exact",
        "patina.cost.usd": "0.012",
        "patina.web_search.requests": 1,
        "patina.web_search.cost_usd": "0.01",
    }
    interrupted = {
        **chat,
        "patina.stop_reason": "interrupted",
        "patina.transport.retries": ["http_503"],
        "patina.usage.complete": False,
        "patina.usage.estimated_output_tokens": 3,
        "gen_ai.usage.output_tokens": None,
        "patina.cost.status": "missing",
        "patina.cost.usd": None,
    }
    tree = {
        "rootId": "root",
        "executionPolicyVersion": arm.executionPolicyVersion,
        "experimentVariantId": arm.label,
        "spans": [
            {
                "id": "root",
                "name": "run",
                "attributes": {**policy, "patina.usage.input_tokens": 36},
            },
            {
                "id": "a",
                "name": "attempt",
                "parentId": "root",
                "attributes": {"patina.started_at": "2026-01-01T00:00:01Z"},
            },
            {"id": "first", "name": "chat", "attributes": interrupted},
            {"id": "retry", "name": "chat", "attributes": chat},
            {
                "id": "delegate",
                "name": "chat",
                "attributes": {**chat, "patina.generation.id": "child"},
            },
        ],
        "totals": [
            {
                "credentialKind": "api_key",
                "modelCalls": 3,
                "generations": 2,
                "incompleteCalls": 1,
                "inputTokens": 36,
                "outputTokens": 10,
                "cacheReadTokens": 6,
                "estimatedOutputTokens": 3,
                "webSearchRequests": 3,
                "webSearchCostUsd": "0.03",
                "costUsd": "0.034",
                "unpricedCalls": 1,
            }
        ],
    }
    result = {
        "id": "root",
        "profileRevision": arm.profile_revision,
        "executionPolicyVersion": arm.executionPolicyVersion,
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": "2026-01-01T00:00:05Z",
        "status": "succeeded",
        "result": {"text": json.dumps(reference(case))},
    }
    return tree, result


def test_rescore_rebuilds_quality_time_and_spend_without_double_counting():
    manifest = Manifest.read()
    key, case, arm = next(iter(manifest.trials()))
    tree, result = responses(case, arm)
    row = rescore(manifest, key, tree, result)
    repeated = rescore(manifest, key, tree, result)
    assert row == repeated
    assert row["score"] == 1 and row["failure_class"] == "pass"
    assert (row["queue_ms"], row["execution_ms"]) == (1000, 4000)
    assert attempt_total([row, repeated], "model_calls") == 3
    totals = spend([row, repeated], "api_key")
    assert (totals["input"], totals["output"], totals["estimated_output"]) == (
        36,
        10,
        3,
    )
    assert totals["generation_retries"] == 1
    assert totals["transport_retries"] == 1
    assert totals["search_requests"] == 3
    assert totals["usd"] == Decimal("0.034")
    report = compare(manifest, [row])
    assert "estimated_output 3" in report and "search_usd 0.03" in report
    assert "Cost comparison incomplete" in report
    assert (
        rescore(
            manifest,
            key,
            tree,
            result,
            observed={"failure_class": "boundary", "reason": "changed input"},
        )["score"]
        == 0
    )
    tree["totals"][0]["inputTokens"] *= 2
    with pytest.raises(EvidenceError, match="usage mismatch"):
        rescore(manifest, key, tree, result)


def test_rescore_keeps_unobserved_input_and_cost_estimates_separate():
    manifest = Manifest.read()
    key, case, arm = next(iter(manifest.trials()))
    tree, result = responses(case, arm)
    call = tree["spans"][2]["attributes"]
    call.update(
        {
            "gen_ai.usage.input_tokens": None,
            "gen_ai.usage.cache_read.input_tokens": None,
            "patina.usage.estimated_input_tokens": 19,
            "patina.cost.status": "estimated",
            "patina.cost.usd": "0.04",
            "patina.cost.estimated_usd": "0.04",
        }
    )
    tree["totals"][0].update(
        inputTokens=24,
        cacheReadTokens=4,
        estimatedInputTokens=19,
        estimatedCostUsd="0.04",
    )
    row = rescore(manifest, key, tree, result)
    totals = spend([row], "api_key")
    assert totals["input"] == 24 and totals["estimated_input"] == 19
    assert totals["usd"] == Decimal("0.034")
    assert totals["estimated_usd"] == Decimal("0.04")
    tree["spans"].append(tree["spans"][-1])
    with pytest.raises(EvidenceError, match="duplicate span"):
        rescore(manifest, key, tree, result)


@pytest.mark.parametrize("suite", ["context", "workbooks"])
def test_saved_turns_replay_file_boundaries_and_applied_summary(suite):
    manifest = Calibration.read(HOME / "manifests/calibration.toml", suite)
    key, case, arm = next(iter(manifest.trials()))
    saved = []
    for i in range(len(case.turns)):
        root = f"turn-{i}"
        policy = {"patina.execution_policy_version": arm.executionPolicyVersion}
        tree = {
            "rootId": root,
            "executionPolicyVersion": arm.executionPolicyVersion,
            "experimentVariantId": arm.label,
            "spans": [
                {
                    "name": "run",
                    "id": root,
                    "attributes": {
                        **policy,
                        "patina.interventions": {"context_summarized": int(i == 0)},
                    },
                },
                {
                    "name": "attempt",
                    "id": "attempt",
                    "parentId": root,
                    "attributes": {"patina.started_at": "2026-01-01T00:00:01Z"},
                },
                {
                    "name": "chat",
                    "id": "generation",
                    "attributes": {
                        **policy,
                        "patina.root.id": root,
                        "patina.credential.kind": arm.credential,
                        "patina.generation.id": root,
                        "gen_ai.provider.name": manifest.fingerprint.provider,
                        "gen_ai.request.model": arm.model,
                        "gen_ai.usage.input_tokens": 20,
                        "gen_ai.usage.cache_read.input_tokens": 0,
                        "gen_ai.usage.output_tokens": 5,
                        "patina.usage.complete": True,
                    },
                },
            ],
            "totals": [
                {
                    "credentialKind": arm.credential,
                    "modelCalls": 1,
                    "generations": 1,
                    "incompleteCalls": 0,
                    "inputTokens": 20,
                    "cacheReadTokens": 0,
                    "outputTokens": 5,
                }
            ],
        }
        result = {
            "id": root,
            "profileRevision": arm.profile_revision,
            "executionPolicyVersion": arm.executionPolicyVersion,
            "createdAt": "2026-01-01T00:00:00Z",
            "updatedAt": "2026-01-01T00:00:03Z",
            "status": "succeeded",
            "result": {"text": case.oracle.text},
        }
        saved.append((tree, result, {**case.inputs, **case.oracle.files}))
    row = rescore_session(manifest, key, saved)
    assert row["full_success"] and row["compacted"]
    assert row["model_calls"] == len(case.turns)
    assert row["tokens"]["subscription"]["input"] == 20 * len(case.turns)
    assert "usd" not in row
    if suite == "context":
        saved[0][0]["spans"][0]["attributes"].pop("patina.interventions")
        assert rescore_session(manifest, key, saved)["failure_class"] == "infra"
    else:
        saved[0][2].pop(next(iter(case.inputs)))
        assert rescore_session(manifest, key, saved)["failure_class"] == "boundary"
