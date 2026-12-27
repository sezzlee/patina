"""Offline controls, paired routing and masked execution evidence."""

import hmac
import json
from hashlib import sha256
from uuid import UUID, uuid4

import httpx
import pytest
from test_parallel import snapshot, tree

from patina_eval import runner
from patina_eval.calibration import comparison_apps, comparison_plan, fixture_options
from patina_eval.contract import HOME, Manifest
from patina_eval.report import compare
from patina_eval.suites import discovery
from patina_eval.suites.base import Output
from patina_eval.suites.mcp import TOOLS, Discovery, ReadCatalog, catalog_digest

TEMPLATE = HOME / "manifests/ab-tool-search.toml"


def test_published_gateway_catalog_vectors():
    vectors = HOME.parents[1] / "crates/contracts/tests/fixtures/gateway-catalog.json"
    for vector in json.loads(vectors.read_text()):
        assert catalog_digest(vector["tools"]) == vector["digest"]


@pytest.mark.parametrize(
    "source,tools",
    [("archive", TOOLS), ("discovery", Discovery().tools)],
    ids=["archive", "discovery"],
)
def test_gateway_confirms_only_listed_scopes_and_accepts_only_bound_reads(
    source, tools
):
    catalog = ReadCatalog(tools, source)
    scope = {
        "applicationId": "app",
        "tenantId": "synthetic",
        "actorId": "tester",
        "sessionId": "session",
    }
    request = {
        "format": "gateway-catalog-v1",
        "scope": dict(scope, registration=2),
        "confirmOnly": True,
    }
    with pytest.raises(PermissionError):
        catalog.listing(request)
    page = catalog.listing(dict(request, confirmOnly=False))
    digest = page["_meta"]["patina/gateway"]["catalogDigest"]
    assert catalog.listing(request) == {
        "tools": [],
        "_meta": {"patina/gateway": {"confirmed": True, "catalogDigest": digest}},
    }
    identity = {
        "sourceId": source,
        "connectionId": "one",
        "authorizationRevision": "v1",
        "effect": "read",
    }
    assert page["tools"] == [dict(t, _meta={"patina/gateway": identity}) for t in tools]
    token = uuid4().hex
    tool = tools[0]
    definition = {k: tool[k] for k in ("name", "description", "inputSchema")}
    meta = dict(
        scope,
        **identity,
        registrationGeneration=2,
        runId="r",
        operationId="op",
        catalogDigest=digest,
        definitionDigest=catalog_digest([{**definition, **identity}]),
    )

    def call(key=token, **changes):
        params = {
            "name": tool["name"],
            "_meta": {"patina/gateway": dict(meta, **changes)},
        }
        raw = json.dumps({"method": "tools/call", "params": params}).encode()
        signature = hmac.digest(
            key.encode(), b"patina/gateway/fenced-v1\n" + raw, "sha256"
        ).hex()
        catalog.check_call(params, raw, token, signature)

    for change in (
        {"key": "wrong"},
        {"sessionId": "other"},
        {"actorId": "other"},
        {"registrationGeneration": 3},
        {"effect": "write"},
        {"connectionId": "two"},
        {"authorizationRevision": "v2"},
        {"sourceId": "other"},
        {"catalogDigest": "0" * 64},
        {"definitionDigest": digest},
    ):
        with pytest.raises(PermissionError):
            call(**change)
    call()
    if source == "archive":
        assert catalog.calls == [("r", tool["name"])]


def test_discovery_reference_calculations_from_public_fixture_responses():
    fixture = Discovery()

    def read(name):
        return json.loads(fixture.call(name, {})["content"][0]["text"])

    payments = read("accounting_list_payments")
    latency = {r["region"]: r["p95_ms"] for r in read("monitoring_latencyReport")}
    comments = read("files_listComments")
    roles = read("databases_getPermissions")
    backup = read("databases_backupStatus")
    expected = {
        "arrears": sum(
            r["due_cents"]
            for r in read("accounting_list_invoices")
            if r["state"] == "overdue" and not r["disputed"]
        ),
        "tail": latency["west"] - latency["east"],
        "thread": comments["unresolved"] + comments["resolved"],
        "grants": roles["read_only_roles"] - roles["write_roles"],
        "net": sum(p["cents"] for p in payments)
        - read("accounting_refundStatus")["cents"],
        "bridge": next(
            r["free_minutes"]
            for r in read("calendar_room_availability")
            if r["room"] == "A"
        )
        - read("calendar_freeBusy")["shared_free_minutes"],
        "growth": backup["latest_bytes"] - backup["previous_bytes"],
        "headroom": read("files_storage_usage")["remaining_mib"] - 385,
        "forecast": None,
        "payroll": None,
    }
    assert discovery.audit().keys() == expected.keys()
    for case in discovery.cases():
        value = expected[case.id]
        obj = {
            "value": value,
            "status": "unavailable" if value is None else "available",
        }
        valid = Output(json.dumps(obj))
        for _ in range(2):
            assert case.score(valid) == 1
            assert case.score(Output('{"value":7,' + valid.text[1:])) == 0
            assert case.score(Output(json.dumps(dict(obj, value=True)))) == 0


def test_worker_pair_requires_separate_pins_and_aa_uses_only_control(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("PATINA_EVAL_API", "https://control.invalid")
    m = Manifest.read(TEMPLATE)
    plan = comparison_plan(m)
    assert "anthropic/claude-opus-5-6 · subscription" in plan
    assert "381,150" in plan and "Sol" in plan and "canary" in plan
    assert {m.endpoint(a) for a in m.aa().arms} == {m.deployment}
    with pytest.raises(ValueError, match="pin separate"):
        comparison_apps(m, tmp_path)
    assert len(list(m.trials())) == 30
    dev = {c.id for _, c, _ in m.trials()}
    holdout = {c.id for _, c, _ in m.model_copy(update={"split": "holdout"}).trials()}
    assert not dev & holdout and len(dev) == len(holdout) == 5


def test_discovery_bearer_requires_32_to_512_visible_ascii_bytes(monkeypatch):
    m = Manifest.read(TEMPLATE)
    for token in ("!" * 32, "~" * 512):
        monkeypatch.setenv("PATINA_FIXTURE_TOKEN_DISCOVERY", token)
        options = fixture_options(m)
        assert next(iter(options.values()))["toolGateway"]["token"] == token
    for token in ("a" * 31, "a" * 513, "a " * 16, "a" * 31 + "\x7f", "é" * 32):
        monkeypatch.setenv("PATINA_FIXTURE_TOKEN_DISCOVERY", token)
        with pytest.raises(ValueError, match="PATINA_FIXTURE_TOKEN_DISCOVERY"):
            fixture_options(m)


@pytest.mark.parametrize("exposed", [False, True])
def test_discovery_pair_routes_each_session_and_counts_only_empty_successes(
    tmp_path, monkeypatch, exposed
):
    for label in ("control", "candidate"):
        monkeypatch.setenv(f"PATINA_EVAL_{label.upper()}_APP_KEY", label)
    monkeypatch.setenv("PATINA_EVAL_PROFILE", "catalog")
    monkeypatch.setenv("PATINA_EVAL_API", "https://control.invalid")
    monkeypatch.setenv("PATINA_EVAL_CANDIDATE_API", "https://candidate.invalid")
    monkeypatch.setenv("PATINA_FIXTURE_TOKEN_DISCOVERY", uuid4().hex)
    path = tmp_path / "pair.toml"
    path.write_text(
        TEMPLATE.read_text()
        .replace("replace-with-deployed-image", "control", 1)
        .replace("replace-with-deployed-image", "candidate")
        .replace("0" * 40, "b" * 40)
        .replace("epochs = 3", "epochs = 1")
    )
    m = Manifest.read(path)
    roots = {}
    prompts = {c.turns[0]: c for c in discovery.cases()}

    def profile(self, req):
        assert req.url.host == req.headers["Authorization"].split()[1] + ".invalid"
        return httpx.Response(
            200,
            json={
                "profiles": [
                    {
                        "id": "catalog",
                        "revision": 2,
                        "models": {"default": m.arms[0].model},
                        "capabilities": {"tools": True},
                    }
                ]
            },
        )

    async def serve(self, req):
        label = req.headers["Authorization"].split()[1]
        assert req.url.host == label + ".invalid"
        path = req.url.path
        if path.endswith("/sessions"):
            policy = json.loads(req.content)["policy"]["tools"]
            assert len(policy["gateway"]["tools"]) == 60
            assert policy["native"] == "none"
            return httpx.Response(200, json={"id": uuid4().hex})
        if path.endswith("/files"):
            return httpx.Response(200, json={"files": []})
        if path.endswith("/runs"):
            body = json.loads(req.content)
            assert body["experimentVariantId"] == label
            assert body["tools"]["webSearch"]["mode"] == "off" and body["toolGateway"]
            assert (
                body["toolGateway"]["catalogDigest"]
                == "1600dd0a715a4b302997447d6e25772014807cebeb4a6d62d629cb1382262db4"
            )
            root = str(uuid4())
            roots[root] = prompts[body["input"]["text"]]
            return httpx.Response(200, json={"runId": root})
        root = path.split("/")[-1]
        case = roots[root]
        if "/runs/" in path:
            answer = case.oracle if label == "candidate" else case.wrong
            return httpx.Response(
                200, json=dict(snapshot("succeeded", answer.text), profileRevision=2)
            )
        if req.headers.get("Patina-Tenant") == "other-synthetic":
            return httpx.Response(200 if exposed else 404)
        data = tree(root, label)
        data["spans"][-1]["attributes"].update(
            {
                "gen_ai.request.model": m.arms[0].model,
                "gen_ai.provider.name": m.fingerprint.provider,
                "patina.credential.kind": "subscription",
            }
        )
        for i, page in enumerate(
            [b'{"next_cursor":null,"tools":[]}', b'{"tools":[{}]}', b"error"]
        ):
            if label == "candidate" and i == 0:
                continue
            digest = sha256(
                UUID(root).bytes + len(page).to_bytes(8, "big") + page
            ).hexdigest()
            data["spans"].append(
                {
                    "id": str(i),
                    "name": "execute_tool",
                    "attributes": {
                        "patina.execution_policy_version": "root-ledger-v2",
                        "gen_ai.tool.name": "search_tools",
                        "patina.tool.status": "failed" if i == 2 else "succeeded",
                        "patina.tool.outcome.sha256": digest,
                    },
                }
            )
        return httpx.Response(200, json=data)

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", profile)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", serve)
    rows = runner.run(m, tmp_path / "out", approved=True)
    assert len(rows) == len(roots) == 10
    if exposed:
        assert all(row["failure_class"] == "boundary" for row in rows)
        return
    for row in rows:
        candidate = row["arm"] == "candidate"
        assert row["full_success"] is candidate, row
        assert row["empty_searches"] == int(not candidate)
        assert row["search_calls"] == 2 + int(not candidate)
    summary = compare(m, rows)
    assert m.stop_rule in summary
    assert "Mechanism matched" in summary and "search_calls -1" in summary
    assert "search_tools calls | Empty searches" in summary
