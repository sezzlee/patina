"""Operator-side setup for the isolated local/CI deployment only."""

import os
from pathlib import Path
from uuid import uuid4

import httpx

API = "http://127.0.0.1:18080"
FIXTURE = "http://127.0.0.1:18081"


def require_fixture():
    path = os.getenv("PATINA_EVAL_WORKER_LOG")
    if (
        not path
        or Path(path).read_text().count("API-key provider calls go to a fixture host")
        != 1
    ):
        raise RuntimeError("Expected one fixture worker startup notice")
    if httpx.get(f"{FIXTURE}/health", trust_env=False).raise_for_status().json() != {
        "ok": True
    }:
        raise RuntimeError("Expected scripted provider")


def seed(turns, *, model="gpt-5.4-mini", policy=None, settings=None, gateway=None):
    require_fixture()
    name = f"eval-{uuid4().hex}"
    key = uuid4().hex
    script = f"{FIXTURE}/scripts/{key}"
    httpx.put(script, json=turns, trust_env=False).raise_for_status()
    with httpx.Client(
        base_url=f"{API}/admin/v1/",
        trust_env=False,
        headers={"Authorization": f"Bearer {os.environ['ADMIN_API_KEY']}"},
    ) as admin:
        credential = (
            admin.post(
                "provider-keys",
                json={
                    "name": name,
                    "provider": "openai",
                    "secret": f"sk-eval-{key}",
                },
            )
            .raise_for_status()
            .json()
        )
        app = admin.post("applications", json={"name": name}).raise_for_status().json()
        path = f"applications/{app['application']['id']}"
        sandbox = (settings or {}).get("tools") == "full"
        if policy:
            patch = {"executionPolicyVersion": policy}
            if policy in ("root-ledger-v1", "root-ledger-v2"):
                patch["rootDefaults"] = {
                    "limits": {
                        "executionMs": 60000,
                        "wallMs": 120000,
                        "maxDepth": 1 if policy == "root-ledger-v2" else 0,
                        "maxParallel": 1,
                        "maxModelAttempts": 4,
                        "maxModelTurns": 3,
                    },
                    "serviceLimit": 1000000,
                    "serviceInputTokenRate": 1,
                    "serviceOutputTokenRate": 2,
                }
            if sandbox:
                patch["envelope"] = {
                    **app["application"]["envelope"],
                    "maxNativeTools": "full",
                }
            admin.patch(path, json=patch).raise_for_status()
        tools = {
            "gateway": {"mode": "allowlist", "tools": []},
            "webSearch": {"mode": "off"},
        }
        options = {}
        service = None
        if gateway:
            service = gateway(app["secret"])
            admin.patch(
                path,
                json={
                    "envelope": {
                        **app["application"]["envelope"],
                        "allowApprovalForwarding": True,
                    },
                    "toolGateway": {"name": "orders", "url": service.url},
                },
            ).raise_for_status()
            admin.patch(
                f"{path}/gateway", json={"enabled": True, "enableNewTools": True}
            ).raise_for_status()
            tools["gateway"] = {"mode": "all"}
            options["policy"] = {
                "version": 1,
                "tools": {"native": "none", "gateway": tools["gateway"]},
                "approvals": "forward",
                "gatewayApprovalKind": "gateway_tool",
            }
        admin.post(
            f"profiles/{name}/revisions",
            json={
                "displayName": "Scripted",
                "adapterKind": "agent",
                "adapter": "patina",
                "credentialRef": credential["credentialRef"],
                "capabilities": {
                    "textStreaming": True,
                    "imageInput": policy is not None,
                    "tools": True,
                    "approvals": bool(gateway),
                    "structuredOutput": False,
                },
                "limits": {
                    "maxOutputTokens": 8192 if sandbox else 1024,
                    "maxModelCalls": 8,
                },
                "settings": {
                    "model": model,
                    "askUser": True,
                    "sandboxMode": "off",
                    "toolPolicy": tools,
                    **(settings or {}),
                },
            },
        ).raise_for_status()
        admin.put(f"{path}/profiles/{name}").raise_for_status()
    return name, app["secret"], script, service, options
