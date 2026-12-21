"""Operator-side setup for the isolated local/CI deployment only."""

import os
from pathlib import Path
from uuid import uuid4

import httpx

from .client import Patina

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


def seed(
    turns,
    *,
    model="gpt-5.4-mini",
    settings=None,
    gateway=None,
    gateway_owns_writes=False,
    split=None,
    nested=None,
):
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
        sandbox = (settings or {}).get("sandboxMode", "off") != "off"
        patch = {}
        patch["rootDefaults"] = {
            "limits": {
                "executionMs": 60000,
                "wallMs": 120000,
                "maxDepth": 1,
                "maxParallel": 1,
                "maxModelAttempts": max(4, len(turns)),
                "maxModelTurns": max(3, len(turns)),
            },
        }
        if coordination := split or nested:
            patch["rootDefaults"].update(coordination["counters"])
            patch["rootDefaults"]["limits"].update(coordination["limits"])
        if split and split.get("publication"):
            patch.setdefault("envelope", dict(app["application"]["envelope"]))[
                "catalogManagement"
            ] = True
        admin.patch(path, json=patch).raise_for_status()
        tools = {
            "gateway": {"mode": "allowlist", "tools": []},
            "webSearch": {"mode": "off"},
        }
        options = {}
        service = None
        if gateway:
            service = gateway(app["secret"])
            registration = {"toolGateway": {"name": "orders", "url": service.url}}
            if gateway_owns_writes is not None:
                registration["envelope"] = {
                    **app["application"]["envelope"],
                    "allowApprovalForwarding": not gateway_owns_writes,
                    "gatewayOwnsWrites": gateway_owns_writes,
                }
            admin.patch(path, json=registration).raise_for_status()
            admin.patch(
                f"{path}/gateway", json={"enabled": True, "enableNewTools": True}
            ).raise_for_status()
            if gateway_owns_writes is None:
                del tools["gateway"]
            else:
                tools["gateway"] = {"mode": "all"}
                options["policy"] = {
                    "version": 1,
                    "tools": {"native": "none", "gateway": tools["gateway"]},
                    "approvals": "gateway" if gateway_owns_writes else "forward",
                }
                if not gateway_owns_writes:
                    options["policy"]["gatewayApprovalKind"] = "gateway_tool"
        profile = {
            "displayName": "Scripted",
            "adapterKind": "agent",
            "adapter": "patina",
            "credentialRef": credential["credentialRef"],
            "capabilities": {
                "textStreaming": True,
                "imageInput": True,
                "tools": True,
                "approvals": bool(gateway) and gateway_owns_writes is False,
                "structuredOutput": False,
            },
            "limits": {
                "maxOutputTokens": 8192 if sandbox else 1024,
                "maxModelCalls": split["limits"]["maxModelAttempts"] if split else 8,
            },
            "settings": {
                "model": model,
                "askUser": True,
                "sandboxMode": "off",
                "toolPolicy": tools,
                **(settings or {}),
            },
        }
        revisions = f"profiles/{name}/revisions"
        admin.post(revisions, json=profile).raise_for_status()
        admin.put(f"{path}/profiles/{name}").raise_for_status()
        if service:
            discover_gateway(admin, path, app["secret"], service, profile, options)
        if split or nested:
            service = (
                admin.post(
                    f"{path}/catalog",
                    headers={"Idempotency-Key": uuid4().hex},
                    json={
                        "name": "writer",
                        "displayName": "Writer",
                        "body": {
                            "kind": "agent",
                            "definition": {
                                "formatVersion": 1,
                                "profile": {"id": name, "revision": 1},
                                "role": "Writer",
                            },
                        },
                    },
                )
                .raise_for_status()
                .json()
            )
            targets = [service["digest"]]
            if nested:
                writer = service
                service = publish_review(admin, path, writer, gateway=bool(gateway))
                targets = (
                    [service["digest"], *targets]
                    if nested["allowed"]
                    else [service["digest"]]
                )
            else:
                profile["settings"]["split"] = split["enabled"]
                if split.get("planning"):
                    profile["settings"]["planning"] = True
            profile["settings"].update(callModels=[model], callTargets=targets)
            admin.post(revisions, json=profile).raise_for_status()
            if nested and nested.get("cycle"):
                # A finite catalog graph can revisit the caller through an older revision.
                service = (
                    admin.post(
                        f"{path}/catalog/{writer['entryId']}/versions",
                        headers={"Idempotency-Key": uuid4().hex},
                        json={
                            "body": {
                                "kind": "agent",
                                "definition": {
                                    "formatVersion": 1,
                                    "profile": {"id": name, "revision": 2},
                                    "tools": {
                                        "workflows": [
                                            {
                                                "type": "catalog",
                                                "id": service["entryId"],
                                                "version": service["version"],
                                            }
                                        ]
                                    },
                                },
                            }
                        },
                    )
                    .raise_for_status()
                    .json()
                )
    return name, app["secret"], script, service, options


def discover_gateway(admin, path, secret, service, profile, options):
    """A run may use only the gateway tools known when it was admitted, and a run is
    what discovers them. A separate script keeps this run out of the scenario's."""
    key = uuid4().hex
    name = f"eval-{key}"
    httpx.put(
        f"{FIXTURE}/scripts/{key}", json=[{"text": "Ready"}], trust_env=False
    ).raise_for_status()
    credential = (
        admin.post(
            "provider-keys",
            json={"name": name, "provider": "openai", "secret": f"sk-eval-{key}"},
        )
        .raise_for_status()
        .json()
    )
    admin.post(
        f"profiles/{name}/revisions",
        json={**profile, "credentialRef": credential["credentialRef"]},
    ).raise_for_status()
    admin.put(f"{path}/profiles/{name}").raise_for_status()
    api = Patina(API, secret, "synthetic", "tester")
    try:
        agent = {
            "type": "inline",
            "definition": {
                "formatVersion": 1,
                "profile": {"id": name, "revision": 1},
            },
        }
        run = api.submit(
            api.session(agent, **options),
            uuid4().hex,
            input={"kind": "text", "text": "Connect the gateway"},
            toolGateway={
                "mode": "fenced-v1",
                "token": service.token,
                "productFence": 1,
                "grantGeneration": 1,
            },
        )
        if api.wait(run)["status"] != "succeeded":
            raise RuntimeError("Gateway discovery run failed")
    finally:
        api.close()


def publish_review(admin, path, writer, *, gateway=False):
    return (
        admin.post(
            f"{path}/catalog",
            headers={"Idempotency-Key": uuid4().hex},
            json={
                "name": "review",
                "displayName": "Review",
                "body": {
                    "kind": "workflow",
                    "definition": {
                        "formatVersion": 1,
                        "inputSchema": {"type": "object"},
                        "outputSchema": {"type": "string"},
                        "root": {
                            "kind": "agent",
                            "id": "write",
                            **({"gateway": True} if gateway else {}),
                            "agent": {
                                "type": "catalog",
                                "id": writer["entryId"],
                                "version": writer["version"],
                            },
                            "prompt": [
                                "Cancel order A-1002 subject to approval."
                                if gateway
                                else "Check the loading dock."
                            ],
                        },
                    },
                },
            },
        )
        .raise_for_status()
        .json()
    )
