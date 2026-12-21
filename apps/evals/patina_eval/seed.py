"""Operator-side setup for the isolated local/CI deployment only."""

import os
import subprocess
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


def seed_historical_policy(application, name, policy):
    """Only explicit comparison arms model work admitted before the switch."""
    if policy not in {"legacy-v1", "harness-v2", "harness-v3", "root-ledger-v1"}:
        raise ValueError("Unknown historical policy")
    if os.getenv("PATINA_EVAL_COMPOSE") == "1":
        cmd = [
            "docker",
            "compose",
            "--project-directory",
            "../../deploy/eval",
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "patina",
            "-d",
            "patina",
        ]
    else:
        cmd = [
            "psql",
            "-h",
            "localhost",
            "-p",
            "5432",
            "-d",
            os.environ["PATINA_EVAL_DATABASE"],
        ]
    result = subprocess.run(
        cmd
        + [
            "-XqAt",
            "-v",
            "ON_ERROR_STOP=1",
            "-v",
            f"app={application}",
            "-v",
            f"name={name}",
            "-v",
            f"policy={policy}",
        ],
        input="""UPDATE application SET execution_policy_version=:'policy'
                 WHERE id=:'app' AND name=:'name' AND execution_policy_version='root-ledger-v2'
                 RETURNING id;""",
        capture_output=True,
        text=True,
        check=True,
    )
    if result.stdout.strip() != application:
        raise RuntimeError("Expected one newly seeded application")


def seed(
    turns,
    *,
    model="gpt-5.4-mini",
    policy=None,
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
        sandbox = (settings or {}).get("tools") == "full"
        if policy:
            patch = {}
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
            if coordination := split or nested:
                patch["rootDefaults"].update(coordination["counters"])
                patch["rootDefaults"]["limits"].update(coordination["limits"])
            if sandbox:
                patch["envelope"] = {
                    **app["application"]["envelope"],
                    "maxNativeTools": "full",
                }
            if split and split.get("publication"):
                patch.setdefault("envelope", dict(app["application"]["envelope"]))[
                    "catalogManagement"
                ] = True
            if patch:
                admin.patch(path, json=patch).raise_for_status()
            if policy != "root-ledger-v2":
                seed_historical_policy(app["application"]["id"], name, policy)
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
                        "allowApprovalForwarding": not gateway_owns_writes,
                        "gatewayOwnsWrites": gateway_owns_writes,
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
                "imageInput": policy is not None,
                "tools": True,
                "approvals": bool(gateway) and not gateway_owns_writes,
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
