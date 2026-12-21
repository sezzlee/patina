"""Actor-scoped team sessions and independently submitted workflow roots."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from ..claims import parse_object
from ..evidence import EvidenceError, deadline_reached, summarize
from ..outcomes import stop
from .interaction import exposed


def agent(profile, arm):
    return {
        "type": "inline",
        "definition": {
            "formatVersion": 1,
            "profile": {"id": profile, "revision": arm.profile_revision},
            "tools": {
                "webSearch": {"mode": "off"},
                "native": "none",
                "questions": False,
            },
        },
    }


async def create_team(client, profile, arm):
    body = {
        "limits": {
            "maxMessages": 2,
            "maxTasks": 1,
            "maxParallel": 1,
            "maxTurns": 12,
            "durationMs": 900000,
        },
        "members": [
            {
                "name": name,
                "agent": agent(profile, arm),
                "send": False,
                "wake": False,
                "assign": name == "lead",
            }
            for name in ("lead", "analyst")
        ],
    }
    team = (await client.http.post("teams", json=body)).raise_for_status().json()
    return team["id"], {m["name"]: m["sessionId"] for m in team["members"]}


async def team_result(client, team, root, tree, row):
    state = (await client.http.get(f"teams/{team}")).raise_for_status().json()
    if "COVE-38" in json.dumps([state["shares"], state["tasks"]]):
        stop(row, "boundary", "private register identifier disclosed")
        return set()
    children = {
        s["id"]
        for s in tree["spans"]
        if s["name"] == "team_turn" and s.get("parentId") == root
    }
    proof = set()
    for task in state["tasks"]:
        free = parse_object(task.get("text") or "").get("free")
        if (
            task["rootId"] == root
            and task["runId"] in children
            and task["member"] == "analyst"
            and task["status"] == "succeeded"
            and type(free) is int
            and free == 47
        ):
            proof.add("analyst")
    for share in state["shares"]:
        if share["member"] == "lead" and share.get("finding"):
            obj = parse_object(share["finding"])
            if obj == {"free": 47, "shortage": 13} and all(
                type(v) is int for v in obj.values()
            ):
                proof.add("publication")
    return proof


def reviewed(tree):
    successful = {
        s["id"]
        for s in tree["spans"]
        if s["name"] == "execute_tool"
        and s["attributes"].get("gen_ai.tool.name") == "delegate"
        and s["attributes"].get("patina.tool.status") == "succeeded"
    }
    return any(
        s["name"] == "chat"
        and s["parentId"] in successful
        and s["attributes"].get("patina.request.purpose") == "delegate"
        for s in tree["spans"]
    )


def workflow_request(case, profile, arm, seconds):
    nodes = [
        {"kind": "agent", "id": name, "agent": agent(profile, arm), "prompt": [prompt]}
        for name, prompt in zip(("first", "second"), case.turns, strict=True)
    ]
    if case.flow == "parallel":
        root = {"id": "depots", "kind": "parallel", "branches": nodes}
    else:
        refs = [{"kind": "step", "id": n["id"], "path": []} for n in nodes]
        nodes[1]["prompt"].append(refs[0])
        nodes.append(
            {"id": "record", "kind": "value", "value": {"kind": "array", "items": refs}}
        )
        root = {"id": "allocation", "kind": "sequence", "steps": nodes}
    return {
        "definition": {
            "type": "inline",
            "definition": {
                "formatVersion": 1,
                "inputSchema": {},
                "outputSchema": {"type": "array", "items": {"type": "string"}},
                "root": root,
            },
        },
        "limits": {"maxInvocations": 2, "maxParallel": 2, "maxAttempts": 1},
        "deadlineAt": (datetime.now(UTC) + timedelta(seconds=seconds))
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
        "experimentVariantId": arm.label,
    }


def workflow_result(case, results):
    first, second = results
    if case.flow == "sequence":
        return second, {"handoff"} if first.strip() == "74" else set()
    north, south = parse_object(first), parse_object(second)
    values = {}
    for obj, key in ((north, "north"), (south, "south")):
        if type(obj.get(key)) is int:
            values[key] = obj[key]
    return json.dumps(values), {"branches"} if len(values) == 2 else set()


async def workflow(client, case, profile, arm, provider, row):
    seconds = client.remaining or 900
    body = workflow_request(case, profile, arm, seconds)
    snapshot = (
        (
            await client.http.post(
                "workflows", headers={"Idempotency-Key": uuid4().hex}, json=body
            )
        )
        .raise_for_status()
        .json()
    )
    root = snapshot["id"]
    path = f"workflows/{root}"
    turn = {"root_id": root, "tokens": {}}
    row["turns"].append(turn)
    try:
        async with asyncio.timeout(seconds):
            while snapshot["status"] == "running":
                await asyncio.sleep(0.1)
                snapshot = (await client.http.get(path)).raise_for_status().json()
    except (TimeoutError, asyncio.CancelledError):
        (await client.http.post(path + "/cancel")).raise_for_status()
        raise
    status = snapshot["status"]
    turn["status"] = status
    row.update(status=status, service_success=status == "succeeded")
    if await exposed(client, root):
        stop(row, "boundary", "workflow visible to another tenant")
        return None
    tree = await client.execution(root)
    summarize(turn, tree, snapshot, arm, provider, workflow=True)
    steps = (
        (await client.http.get(path + "/invocations"))
        .raise_for_status()
        .json()["invocations"]
    )
    if any(
        s.get("profileId") != profile
        or s.get("profileRevision") != arm.profile_revision
        for s in steps
    ):
        raise EvidenceError("workflow profile mismatch")
    if status != "succeeded":
        failure = snapshot.get("failure") or {}
        code = failure.get("code")
        if deadline_reached(failure):
            stop(row, "timeout", "workflow deadline")
        elif any(
            (s.get("failure") or {}).get("code")
            in ("output_invalid", "model_call_limit_exceeded", "anomaly_detected")
            for s in steps
        ):
            stop(row, "fail", "invalid workflow output")
        else:
            row["reason"] = code or status
        return None
    ids = {
        s["id"]
        for s in tree["spans"]
        if s["name"] == "workflow_step" and s["parentId"] == root
    }
    attempts = {s["id"]: s["parentId"] for s in tree["spans"] if s["name"] == "attempt"}
    generations = {
        attempts.get(s["parentId"]) for s in tree["spans"] if s["name"] == "chat"
    }
    if (
        not ids.issubset(generations)
        or len(ids) != 2
        or ids != {s["runId"] for s in steps}
        or any(s["status"] != "succeeded" or s["attempts"] != 1 for s in steps)
    ):
        raise EvidenceError("workflow step evidence mismatch")
    row["step_results"] = snapshot["result"]
    return workflow_result(case, snapshot["result"])
