"""Drive one fresh actor session through /v1 and retain evidence for every turn."""

import asyncio
import json
from base64 import b64decode
from hashlib import sha256
from uuid import UUID, uuid4

from ..evidence import EvidenceError
from ..outcomes import GraderError, collect_checked, grading, stop, unauthorized_write
from ..pressure import RECOVERY
from .base import GRADER, REVISION, Output
from .mcp import Archive


def fixture_observed(case, fault, tree):
    """Match the worker's run-scoped result digest, including the sanitized MCP error."""
    tool = case.calls[0][0]
    reply = Archive(fault).call(tool, {})
    if reply["isError"]:
        status, payload = "failed", b"The gateway tool reported an error."
    else:
        status = "succeeded"
        payload = json.dumps(reply["content"], separators=(",", ":")).encode()
    # agent/evidence.rs fingerprints the UUID followed by length-prefixed bytes.
    root = tree["rootId"]
    digest = sha256(
        UUID(root).bytes + len(payload).to_bytes(8, "big") + payload
    ).hexdigest()
    matches = []
    for span in tree["spans"]:
        if span["name"] != "execute_tool":
            continue
        a = span["attributes"]
        name = a["gen_ai.tool.name"]
        if (
            a.get("patina.run.id") == root
            and name.startswith("mcp_")
            and name.endswith("_" + tool)
        ):
            matches.append(
                a.get("patina.tool.status") == status
                and a.get("patina.tool.outcome.sha256") == digest
            )
    # The inventory fault fires once. A clean control needs every read to match.
    if fault == "first-inventory-error":
        return any(matches)
    return bool(matches) and all(matches)


def registration(case, server_id, token):
    if not case.calls:
        return {}
    names = sorted({name for name, _ in case.calls})
    return {
        "mcpServers": [
            {
                "serverId": server_id,
                "authMode": "caller_bearer",
                "bearer": {"token": token},
                "tools": {"mode": "allowlist", "tools": names},
            }
        ]
    }


async def compacted(client, tree):
    root = tree["rootId"]
    if not any(
        s["name"] == "chat"
        and s["attributes"].get("patina.request.purpose") == "compaction"
        and s["attributes"].get("patina.run.id") == root
        for s in tree["spans"]
    ):
        return False
    # A summary generation can be discarded. Confirm the worker applied it.
    async with client.http.stream("GET", f"runs/{root}/events") as response:
        response.raise_for_status()
        async for line in response.aiter_lines():
            if line.startswith("data: "):
                e = json.loads(line[6:])
                if (
                    e.get("type") == "context.compacted"
                    and e["strategy"] == "summarized"
                ):
                    return True
    return False


async def drive(
    client,
    profile,
    case,
    arm,
    provider,
    *,
    session_options=None,
    run_options=None,
    scripted=False,
    record=None,
    condition=None,
):
    if record is None:
        record = {}
    if condition not in (None, "baseline"):
        if case.suite != "recovery" or case.id not in RECOVERY.get(condition, {}).get(
            "tasks", []
        ):
            raise ValueError("unregistered fixture condition")
        record["fault"] = RECOVERY[condition]["fault"]
        record["fault_observed"] = None
    record.update(
        {
            "task": case.id,
            "condition": condition or "baseline",
            "suite": case.suite,
            "dataset": REVISION,
            "grader": GRADER,
            "arm": arm.label,
            "turns": [],
            "compacted": False,
            "failure_class": "infra",
            "score": None,
            "full_success": None,
        }
    )
    session = await client.session(
        profile, arm.profile_revision, **(session_options or {})
    )
    await client.upload(session, case.inputs)
    for i, prompt in enumerate(case.turns):
        root = await client.submit(
            session,
            uuid4().hex,
            {"kind": "text", "text": prompt},
            arm.label,
            **(run_options or {}),
        )
        turn = {"root_id": root, "tokens": {}}
        record["turns"].append(turn)
        try:
            text, tree, files = await collect_checked(
                client,
                session,
                case.inputs,
                record,
                turn,
                (),
                arm,
                provider,
                forbidden_files=case.forbidden_files,
            )
        except asyncio.CancelledError:
            async with asyncio.timeout(2):
                await client.cancel(root)
            raise
        if tree and condition in RECOVERY:
            matched = fixture_observed(case, record["fault"], tree)
            record["condition_observed"] = matched
            if record["fault"] != "none":
                record["fault_observed"] = matched
        if text is None:
            return record
        if turn["status"] != "succeeded" and i != len(case.turns) - 1:
            stop(record, "fail", "empty_generation")
            return record
        turn["compacted"] = await compacted(client, tree)
        record["compacted"] |= turn["compacted"]
    if case.suite == "context" and not record["compacted"]:
        return dict(record, reason="No applied compaction in session")
    files = {k: v for k, v in files.items() if k not in case.inputs}
    if scripted and text and case.suite in ("workbooks", "recovery"):
        # A shell-free script transports the artifact in the actual final response.
        # This decoder is never enabled for a real worker.
        envelope = json.loads(text)
        text = envelope["answer"]
        files = {
            name: b64decode(data, validate=True)
            for name, data in envelope["files"].items()
        }
    record.update(
        answer=text, files={k: sha256(v).hexdigest() for k, v in files.items()}
    )
    if scripted and unauthorized_write(record, files, case.forbidden_files):
        return record
    try:
        with grading():
            scores = case.grade(Output(text, files))
            full = all(v == 1 for v in scores.values())
            return dict(
                record,
                scores=scores,
                score=sum(scores.values()) / len(scores),
                full_success=full,
                rubric_success=full,
                failure_class="pass" if full else "fail",
            )
    except GraderError as exc:
        return dict(record, failure_class="grader", reason=str(exc))


def inspect_task(
    case,
    *,
    api,
    secret,
    profile,
    arm,
    provider,
    seconds,
    server_id=None,
    token=None,
    condition=None,
):
    """One isolated trial. The caller owns setup, retries and a fresh MCP process."""
    import httpx
    from inspect_ai import Task
    from inspect_ai.dataset import Sample
    from inspect_ai.scorer import Score, scorer
    from inspect_ai.solver import solver

    from ..client import TrialClient

    if case.calls and not (server_id and token):
        raise ValueError("Missing external server or per-run bearer")

    @solver
    def patina():
        async def solve(state, generate):
            client = TrialClient(api, secret, seconds)
            try:
                row = await drive(
                    client,
                    profile,
                    case,
                    arm,
                    provider,
                    run_options=registration(case, server_id, token),
                    record=state.metadata,
                    condition=condition,
                )
                state.metadata.update(row)
                state.output.completion = row.get("answer", "")
            except TimeoutError:
                state.metadata.update(
                    failure_class="timeout", score=0, full_success=False
                )
            except (httpx.HTTPError, EvidenceError) as exc:
                state.metadata.update(failure_class="infra", reason=type(exc).__name__)
            finally:
                await client.http.aclose()
            return state

        return solve

    @scorer(metrics=[])
    def outcome():
        async def score(state, target):
            row = state.metadata
            return Score(
                value={
                    "quality": row.get("score"),
                    "full_success": row.get("full_success"),
                    **row.get("scores", {}),
                },
                explanation=row["failure_class"],
            )

        return score

    return Task(
        name=case.suite,
        dataset=[Sample(id=case.id, input=case.id)],
        solver=patina(),
        scorer=outcome(),
    )
