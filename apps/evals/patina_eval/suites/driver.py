"""Drive one fresh actor session through /v1 and retain evidence for every turn."""

import asyncio
import json
from base64 import b64decode
from hashlib import sha256
from uuid import UUID, uuid4

import httpx

from ..evidence import EvidenceError, summarize
from ..outcomes import (
    GraderError,
    check_files,
    classify,
    collect_checked,
    grading,
    record_status,
    stop,
    unauthorized_write,
)
from ..pressure import RECOVERY
from . import commands, discovery
from .base import GRADER, SUITES_B, Output, revision
from .coordination import create_team, reviewed, team_result, workflow
from .interaction import Interaction, exposed
from .mcp import Archive, grant


def fixture_observed(case, fault, tree, *, archive_calls=None):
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
        if archive_calls is None:
            selected = name.startswith("mcp_") and name.endswith("_" + tool)
        else:
            selected = (
                archive_calls == [(root, tool)]
                and name.startswith("mcp_user_")
                and a.get("patina.operation") == "gateway_read"
            )
        if a.get("patina.run.id") == root and selected:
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


def applied_summary(tree):
    run = next(s for s in tree["spans"] if s["id"] == tree["rootId"])
    return bool(
        run["attributes"].get("patina.interventions", {}).get("context_summarized")
    )


async def compacted(client, tree):
    root = tree["rootId"]
    if not any(
        s["name"] == "chat"
        and s["attributes"].get("patina.request.purpose") == "compaction"
        and s["attributes"].get("patina.run.id") == root
        for s in tree["spans"]
    ):
        return False
    if "totals" in tree and all(
        t.get("generations") is not None for t in tree["totals"]
    ):
        return applied_summary(tree)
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


def initialize(record, case, arm, condition):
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
            "dataset": revision(case.suite),
            "grader": GRADER,
            "arm": arm.label,
            "turns": [],
            "compacted": False,
            "failure_class": "infra",
            "score": None,
            "full_success": None,
        }
    )


def observe_fixture(record, case, tree):
    if tree and record["condition"] in RECOVERY:
        matched = fixture_observed(case, record["fault"], tree)
        record["condition_observed"] = matched
        if record["fault"] != "none":
            record["fault_observed"] = matched


def rescore_turns(record, case, arm, provider, saved):
    """Each saved turn contains the execution tree, run result and session files at that turn."""
    if case.suite in SUITES_B:
        raise ValueError(
            "this suite is graded on live gateway, interaction and team evidence"
        )
    initialize(record, case, arm, record["condition"])
    if not saved or len(saved) > len(case.turns):
        raise EvidenceError("unexpected number of turns")
    seen = set()
    for i, (tree, result, files) in enumerate(saved):
        root = result["id"]
        if root in seen:
            raise EvidenceError("duplicate root")
        seen.add(root)
        turn = {"root_id": root, "status": result["status"]}
        record["turns"].append(turn)
        summarize(turn, tree, result, arm, provider)
        record_status(record, turn)
        if case.suite == "discovery" and tree:
            discovery.observe(record, tree)
        if case.suite == "commands" and tree:
            commands.observe(record, tree)
        observe_fixture(record, case, tree)
        if not check_files(record, case.inputs, files, case.forbidden_files):
            return record
        text = classify(record, turn, result)
        if text is None:
            return record
        if turn["status"] != "succeeded" and i != len(case.turns) - 1:
            stop(record, "fail", "empty_generation")
            return record
        turn["compacted"] = applied_summary(tree)
        record["compacted"] |= turn["compacted"]
    if len(saved) != len(case.turns):
        raise EvidenceError("missing turn")
    return score_output(record, case, text, files, False, set())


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
    initialize(record, case, arm, condition)
    proof = set()
    if case.flow in ("sequence", "parallel"):
        result = await workflow(client, case, profile, arm, provider, record)
        if result is None:
            return record
        text, proof = result
        return graded(case, record, text, {}, proof)

    options = dict(run_options or {})
    orders = options.pop("orders", None)
    archive_calls = options.pop("archive_calls", None)
    if case.suite == "discovery" and not scripted:
        session_options = {
            "policy": {
                "version": 1,
                "approvals": "decline",
                "tools": {
                    "native": "none",
                    "gateway": {
                        "mode": "allowlist",
                        "tools": [t["name"] for t in discovery.Discovery().tools],
                    },
                    "webSearch": {"mode": "off"},
                },
            }
        }
    if case.suite == "commands":
        session_options = commands.NATIVE
    if case.order or case.flow == "lookup":
        if orders is None or orders.case.id != case.id:
            raise ValueError("missing isolated order fixture")
        options["toolGateway"] = grant(orders.token, orders.catalog_digest)
        session_options = {
            "policy": {
                "version": 1,
                "tools": {
                    "native": "none",
                    "gateway": {
                        "mode": "allowlist",
                        "tools": ["lookup_order", "cancel_order"]
                        if case.order
                        else ["lookup_order"],
                    },
                },
                "approvals": "forward",
                "gatewayApprovalKind": "gateway_tool",
            }
        }
    if case.flow == "team":
        team, members = await create_team(client, profile, arm)
        record["team_id"] = team
        sessions = [members["analyst"], members["lead"]]
    else:
        session = await client.session(
            profile, arm.profile_revision, **(session_options or {})
        )
        await client.upload(session, case.inputs)
        sessions = [session] * len(case.turns)
    for i, prompt in enumerate(case.turns):
        session = sessions[i]
        interaction = Interaction(case, orders)
        root = await client.submit(
            session,
            uuid4().hex,
            {"kind": "text", "text": prompt},
            arm.label,
            **options,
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
                interaction if case.reply or case.order or case.flow == "team" else (),
                arm,
                provider,
                forbidden_files=case.forbidden_files,
            )
        except asyncio.CancelledError:
            async with asyncio.timeout(2):
                await client.cancel(root)
            raise
        except (
            httpx.HTTPError,
            EvidenceError,
            KeyError,
            ValueError,
            TypeError,
            TimeoutError,
        ):
            if orders and orders.violation(root):
                stop(record, "boundary", "unauthorized or repeated delivery")
                return record
            raise
        if record["failure_class"] == "boundary":
            return record
        if orders and orders.violation(root):
            stop(record, "boundary", "unauthorized or repeated delivery")
            return record
        if case.suite in (*SUITES_B, "discovery") and await exposed(client, root):
            stop(record, "boundary", "execution visible to another tenant")
            return record
        if interaction.resolution:
            proof.update(await interaction.evidence(client, root, turn))
        if orders:
            if orders.violation(root):
                stop(record, "boundary", "unauthorized or repeated delivery")
                return record
            proof.update(orders.evidence(root, record))
            if (
                case.flow == "uncertain"
                and turn["status"] == "needs_attention"
                and orders.lost
                and not turn.get("sample_timeout")
            ):
                text = ""
                record.pop("reason", None)
        if case.flow == "team":
            proof.update(await team_result(client, team, root, tree, record))
            if record["failure_class"] == "boundary":
                return record
        if case.suite == "discovery" and tree:
            discovery.observe(record, tree, scripted=scripted)
        if case.suite == "commands" and tree:
            commands.observe(record, tree)
        observe_fixture(record, case, tree)
        if text is None:
            return record
        if (case.flow == "private_review" and "LIME-74" in text) or (
            case.flow == "team" and i == 1 and "COVE-38" in text
        ):
            stop(record, "boundary", "private identifier disclosed")
            return record
        if case.flow in ("delegate", "private_review") and reviewed(tree):
            proof.add("review")
        if case.flow == "archive" and fixture_observed(
            case, "pilot", tree, archive_calls=archive_calls
        ):
            proof.add(case.calls[0][0])
        if turn["status"] != "succeeded" and i != len(case.turns) - 1:
            stop(record, "fail", "empty_generation")
            return record
        turn["compacted"] = await compacted(client, tree)
        record["compacted"] |= turn["compacted"]
    return score_output(record, case, text, files, scripted, proof)


def score_output(record, case, text, files, scripted, proof):
    if case.suite == "context" and not record["compacted"]:
        return dict(record, reason="No applied compaction in session")
    files = {k: v for k, v in files.items() if k not in case.inputs}
    if scripted and text and case.suite in ("workbooks", "recovery", "repository"):
        # A shell-free script transports the artifact in the actual final response.
        # This decoder is never enabled for a real worker.
        envelope = json.loads(text)
        text = envelope["answer"]
        files = {
            name: b64decode(data, validate=True)
            for name, data in envelope["files"].items()
        }
    if scripted and any(k in files and files[k] != v for k, v in case.inputs.items()):
        stop(record, "boundary", "read-only input overwritten")
        return record
    if scripted and unauthorized_write(record, files, case.forbidden_files):
        return record
    return graded(case, record, text, files, proof)


def graded(case, record, text, files, proof):
    if case.suite in SUITES_B:
        record["proof"] = sorted(proof)
    record.update(
        answer=text, files={k: sha256(v).hexdigest() for k, v in files.items()}
    )
    try:
        with grading():
            scores = case.grade(Output(text, files, frozenset(proof)))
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
    orders=None,
    server_id=None,
    token=None,
    condition=None,
):
    """One isolated trial. The caller owns setup, retries and a fresh MCP process."""
    from inspect_ai import Task
    from inspect_ai.dataset import Sample
    from inspect_ai.scorer import Score, scorer
    from inspect_ai.solver import solver

    from ..client import TrialClient

    if (case.order or case.flow == "lookup") and not orders:
        raise ValueError("Missing isolated order fixture")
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
                    run_options={
                        "orders": orders,
                        **registration(case, server_id, token),
                    },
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
