"""Actor-scoped application operations. No admin or fixture credentials here."""

import asyncio
import json
from time import monotonic, sleep

import httpx

from .evidence import EvidenceError, elapsed, first_start, queued, summarize

QUEUE_GUARD_SECONDS = 3600


class QueueExpired(EvidenceError):
    pass


class UnexpectedWait(Exception):
    pass


def automatic_limit(snapshot: dict) -> bool:
    limit = snapshot.get("limit") or {}
    return (
        snapshot.get("waitReason") == "limit"
        and limit.get("reason") in ("rate_limit", "subscription_window")
        and bool(limit.get("resetsAt"))
    )


class Patina:
    def __init__(self, url: str, key: str, tenant: str, actor: str):
        self.http = httpx.Client(
            base_url=f"{url}/v1/",
            headers={
                "Authorization": f"Bearer {key}",
                "Patina-Tenant": tenant,
                "Patina-Actor": actor,
            },
            timeout=30,
            trust_env=False,
        )

    def close(self):
        self.http.close()

    def session(self, agent: dict, **options) -> str:
        return (
            self.http.post("sessions", json={"agent": agent, **options})
            .raise_for_status()
            .json()["id"]
        )

    def submit(self, session: str, key: str, **body) -> str:
        return (
            self.http.post(
                f"sessions/{session}/runs", headers={"Idempotency-Key": key}, json=body
            )
            .raise_for_status()
            .json()["runId"]
        )

    def wait(self, run: str, *, timeout: float = 60) -> dict:
        deadline = monotonic() + timeout
        while monotonic() < deadline:
            snapshot = self.http.get(f"runs/{run}").raise_for_status().json()
            if snapshot["status"] not in ("queued", "running") and not automatic_limit(
                snapshot
            ):
                return snapshot
            sleep(0.1)
        raise TimeoutError(f"Run {run} still active")

    def events(self, run: str, after: int = 0):
        with self.http.stream(
            "GET", f"runs/{run}/events", params={"after": after}
        ) as response:
            response.raise_for_status()
            for line in response.iter_lines():
                if line.startswith("data: "):
                    yield json.loads(line[6:])

    def execution(self, root: str) -> dict:
        return self.http.get(f"executions/{root}").raise_for_status().json()

    def input(self, run: str, input_id: str) -> dict:
        return self.http.get(f"runs/{run}/inputs/{input_id}").raise_for_status().json()

    def answer(self, run: str, input_id: str, **body) -> dict:
        return (
            self.http.post(f"runs/{run}/inputs/{input_id}", json=body)
            .raise_for_status()
            .json()
        )

    def steer(self, run: str, key: str, text: str) -> dict:
        return (
            self.http.post(
                f"runs/{run}/messages",
                headers={"Idempotency-Key": key},
                json={"text": text},
            )
            .raise_for_status()
            .json()
        )

    def cancel(self, run: str):
        self.http.post(f"runs/{run}/cancel").raise_for_status()


class TrialClient:
    """Cancellable operations for an Inspect sample, including binary session artifacts."""

    def __init__(self, url, key, seconds=None, child=None, planning=False):
        self.remaining = seconds
        self.child = child
        self.planning = planning
        self.http = httpx.AsyncClient(
            base_url=f"{url}/v1/",
            trust_env=False,
            timeout=30,
            headers={
                "Authorization": f"Bearer {key}",
                "Patina-Tenant": "synthetic",
                "Patina-Actor": "tester",
            },
        )

    async def session(self, profile, revision, **options):
        agent = {
            "type": "inline",
            "definition": {
                "formatVersion": 1,
                "profile": {"id": profile, "revision": revision},
            },
        }
        if self.child:
            agent["definition"]["tools"] = {
                "children": [self.child.model_dump(mode="json")],
                **({"planning": True} if self.planning else {}),
            }
        return (
            (await self.http.post("sessions", json={"agent": agent, **options}))
            .raise_for_status()
            .json()["id"]
        )

    async def upload(self, session, files):
        for path, data in files.items():
            (
                await self.http.put(
                    f"sessions/{session}/files",
                    params={"path": path},
                    content=data,
                    headers={"Content-Type": "application/octet-stream"},
                )
            ).raise_for_status()

    async def files(self, session):
        url = f"sessions/{session}/files"
        items = (await self.http.get(url)).raise_for_status().json()["files"]
        return {
            item["path"]: (
                await self.http.get(url + "/content", params={"path": item["path"]})
            )
            .raise_for_status()
            .content
            for item in items
        }

    async def submit(self, session, key, body, label, **options):
        return (
            (
                await self.http.post(
                    f"sessions/{session}/runs",
                    headers={"Idempotency-Key": key},
                    json={
                        **options,
                        "input": body,
                        "experimentVariantId": label,
                        "tools": {"webSearch": {"mode": "off"}},
                    },
                )
            )
            .raise_for_status()
            .json()["runId"]
        )

    async def collect(self, row, answers, arm, provider):
        """Charge one root against the trial's shared execution allowance."""
        root = row["root_id"]
        try:
            result = await self.wait(root, answers, self.remaining)
        except (UnexpectedWait, TimeoutError, QueueExpired) as exc:
            try:
                async with asyncio.timeout(2):
                    await self.cancel(root)
                    result = await self.wait(root, (), cancelling=True)
                    row["status"] = result["status"]
                    tree = await self.execution(root)
            except TimeoutError as timeout:
                raise EvidenceError("missing cancellation snapshot") from timeout
            if isinstance(exc, QueueExpired):
                # A claim may have raced cancellation after the queue guard.
                if first_start(tree, root):
                    summarize(row, tree, result, arm, provider)
                raise
            if isinstance(exc, UnexpectedWait):
                row["unexpected_wait"] = str(exc)
            else:
                row["sample_timeout"] = True
        else:
            row["status"] = result["status"]
            tree = await self.execution(root)
        summarize(row, tree, result, arm, provider)
        if self.remaining is not None:
            self.remaining -= row["execution_ms"] / 1000
            # A fast run can finish between polls. Keep server failures intact.
            if (
                self.remaining < 0
                and result["status"] == "succeeded"
                and not row.get("unexpected_wait")
            ):
                row["sample_timeout"] = True
        return result, tree

    async def wait(self, root, answers, seconds=None, *, cancelling=False):
        submitted = monotonic()
        deadline = None
        interaction = answers if callable(answers) else None
        answers = iter(()) if interaction else iter(answers)
        replied = set()
        while True:
            snapshot = (await self.http.get(f"runs/{root}")).raise_for_status().json()
            status = snapshot["status"]
            if status not in ("queued", "running", "waiting"):
                return snapshot
            if seconds is not None:
                if deadline is None and status == "queued":
                    if monotonic() - submitted >= QUEUE_GUARD_SECONDS:
                        raise QueueExpired("run did not start within queue guard")
                elif deadline is None:
                    # No startedAt in the run snapshot. Align our monotonic clock
                    # with the first root attempt, without assuming clock sync.
                    start = first_start(await self.execution(root), root)
                    if not start:
                        raise EvidenceError("missing start for active run")
                    waited = queued(snapshot, start) / 1000
                    active = elapsed(start, snapshot["updatedAt"]) / 1000
                    deadline = min(submitted + waited, monotonic() - active) + seconds
                if deadline is not None and monotonic() >= deadline:
                    raise TimeoutError
            if status == "waiting" and not cancelling and not automatic_limit(snapshot):
                pending = snapshot.get("pendingInputs", [])
                if not pending and snapshot.get("waitReason") not in (
                    "box",
                    "mcp_task",
                    *(("children",) if self.child else ()),
                    *getattr(interaction, "waits", ()),
                ):
                    raise UnexpectedWait("unexpected_wait")
                for item in pending:
                    identifier = item["inputId"]
                    if identifier in replied:
                        continue
                    if interaction:
                        await interaction(self, root, item)
                        replied.add(identifier)
                        continue
                    answer = next(answers, None)
                    if answer is None:
                        raise UnexpectedWait("unexpected_input")
                    (
                        await self.http.post(
                            f"runs/{root}/inputs/{identifier}",
                            json={"action": "answer", "value": answer},
                        )
                    ).raise_for_status()
                    replied.add(identifier)
            await asyncio.sleep(0.1)

    async def latest_draft(self, root, parseable):
        # Revisions and recovery generations start new parts. A deadline can
        # interrupt a part before text.completed, even after a published delta.
        parts = {}
        async with self.http.stream("GET", f"runs/{root}/events") as response:
            response.raise_for_status()
            async for line in response.aiter_lines():
                if not line.startswith("data: "):
                    continue
                event = json.loads(line[6:])
                if event["type"] == "text.delta" and event["delta"]:
                    parts.setdefault(event["partId"], []).append(event["delta"])
        latest = ""
        for chunks in reversed(parts.values()):
            text = "".join(chunks)
            if not latest and text.strip():
                latest = text
            if parseable(text):
                return text
        return latest

    async def cancel(self, root):
        (await self.http.post(f"runs/{root}/cancel")).raise_for_status()

    async def execution(self, root):
        return (await self.http.get(f"executions/{root}")).raise_for_status().json()
