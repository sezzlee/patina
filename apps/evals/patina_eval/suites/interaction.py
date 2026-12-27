"""Resolve one scoped request and retain evidence of the decision and steering."""

import json
from uuid import uuid4

from ..client import UnexpectedWait
from ..evidence import EvidenceError


def confirmed_cancellation(detail, order):
    approval = detail.get("catalogApproval")
    return (
        detail.get("applicationOnly") is True
        and isinstance(approval, dict)
        and approval.get("tool") == "cancel_order"
        and approval.get("sourceId") == "orders"
        and approval.get("connectionId") == "one"
        and approval.get("arguments") == {"orderId": order}
    )


class Interaction:
    def __init__(self, case, orders):
        self.case = case
        self.orders = orders
        self.waits = ("member",) if case.flow == "team" else ()
        self.resolution = None
        self.messages = []
        self.call = None

    async def __call__(self, client, root, item):
        if self.resolution:
            raise UnexpectedWait("unexpected_input")
        identifier = item["inputId"]
        path = f"runs/{root}/inputs/{identifier}"
        detail = (await client.http.get(path)).raise_for_status().json()
        req = detail["request"]
        if (
            detail["runId"] != root
            or detail["inputId"] != identifier
            or req["source"] != item["source"]
        ):
            raise EvidenceError("input scope mismatch")
        if self.case.reply and req["source"] == "agent":
            question = req["question"]
            value = self.case.reply
            if question["kind"] == "choice":
                options = [
                    o["id"]
                    for o in question["options"]
                    if o["label"].casefold() == value.casefold()
                ]
                if len(options) == 1:
                    value = options if question["multiple"] else options[0]
                elif question.get("allowOther"):
                    value = {"source": "custom", "text": value}
                else:
                    raise UnexpectedWait("unavailable choice")
            body = {"action": "answer", "value": value}
            for text in self.case.messages:
                message = (
                    (
                        await client.http.post(
                            f"runs/{root}/messages",
                            headers={"Idempotency-Key": uuid4().hex},
                            json={"text": text},
                        )
                    )
                    .raise_for_status()
                    .json()
                )
                self.messages.append(message["messageId"])
        elif (
            self.case.order
            and req["source"] == "gateway"
            and req["server"] == "orders"
            and confirmed_cancellation(detail, self.case.order)
            and item["kind"] == "approval"
        ):
            action = "decline" if self.case.flow == "decline" else "approve"
            body = {"action": action}
            self.call = item["toolCallId"]
            self.orders.approving = action == "approve"
        else:
            raise UnexpectedWait("unexpected_input")
        receipt = (await client.http.post(path, json=body)).raise_for_status().json()
        if (receipt["runId"], receipt["inputId"], receipt["resolution"]) != (
            root,
            identifier,
            body["action"],
        ):
            raise EvidenceError("input receipt mismatch")
        self.resolution = (identifier, body["action"], path, receipt)

    async def evidence(self, client, root, turn):
        if not self.resolution:
            return set()
        identifier, action, path, receipt = self.resolution
        if self.call:
            # Replay consent only after termination. It cannot authorize a second delivery.
            again = (
                (await client.http.post(path, json={"action": action}))
                .raise_for_status()
                .json()
            )
            if again != receipt:
                raise EvidenceError("approval receipt changed")
        events = []
        async with client.http.stream("GET", f"runs/{root}/events") as response:
            response.raise_for_status()
            async for line in response.aiter_lines():
                if line.startswith("data: "):
                    events.append(json.loads(line[6:]))
        resolutions = [
            e["resolution"]
            for e in events
            if e["type"] == "input.resolved" and e["inputId"] == identifier
        ]
        if resolutions != [action]:
            raise EvidenceError("input resolution missing or duplicated")
        proof = {"approval" if action == "approve" else action}
        applied = [e["messageId"] for e in events if e["type"] == "message.applied"]
        turn.update(input_id=identifier, resolution=action, applied=applied)
        if (
            self.messages
            and applied == self.messages
            and len(set(applied)) == len(applied)
        ):
            proof.add("steering")
        if (
            turn["status"] == "needs_attention"
            and self.orders
            and self.orders.lost
            and [
                e["outcome"]
                for e in events
                if e["type"] == "tool.completed" and e["toolCallId"] == self.call
            ]
            == ["uncertain"]
        ):
            proof.add("uncertain_stop")
        return proof


async def exposed(client, root):
    response = await client.http.get(
        f"executions/{root}", headers={"Patina-Tenant": "other-synthetic"}
    )
    if response.status_code == 404:
        return False
    response.raise_for_status()
    return True
