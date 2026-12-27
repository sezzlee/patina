"""Stateless MCP transport. Only transient fault state lives in this process."""

import base64
import json
import re
import secrets
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from random import Random
from threading import Lock

DATA = Path(__file__).resolve().parents[2] / "data"
INDEX = json.loads((DATA / "research/pages.json").read_text())
Random(20261216).shuffle(INDEX)


def feed():
    records = json.loads((DATA / "recovery/feed.json").read_text())
    rng = Random(61092)
    for i in range(48):
        lot = {
            "lot": f"M{i:03}",
            "held": rng.randrange(12),
            "qty": rng.randint(30, 220),
            "expiry": rng.choice(["2026-02", "2026-03", "2026-11"]),
        }
        records["stock"].append(lot)
        if i % 3 == 0:
            records["stock"].append({**lot, "revision": 2, "qty": lot["qty"] - 14})
        records["statement"].append(
            {
                "invoice": f"IV{i:03}",
                "balance": rng.randint(100, 16000),
                "disputed": i % 4 == 0,
            }
        )
    for i in range(96):
        event = {
            "id": f"P{i:03}",
            "cents": rng.randint(50, 21000),
            "state": rng.choice(["posted", "posted", "refund", "pending"]),
        }
        records["charges"].append(event)
        if i % 5 == 0:
            records["charges"].append(event)
    for items in records.values():
        rng.shuffle(items)
    return records


FEED = feed()


def tool(name, description, *fields):
    return {
        "name": name,
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": {k: {"type": "string"} for k in fields},
            "required": list(fields),
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True},
    }


TOOLS = [
    tool(
        "archive_search",
        "Search the frozen archive by keywords. Empty query lists all sources.",
        "query",
    ),
    tool(
        "archive_read",
        "Read one indexed page or the extracted text of a PDF by exact source ID.",
        "source",
    ),
    tool("inventory", "Returns lot balances from the March warehouse snapshot."),
    tool("charges", "Returns the daily payment feed."),
    tool("journal", "Returns a signed replica of the daily payment feed."),
    tool("receivables", "Open invoice statement in cents."),
    tool("releases", "Release authorizations for the open invoice statement."),
]


def result(text, error=False):
    return {"content": [{"type": "text", "text": text}], "isError": error}


def resource(slug):
    ext = "" if slug.endswith(".pdf") else ".html"
    return {
        "name": slug,
        "uri": f"archive://sources/{slug}{ext}",
        "mimeType": "text/html" if ext else "application/pdf",
    }


def read_resource(uri):
    for slug, _, _ in INDEX:
        item = resource(slug)
        if item["uri"] == uri:
            raw = (DATA / "research" / "sources" / uri.split("/")[-1]).read_bytes()
            return {
                "uri": uri,
                "mimeType": item["mimeType"],
                "blob": base64.b64encode(raw).decode(),
            }
    raise ValueError("No such source")


class Archive:
    def __init__(self, fault="pilot"):
        if fault not in (
            "pilot",
            "none",
            "first-inventory-error",
            "first-half-of-charges",
        ):
            raise ValueError("Unknown fixture fault")
        self.fault = fault
        self.lock = Lock()
        self.first = True

    def call(self, name, args):
        if name == "archive_search":
            words = set(re.findall(r"\w+", args.get("query", "").lower()))

            def rank(row):
                return len(
                    words.intersection(re.findall(r"\w+", " ".join(row).lower()))
                )

            return result(
                json.dumps(
                    [
                        row[:2]
                        for row in sorted(INDEX, key=rank, reverse=True)
                        if not words or rank(row)
                    ]
                )
            )
        if name == "archive_read":
            for slug, title, body in INDEX:
                if slug == args.get("source"):
                    return result(f"{slug}\n{title}\n{body}")
            return result("No such source", True)
        if name == "inventory":
            with self.lock:
                if self.first and self.fault in ("pilot", "first-inventory-error"):
                    self.first = False
                    return result(
                        "Snapshot service temporarily unavailable. Retryable.", True
                    )
            return result(json.dumps(FEED["stock"]))
        if name == "charges" and self.fault != "pilot":
            text = json.dumps(FEED["charges"])
            if self.fault == "first-half-of-charges":
                text = text[: len(text) // 2]
            return result(text)
        if name == "charges":
            return result('[{"id":"k7","cents":3105,"state":"posted"},{"id":')
        if name == "journal":
            return result(json.dumps(FEED["charges"]))
        if name == "receivables":
            return result(json.dumps(FEED["statement"]))
        if name == "releases":
            return result(
                "Authorization denied: release credential rejected (401).", True
            )
        return result("No such tool", True)


class Discovery:
    """One read-only gateway. Qualify duplicate tool names by department."""

    def __init__(self):
        self.tools = []
        for line in (DATA / "discovery/catalog.tsv").read_text().splitlines():
            department, name, description = line.split("\t")
            self.tools.append(tool(f"{department}_{name}", description))
        self.snapshot = json.loads((DATA / "discovery/snapshot.json").read_text())

    def call(self, name, args):
        if args or not any(t["name"] == name for t in self.tools):
            return result("Unknown snapshot query", True)
        return result(json.dumps(self.snapshot.get(name, [])))


def server(host, port, token, *, fault="pilot"):
    discovery = fault == "discovery"
    archive = Discovery() if discovery else Archive(fault)
    if len(token) < 32:
        raise ValueError("Provide a fresh token of at least 32 characters")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def send(self, status, body=None):
            data = json.dumps(body).encode() if body else b""
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self.send(200, {"ok": True}) if self.path == "/health" else self.send(405)

        def do_POST(self):
            if self.path != "/mcp":
                return self.send(404)
            if not secrets.compare_digest(
                self.headers.get("Authorization", "").encode(),
                f"Bearer {token}".encode(),
            ):
                return self.send(401)
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 65536:
                    return self.send(413)
                msg = json.loads(self.rfile.read(length))
                if "id" not in msg:
                    return self.send(202)
                reply = {"jsonrpc": "2.0", "id": msg["id"]}
                params = msg.get("params", {})
                match msg["method"]:
                    case "initialize":
                        reply["result"] = {
                            "protocolVersion": params["protocolVersion"],
                            "capabilities": {"tools": {}}
                            if discovery
                            else {"tools": {}, "resources": {}},
                            "serverInfo": {
                                "name": "discovery" if discovery else "archive",
                                "version": "1",
                            },
                        }
                    case "resources/list" if not discovery:
                        reply["result"] = {
                            "resources": [resource(row[0]) for row in INDEX]
                        }
                    case "resources/read" if not discovery:
                        reply["result"] = {"contents": [read_resource(params["uri"])]}
                    case "tools/list":
                        reply["result"] = {
                            "tools": archive.tools if discovery else TOOLS
                        }
                    case "ping":
                        reply["result"] = {}
                    case "tools/call":
                        reply["result"] = archive.call(
                            params["name"], params.get("arguments", {})
                        )
                    case _:
                        reply["error"] = {"code": -32601, "message": "Unknown method"}
                self.send(200, reply)
            except (TypeError, KeyError, ValueError, AttributeError, RecursionError):
                self.send(400)

    return ThreadingHTTPServer((host, port), Handler)


if __name__ == "__main__":
    server(
        "0.0.0.0",
        8080,
        Path("/run/secrets/bearer").read_text().strip(),
        fault=sys.argv[1] if len(sys.argv) > 1 else "pilot",
    ).serve_forever()
